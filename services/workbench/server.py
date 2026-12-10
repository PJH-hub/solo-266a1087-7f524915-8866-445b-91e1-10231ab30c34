#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
网页工作台（BFF + 换库编排）。

  * 同源托管静态网页（管卷、池容量明细、活动库与耗时、换库进度、核对结果）；
  * /api/write 把压测端与网页的写请求**并发**转发给“当前活动状态库”；
  * 换库流程（后台线程）：预检新库 -> 清空新库 -> 批量分页拉取旧库 journal
    并经新库 /api/admin/import 按原 seq/原请求体快速导入（整批一次 fsync、
    引擎幂等）-> 并发追平 -> 在“切换屏障”内排空最后一段、比对紧凑状态摘要
    -> 原子切换活动指针并持久化；
  * 切换屏障只在最终切指针的极短窗口阻塞新写分发，所有在途写先放行完成；
    屏障临界区内只做最后少量导入 + 摘要比对 + 指针落盘（通常百毫秒内）；
  * 新库不可达 / 中途取消 / 迁移出错：活动库始终留用旧库；取消在切换提交前
    的每个检查点都生效；
  * /api/status 由后台探测线程维护缓存，接口本身毫秒级返回，不被慢库/停库
    探测拖慢；
  * /api/verify 走紧凑核对协议（压测端 compact 记录 + 状态库请求指纹索引 +
    独立重算不变量），并在跨切换窗口对“另一代库”做缺失兜底查找，杜绝
    跨切库并发核对的误报缺失；千级记录下仍可在 1s 内返回。

仅使用 Python 标准库。
"""

import hashlib
import http.client
import json
import os
import queue
import socket
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")

HOST = os.environ.get("WORKBENCH_HOST", "0.0.0.0")
PORT = int(os.environ.get("WORKBENCH_PORT", "8080"))
OLD_DB_URL = os.environ.get("OLD_DB_URL", "http://old-db:8080").rstrip("/")
NEW_DB_URL = os.environ.get("NEW_DB_URL", "http://new-db:8080").rstrip("/")
STRESS_REPORT_URL = os.environ.get("STRESS_REPORT_URL",
                                   "http://stress:9090").rstrip("/")
DATA_DIR = os.environ.get("WORKBENCH_DATA_DIR", "/data")
ACTIVE_FILE = os.path.join(DATA_DIR, "active.json")

DB_REGISTRY = {
    "old": {"url": OLD_DB_URL, "label": "旧状态库", "container": "old-db"},
    "new": {"url": NEW_DB_URL, "label": "新状态库", "container": "new-db"},
}

# 容器间/本机调用一律绕过环境代理，避免宿主代理配置影响内网服务名访问
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

os.makedirs(DATA_DIR, exist_ok=True)

# --------------------------------------------------------------------------- #
# 上游 HTTP 连接池（keep-alive + TCP_NODELAY）
# --------------------------------------------------------------------------- #

class KeepAlivePool:
    """按 base URL 复用上游 HTTP/1.1 连接；每个连接同一时刻只被一个线程借用。

    相比每次请求都新建 TCP 连接并让对端新建处理线程，连接池把工作台到
    状态库/压测报告的每请求开销降到接近一次池内借出；传输异常时丢弃坏连接
    并向上抛出（与旧 urllib 路径一致，由调用方决定 502/重试语义）。
    """

    def __init__(self, base_url, max_idle=32):
        u = urlparse(base_url)
        self.scheme = u.scheme or "http"
        self.host = u.hostname
        self.port = u.port or (443 if self.scheme == "https" else 80)
        self.max_idle = max_idle
        self._idle = queue.Queue(maxsize=max_idle)

    def _connect(self, timeout):
        cls = http.client.HTTPSConnection if self.scheme == "https" \
            else http.client.HTTPConnection
        conn = cls(self.host, self.port, timeout=timeout)
        conn.connect()
        try:
            conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass
        return conn

    def request(self, method, url, body=None, headers=None, timeout=10):
        u = urlparse(url)
        path = u.path or "/"
        if u.query:
            path = f"{path}?{u.query}"
        hdrs = {"Accept": "application/json"}
        if headers:
            hdrs.update(headers)
        data = None
        if body is not None:
            if isinstance(body, (bytes, bytearray)):
                data = bytes(body)
            else:
                data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json; charset=utf-8")

        conn = None
        try:
            try:
                conn = self._idle.get_nowait()
                if conn.sock is not None:
                    conn.sock.settimeout(timeout)
            except queue.Empty:
                conn = self._connect(timeout)
            conn.request(method, path, body=data, headers=hdrs)
            resp = conn.getresponse()
            text = resp.read().decode("utf-8", "replace")
            status = resp.status
            if getattr(resp, "will_close", False) or status >= 500:
                # 5xx 后不复用连接（避免任何成帧异常被带到下一次请求）
                conn.close()
            else:
                try:
                    self._idle.put_nowait(conn)
                except queue.Full:
                    conn.close()
            return status, text
        except Exception:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            raise


_POOLS_LOCK = threading.Lock()
_POOLS = {}


def get_pool(url):
    u = urlparse(url)
    base = f"{u.scheme or 'http'}://{u.hostname}:{u.port or (443 if u.scheme=='https' else 80)}"
    with _POOLS_LOCK:
        pool = _POOLS.get(base)
        if pool is None:
            pool = KeepAlivePool(base)
            _POOLS[base] = pool
        return pool

# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #

def http_request(method, url, body=None, headers=None, timeout=10):
    """发起 HTTP 请求，返回 (status, text)。连接失败抛异常。

    走 keep-alive 连接池；http.client 对 4xx/5xx 不抛异常，业务回执状态码
    原样返回（与旧 urllib 路径捕获 HTTPError 后的行为一致）。
    """
    return get_pool(url).request(method, url, body=body, headers=headers,
                                 timeout=timeout)


def http_json(method, url, body=None, timeout=10):
    status, text = http_request(method, url, body=body, timeout=timeout)
    try:
        return status, json.loads(text)
    except Exception:
        return status, {"_raw": text}


def fingerprint(obj):
    """命令/回执片段的规范化指纹（与键顺序无关）。"""
    canon = json.dumps(obj, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def load_active():
    try:
        with open(ACTIVE_FILE, "r", encoding="utf-8") as fh:
            name = json.load(fh).get("active")
            if name in DB_REGISTRY:
                return name
    except Exception:
        pass
    return "old"


def persist_active(name):
    tmp = ACTIVE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump({"active": name, "since": time.time()}, fh)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, ACTIVE_FILE)
    #  best-effort 目录 fsync，保证 active.json 改名持久
    try:
        fd = os.open(DATA_DIR, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except Exception:
        pass


# --------------------------------------------------------------------------- #
# 运行态：活动指针、延迟 EMA、状态缓存、切换屏障
# --------------------------------------------------------------------------- #

ACTIVE_NAME = load_active()
ACTIVE_LOCK = threading.Lock()          # 保护 ACTIVE_NAME 读写
LATENCY_LOCK = threading.Lock()
LATENCY = {"old": None, "new": None}   # 最近 EMA 毫秒


def record_latency(name, ms):
    with LATENCY_LOCK:
        prev = LATENCY.get(name)
        LATENCY[name] = ms if prev is None else round(prev * 0.6 + ms * 0.4, 2)


def get_active():
    with ACTIVE_LOCK:
        return ACTIVE_NAME


def set_active(name):
    global ACTIVE_NAME
    with ACTIVE_LOCK:
        ACTIVE_NAME = name
    persist_active(name)


class CutoverBarrier:
    """写分发与最终切换之间的短屏障。

    普通写代理以“读者”身份进入：临界区只覆盖一次转发；切换线程先置 cutting
    并等待所有在途写完成（inflight 归零），此后新到写在入口等待；切换线程在
    屏障内完成最后排空/摘要/切指针，再解除 cutting 放行等待写（它们随后路由
    到新库）。与旧版“一把大锁包住整个写 HTTP”相比，写与写之间完全并发，
    屏障只在切库的极短窗口生效。
    """

    def __init__(self):
        self.cond = threading.Condition()
        self.inflight = 0
        self.cutting = False

    def enter_writer(self):
        with self.cond:
            while self.cutting:
                self.cond.wait()
            self.inflight += 1

    def leave_writer(self):
        with self.cond:
            self.inflight -= 1
            if self.inflight == 0:
                self.cond.notify_all()

    class _WriterCtx:
        def __init__(self, barrier):
            self.b = barrier

        def __enter__(self):
            self.b.enter_writer()
            return self

        def __exit__(self, exc_type, exc, tb):
            self.b.leave_writer()
            return False

    def writer_slot(self):
        return CutoverBarrier._WriterCtx(self)

    def begin_cutover(self):
        with self.cond:
            self.cutting = True
            while self.inflight > 0:
                self.cond.wait()

    def end_cutover(self):
        with self.cond:
            self.cutting = False
            self.cond.notify_all()


BARRIER = CutoverBarrier()


class StatusCache:
    """后台探测维护的双库/池摘要缓存，让 /api/status 始终毫秒级返回。"""

    def __init__(self):
        self.lock = threading.Lock()
        self.dbs = {
            name: {"reachable": None, "probe_ms": None, "ema_ms": None,
                   "seq": None, "volumes": None, "requests": None,
                   "error": None, "checked_at": 0.0}
            for name in DB_REGISTRY
        }
        self.pools = None
        self.updated_at = 0.0

    def update_db(self, name, **kw):
        with self.lock:
            self.dbs[name].update(kw)
            self.dbs[name]["checked_at"] = time.time()
            self.updated_at = time.time()

    def set_pools(self, pools):
        with self.lock:
            self.pools = pools

    def snapshot(self):
        with self.lock:
            return json.loads(json.dumps(
                {"dbs": self.dbs, "pools": self.pools,
                 "updated_at": self.updated_at}, ensure_ascii=False))


STATUS_CACHE = StatusCache()


def probe_db_into_cache(name):
    meta = DB_REGISTRY[name]
    t0 = time.time()
    try:
        st, h = http_json("GET", f"{meta['url']}/api/health", timeout=1.5)
        ms = round((time.time() - t0) * 1000, 2)
        if st == 200 and isinstance(h, dict) and h.get("ok"):
            record_latency(name, ms)
            with LATENCY_LOCK:
                ema = LATENCY.get(name)
            STATUS_CACHE.update_db(
                name, reachable=True, probe_ms=ms, ema_ms=ema,
                seq=h.get("seq"), volumes=h.get("volumes"),
                requests=h.get("requests"), error=None)
        else:
            STATUS_CACHE.update_db(
                name, reachable=False, probe_ms=ms,
                error=f"health status {st}")
    except Exception as exc:
        ms = round((time.time() - t0) * 1000, 2)
        STATUS_CACHE.update_db(
            name, reachable=False, probe_ms=ms,
            error=f"{type(exc).__name__}: {exc}")


def status_monitor_loop():
    while True:
        threads = [threading.Thread(target=probe_db_into_cache, args=(n,),
                                    daemon=True) for n in DB_REGISTRY]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=2.0)
        # 活动库池摘要缓存（/api/status 直接带回，避免同步慢查询）
        active = get_active()
        if STATUS_CACHE.dbs[active]["reachable"] is True:
            try:
                _, p = http_json("GET",
                                 f"{DB_REGISTRY[active]['url']}/api/pools",
                                 timeout=2.0)
                if isinstance(p, dict) and isinstance(p.get("pools"), list):
                    STATUS_CACHE.set_pools(p["pools"])
            except Exception:
                pass
        time.sleep(1.0)


threading.Thread(target=status_monitor_loop, name="status-monitor",
                 daemon=True).start()


# --------------------------------------------------------------------------- #
# 换库控制
# --------------------------------------------------------------------------- #

class SwitchController:
    PAGE = 2000

    def __init__(self):
        self.lock = threading.Lock()
        self.cancel_event = threading.Event()
        self.thread = None
        self.state = {
            "status": "idle",        # idle|running|done|cancelled|failed
            "target": None,
            "phase": None,           # checking|resetting|replaying|cutover|done
            "replayed": 0,
            "total": 0,              # 已知的旧库实时 seq 上界（单调）
            "migrated_seq": 0,
            "message": "尚未发起换库",
            "error": None,
            "started_at": None,
            "finished_at": None,
            "elapsed_ms": None,
            "log": [],
        }

    def _log(self, msg):
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        with self.lock:
            self.state["log"].append(line)
            self.state["log"] = self.state["log"][-80:]
        print(f"[workbench-switch] {msg}", flush=True)

    def snapshot(self):
        with self.lock:
            return json.loads(json.dumps(self.state, ensure_ascii=False))

    def start(self, target):
        with self.lock:
            if self.state["status"] == "running":
                return False, "换库正在进行中"
            if target not in DB_REGISTRY:
                return False, f"未知目标库 {target}"
            if target == get_active():
                return False, f"活动库已经是 {DB_REGISTRY[target]['label']}"
            self.cancel_event = threading.Event()
            self.state.update({
                "status": "running", "target": target, "phase": "checking",
                "replayed": 0, "total": 0, "migrated_seq": 0,
                "message": "准备换库",
                "error": None, "started_at": time.time(),
                "finished_at": None, "elapsed_ms": None, "log": [],
            })
            self.thread = threading.Thread(
                target=self._run, args=(target,), daemon=True)
            self.thread.start()
            return True, "换库已发起"

    def cancel(self):
        with self.lock:
            running = self.state["status"] == "running"
        if running:
            self.cancel_event.set()
            self._log("收到取消请求，将在当前批次/切换检查点中止，继续留用旧库")
            return True, "取消信号已发送"
        return False, "当前没有进行中的换库（可能已完成）"

    def _fail(self, msg):
        with self.lock:
            self.state["status"] = "failed"
            self.state["phase"] = "failed"
            self.state["error"] = msg
            self.state["message"] = "换库失败，已留用旧状态库"
            self.state["finished_at"] = time.time()
            self.state["elapsed_ms"] = int(
                (self.state["finished_at"] - self.state["started_at"]) * 1000)
        self._log(f"换库失败：{msg}；活动库保持 {DB_REGISTRY[get_active()]['label']}")

    def _cancel_done(self):
        with self.lock:
            self.state["status"] = "cancelled"
            self.state["phase"] = "cancelled"
            self.state["message"] = "换库已取消，继续使用旧状态库"
            self.state["finished_at"] = time.time()
            self.state["elapsed_ms"] = int(
                (self.state["finished_at"] - self.state["started_at"]) * 1000)
        self._log("换库已取消，活动库仍为旧状态库")

    def _done(self, target, seq):
        with self.lock:
            self.state["status"] = "done"
            self.state["phase"] = "done"
            self.state["replayed"] = seq
            self.state["total"] = seq
            self.state["migrated_seq"] = seq
            self.state["message"] = (
                f"已切换到{DB_REGISTRY[target]['label']}，"
                f"迁移 {seq} 条请求记录，旧请求号全部有效")
            self.state["finished_at"] = time.time()
            self.state["elapsed_ms"] = int(
                (self.state["finished_at"] - self.state["started_at"]) * 1000)
        self._log(f"换库完成：活动库 -> {target}，迁移条目 {seq}，"
                  f"耗时 {self.state['elapsed_ms'] / 1000:.2f}s")

    def _set_phase(self, phase, message=None, **kw):
        with self.lock:
            self.state["phase"] = phase
            if message:
                self.state["message"] = message
            self.state.update(kw)

    def _progress(self, migrated_seq, live_total):
        """原子更新进度；保证 replayed 永不超过已知实时总数。"""
        total = max(int(live_total), int(migrated_seq))
        with self.lock:
            self.state["replayed"] = int(migrated_seq)
            self.state["total"] = total
            self.state["migrated_seq"] = int(migrated_seq)

    def _import_page(self, new_url, entries):
        """把一页 journal 条目批量导入新库；失败抛 RuntimeError。"""
        rst, rresp = http_json(
            "POST", f"{new_url}/api/admin/import",
            body={"entries": entries}, timeout=60)
        if rst != 200 or not (isinstance(rresp, dict) and rresp.get("ok")):
            raise RuntimeError(f"批量导入返回 status={rst} resp={str(rresp)[:300]}")
        return rresp

    def _run(self, target):
        old = DB_REGISTRY["old"]["url"]
        new = DB_REGISTRY[target]["url"]
        try:
            # 1) 预检：新库必须可达（旧库是当前活动库，也确认一下）
            self._set_phase("checking", "正在探测新旧状态库…")
            t0 = time.time()
            try:
                st, h = http_json("GET", f"{new}/api/health", timeout=3)
                if st != 200 or not h.get("ok"):
                    raise RuntimeError(f"健康检查返回 {st}")
                record_latency(target, (time.time() - t0) * 1000)
                probe_db_into_cache(target)
            except Exception as exc:
                self._fail(f"新状态库不可达（{new}）：{exc}")
                return
            try:
                st, h = http_json("GET", f"{old}/api/health", timeout=3)
                if st != 200 or not h.get("ok"):
                    raise RuntimeError(f"健康检查返回 {st}")
                probe_db_into_cache("old")
            except Exception as exc:
                self._fail(f"旧状态库不可达，无法迁移：{exc}")
                return
            self._log(f"新库可达 {new}，开始迁移")

            if self.cancel_event.is_set():
                self._cancel_done()
                return

            # 2) 重置目标新库（保证可重复发起；新库此前可能有半成品）
            self._set_phase("resetting", "正在初始化新状态库…")
            try:
                st, _ = http_json("POST", f"{new}/api/admin/reset",
                                  body={}, timeout=10)
                if st != 200:
                    raise RuntimeError(f"reset 返回 {st}")
            except Exception as exc:
                self._fail(f"初始化新库失败：{exc}")
                return

            # 3) 批量分页追旧库 journal，整页快速导入新库
            self._set_phase("replaying", "正在批量迁移历史请求与卷状态…",
                            replayed=0, total=0)
            try:
                _, meta = http_json("GET", f"{old}/api/journal/meta", timeout=10)
                live_total = int(meta.get("seq", 0))
                self._progress(0, live_total)
            except Exception as exc:
                self._fail(f"读取旧库 journal 元数据失败：{exc}")
                return

            last_seq = 0
            while not self.cancel_event.is_set():
                try:
                    _, page = http_json(
                        "GET",
                        f"{old}/api/journal?after={last_seq}&limit={self.PAGE}",
                        timeout=20)
                    entries = page.get("entries", [])
                    head_seq = int(page.get("head_seq") or live_total)
                except Exception as exc:
                    self._log(f"拉取 journal 页失败，稍后重试：{exc}")
                    time.sleep(0.15)
                    try:
                        _, page = http_json(
                            "GET",
                            f"{old}/api/journal?after={last_seq}&limit={self.PAGE}",
                            timeout=20)
                        entries = page.get("entries", [])
                        head_seq = int(page.get("head_seq") or live_total)
                    except Exception as exc2:
                        self._fail(f"拉取旧库 journal 失败：{exc2}")
                        return

                if entries:
                    try:
                        self._import_page(new, entries)
                    except Exception as exc:
                        self._fail(f"批量迁移 journal 至新库失败：{exc}")
                        return
                    last_seq = int(entries[-1]["seq"])
                live_total = max(live_total, head_seq, last_seq)
                self._progress(last_seq, live_total)

                if self.cancel_event.is_set():
                    self._cancel_done()
                    return
                if len(entries) < self.PAGE:
                    # 当前积压已排空（该页即旧库当时的全部后续）
                    break

            if self.cancel_event.is_set():
                self._cancel_done()
                return

            # 4) 切换屏障：挡住新的写分发，等在途写全部落旧库，
            #    然后做最后排空 -> 紧凑摘要比对 -> 原子切指针。
            self._set_phase("cutover", "正在无中断切换活动库（最后追平）…")
            BARRIER.begin_cutover()
            try:
                if self.cancel_event.is_set():
                    self._cancel_done()
                    return

                while not self.cancel_event.is_set():
                    try:
                        _, page = http_json(
                            "GET",
                            f"{old}/api/journal?after={last_seq}&limit={self.PAGE}",
                            timeout=20)
                        entries = page.get("entries", [])
                        head_seq = int(page.get("head_seq") or last_seq)
                    except Exception as exc:
                        self._fail(f"最终排空拉取 journal 失败：{exc}")
                        return
                    if entries:
                        try:
                            self._import_page(new, entries)
                        except Exception as exc:
                            self._fail(f"最终追平批量导入失败：{exc}")
                            return
                        last_seq = int(entries[-1]["seq"])
                    live_total = max(live_total, head_seq, last_seq)
                    self._progress(last_seq, live_total)
                    if len(entries) < self.PAGE:
                        break

                if self.cancel_event.is_set():
                    self._cancel_done()
                    return

                # 紧凑状态摘要比对（seq/池/聚合/卷/请求指纹+回执哈希）
                try:
                    _, old_d = http_json("GET", f"{old}/api/digest", timeout=20)
                    _, new_d = http_json("GET", f"{new}/api/digest", timeout=20)
                    old_fp = (old_d or {}).get("digest")
                    new_fp = (new_d or {}).get("digest")
                    if not old_fp or old_fp != new_fp:
                        self._fail(
                            "切换前状态摘要不一致，已中止切换并留用旧库 "
                            f"(old={str(old_fp)[:12]} new={str(new_fp)[:12]})")
                        return
                except Exception as exc:
                    self._fail(f"切换前摘要比对出错：{exc}")
                    return

                set_active(target)
                self._done(target, last_seq)
            finally:
                BARRIER.end_cutover()
        except Exception as exc:  # 兜底
            self._fail(f"未预期异常：{exc}")


SWITCH = SwitchController()


# --------------------------------------------------------------------------- #
# 核对：压测确认回执（紧凑快照） × 活动库请求指纹索引 + 独立不变量重算
# --------------------------------------------------------------------------- #

AUX_KINDS = ("worker_exception", "resend_mismatch")


def compact_record(rec):
    """把完整压测记录投影成核对所需的紧凑字段（兼容旧版 report）。"""
    if isinstance(rec, dict) and rec.get("fp") and rec.get("rfp"):
        return {k: rec.get(k) for k in ("rid", "kind", "op", "status", "code",
                                        "fp", "rfp")}
    req = rec.get("req") or {}
    resp = rec.get("resp") or {}
    code = rec.get("code")
    if not code:
        if isinstance(resp, dict):
            if resp.get("ok"):
                code = "OK"
            else:
                code = (resp.get("error") or {}).get("code") or "ERROR"
        else:
            code = f"HTTP_{rec.get('status')}"
    return {
        "rid": rec.get("rid"), "kind": rec.get("kind", "op"),
        "op": rec.get("op"), "status": rec.get("status"), "code": code,
        "fp": fingerprint(req) if req else None,
        "rfp": fingerprint(resp) if resp is not None else None,
    }


def fetch_stress_verify_snapshot():
    """优先取紧凑记录端点；不可用时回退完整 /api/report 并在本地投影。"""
    try:
        st, obj = http_json("GET", f"{STRESS_REPORT_URL}/api/records/compact",
                             timeout=6)
        if st == 200 and isinstance(obj, dict) and isinstance(obj.get("records"), list):
            return obj
    except Exception:
        pass
    st, report = http_json("GET", f"{STRESS_REPORT_URL}/api/report", timeout=20)
    if st != 200 or not isinstance(report, dict):
        raise RuntimeError(f"stress report status {st}")
    report["records"] = [compact_record(r) for r in report.get("records", [])]
    return report


def run_verify():
    active = get_active()
    db_url = DB_REGISTRY[active]["url"]
    other_name = "new" if active == "old" else "old"
    other_url = DB_REGISTRY[other_name]["url"]
    result = {
        "ok": False, "active": active, "checked_at": time.time(),
        "mismatches": [], "counts": {}, "invariants": {},
        "stress": None, "stress_reachable": False,
    }

    # 1) 压测回执紧凑快照（记录均在客户端收到响应后才入快照，必已落库）
    try:
        report = fetch_stress_verify_snapshot()
        result["stress_reachable"] = True
        result["stress"] = {
            "run_id": report.get("run_id"),
            "running": report.get("running"),
            "stats": report.get("stats"),
        }
    except Exception as exc:
        result["reason"] = f"压测端报告不可达：{exc}"
        return result

    records = report.get("records", [])
    comp = [compact_record(r) for r in records]

    # 2) 活动库：请求指纹索引 + 不变量紧凑快照
    try:
        rids = sorted({r["rid"] for r in comp
                       if r.get("rid") and r.get("kind") not in AUX_KINDS})
        st, look = http_json("POST", f"{db_url}/api/requests/lookup",
                             body={"rids": rids}, timeout=8)
        if st != 200 or not isinstance(look, dict):
            raise RuntimeError(f"lookup status {st}")
        active_map = look.get("map", {}) or {}
        st, inv_resp = http_json("GET", f"{db_url}/api/invariants", timeout=8)
        if st != 200 or not isinstance(inv_resp, dict):
            raise RuntimeError(f"invariants status {st}")
        inv = inv_resp.get("invariants", {})
    except Exception as exc:
        result["reason"] = f"活动状态库不可达：{exc}"
        return result

    # 3) 跨切换窗口兜底：活动库缺号时，向另一代库只查缺失 rid（短超时）。
    #    换库是确定性全量重放且切前摘要一致，切换边界两侧的请求集合等价；
    #    压测快照若横跨指针翻转，记录可能落在另一代库，union 查找消除误报。
    missing_rids = {r["rid"] for r in comp
                    if r.get("rid") and r.get("kind") not in AUX_KINDS
                    and r["rid"] not in active_map}
    other_map = {}
    cross_generation = 0
    if missing_rids:
        try:
            st, om = http_json("POST", f"{other_url}/api/requests/lookup",
                               body={"rids": sorted(missing_rids)}, timeout=0.8)
            if st == 200 and isinstance(om, dict):
                other_map = om.get("map", {}) or {}
        except Exception:
            other_map = {}

    matched = 0
    resend_ok = 0
    conflict_probes = 0
    conflict_ok = 0
    worker_exceptions = 0
    skipped_records = 0
    seen_rids = set()

    for rec in comp:
        kind = rec.get("kind", "op")
        if kind in AUX_KINDS:
            skipped_records += 1
            if kind == "worker_exception":
                worker_exceptions += 1
            continue
        rid = rec.get("rid")
        seen_rids.add(rid)
        db_rec = active_map.get(rid)
        in_other = False
        if db_rec is None:
            db_rec = other_map.get(rid)
            in_other = db_rec is not None
            if in_other:
                cross_generation += 1

        if kind == "conflict_probe":
            conflict_probes += 1
            code = rec.get("code")
            if rec.get("status") == 409 and code == "REQUEST_CONFLICT":
                conflict_ok += 1
            else:
                result["mismatches"].append({
                    "type": "conflict_probe_unexpected", "rid": rid,
                    "detail": f"改参探测应得 REQUEST_CONFLICT，实际 "
                              f"status={rec.get('status')} code={code}"})
            if db_rec is None:
                result["mismatches"].append({
                    "type": "conflict_rid_missing", "rid": rid})
            elif db_rec.get("fp") == rec.get("fp"):
                result["mismatches"].append({
                    "type": "conflict_fp_same", "rid": rid,
                    "detail": "改参探测指纹竟与库内首参一致"})
            continue

        if db_rec is None:
            result["mismatches"].append({
                "type": "request_missing_in_db", "rid": rid,
                "op": rec.get("op"),
                "detail": "压测已确认的请求号在活动库/对代库请求日志中均不存在"})
            continue

        if db_rec.get("fp") != rec.get("fp"):
            result["mismatches"].append({
                "type": "fingerprint_mismatch", "rid": rid,
                "op": rec.get("op"),
                "detail": "请求参数指纹与库内首参不一致"})
            continue

        if db_rec.get("status") != rec.get("status") or \
                db_rec.get("rfp") != rec.get("rfp"):
            result["mismatches"].append({
                "type": "receipt_mismatch", "rid": rid,
                "op": rec.get("op"),
                "detail": "库内回执与压测确认回执不一致（状态码或回执体哈希）",
                "db_status": db_rec.get("status"),
                "client_status": rec.get("status"),
                "db_rfp": db_rec.get("rfp"),
                "client_rfp": rec.get("rfp"),
                "cross_generation": in_other})
            continue

        matched += 1
        if kind == "resend":
            resend_ok += 1

    stats = report.get("stats", {}) or {}
    resend_bad = int(stats.get("resend_mismatch", 0) or 0)
    if resend_bad:
        result["mismatches"].append({
            "type": "stress_resend_mismatch",
            "detail": f"压测端自检发现 {resend_bad} 次重送回执与原回执不同"})

    # ---- 容量 / 卷号不变量（用紧凑卷列表独立重算，不信任引擎记账） -------- #
    pool_invariants = []
    for p in inv.get("pools", []):
        pid = p["id"]
        total = int(p["total_mib"])
        used = 0
        live = 0
        deleted = 0
        for v in inv.get("volumes", []):
            if v.get("pool") != pid:
                continue
            if v.get("deleted"):
                deleted += 1
            else:
                used += int(v["size_mib"])
                live += 1
        ok = used <= total
        pool_invariants.append({
            "pool": pid, "total_mib": total,
            "used_by_live_volumes_mib": used,
            "free_mib": total - used, "live_count": live,
            "deleted_count": deleted, "within_total": ok,
        })
        if not ok:
            result["mismatches"].append({
                "type": "capacity_exceeded", "pool": pid,
                "detail": f"未删卷之和 {used} > 池总额 {total}"})

    ids = sorted(int(v["id"]) for v in inv.get("volumes", []))
    next_id = int(inv.get("next_volume_id", 1))
    id_check_ok = (ids == list(range(1, next_id)) and len(ids) == len(set(ids)))
    if not id_check_ok:
        result["mismatches"].append({
            "type": "volume_id_sequence",
            "detail": f"卷号序列异常 ids={ids[:20]}... next={next_id}"})

    deleted_but_live = [v["id"] for v in inv.get("volumes", [])
                       if v.get("deleted") and v.get("host") is not None]
    if deleted_but_live:
        result["mismatches"].append({
            "type": "deleted_volume_bound", "ids": deleted_but_live})

    result["invariants"] = {
        "pools": pool_invariants,
        "volume_id_check_ok": id_check_ok,
        "total_volume_records": len(inv.get("volumes", [])),
        "live_volumes": sum(1 for v in inv.get("volumes", []) if not v.get("deleted")),
        "deleted_volumes": sum(1 for v in inv.get("volumes", []) if v.get("deleted")),
        "next_volume_id": next_id,
    }
    result["counts"] = {
        "stress_records": len(records),
        "distinct_rids_in_records": len(seen_rids),
        "db_requests": len(active_map),
        "receipts_matched": matched,
        "resend_records_matched": resend_ok,
        "conflict_probes": conflict_probes,
        "conflict_probes_ok": conflict_ok,
        "cross_generation_matched": cross_generation,
        "stress_transport_errors": int(stats.get("transport_error", 0) or 0),
        "stress_server_errors": int(stats.get("server_error", 0) or 0),
        "stress_resend_mismatch": resend_bad,
        "stress_worker_exceptions": worker_exceptions,
        "skipped_aux_records": skipped_records,
    }
    result["ok"] = not result["mismatches"]
    return result


# --------------------------------------------------------------------------- #
# HTTP Handler
# --------------------------------------------------------------------------- #

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


class FastHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 512
    allow_reuse_address = True

    def server_bind(self):
        super().server_bind()
        try:
            self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass


class Handler(BaseHTTPRequestHandler):
    server_version = "Workbench/2.0"
    protocol_version = "HTTP/1.1"
    timeout = 30

    def setup(self):
        super().setup()
        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass

    def log_message(self, fmt, *args):
        print(f"[workbench] {self.address_string()} {fmt % args}", flush=True)

    def send_json(self, status, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def send_bytes(self, status, data, ctype):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length > 0 else b""

    # -- GET --------------------------------------------------------------- #
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            if path == "/api/health":
                self.send_json(200, {"ok": True, "service": "workbench",
                                     "active": get_active()})
                return
            if path == "/api/status":
                self.handle_status()
                return
            if path == "/api/switch":
                self.send_json(200, {"ok": True, "switch": SWITCH.snapshot(),
                                     "active": get_active()})
                return
            if path == "/api/pools":
                self.proxy_active_get("/api/pools")
                return
            if path == "/api/volumes":
                self.proxy_active_get(self.path)  # 保留 query
                return
            if path == "/api/state":
                self.proxy_active_get("/api/state")
                return
            if path == "/api/verify":
                try:
                    self.send_json(200, run_verify())
                except Exception as exc:
                    self.send_json(500, {"ok": False, "reason": str(exc)})
                return
            if path == "/api/stress/summary":
                try:
                    st, obj = http_json("GET", f"{STRESS_REPORT_URL}/api/summary",
                                         timeout=4)
                    self.send_json(st, obj)
                except Exception as exc:
                    self.send_json(200, {"ok": False,
                                          "reason": f"压测端不可达: {exc}"})
                return
            if path.startswith("/api/"):
                self.send_json(404, {"ok": False, "error": {
                    "code": "NOT_FOUND", "message": path}})
                return
            self.serve_static(path)
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    # -- POST -------------------------------------------------------------- #
    def do_POST(self):
        path = urlparse(self.path).path
        try:
            if path == "/api/write":
                self.handle_write_proxy()
                return
            if path == "/api/switch/start":
                raw = self.read_body()
                try:
                    body = json.loads(raw.decode("utf-8")) if raw else {}
                except Exception:
                    body = {}
                target = body.get("target", "new") if isinstance(body, dict) \
                    else "new"
                ok, msg = SWITCH.start(target)
                self.send_json(200 if ok else 409,
                               {"ok": ok, "message": msg,
                                "switch": SWITCH.snapshot(),
                                "active": get_active()})
                return
            if path == "/api/switch/cancel":
                self.read_body()  # 消费请求体，避免 keep-alive 成帧污染
                ok, msg = SWITCH.cancel()
                self.send_json(200 if ok else 409,
                               {"ok": ok, "message": msg,
                                "switch": SWITCH.snapshot()})
                return
            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": path}})
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    # -- 业务处理 ----------------------------------------------------------- #
    def handle_status(self):
        active = get_active()
        cache = STATUS_CACHE.snapshot()
        dbs = {}
        for name, meta in DB_REGISTRY.items():
            c = cache["dbs"].get(name, {})
            with LATENCY_LOCK:
                ema = LATENCY.get(name)
            probe_ms = c.get("probe_ms")
            dbs[name] = {
                "url": meta["url"], "label": meta["label"],
                "container": meta["container"],
                "reachable": c.get("reachable"),
                "latency_ms": ema if ema is not None else probe_ms,
                "probe_ms": probe_ms,
                "seq": c.get("seq"), "volumes": c.get("volumes"),
                "requests": c.get("requests"),
            }
            if c.get("error"):
                dbs[name]["error"] = c["error"]
        active_reachable = dbs[active]["reachable"] is True
        self.send_json(200, {
            "ok": True, "active": active,
            "active_label": DB_REGISTRY[active]["label"],
            "active_url": DB_REGISTRY[active]["url"],
            "active_reachable": active_reachable,
            "dbs": dbs, "pools": cache.get("pools"),
            "switch": SWITCH.snapshot(),
            "server_time": time.time(),
        })

    def proxy_active_get(self, full_path):
        active = get_active()
        url = DB_REGISTRY[active]["url"] + full_path
        t0 = time.time()
        try:
            status, text = http_request("GET", url, timeout=15)
            record_latency(active, (time.time() - t0) * 1000)
            data = text.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
        except Exception as exc:
            self.send_json(502, {"ok": False, "error": {
                "code": "ACTIVE_DB_UNREACHABLE",
                "message": f"活动库 {DB_REGISTRY[active]['label']} 不可达: {exc}"}})

    def handle_write_proxy(self):
        raw = self.read_body()
        # 并发转发：仅在换库最终切换的极短屏障窗口内排队；平时所有写并行。
        with BARRIER.writer_slot():
            active = get_active()
            url = DB_REGISTRY[active]["url"] + "/api/write"
            t0 = time.time()
            status = None
            text = None
            last_exc = None
            # 传输层故障（含池中陈旧 keep-alive 连接）用同一原始请求体重试一次；
            # 状态库 request_id 幂等保证重复转发安全。业务 4xx/5xx 不进入此分支。
            for attempt in range(2):
                try:
                    status, text = http_request(
                        "POST", url, body=raw,
                        headers={"Content-Type":
                                 self.headers.get("Content-Type",
                                                  "application/json")},
                        timeout=30)
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    print(f"[workbench-write] 转发活动库 {active} 第{attempt + 1}次失败: "
                          f"{type(exc).__name__}: {exc}", flush=True)
                    time.sleep(0.02 * (attempt + 1))
            if last_exc is not None:
                self.send_json(502, {"ok": False, "error": {
                    "code": "ACTIVE_DB_UNREACHABLE",
                    "message": f"活动库 {DB_REGISTRY[active]['label']} "
                               f"写入失败: {last_exc}"}})
                return
            record_latency(active, (time.time() - t0) * 1000)
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    # -- 静态文件 ----------------------------------------------------------- #
    def serve_static(self, path):
        if path == "/" or path == "/index.html":
            rel = "index.html"
        else:
            rel = path.lstrip("/")
        # 防目录穿越
        target = os.path.normpath(os.path.join(STATIC_DIR, rel))
        if not target.startswith(STATIC_DIR + os.sep) and target != STATIC_DIR:
            self.send_json(403, {"ok": False, "error": {"code": "FORBIDDEN"}})
            return
        if os.path.isdir(target):
            target = os.path.join(target, "index.html")
        if not os.path.isfile(target):
            self.send_bytes(404, b"not found", "text/plain; charset=utf-8")
            return
        ext = os.path.splitext(target)[1].lower()
        ctype = CONTENT_TYPES.get(ext, "application/octet-stream")
        with open(target, "rb") as fh:
            data = fh.read()
        self.send_bytes(200, data, ctype)


def main():
    print(f"[workbench] listening on {HOST}:{PORT} "
          f"old={OLD_DB_URL} new={NEW_DB_URL} stress={STRESS_REPORT_URL} "
          f"active={ACTIVE_NAME}", flush=True)
    server = FastHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    import signal
    signal.signal(signal.SIGTERM, lambda *a: os._exit(0))
    signal.signal(signal.SIGINT, lambda *a: os._exit(0))
    server.serve_forever()


if __name__ == "__main__":
    main()
