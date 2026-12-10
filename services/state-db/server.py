#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
状态库容器（旧库 / 新库共用同一份代码，靠环境变量区分）。

职责（与旧版完全一致的领域契约）：
  * 多池容量、LUN 卷、主机绑定的权威状态；
  * 所有写操作带 request_id：同号同参返原回执，改参报 REQUEST_CONFLICT；
  * 建卷按全局递增卷号（从 1 开始）与版号 1，超池余量拒绝且不占号；
  * 调容 / 绑定 / 解绑凭当前版号乐观并发控制并递增版号；
  * 已绑卷禁绑他机、禁删；未绑卷凭版号删除并退回池容量，之后拒收改动；
  * 每条首次生效的写命令以单调 seq 追加到 append-only journal.log；
    启动时确定性重放重建；换库时可经 /api/admin/import 批量导入原 journal
    （同 seq、同 request_id、同参数，引擎幂等），整批一次 fsync。

性能与耐久性设计（面向数千卷/墓碑、24 路并发与 ≤3s 换库）：
  * 池已用/计数等聚合量随命令增量维护，容量判定 O(1)，不再每次全量扫描卷；
  * 全局状态锁只保护内存状态与入队，不包含 fsync / 网络发送；
  * 专用 JournalWriter 线程做“组提交”：多个并发写的 journal 行合并为一次
    write+flush+fsync，写处理线程在该批落盘后才回执 —— 既高吞吐又保证
    “已回执即已持久化”，SIGKILL 后挂原卷重启不丢任何已确认状态；
  * 新增 /api/digest、/api/requests/lookup、/api/invariants、
    /api/admin/import、/api/records 无关的紧凑核对接口，供工作台秒级核对。

仅使用 Python 标准库，容器内无需 pip 安装任何依赖，可离线构建/启动。
"""

import hashlib
import json
import os
import queue
import signal
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #

HOST = os.environ.get("STATE_DB_HOST", "0.0.0.0")
PORT = int(os.environ.get("STATE_DB_PORT", "8080"))
NAME = os.environ.get("STATE_DB_NAME", "state-db")
DATA_DIR = os.environ.get("STATE_DATA_DIR", "/data")

DEFAULT_POOLS = [
    {"id": "pool-ssd", "total_mib": 16384},   # 16 GiB
    {"id": "pool-hdd", "total_mib": 32768},   # 32 GiB
    {"id": "pool-nvme", "total_mib": 8192},   # 8 GiB
]


def load_pools():
    raw = os.environ.get("STATE_POOLS", "").strip()
    if not raw:
        return [dict(p) for p in DEFAULT_POOLS]
    try:
        pools = json.loads(raw)
        assert isinstance(pools, list) and pools
        out = []
        seen = set()
        for p in pools:
            pid = str(p["id"])
            total = int(p["total_mib"])
            if pid in seen or total <= 0:
                raise ValueError("bad pool")
            seen.add(pid)
            out.append({"id": pid, "total_mib": total})
        return out
    except Exception as exc:  # 配置错误应尽早暴露
        raise SystemExit(f"[state-db:{NAME}] invalid STATE_POOLS: {exc}")


POOLS_CONFIG = load_pools()
JOURNAL_PATH = os.path.join(DATA_DIR, "journal.log")

os.makedirs(DATA_DIR, exist_ok=True)

# --------------------------------------------------------------------------- #
# 状态
# --------------------------------------------------------------------------- #

STATE_LOCK = threading.Lock()


def initial_state():
    return {
        "seq": 0,  # 已提交 journal 条目数 / 最大序号（连续 1..seq）
        "pools": {p["id"]: {"id": p["id"], "total_mib": p["total_mib"]}
                  for p in POOLS_CONFIG},
        # 增量聚合：pool_id -> 未删卷容量和 / 未删卷数 / 墓碑数
        "pool_used": {p["id"]: 0 for p in POOLS_CONFIG},
        "pool_live": {p["id"]: 0 for p in POOLS_CONFIG},
        "pool_deleted": {p["id"]: 0 for p in POOLS_CONFIG},
        "volumes": {},          # key: str(volume_id) -> volume dict
        "next_volume_id": 1,    # 全局递增卷号，只增不复用
        "requests": {},         # request_id -> {fp, status, body, rfp}
        "entries": [],          # journal 条目内存镜像（按 seq 顺序）
    }


STATE = initial_state()


def fingerprint(obj):
    """命令/回执的规范化指纹：与字段顺序无关。"""
    canon = json.dumps(obj, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def is_pos_int(v):
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def err_envelope(rid, op, code, message, status):
    return status, {
        "ok": False,
        "request_id": rid,
        "op": op,
        "error": {"code": code, "message": message},
    }


def ok_envelope(rid, op, receipt, status=200):
    return status, {"ok": True, "request_id": rid, "op": op, "receipt": receipt}


# --------------------------------------------------------------------------- #
# 领域命令（纯状态变更；成功路径同步维护池聚合）
# --------------------------------------------------------------------------- #

def apply_command(st, body):
    """对 st 执行一条已通过信封检查的写命令，返回 (http_status, response)。"""
    rid = body.get("request_id")
    op = body.get("op")

    if op == "create":
        pool_id = body.get("pool")
        size = body.get("size_mib")
        if not isinstance(pool_id, str) or pool_id not in st["pools"]:
            return err_envelope(rid, op, "BAD_REQUEST",
                                f"未知存储池: {pool_id!r}", 400)
        if not is_pos_int(size):
            return err_envelope(rid, op, "BAD_REQUEST",
                                "size_mib 必须是正整数 MiB", 400)
        total = st["pools"][pool_id]["total_mib"]
        used = st["pool_used"][pool_id]
        free = total - used
        if size > free:
            # 超池余量：拒绝且不分配卷号
            return err_envelope(
                rid, op, "INSUFFICIENT_CAPACITY",
                f"池 {pool_id} 余量 {free} MiB，申请 {size} MiB 超出余量，"
                f"已拒绝且不占用卷号", 409)
        vid = st["next_volume_id"]
        st["next_volume_id"] = vid + 1
        vol = {
            "id": vid,
            "pool": pool_id,
            "size_mib": size,
            "version": 1,
            "host": None,
            "deleted": False,
            "created_request": rid,
        }
        st["volumes"][str(vid)] = vol
        st["pool_used"][pool_id] = used + size
        st["pool_live"][pool_id] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": pool_id, "size_mib": size,
            "version": 1, "host": None, "deleted": False,
        })

    # 以下操作都针对已存在卷，先做公共校验
    vid_raw = body.get("volume_id")
    version = body.get("version")
    if not is_pos_int(vid_raw):
        return err_envelope(rid, op, "BAD_REQUEST",
                            "volume_id 必须是正整数", 400)
    if not is_pos_int(version):
        return err_envelope(rid, op, "BAD_REQUEST",
                            "version 必须是正整数版本号", 400)
    vol = st["volumes"].get(str(vid_raw))
    if vol is None:
        return err_envelope(rid, op, "VOLUME_NOT_FOUND",
                            f"卷号 {vid_raw} 不存在", 404)
    if vol["deleted"]:
        return err_envelope(rid, op, "VOLUME_DELETED",
                            f"卷 {vid_raw} 已删除并退回容量，拒收后续改动", 409)
    if vol["version"] != version:
        return err_envelope(
            rid, op, "VERSION_CONFLICT",
            f"卷 {vid_raw} 版本过期：请求基于版号 {version}，"
            f"当前版号 {vol['version']}，请用当前版号重试", 409)

    vid = vol["id"]
    pool_id = vol["pool"]

    if op == "resize":
        new_size = body.get("size_mib")
        if not is_pos_int(new_size):
            return err_envelope(rid, op, "BAD_REQUEST",
                                "size_mib 必须是正整数 MiB", 400)
        old_size = vol["size_mib"]
        if new_size > old_size:
            # 当前卷计入 pool_used，故其他卷已用 = used - old_size
            used = st["pool_used"][pool_id]
            total = st["pools"][pool_id]["total_mib"]
            others_used = used - old_size
            if others_used + new_size > total:
                free = total - used
                return err_envelope(
                    rid, op, "INSUFFICIENT_CAPACITY",
                    f"池 {pool_id} 余量 {free} MiB，调容至 {new_size} MiB "
                    f"超出余量（当前 {old_size} MiB）", 409)
        delta = new_size - old_size
        vol["size_mib"] = new_size
        vol["version"] += 1
        st["pool_used"][pool_id] += delta  # 缩容为负，自动释放
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": pool_id, "size_mib": new_size,
            "version": vol["version"], "host": vol["host"],
            "deleted": False,
        })

    if op == "bind":
        host = body.get("host")
        if not isinstance(host, str) or not host.strip() or len(host) > 64:
            return err_envelope(rid, op, "BAD_REQUEST",
                                "host 必须是非空字符串（<=64 字符）", 400)
        if vol["host"] is not None:
            # 独占绑定：已绑卷禁止绑定到（任何）主机，包括另一台
            return err_envelope(
                rid, op, "VOLUME_BOUND",
                f"卷 {vid} 已独占绑定主机 {vol['host']}，"
                f"禁止再绑定主机 {host}", 409)
        vol["host"] = host
        vol["version"] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": pool_id, "size_mib": vol["size_mib"],
            "version": vol["version"], "host": host, "deleted": False,
        })

    if op == "unbind":
        if vol["host"] is None:
            return err_envelope(rid, op, "NOT_BOUND",
                                f"卷 {vid}  当前未绑定主机，无需解绑", 409)
        old_host = vol["host"]
        vol["host"] = None
        vol["version"] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": pool_id, "size_mib": vol["size_mib"],
            "version": vol["version"], "host": None,
            "unbound_from": old_host, "deleted": False,
        })

    if op == "delete":
        if vol["host"] is not None:
            return err_envelope(
                rid, op, "VOLUME_BOUND_DELETE_FORBIDDEN",
                f"卷 {vid} 仍绑定主机 {vol['host']}，已绑卷禁止删除，请先解绑",
                409)
        freed = vol["size_mib"]
        vol["deleted"] = True
        # 删除不递增版号；后续任何改动都会先命中 VOLUME_DELETED
        st["pool_used"][pool_id] -= freed
        st["pool_live"][pool_id] -= 1
        st["pool_deleted"][pool_id] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": pool_id, "freed_mib": freed,
            "version": vol["version"], "host": None, "deleted": True,
        })

    return err_envelope(rid, op, "UNKNOWN_OP", f"未知操作: {op!r}", 400)


# --------------------------------------------------------------------------- #
# Journal：append-only + 组提交（group commit）
# --------------------------------------------------------------------------- #

class CommitItem:
    __slots__ = ("kind", "lines", "event", "error")

    def __init__(self, kind, lines):
        self.kind = kind          # "commit" | "batch" | "reset"
        self.lines = lines        # list[str]（reset 为空）
        self.event = threading.Event()
        self.error = None


class JournalWriter:
    """单写线程拥有文件句柄；把并发提交合并成批，一次 fsync。

    回执线程在 event 上等待：event 被 set 时，本批所有行已经
    flush + fsync 落盘，因此“已回执 ⇒ 不丢”。

    合并策略：取到第一个提交后，在 LINGER_MS 窗口内继续收集已排队提交，
    或收满 MAX_BATCH 行即提前落盘。高并发下一个 fsync 可覆盖数十条提交，
    低并发下单条写只多等一个很短的合并窗口。
    """

    LINGER_S = 0.0025
    MAX_BATCH = 128

    def __init__(self, path):
        self.path = path
        self._q = queue.Queue()
        self._fh = None
        self._thread = threading.Thread(target=self._loop, name="journal-writer",
                                        daemon=True)
        self._open_append()
        self._fsync_dir()
        self._thread.start()

    def _open_append(self):
        self._fh = open(self.path, "a", encoding="utf-8")

    def _fsync_dir(self):
        try:
            fd = os.open(DATA_DIR, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except Exception:
            pass

    def commit(self, line):
        item = CommitItem("commit", [line])
        self._q.put(item)
        return item

    def commit_batch(self, lines):
        item = CommitItem("batch", list(lines))
        self._q.put(item)
        return item

    def reset(self):
        item = CommitItem("reset", [])
        self._q.put(item)
        return item

    def _reset_file(self):
        try:
            self._fh.close()
        except Exception:
            pass
        fh = open(self.path, "w", encoding="utf-8")
        fh.flush()
        os.fsync(fh.fileno())
        fh.close()
        self._fh = open(self.path, "a", encoding="utf-8")

    def _loop(self):
        while True:
            first = self._q.get()
            if first.kind == "stop":
                try:
                    self._fh.close()
                except Exception:
                    pass
                return
            batch = [first]
            # 在短窗口内合并随后到达的提交（FIFO；reset 也按序在批内处理）
            deadline = time.monotonic() + self.LINGER_S
            while len(batch) < self.MAX_BATCH:
                timeout = deadline - time.monotonic()
                if timeout <= 0:
                    break
                try:
                    nxt = self._q.get(timeout=timeout)
                except queue.Empty:
                    break
                batch.append(nxt)

            lines = []
            for it in batch:
                if it.kind in ("commit", "batch"):
                    lines.extend(it.lines)
            try:
                if lines:
                    self._fh.write("".join(lines))
                    self._fh.flush()
                    os.fsync(self._fh.fileno())
                for it in batch:
                    if it.kind == "reset":
                        self._reset_file()
                    it.event.set()
            except Exception as exc:  # 落盘失败：唤醒等待者并上报
                for it in batch:
                    it.error = exc
                    it.event.set()


JOURNAL = None


def entry_line(seq, body):
    entry = {"seq": seq, "request": body}
    return json.dumps(entry, ensure_ascii=False, separators=(",", ":")) + "\n"


def replay_journal():
    """启动时从 journal.log 重建内存状态（命令确定性重放，不重复落盘）。"""
    if not os.path.exists(JOURNAL_PATH):
        return
    with open(JOURNAL_PATH, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            entry = json.loads(line)
            body = entry["request"]
            status, resp = apply_command(STATE, body)
            rid = body.get("request_id")
            STATE["requests"][rid] = {
                "fp": fingerprint(body), "status": status, "body": resp,
                "rfp": fingerprint(resp)}
            STATE["seq"] = int(entry["seq"])
            STATE["entries"].append(entry)


# --------------------------------------------------------------------------- #
# 紧凑核对快照
# --------------------------------------------------------------------------- #

def compact_digest_locked():
    """调用方持有 STATE_LOCK。返回 (digest_hex, compact_obj)。"""
    vols = []
    for vid in sorted(STATE["volumes"], key=lambda x: int(x)):
        v = STATE["volumes"][vid]
        vols.append([v["id"], v["pool"], v["size_mib"], v["version"],
                     v["host"], bool(v["deleted"]), v.get("created_request")])
    reqs = {rid: [rec["fp"], rec["status"], rec.get("rfp")]
            for rid, rec in STATE["requests"].items()}
    obj = {
        "seq": STATE["seq"],
        "next_volume_id": STATE["next_volume_id"],
        "pools": {pid: p["total_mib"] for pid, p in STATE["pools"].items()},
        "agg": {pid: [STATE["pool_used"][pid], STATE["pool_live"][pid],
                      STATE["pool_deleted"][pid]]
                for pid in STATE["pools"]},
        "volumes": vols,
        "requests": reqs,
    }
    return fingerprint(obj), obj


def invariants_locked():
    """调用方持有 STATE_LOCK。聚合表 + 紧凑卷列表（供工作台独立重算）。"""
    pools = []
    for pid, p in STATE["pools"].items():
        used = STATE["pool_used"][pid]
        total = int(p["total_mib"])
        pools.append({
            "id": pid, "total_mib": total, "used_mib": used,
            "free_mib": total - used,
            "live_count": STATE["pool_live"][pid],
            "deleted_count": STATE["pool_deleted"][pid],
            "within_total": used <= total,
        })
    pools.sort(key=lambda x: x["id"])
    vols = []
    ids = []
    for vid, v in STATE["volumes"].items():
        vols.append({"id": v["id"], "pool": v["pool"], "size_mib": v["size_mib"],
                     "version": v["version"], "host": v["host"],
                     "deleted": bool(v["deleted"])})
        ids.append(int(vid))
    ids.sort()
    nxt = int(STATE["next_volume_id"])
    id_ok = ids == list(range(1, nxt)) and len(ids) == len(set(ids))
    return {
        "pools": pools, "volumes": vols, "ids": ids,
        "next_volume_id": nxt, "volume_id_check_ok": id_ok,
        "total_volume_records": len(vols),
        "live_volumes": sum(1 for v in STATE["volumes"].values() if not v["deleted"]),
        "deleted_volumes": sum(1 for v in STATE["volumes"].values() if v["deleted"]),
        "seq": STATE["seq"],
    }


# --------------------------------------------------------------------------- #
# HTTP 服务
# --------------------------------------------------------------------------- #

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
    server_version = f"StateDB/{NAME}"
    protocol_version = "HTTP/1.1"
    timeout = 30

    def setup(self):
        super().setup()
        # 每个已接受连接都关闭 Nagle，避免大量小块响应头/体被延迟 ACK 拖慢
        try:
            self.connection.setsockopt(socket.IPPROTO_TCP,
                                       socket.TCP_NODELAY, 1)
        except Exception:
            pass

    def log_message(self, fmt, *args):
        print(f"[state-db:{NAME}] {self.address_string()} {fmt % args}",
              flush=True)

    # -- 基础收发 ----------------------------------------------------------- #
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

    def read_json_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b""
        try:
            obj = json.loads(raw.decode("utf-8")) if raw else None
        except Exception:
            return None, "请求体不是合法 JSON"
        if not isinstance(obj, dict):
            return None, "请求体必须是 JSON 对象"
        return obj, None

    # -- 路由 --------------------------------------------------------------- #
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)
        try:
            if path == "/api/health":
                with STATE_LOCK:
                    payload = {
                        "ok": True, "service": "state-db", "name": NAME,
                        "seq": STATE["seq"],
                        "volumes": len(STATE["volumes"]),
                        "requests": len(STATE["requests"]),
                    }
                self.send_json(200, payload)
                return
            if path == "/api/pools":
                with STATE_LOCK:
                    pools = []
                    for pid, p in STATE["pools"].items():
                        used = STATE["pool_used"][pid]
                        pools.append({
                            "id": pid, "total_mib": p["total_mib"],
                            "used_mib": used, "free_mib": p["total_mib"] - used,
                            "live_count": STATE["pool_live"][pid],
                            "deleted_count": STATE["pool_deleted"][pid],
                        })
                    pools.sort(key=lambda x: x["id"])
                self.send_json(200, {"ok": True, "pools": pools})
                return
            if path == "/api/volumes":
                include_deleted = qs.get("include_deleted", ["0"])[0] in (
                    "1", "true", "yes")
                with STATE_LOCK:
                    # 卷对象只含标量字段，浅拷贝即可让序列化在锁外安全进行
                    vols = [dict(v) for v in STATE["volumes"].values()
                            if include_deleted or not v["deleted"]]
                vols.sort(key=lambda v: v["id"])
                self.send_json(200, {"ok": True, "volumes": vols})
                return
            if path == "/api/state":
                with STATE_LOCK:
                    snap = {
                        "name": NAME,
                        "seq": STATE["seq"],
                        "pools": {pid: dict(p) for pid, p in STATE["pools"].items()},
                        "volumes": {k: dict(v) for k, v in STATE["volumes"].items()},
                        "next_volume_id": STATE["next_volume_id"],
                        # request 记录插入后不可变，可直接共享引用
                        "requests": STATE["requests"],
                    }
                self.send_json(200, {"ok": True, "state": snap})
                return
            if path == "/api/digest":
                with STATE_LOCK:
                    digest, obj = compact_digest_locked()
                    payload = {"ok": True, "name": NAME, "digest": digest,
                               "seq": obj["seq"],
                               "next_volume_id": obj["next_volume_id"],
                               "requests": len(obj["requests"]),
                               "volumes": len(obj["volumes"])}
                self.send_json(200, payload)
                return
            if path == "/api/invariants":
                with STATE_LOCK:
                    inv = invariants_locked()
                self.send_json(200, {"ok": True, "invariants": inv})
                return
            if path == "/api/journal/meta":
                with STATE_LOCK:
                    self.send_json(200, {
                        "ok": True, "seq": STATE["seq"],
                        "entries": len(STATE["entries"])})
                return
            if path == "/api/journal":
                after = int(qs.get("after", ["0"])[0])
                limit = int(qs.get("limit", ["500"])[0])
                limit = max(1, min(limit, 5000))
                with STATE_LOCK:
                    head_seq = STATE["seq"]
                    items = [e for e in STATE["entries"] if e["seq"] > after]
                    page = items[:limit]
                    has_more = len(items) > limit
                    next_after = page[-1]["seq"] if page else after
                    # entry 是不可变镜像，直接引用即可
                    self.send_json(200, {
                        "ok": True, "entries": page,
                        "next_after": next_after, "has_more": has_more,
                        "total_after": len(items), "head_seq": head_seq})
                return
            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": f"未知路径 {path}"}})
        except Exception as exc:  # 兜底，避免连接线程异常静默
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            if path == "/api/write":
                self.handle_write()
                return
            if path == "/api/admin/reset":
                self.handle_reset()
                return
            if path == "/api/admin/import":
                self.handle_import()
                return
            if path == "/api/requests/lookup":
                self.handle_lookup()
                return
            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": f"未知路径 {path}"}})
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    # -- 写命令 ------------------------------------------------------------- #
    def handle_write(self):
        body, err = self.read_json_body()
        if err is not None:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_JSON", "message": err}})
            return
        rid = body.get("request_id")
        op = body.get("op")
        if not isinstance(rid, str) or not rid:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_REQUEST", "message": "写操作必须携带非空 request_id"}})
            return
        if not isinstance(op, str) or not op:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_REQUEST", "message": "写操作必须携带 op"}})
            return

        fp = fingerprint(body)
        item = None
        response = None
        early = None  # (status, obj) 需在锁外发送的幂等/冲突回执
        with STATE_LOCK:
            prior = STATE["requests"].get(rid)
            if prior is not None:
                if prior["fp"] == fp:
                    # 同号同参：原样返回首次回执（含当时的业务拒绝）
                    early = (prior["status"], prior["body"])
                else:
                    # 同号改参：冲突，且不覆盖原回执
                    early = (409, {
                        "ok": False, "request_id": rid, "op": op,
                        "error": {"code": "REQUEST_CONFLICT",
                                  "message": "同一 request_id 携带了不同参数，"
                                             "请为新操作使用新的请求号"}})
            else:
                status, resp = apply_command(STATE, body)
                rfp = fingerprint(resp)
                STATE["requests"][rid] = {
                    "fp": fp, "status": status, "body": resp, "rfp": rfp}
                STATE["seq"] += 1
                seq = STATE["seq"]
                entry = {"seq": seq, "request": body}
                STATE["entries"].append(entry)
                item = JOURNAL.commit(entry_line(seq, body))
                response = (status, resp)

        if early is not None:
            self.send_json(early[0], early[1])
            return

        # 锁外等待组提交落盘：回执承诺只在持久化后给出
        if not item.event.wait(timeout=30):
            self.send_json(500, {"ok": False, "error": {
                "code": "JOURNAL_TIMEOUT", "message": "journal 落盘超时"}})
            return
        if item.error is not None:
            self.send_json(500, {"ok": False, "error": {
                "code": "INTERNAL", "message": f"journal 落盘失败: {item.error}"}})
            return
        self.send_json(response[0], response[1])

    def handle_reset(self):
        # 必须读完请求体：HTTP/1.1 keep-alive 下未消费的 body 会污染下一请求行
        self.read_json_body()
        reset_item = None
        with STATE_LOCK:
            # 入队 reset 与所有 commit 入队都在同一把锁内，队列顺序即状态顺序；
            # 等待 writer 完成截断后再整体替换内存状态。
            reset_item = JOURNAL.reset()
            if not reset_item.event.wait(timeout=30):
                self.send_json(500, {"ok": False, "error": {
                    "code": "RESET_TIMEOUT", "message": "journal 重置超时"}})
                return
            fresh = initial_state()
            STATE["seq"] = fresh["seq"]
            STATE["pools"] = fresh["pools"]
            STATE["pool_used"] = fresh["pool_used"]
            STATE["pool_live"] = fresh["pool_live"]
            STATE["pool_deleted"] = fresh["pool_deleted"]
            STATE["volumes"] = fresh["volumes"]
            STATE["next_volume_id"] = fresh["next_volume_id"]
            STATE["requests"] = fresh["requests"]
            STATE["entries"] = fresh["entries"]
        print(f"[state-db:{NAME}] state reset by admin", flush=True)
        self.send_json(200, {"ok": True, "name": NAME, "seq": 0})

    def handle_import(self):
        """批量导入旧库 journal 条目（换库快速迁移）。

        入参 {"entries": [{"seq": int, "request": body}, ...]}；
        严格按 seq 连续导入，复用同一领域引擎与幂等回执记录；
        整批只做一次 write+fsync（组提交 batch）。
        """
        body, err = self.read_json_body()
        if err is not None:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_JSON", "message": err}})
            return
        entries = body.get("entries")
        if not isinstance(entries, list) or not entries:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_REQUEST", "message": "entries 必须是非空数组"}})
            return
        lines = []
        imported = 0
        item = None
        with STATE_LOCK:
            for e in entries:
                if not isinstance(e, dict):
                    self.send_json(400, {"ok": False, "error": {
                        "code": "BAD_REQUEST", "message": "entry 必须是对象"}})
                    return
                try:
                    seq = int(e["seq"])
                    req = e["request"]
                except Exception:
                    self.send_json(400, {"ok": False, "error": {
                        "code": "BAD_REQUEST", "message": "entry 缺少 seq/request"}})
                    return
                if not isinstance(req, dict):
                    self.send_json(400, {"ok": False, "error": {
                        "code": "BAD_REQUEST", "message": "entry.request 必须是对象"}})
                    return
                if seq != STATE["seq"] + 1:
                    self.send_json(409, {"ok": False, "error": {
                        "code": "IMPORT_SEQ_GAP",
                        "message": f"导入 seq 不连续：期望 {STATE['seq'] + 1}，"
                                   f"收到 {seq}"}})
                    return
                rid = req.get("request_id")
                # 与启动重放一致：确定性执行并登记首条回执
                status, resp = apply_command(STATE, req)
                STATE["requests"][rid] = {
                    "fp": fingerprint(req), "status": status, "body": resp,
                    "rfp": fingerprint(resp)}
                STATE["seq"] = seq
                entry = {"seq": seq, "request": req}
                STATE["entries"].append(entry)
                lines.append(entry_line(seq, req))
                imported += 1
            item = JOURNAL.commit_batch(lines)
        if not item.event.wait(timeout=60):
            self.send_json(500, {"ok": False, "error": {
                "code": "IMPORT_TIMEOUT", "message": "批量导入落盘超时"}})
            return
        if item.error is not None:
            self.send_json(500, {"ok": False, "error": {
                "code": "INTERNAL", "message": f"批量导入落盘失败: {item.error}"}})
            return
        with STATE_LOCK:
            digest, _ = compact_digest_locked()
            seq = STATE["seq"]
        self.send_json(200, {"ok": True, "name": NAME, "imported": imported,
                             "seq": seq, "digest": digest})

    def handle_lookup(self):
        body, err = self.read_json_body()
        if err is not None:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_JSON", "message": err}})
            return
        rids = body.get("rids")
        if not isinstance(rids, list):
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_REQUEST", "message": "rids 必须是数组"}})
            return
        if len(rids) > 50000:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_REQUEST", "message": "rids 过多"}})
            return
        with STATE_LOCK:
            m = {}
            for rid in rids:
                rec = STATE["requests"].get(rid)
                if rec is not None:
                    m[rid] = {"fp": rec["fp"], "status": rec["status"],
                              "rfp": rec.get("rfp")}
        self.send_json(200, {"ok": True, "map": m})


def main():
    replay_journal()
    global JOURNAL
    JOURNAL = JournalWriter(JOURNAL_PATH)
    print(f"[state-db:{NAME}] listening on {HOST}:{PORT} "
          f"data={DATA_DIR} pools={[p['id'] for p in POOLS_CONFIG]} "
          f"replayed_seq={STATE['seq']}", flush=True)
    server = FastHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True

    def _shutdown(signum, frame):
        # 每条已回执提交均已组提交 fsync；直接退出不丢状态
        os._exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    server.serve_forever()


if __name__ == "__main__":
    main()
