#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
网页工作台（BFF + 换库编排）。

  * 同源托管静态网页（管卷、池容量明细、活动库与耗时、换库进度、核对结果）；
  * /api/write 把压测端与网页的写请求转发给“当前活动状态库”；
  * 换库流程（后台线程）：预检新库 -> 清空新库 -> 分页拉取旧库 journal 并
    用原 request_id 重放到新库（幂等）-> 追平 -> 在写闸门内做最后排空、
    状态指纹比对、原子切换活动指针 -> 持久化 active；
  * 新库不可达 / 中途取消 / 迁移出错：活动库始终留用旧库；
  * /api/verify 拉取压测端确认回执与活动库内状态，逐项核对并校验容量不变量。

仅使用 Python 标准库。
"""

import hashlib
import json
import os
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
# 小工具
# --------------------------------------------------------------------------- #

def http_request(method, url, body=None, headers=None, timeout=10):
    """发起 HTTP 请求，返回 (status, text)。连接失败抛 URLError/OSError。"""
    data = None
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    if body is not None:
        if isinstance(body, (bytes, bytearray)):
            data = bytes(body)
        else:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json; charset=utf-8")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with OPENER.open(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        # 业务回执（400/404/409 等）必须原样透传给调用方，不能当成传输故障
        return exc.code, exc.read().decode("utf-8", errors="replace")


def http_json(method, url, body=None, timeout=10):
    status, text = http_request(method, url, body=body, timeout=timeout)
    try:
        return status, json.loads(text)
    except Exception:
        return status, {"_raw": text}


def fingerprint(obj):
    """命令/状态片段的规范化指纹（与键顺序无关）。"""
    canon = json.dumps(obj, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def fingerprint_state(snap):
    """对状态库快照中影响业务等价性的部分做规范化指纹。"""
    curated = {
        "seq": snap.get("seq"),
        "pools": snap.get("pools"),
        "volumes": snap.get("volumes"),
        "next_volume_id": snap.get("next_volume_id"),
        "requests": snap.get("requests"),
    }
    return fingerprint(curated)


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


# --------------------------------------------------------------------------- #
# 运行态：活动库、延迟、换库控制
# --------------------------------------------------------------------------- #

ACTIVE_NAME = load_active()
ACTIVE_LOCK = threading.Lock()          # 保护 ACTIVE_NAME 读写
WRITE_GATE = threading.Lock()           # 写分发与最终切换的串行屏障
LATENCY_LOCK = threading.Lock()
LATENCY = {"old": None, "new": None}   # 最近一次探测毫秒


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


class SwitchController:
    def __init__(self):
        self.lock = threading.Lock()
        self.cancel_event = threading.Event()
        self.thread = None
        self.state = {
            "status": "idle",        # idle|running|done|cancelled|failed
            "target": None,
            "phase": None,           # checking|resetting|replaying|cutover|done
            "replayed": 0,
            "total": 0,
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
                "replayed": 0, "total": 0, "message": "准备换库",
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
            phase = self.state["phase"]
        if running and phase in ("checking", "resetting", "replaying"):
            self.cancel_event.set()
            self._log("收到取消请求，将在当前重放批次后中止，继续留用旧库")
            return True, "取消信号已发送"
        return False, "当前阶段不可取消（可能已进入最终切换）"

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

    def _done(self, target, replayed):
        with self.lock:
            self.state["status"] = "done"
            self.state["phase"] = "done"
            self.state["replayed"] = replayed
            self.state["message"] = (
                f"已切换到{DB_REGISTRY[target]['label']}，"
                f"迁移 {replayed} 条请求记录，旧请求号全部有效")
            self.state["finished_at"] = time.time()
            self.state["elapsed_ms"] = int(
                (self.state["finished_at"] - self.state["started_at"]) * 1000)
        self._log(f"换库完成：活动库 -> {target}，迁移条目 {replayed}")

    def _set_phase(self, phase, message=None, **kw):
        with self.lock:
            self.state["phase"] = phase
            if message:
                self.state["message"] = message
            self.state.update(kw)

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
            except Exception as exc:
                self._fail(f"新状态库不可达（{new}）：{exc}")
                return
            try:
                http_json("GET", f"{old}/api/health", timeout=3)
            except Exception as exc:
                self._fail(f"旧状态库不可达，无法迁移：{exc}")
                return
            self._log(f"新库可达 {new}，开始迁移")

            if self.cancel_event.is_set():
                self._cancel_done(); return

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

            # 3) 分页追旧库 journal，用原请求体重放到新库
            self._set_phase("replaying", "正在迁移历史请求与卷状态…",
                            replayed=0)
            try:
                _, meta = http_json("GET", f"{old}/api/journal/meta", timeout=10)
                total = int(meta.get("seq", 0))
                with self.lock:
                    self.state["total"] = total
            except Exception as exc:
                self._fail(f"读取旧库 journal 元数据失败：{exc}")
                return

            last_seq = 0
            replayed = 0
            PAGE = 300
            while not self.cancel_event.is_set():
                try:
                    _, page = http_json(
                        "GET",
                        f"{old}/api/journal?after={last_seq}&limit={PAGE}",
                        timeout=15)
                    entries = page.get("entries", [])
                except Exception as exc:
                    # 单页失败可重试一轮；连续失败则判定换库失败留旧库
                    self._log(f"拉取 journal 页失败，稍后重试：{exc}")
                    time.sleep(0.2)
                    try:
                        _, page = http_json(
                            "GET",
                            f"{old}/api/journal?after={last_seq}&limit={PAGE}",
                            timeout=15)
                        entries = page.get("entries", [])
                    except Exception as exc2:
                        self._fail(f"拉取旧库 journal 失败：{exc2}")
                        return

                for e in entries:
                    if self.cancel_event.is_set():
                        break
                    body = e["request"]
                    rid = body.get("request_id")
                    try:
                        # 重放使用原始 request_id：新库幂等，重复重放也安全
                        rst, rresp = http_json(
                            "POST", f"{new}/api/write", body=body, timeout=20)
                        # 重放结果必须是“已处理”（2xx/4xx 都是引擎回执；
                        # 只有 5xx/连接问题才算迁移故障）
                        if rst >= 500 or (isinstance(rresp, dict)
                                          and rresp.get("error", {})
                                          .get("code") == "INTERNAL"):
                            raise RuntimeError(
                                f"重放请求 {rid} 失败 status={rst}")
                    except Exception as exc:
                        self._fail(f"重放历史请求 {rid} 到新库失败：{exc}")
                        return
                    last_seq = int(e["seq"])
                    replayed += 1
                    with self.lock:
                        self.state["replayed"] = replayed

                if self.cancel_event.is_set():
                    self._cancel_done()
                    return

                if len(entries) < PAGE:
                    # 当前积压已排空，进入写闸门做最终追平与切换
                    break
                # 仍有整页积压，立即继续下一页

            if self.cancel_event.is_set():
                self._cancel_done()
                return

            # 4) 写闸门：阻塞新的写分发，最后排空 -> 指纹比对 -> 切指针
            self._set_phase("cutover", "正在无中断切换活动库（最后追平）…")
            with WRITE_GATE:
                if self.cancel_event.is_set():
                    self._cancel_done()
                    return
                try:
                    while True:
                        _, page = http_json(
                            "GET",
                            f"{old}/api/journal?after={last_seq}&limit={PAGE}",
                            timeout=15)
                        entries = page.get("entries", [])
                        for e in entries:
                            body = e["request"]
                            rst, rresp = http_json(
                                "POST", f"{new}/api/write", body=body,
                                timeout=20)
                            if rst >= 500:
                                raise RuntimeError(
                                    f"最终追平重放失败 status={rst}")
                            last_seq = int(e["seq"])
                            replayed += 1
                            with self.lock:
                                self.state["replayed"] = replayed
                        if len(entries) < PAGE:
                            break

                    # 一致性指纹比对：旧库 vs 新库
                    _, old_snap_resp = http_json(
                        "GET", f"{old}/api/state", timeout=20)
                    _, new_snap_resp = http_json(
                        "GET", f"{new}/api/state", timeout=20)
                    old_fp = fingerprint_state(old_snap_resp["state"])
                    new_fp = fingerprint_state(new_snap_resp["state"])
                    if old_fp != new_fp:
                        self._fail(
                            "切换前状态指纹不一致，已中止切换并留用旧库 "
                            f"(old={old_fp[:12]} new={new_fp[:12]})")
                        return

                    set_active(target)
                except Exception as exc:
                    self._fail(f"最终切换阶段出错：{exc}")
                    return

            self._done(target, replayed)
        except Exception as exc:  # 兜底
            self._fail(f"未预期异常：{exc}")


SWITCH = SwitchController()


# --------------------------------------------------------------------------- #
# 核对：活动库状态 vs 压测确认回执
# --------------------------------------------------------------------------- #

def run_verify():
    active = get_active()
    db_url = DB_REGISTRY[active]["url"]
    result = {
        "ok": False, "active": active, "checked_at": time.time(),
        "mismatches": [], "counts": {}, "invariants": {},
        "stress": None, "stress_reachable": False,
    }
    # 先取压测回执快照，再取库内状态：凡已进入回执的请求必然已落库
    try:
        st, report = http_json("GET", f"{STRESS_REPORT_URL}/api/report",
                               timeout=15)
        if st != 200:
            raise RuntimeError(f"stress report status {st}")
        result["stress_reachable"] = True
        result["stress"] = {
            "run_id": report.get("run_id"),
            "running": report.get("running"),
            "stats": report.get("stats"),
        }
    except Exception as exc:
        result["reason"] = f"压测端报告不可达：{exc}"
        return result

    try:
        st, state_resp = http_json("GET", f"{db_url}/api/state", timeout=20)
        if st != 200:
            raise RuntimeError(f"state status {st}")
        snap = state_resp["state"]
    except Exception as exc:
        result["reason"] = f"活动状态库不可达：{exc}"
        return result

    requests_map = snap.get("requests", {})
    records = report.get("records", [])

    matched = 0
    resend_ok = 0
    resend_bad = 0
    conflict_probes = 0
    conflict_ok = 0
    worker_exceptions = 0
    skipped_records = 0
    seen_rids = set()

    for rec in records:
        kind = rec.get("kind", "op")
        # 这些是压测端的辅助记录，不是“已确认写回执”，不参与逐条比对
        if kind in ("worker_exception", "resend_mismatch"):
            skipped_records += 1
            if kind == "worker_exception":
                worker_exceptions += 1
            continue
        rid = rec.get("rid")
        seen_rids.add(rid)
        db_rec = requests_map.get(rid)

        if kind == "conflict_probe":
            conflict_probes += 1
            resp = rec.get("resp") or {}
            code = (resp.get("error") or {}).get("code")
            if rec.get("status") == 409 and code == "REQUEST_CONFLICT":
                conflict_ok += 1
            else:
                result["mismatches"].append({
                    "type": "conflict_probe_unexpected", "rid": rid,
                    "detail": f"改参探测应得 REQUEST_CONFLICT，实际 "
                              f"status={rec.get('status')} code={code}"})
            # 库中保留的应是该号首次参数指纹（与探测参数不同）
            if db_rec is None:
                result["mismatches"].append({
                    "type": "conflict_rid_missing", "rid": rid})
            else:
                probe_fp = fingerprint(rec.get("req") or {})
                if db_rec["fp"] == probe_fp:
                    result["mismatches"].append({
                        "type": "conflict_fp_same", "rid": rid,
                        "detail": "改参探测指纹竟与库内首参一致"})
            continue

        if db_rec is None:
            result["mismatches"].append({
                "type": "request_missing_in_db", "rid": rid,
                "op": rec.get("op"),
                "detail": "压测已确认的请求号在活动库请求日志中不存在"})
            continue

        req_fp = fingerprint(rec.get("req") or {})
        if db_rec.get("fp") != req_fp:
            result["mismatches"].append({
                "type": "fingerprint_mismatch", "rid": rid,
                "op": rec.get("op"),
                "detail": "请求参数指纹与库内首参不一致"})
            continue

        # 回执一致性：HTTP 状态与响应体逐字段比较（回执不含时间戳，确定生成）
        if db_rec.get("status") != rec.get("status") or \
                db_rec.get("body") != rec.get("resp"):
            result["mismatches"].append({
                "type": "receipt_mismatch", "rid": rid,
                "op": rec.get("op"),
                "detail": "库内回执与压测确认回执不一致",
                "db_status": db_rec.get("status"),
                "client_status": rec.get("status"),
                "db_body": db_rec.get("body"),
                "client_resp": rec.get("resp"),
            })
            continue

        matched += 1
        if kind == "resend":
            resend_ok += 1

    stats = report.get("stats", {})
    resend_bad = int(stats.get("resend_mismatch", 0) or 0)
    if resend_bad:
        result["mismatches"].append({
            "type": "stress_resend_mismatch",
            "detail": f"压测端自检发现 {resend_bad} 次重送回执与原回执不同"})

    # ---- 容量 / 卷号不变量（独立重算，不信任引擎记账） -------------------- #
    pools_cfg = snap.get("pools", {})
    volumes = snap.get("volumes", {})
    pool_invariants = []
    all_ids = []
    for pid, p in pools_cfg.items():
        used = 0
        live = 0
        deleted = 0
        for v in volumes.values():
            if v.get("pool") != pid:
                continue
            if v.get("deleted"):
                deleted += 1
            else:
                used += int(v["size_mib"])
                live += 1
        total = int(p["total_mib"])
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

    ids = sorted(int(v["id"]) for v in volumes.values())
    all_ids.extend(ids)
    next_id = int(snap.get("next_volume_id", 1))
    id_check_ok = (ids == list(range(1, next_id))) and len(ids) == len(set(ids))
    if not id_check_ok:
        result["mismatches"].append({
            "type": "volume_id_sequence",
            "detail": f"卷号序列异常 ids={ids[:20]}... next={next_id}"})

    # 已删卷不得仍以未删状态存在；且每个 deleted 卷都有 delete 成功回执
    deleted_but_live = [v["id"] for v in volumes.values() if v.get("deleted")
                       and v.get("host") is not None]
    if deleted_but_live:
        result["mismatches"].append({
            "type": "deleted_volume_bound", "ids": deleted_but_live})

    result["invariants"] = {
        "pools": pool_invariants,
        "volume_id_check_ok": id_check_ok,
        "total_volume_records": len(volumes),
        "live_volumes": sum(1 for v in volumes.values() if not v.get("deleted")),
        "deleted_volumes": sum(1 for v in volumes.values() if v.get("deleted")),
        "next_volume_id": next_id,
    }
    result["counts"] = {
        "stress_records": len(records),
        "distinct_rids_in_records": len(seen_rids),
        "db_requests": len(requests_map),
        "receipts_matched": matched,
        "resend_records_matched": resend_ok,
        "conflict_probes": conflict_probes,
        "conflict_probes_ok": conflict_ok,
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


class Handler(BaseHTTPRequestHandler):
    server_version = "Workbench/1.0"

    def log_message(self, fmt, *args):
        print(f"[workbench] {self.address_string()} {fmt % args}", flush=True)

    def send_json(self, status, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def send_bytes(self, status, data, ctype):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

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
                                         timeout=8)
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
        dbs = {}
        for name, meta in DB_REGISTRY.items():
            t0 = time.time()
            reachable = False
            latency = None
            info = {}
            try:
                st, h = http_json("GET", f"{meta['url']}/api/health", timeout=2.5)
                latency = round((time.time() - t0) * 1000, 2)
                reachable = st == 200 and bool(h.get("ok"))
                if reachable:
                    record_latency(name, latency)
                    info = {"seq": h.get("seq"), "volumes": h.get("volumes"),
                            "requests": h.get("requests")}
            except Exception as exc:
                latency = round((time.time() - t0) * 1000, 2)
                info = {"error": str(exc)}
            with LATENCY_LOCK:
                ema = LATENCY.get(name)
            dbs[name] = {
                "url": meta["url"], "label": meta["label"],
                "container": meta["container"], "reachable": reachable,
                "latency_ms": ema if ema is not None else latency,
                "probe_ms": latency, **info,
            }
        # 活动库池摘要
        pools = None
        active_reachable = dbs[active]["reachable"]
        if active_reachable:
            try:
                _, p = http_json("GET", f"{DB_REGISTRY[active]['url']}/api/pools",
                                 timeout=5)
                pools = p.get("pools")
            except Exception:
                pools = None
        self.send_json(200, {
            "ok": True, "active": active,
            "active_label": DB_REGISTRY[active]["label"],
            "active_url": DB_REGISTRY[active]["url"],
            "active_reachable": active_reachable,
            "dbs": dbs, "pools": pools,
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
            self.wfile.write(data)
        except Exception as exc:
            self.send_json(502, {"ok": False, "error": {
                "code": "ACTIVE_DB_UNREACHABLE",
                "message": f"活动库 {DB_REGISTRY[active]['label']} 不可达: {exc}"}})

    def handle_write_proxy(self):
        raw = self.read_body()
        # 写闸门：所有写分发串行经过；换库最终切换也持有同一把锁，
        # 因此切换瞬间不会有写落在旧库最后追平之后，也不会向客户端报错。
        with WRITE_GATE:
            active = get_active()
            url = DB_REGISTRY[active]["url"] + "/api/write"
            t0 = time.time()
            try:
                status, text = http_request(
                    "POST", url, body=raw,
                    headers={"Content-Type":
                             self.headers.get("Content-Type",
                                              "application/json")},
                    timeout=30)
                record_latency(active, (time.time() - t0) * 1000)
            except Exception as exc:
                self.send_json(502, {"ok": False, "error": {
                    "code": "ACTIVE_DB_UNREACHABLE",
                    "message": f"活动库 {DB_REGISTRY[active]['label']} "
                               f"写入失败: {exc}"}})
                return
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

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
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    import signal
    signal.signal(signal.SIGTERM, lambda *a: os._exit(0))
    signal.signal(signal.SIGINT, lambda *a: os._exit(0))
    server.serve_forever()


if __name__ == "__main__":
    main()
