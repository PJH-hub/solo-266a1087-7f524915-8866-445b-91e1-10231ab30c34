#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
并发压测端（独立容器）。

  * 多线程并发混跑：建卷 / 调容 / 绑定 / 解绑 / 删除（删除后容量复用、
    卷号只增不复用）/ 同号重送（幂等自检）/ 同号改参冲突探测；
  * 所有写请求发往网页工作台（换库对压测端透明），请求号全局唯一；
  * 网络抖动时用同一请求号重试（正是幂等设计的用途），并统计重试；
  * 内置报告 HTTP 服务：
      GET  /health         存活探测
      GET  /api/summary   统计摘要（工作台页面轮询）
      GET  /api/report     全部“已确认回执”记录（工作台核对用）
      POST /api/control    {"action":"stop"} 优雅停止压测
  * 运行 DURATION_SEC 秒后自动停止负载（报告服务继续保留，供核对）。

仅使用 Python 标准库。
"""

import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

WORKBENCH_URL = os.environ.get("WORKBENCH_URL", "http://workbench:8080").rstrip("/")
REPORT_HOST = os.environ.get("REPORT_HOST", "0.0.0.0")
REPORT_PORT = int(os.environ.get("REPORT_PORT", "9090"))
WORKERS = int(os.environ.get("WORKERS", "12"))
DURATION_SEC = int(os.environ.get("DURATION_SEC", "600"))
RUN_ID = os.environ.get("RUN_ID", "").strip() or f"run-{int(time.time())}-{uuid.uuid4().hex[:8]}"

DEFAULT_POOLS = ["pool-ssd", "pool-hdd", "pool-nvme"]


def load_pools():
    raw = os.environ.get("STRESS_POOLS", "").strip()
    if not raw:
        return DEFAULT_POOLS
    try:
        pools = json.loads(raw)
        return [str(p) for p in pools]
    except Exception:
        return DEFAULT_POOLS


POOLS = load_pools()

STOP_EVENT = threading.Event()
REPORT_LOCK = threading.Lock()

# 访问工作台走容器内网/本机，绕过环境代理
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def new_stats():
    return {
        "sends": 0, "ok": 0, "business_reject": 0, "server_error": 0,
        "transport_error_final": 0, "retries": 0,
        "by_op": {}, "by_code": {},
        "resend_sent": 0, "resend_ok": 0, "resend_mismatch": 0,
        "conflict_probes": 0, "conflict_expected": 0,
    }


REPORT = {
    "run_id": RUN_ID,
    "started_at": time.time(),
    "duration_sec": DURATION_SEC,
    "workers": WORKERS,
    "pools": POOLS,
    "running": True,
    "stop_requested": False,
    "stats": new_stats(),
    "records": [],
}


def bump(key, n=1):
    with REPORT_LOCK:
        REPORT["stats"][key] = REPORT["stats"].get(key, 0) + n


def bump_dict(table, key):
    with REPORT_LOCK:
        d = REPORT["stats"][table]
        d[key] = d.get(key, 0) + 1


def add_record(rec):
    with REPORT_LOCK:
        REPORT["records"].append(rec)


# --------------------------------------------------------------------------- #
# HTTP 发送（带同号重试）
# --------------------------------------------------------------------------- #

def send_write(body, max_attempts=3, timeout=20):
    """返回 (status, resp_obj, attempts)。传输层彻底失败时 status=0。"""
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    last_status = 0
    last_resp = None
    for attempt in range(1, max_attempts + 1):
        req = urllib.request.Request(
            WORKBENCH_URL + "/api/write", data=data, method="POST",
            headers={"Content-Type": "application/json; charset=utf-8",
                     "Accept": "application/json"})
        try:
            with OPENER.open(req, timeout=timeout) as resp:
                text = resp.read().decode("utf-8")
                status = resp.status
                try:
                    obj = json.loads(text)
                except Exception:
                    obj = {"_raw": text}
                return status, obj, attempt
        except urllib.error.HTTPError as exc:
            text = exc.read().decode("utf-8", errors="replace")
            try:
                obj = json.loads(text)
            except Exception:
                obj = {"_raw": text}
            return exc.code, obj, attempt  # 业务/引擎回执，不重试
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_status = 0
            last_resp = {"_transport_error": str(exc)}
            if attempt < max_attempts:
                bump("retries")
                time.sleep(min(0.2 * attempt, 1.0))
    return last_status, last_resp, max_attempts


def get_json(path, timeout=10):
    with OPENER.open(WORKBENCH_URL + path, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def outcome_code(status, resp):
    if status == 0:
        return "TRANSPORT_ERROR"
    if isinstance(resp, dict):
        if resp.get("ok"):
            return "OK"
        return ((resp.get("error") or {}).get("code") or "ERROR")
    return f"HTTP_{status}"


# --------------------------------------------------------------------------- #
# Worker
# --------------------------------------------------------------------------- #

class Worker(threading.Thread):
    def __init__(self, wid):
        super().__init__(name=f"stress-w{wid}", daemon=True)
        self.wid = wid
        self.counter = 0
        self.board = {}   # volume_id -> {pool, size, ver, host}
        self.history = []  # [(body, status, resp)] 可用于重送/冲突探测
        self.rng = random.Random(0x5EED + wid * 7919 + int(time.time()) % 100000)

    def rid(self):
        self.counter += 1
        return f"{RUN_ID}-w{self.wid}-{self.counter:06d}"

    def record(self, kind, body, status, resp):
        code = outcome_code(status, resp)
        rec = {
            "rid": body.get("request_id"),
            "kind": kind,
            "op": body.get("op"),
            "req": body,
            "status": status,
            "code": code,
            "resp": resp,
            "ts": round(time.time() - REPORT["started_at"], 3),
            "worker": self.wid,
        }
        add_record(rec)
        bump("sends")
        bump_dict("by_op", str(body.get("op")))
        bump_dict("by_code", code)
        if status == 0:
            bump("transport_error_final")
        elif 200 <= status < 300 and isinstance(resp, dict) and resp.get("ok"):
            bump("ok")
        elif 500 <= status < 600:
            bump("server_error")
        else:
            bump("business_reject")
        return code

    def do_create(self):
        pool = self.rng.choices(POOLS, weights=[3, 2, 2], k=1)[0]
        size = self.rng.choice([32, 64, 64, 128, 128, 256, 256, 512])
        body = {"request_id": self.rid(), "op": "create",
                "pool": pool, "size_mib": size}
        status, resp, _ = send_write(body)
        code = self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vid = r["volume_id"]
            self.board[vid] = {"pool": r["pool"], "size": r["size_mib"],
                               "ver": r["version"], "host": None}
            self.history.append((body, status, resp))
        else:
            # 业务拒绝（如超池余量不占号）同样是有效回执，可重送验证
            self.history.append((body, status, resp))

    def do_resize(self):
        vol = self.rng.choice(list(self.board.values()))
        cur = vol["size"]
        delta = self.rng.choice([-64, -32, -16, 16, 32, 64, 128])
        new_size = max(32, min(2048, cur + delta))
        if new_size == cur:
            new_size = min(2048, cur + self.rng.choice([32, 64]))
        body = {"request_id": self.rid(), "op": "resize",
                "volume_id": self._vid_of(vol), "version": vol["ver"],
                "size_mib": new_size}
        status, resp, _ = send_write(body)
        code = self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vol["size"] = r["size_mib"]
            vol["ver"] = r["version"]
            self.history.append((body, status, resp))
        elif code == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def _vid_of(self, vol):
        for vid, v in self.board.items():
            if v is vol:
                return vid
        return None

    def sync(self, vol):
        try:
            data = get_json("/api/volumes?include_deleted=1")
            for v in data.get("volumes", []):
                if v["id"] == self._vid_of(vol):
                    if v.get("deleted"):
                        self.board.pop(v["id"], None)
                    else:
                        vol.update({"size": v["size_mib"], "ver": v["version"],
                                    "host": v["host"]})
                    return
        except Exception:
            pass

    def do_bind(self):
        unbound = [v for v in self.board.values() if v["host"] is None]
        if not unbound:
            self.do_create(); return
        vol = self.rng.choice(unbound)
        vid = self._vid_of(vol)
        host = f"host-w{self.wid}-v{vid}"
        body = {"request_id": self.rid(), "op": "bind",
                "volume_id": vid, "version": vol["ver"], "host": host}
        status, resp, _ = send_write(body)
        self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vol["host"] = r["host"]; vol["ver"] = r["version"]
            self.history.append((body, status, resp))
        elif outcome_code(status, resp) == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def do_unbind(self):
        bound = [v for v in self.board.values() if v["host"] is not None]
        if not bound:
            self.do_create(); return
        vol = self.rng.choice(bound)
        vid = self._vid_of(vol)
        body = {"request_id": self.rid(), "op": "unbind",
                "volume_id": vid, "version": vol["ver"]}
        status, resp, _ = send_write(body)
        self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vol["host"] = None; vol["ver"] = r["version"]
            self.history.append((body, status, resp))
        elif outcome_code(status, resp) == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def do_delete(self):
        unbound = [v for v in self.board.values() if v["host"] is None]
        if not unbound:
            self.do_unbind(); return
        vol = self.rng.choice(unbound)
        vid = self._vid_of(vol)
        body = {"request_id": self.rid(), "op": "delete",
                "volume_id": vid, "version": vol["ver"]}
        status, resp, _ = send_write(body)
        self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            self.board.pop(vid, None)  # 容量已退回，卷号不复用
        elif outcome_code(status, resp) == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def do_resend(self):
        if not self.history:
            self.do_create(); return
        body, orig_status, orig_resp = self.rng.choice(self.history)
        status, resp, _ = send_write(body)  # 原样重送：同号同参
        self.record("resend", body, status, resp)
        bump("resend_sent")
        if status == orig_status and resp == orig_resp:
            bump("resend_ok")
        else:
            bump("resend_mismatch")
            add_record({"rid": body.get("request_id"), "kind": "resend_mismatch",
                        "op": body.get("op"), "req": body,
                        "status": status, "code": "RESEND_MISMATCH",
                        "resp": resp, "orig_status": orig_status,
                        "orig_resp": orig_resp,
                        "ts": round(time.time() - REPORT["started_at"], 3),
                        "worker": self.wid})

    def do_conflict_probe(self):
        if not self.history:
            self.do_create(); return
        body, _, _ = self.rng.choice(self.history)
        mutated = json.loads(json.dumps(body))
        op = mutated.get("op")
        if op == "create":
            mutated["size_mib"] = int(mutated.get("size_mib", 64)) + 64
        elif op == "resize":
            mutated["size_mib"] = int(mutated.get("size_mib", 64)) + 32
        elif op == "bind":
            mutated["host"] = str(mutated.get("host", "host")) + "-alt"
        else:  # unbind / delete
            mutated["version"] = int(mutated.get("version", 1)) + 1
        status, resp, _ = send_write(mutated)
        code = self.record("conflict_probe", mutated, status, resp)
        bump("conflict_probes")
        if status == 409 and code == "REQUEST_CONFLICT":
            bump("conflict_expected")

    def run(self):
        # 启动错峰，避免所有线程同一瞬间完全同构
        time.sleep(self.rng.uniform(0, 0.5))
        while not STOP_EVENT.is_set():
            try:
                choices = ["create"] * 4
                if self.board:
                    choices += ["resize"] * 3
                    unbound = [v for v in self.board.values()
                               if v["host"] is None]
                    bound = [v for v in self.board.values()
                             if v["host"] is not None]
                    if unbound:
                        choices += ["bind"] * 3 + ["delete"] * 2
                    if bound:
                        choices += ["unbind"] * 2
                choices += ["resend"] * 2 + ["conflict"] * 1
                action = self.rng.choice(choices)
                {
                    "create": self.do_create,
                    "resize": self.do_resize,
                    "bind": self.do_bind,
                    "unbind": self.do_unbind,
                    "delete": self.do_delete,
                    "resend": self.do_resend,
                    "conflict": self.do_conflict_probe,
                }[action]()
            except Exception as exc:  # 单轮异常不应杀死 worker
                bump("server_error")
                add_record({"rid": None, "kind": "worker_exception",
                            "op": None, "req": None, "status": 0,
                            "code": "WORKER_EXCEPTION", "resp": str(exc),
                            "ts": round(time.time() - REPORT["started_at"], 3),
                            "worker": self.wid})
                time.sleep(0.05)


# --------------------------------------------------------------------------- #
# 报告 HTTP 服务
# --------------------------------------------------------------------------- #

class ReportHandler(BaseHTTPRequestHandler):
    server_version = "StressReport/1.0"

    def log_message(self, fmt, *args):
        pass  # 压测端日志由监控线程输出，避免刷屏

    def send_json(self, status, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path in ("/health", "/api/health"):
            self.send_json(200, {"ok": True, "service": "stress",
                                 "run_id": RUN_ID,
                                 "running": REPORT["running"]})
        elif path == "/api/summary":
            with REPORT_LOCK:
                self.send_json(200, {
                    "ok": True, "run_id": RUN_ID,
                    "started_at": REPORT["started_at"],
                    "duration_sec": DURATION_SEC, "workers": WORKERS,
                    "running": REPORT["running"],
                    "stop_requested": REPORT["stop_requested"],
                    "stats": json.loads(json.dumps(REPORT["stats"])),
                    "record_count": len(REPORT["records"])})
        elif path == "/api/report":
            with REPORT_LOCK:
                payload = {
                    "ok": True, "run_id": RUN_ID,
                    "started_at": REPORT["started_at"],
                    "duration_sec": DURATION_SEC, "workers": WORKERS,
                    "pools": POOLS, "running": REPORT["running"],
                    "stop_requested": REPORT["stop_requested"],
                    "stats": json.loads(json.dumps(REPORT["stats"])),
                    "records": json.loads(json.dumps(REPORT["records"])),
                }
            self.send_json(200, payload)
        else:
            self.send_json(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/control":
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
            except Exception:
                body = {}
            if body.get("action") == "stop":
                REPORT["stop_requested"] = True
                STOP_EVENT.set()
                self.send_json(200, {"ok": True, "message": "压测停止信号已发送"})
            else:
                self.send_json(400, {"ok": False,
                                      "error": "unsupported action"})
        else:
            self.send_json(404, {"ok": False, "error": "not found"})


def monitor():
    last = 0
    while not STOP_EVENT.is_set():
        time.sleep(10)
        with REPORT_LOCK:
            s = json.loads(json.dumps(REPORT["stats"]))
            n = len(REPORT["records"])
        print(f"[stress:{RUN_ID}] t={int(time.time()-REPORT['started_at'])}s "
              f"records={n} sends={s['sends']} ok={s['ok']} "
              f"reject={s['business_reject']} server_err={s['server_error']} "
              f"transport_final={s['transport_error_final']} "
              f"resend_ok={s['resend_ok']}/{s['resend_sent']} "
              f"resend_mismatch={s['resend_mismatch']} "
              f"conflict={s['conflict_expected']}/{s['conflict_probes']}",
              flush=True)
        last = s["sends"]


def main():
    print(f"[stress:{RUN_ID}] target={WORKBENCH_URL} workers={WORKERS} "
          f"duration={DURATION_SEC}s report=:{REPORT_PORT} pools={POOLS}",
          flush=True)
    server = ThreadingHTTPServer((REPORT_HOST, REPORT_PORT), ReportHandler)
    server.daemon_threads = True

    workers = [Worker(i) for i in range(WORKERS)]
    for w in workers:
        w.start()
    threading.Thread(target=monitor, daemon=True).start()

    def auto_stop():
        if DURATION_SEC and DURATION_SEC > 0:
            time.sleep(DURATION_SEC)
            REPORT["stop_requested"] = True
            STOP_EVENT.set()

    threading.Thread(target=auto_stop, daemon=True).start()

    def finalize():
        for w in workers:
            w.join(timeout=30)
        with REPORT_LOCK:
            REPORT["running"] = False
        print(f"[stress:{RUN_ID}] workload finished; "
              f"records={len(REPORT['records'])}", flush=True)

    threading.Thread(target=finalize, daemon=True).start()

    import signal
    signal.signal(signal.SIGTERM, lambda *a: os._exit(0))
    signal.signal(signal.SIGINT, lambda *a: os._exit(0))
    server.serve_forever()


if __name__ == "__main__":
    main()
