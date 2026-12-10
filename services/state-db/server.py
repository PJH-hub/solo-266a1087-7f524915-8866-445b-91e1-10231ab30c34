#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
状态库容器（旧库 / 新库共用同一份代码，靠环境变量区分）。

职责：
  * 多池容量、LUN 卷、主机绑定的权威状态；
  * 所有写操作带 request_id：同号同参返原回执，改参报 REQUEST_CONFLICT；
  * 建卷按全局递增卷号（从 1 开始）与版号 1，超池余量拒绝且不占号；
  * 调容 / 绑定 / 解绑凭当前版号乐观并发控制并递增版号；
  * 已绑卷禁绑他机、禁删；未绑卷凭版号删除并退回池容量，之后拒收改动；
  * 每条首次生效的写命令追加到 append-only journal.log（fsync），
    启动时重放重建，供换库时逐条重放迁移（重放本身也走 /api/write，
    借助 request_id 幂等天然安全）。

仅使用 Python 标准库，容器内无需 pip 安装任何依赖，可离线构建/启动。
"""

import copy
import hashlib
import json
import os
import signal
import threading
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
        return copy.deepcopy(DEFAULT_POOLS)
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

LOCK = threading.RLock()
JOURNAL_FH = None


def initial_state():
    return {
        "seq": 0,  # 已提交 journal 条目数 / 最大序号
        "pools": {p["id"]: {"id": p["id"], "total_mib": p["total_mib"]}
                  for p in POOLS_CONFIG},
        "volumes": {},          # key: str(volume_id) -> volume dict
        "next_volume_id": 1,    # 全局递增卷号，只增不复用
        "requests": {},         # request_id -> {fp, status, body}
        "entries": [],          # journal 条目（内存镜像）
    }


STATE = initial_state()


def fingerprint(body):
    """命令规范化指纹：与字段顺序无关，用于同号同参判定。"""
    canon = json.dumps(body, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def is_pos_int(v):
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def pool_used_mib(st, pool_id, exclude_volume_id=None):
    total = 0
    for vid, vol in st["volumes"].items():
        if vol["deleted"] or vol["pool"] != pool_id:
            continue
        if exclude_volume_id is not None and int(vid) == exclude_volume_id:
            continue
        total += vol["size_mib"]
    return total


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
# 领域命令（纯状态变更，不触碰 requests / journal）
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
        pool = st["pools"][pool_id]
        used = pool_used_mib(st, pool_id)
        free = pool["total_mib"] - used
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

    if op == "resize":
        new_size = body.get("size_mib")
        if not is_pos_int(new_size):
            return err_envelope(rid, op, "BAD_REQUEST",
                                "size_mib 必须是正整数 MiB", 400)
        old_size = vol["size_mib"]
        if new_size > old_size:
            others_used = pool_used_mib(st, vol["pool"], exclude_volume_id=vid)
            total = st["pools"][vol["pool"]]["total_mib"]
            if others_used + new_size > total:
                free = total - pool_used_mib(st, vol["pool"])
                return err_envelope(
                    rid, op, "INSUFFICIENT_CAPACITY",
                    f"池 {vol['pool']} 余量 {free} MiB，调容至 {new_size} MiB "
                    f"超出余量（当前 {old_size} MiB）", 409)
        vol["size_mib"] = new_size
        vol["version"] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": vol["pool"], "size_mib": new_size,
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
            "volume_id": vid, "pool": vol["pool"], "size_mib": vol["size_mib"],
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
            "volume_id": vid, "pool": vol["pool"], "size_mib": vol["size_mib"],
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
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": vol["pool"], "freed_mib": freed,
            "version": vol["version"], "host": None, "deleted": True,
        })

    return err_envelope(rid, op, "UNKNOWN_OP", f"未知操作: {op!r}", 400)


# --------------------------------------------------------------------------- #
# Journal 持久化与重放
# --------------------------------------------------------------------------- #

def open_journal():
    global JOURNAL_FH
    JOURNAL_FH = open(JOURNAL_PATH, "a", encoding="utf-8")


def append_journal(entry):
    line = json.dumps(entry, ensure_ascii=False, separators=(",", ":"))
    JOURNAL_FH.write(line + "\n")
    JOURNAL_FH.flush()
    os.fsync(JOURNAL_FH.fileno())


def reset_journal_file():
    global JOURNAL_FH
    try:
        JOURNAL_FH.close()
    except Exception:
        pass
    JOURNAL_FH = open(JOURNAL_PATH, "w", encoding="utf-8")
    JOURNAL_FH.flush()
    os.fsync(JOURNAL_FH.fileno())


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
                "fp": fingerprint(body), "status": status, "body": resp}
            STATE["seq"] = int(entry["seq"])
            STATE["entries"].append(entry)


# --------------------------------------------------------------------------- #
# HTTP 服务
# --------------------------------------------------------------------------- #

class Handler(BaseHTTPRequestHandler):
    server_version = f"StateDB/{NAME}"

    def log_message(self, fmt, *args):
        # 简洁日志，进入容器 docker logs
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
        self.wfile.write(data)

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
                with LOCK:
                    self.send_json(200, {
                        "ok": True, "service": "state-db", "name": NAME,
                        "seq": STATE["seq"],
                        "volumes": len(STATE["volumes"]),
                        "requests": len(STATE["requests"]),
                    })
                return
            if path == "/api/pools":
                with LOCK:
                    pools = []
                    for pid, p in STATE["pools"].items():
                        used = pool_used_mib(STATE, pid)
                        live = sum(1 for v in STATE["volumes"].values()
                                   if v["pool"] == pid and not v["deleted"])
                        deleted = sum(1 for v in STATE["volumes"].values()
                                      if v["pool"] == pid and v["deleted"])
                        pools.append({
                            "id": pid, "total_mib": p["total_mib"],
                            "used_mib": used, "free_mib": p["total_mib"] - used,
                            "live_count": live, "deleted_count": deleted,
                        })
                    pools.sort(key=lambda x: x["id"])
                self.send_json(200, {"ok": True, "pools": pools})
                return
            if path == "/api/volumes":
                include_deleted = qs.get("include_deleted", ["0"])[0] in (
                    "1", "true", "yes")
                with LOCK:
                    vols = [copy.deepcopy(v) for v in STATE["volumes"].values()
                            if include_deleted or not v["deleted"]]
                vols.sort(key=lambda v: v["id"])
                self.send_json(200, {"ok": True, "volumes": vols})
                return
            if path == "/api/state":
                with LOCK:
                    snap = {
                        "name": NAME,
                        "seq": STATE["seq"],
                        "pools": copy.deepcopy(STATE["pools"]),
                        "volumes": copy.deepcopy(STATE["volumes"]),
                        "next_volume_id": STATE["next_volume_id"],
                        "requests": copy.deepcopy(STATE["requests"]),
                    }
                self.send_json(200, {"ok": True, "state": snap})
                return
            if path == "/api/journal/meta":
                with LOCK:
                    self.send_json(200, {
                        "ok": True, "seq": STATE["seq"],
                        "entries": len(STATE["entries"])})
                return
            if path == "/api/journal":
                after = int(qs.get("after", ["0"])[0])
                limit = int(qs.get("limit", ["500"])[0])
                limit = max(1, min(limit, 2000))
                with LOCK:
                    items = [e for e in STATE["entries"] if e["seq"] > after]
                    page = items[:limit]
                    has_more = len(items) > limit
                    next_after = page[-1]["seq"] if page else after
                    self.send_json(200, {
                        "ok": True, "entries": copy.deepcopy(page),
                        "next_after": next_after, "has_more": has_more,
                        "total_after": len(items)})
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
        with LOCK:
            prior = STATE["requests"].get(rid)
            if prior is not None:
                if prior["fp"] == fp:
                    # 同号同参：原样返回首次回执（含当时的业务拒绝）
                    self.send_json(prior["status"], prior["body"])
                    return
                # 同号改参：冲突，且不覆盖原回执
                self.send_json(409, {
                    "ok": False, "request_id": rid, "op": op,
                    "error": {"code": "REQUEST_CONFLICT",
                              "message": "同一 request_id 携带了不同参数，"
                                         "请为新操作使用新的请求号"}})
                return

            status, resp = apply_command(STATE, body)
            STATE["requests"][rid] = {
                "fp": fp, "status": status, "body": resp}
            STATE["seq"] += 1
            entry = {"seq": STATE["seq"], "request": body}
            append_journal(entry)
            STATE["entries"].append(entry)
        self.send_json(status, resp)

    def handle_reset(self):
        with LOCK:
            reset_journal_file()
            fresh = initial_state()
            STATE["seq"] = fresh["seq"]
            STATE["pools"] = fresh["pools"]
            STATE["volumes"] = fresh["volumes"]
            STATE["next_volume_id"] = fresh["next_volume_id"]
            STATE["requests"] = fresh["requests"]
            STATE["entries"] = fresh["entries"]
        print(f"[state-db:{NAME}] state reset by admin", flush=True)
        self.send_json(200, {"ok": True, "name": NAME, "seq": 0})


def main():
    replay_journal()
    open_journal()
    print(f"[state-db:{NAME}] listening on {HOST}:{PORT} "
          f"data={DATA_DIR} pools={[p['id'] for p in POOLS_CONFIG]} "
          f"replayed_seq={STATE['seq']}", flush=True)
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True

    def _shutdown(signum, frame):
        # 每条提交均已 fsync，直接退出不丢状态
        os._exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    server.serve_forever()


if __name__ == "__main__":
    main()
