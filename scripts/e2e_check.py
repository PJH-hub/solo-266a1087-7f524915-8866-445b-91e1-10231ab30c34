#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
端到端验收驱动（仅标准库）。

两种运行方式：
  1) Docker Compose 栈（scripts/e2e-check.sh 会设置下列环境变量）：
       WORKBENCH_URL=http://127.0.0.1:8080
       STRESS_REPORT_URL=http://127.0.0.1:19090
       NEW_DB_URL=http://127.0.0.1:18082
       OLD_DB_URL=http://127.0.0.1:18081
       STOP_OLD_COMMAND="docker compose ... stop old-db"
  2) 本机直跑四进程（scripts/run-local.sh）：
       同上端口改为 18080/18081/18082/19090，并设置 OLD_PIDFILE 指向旧库 pid。

流程：等待压测产生回执 -> 网页 API 发起换库 -> 轮询到 done -> 停掉旧库容器/进程
-> 经工作台在新库上做完整版号流转与幂等/冲突/删除拒收序列 -> 压测运行中核对一次
-> 停压测 -> 最终核对 -> 直连新库独立重算不变量。任一断言失败即非零退出。
"""

import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

WORKBENCH_URL = os.environ.get("WORKBENCH_URL", "http://127.0.0.1:8080").rstrip("/")
STRESS_REPORT_URL = os.environ.get("STRESS_REPORT_URL",
                                   "http://127.0.0.1:19090").rstrip("/")
NEW_DB_URL = os.environ.get("NEW_DB_URL", "http://127.0.0.1:18082").rstrip("/")
OLD_DB_URL = os.environ.get("OLD_DB_URL", "http://127.0.0.1:18081").rstrip("/")
OLD_PIDFILE = os.environ.get("OLD_PIDFILE", "").strip()
STOP_OLD_COMMAND = os.environ.get("STOP_OLD_COMMAND", "").strip()

FAILURES = []
CHECKS = 0

# 验收脚本访问本机映射端口，绕过任何环境代理
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def check(cond, name, detail=""):
    global CHECKS
    CHECKS += 1
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail and not cond else ""),
          flush=True)
    if not cond:
        FAILURES.append(f"{name}: {detail}")


def http(method, url, body=None, timeout=30):
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with OPENER.open(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8")
            try:
                return resp.status, json.loads(text)
            except Exception:
                return resp.status, {"_raw": text}
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(text)
        except Exception:
            return exc.code, {"_raw": text}


def wait_for(url, path, predicate, timeout=90, interval=1.0, label=""):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, obj = http("GET", f"{url}{path}", timeout=8)
            last = (status, obj)
            if predicate(status, obj):
                return obj
        except Exception as exc:
            last = (0, str(exc))
        time.sleep(interval)
    raise AssertionError(f"等待 {label or path} 超时，最后状态={last!r}")


def wait_health(base, name, timeout=90):
    wait_for(base, "/api/health", lambda s, o: s == 200 and isinstance(o, dict)
             and o.get("ok"), timeout=timeout, label=name)
    print(f"[wait] {name} 健康", flush=True)


def stop_old_db():
    if OLD_PIDFILE:
        with open(OLD_PIDFILE) as fh:
            pid = int(fh.read().strip())
        print(f"[ops] 发送 SIGTERM 给旧状态库进程 pid={pid}", flush=True)
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                os.kill(pid, 0)
                time.sleep(0.3)
            except ProcessLookupError:
                print("[ops] 旧状态库进程已退出", flush=True)
                return
        raise AssertionError("旧状态库进程 20s 内未退出")
    if STOP_OLD_COMMAND:
        print(f"[ops] 执行停止旧库命令: {STOP_OLD_COMMAND}", flush=True)
        subprocess.run(STOP_OLD_COMMAND, shell=True, check=True, timeout=120)
        return
    print("[ops] 未配置 OLD_PIDFILE/STOP_OLD_COMMAND，跳过停旧库步骤", flush=True)


def main():
    t_start = time.time()
    print("=" * 78)
    print(f"E2E 验收开始  workbench={WORKBENCH_URL} stress={STRESS_REPORT_URL} "
          f"new={NEW_DB_URL} old={OLD_DB_URL}")
    print("=" * 78)

    # 1) 健康
    wait_health(WORKBENCH_URL, "workbench", timeout=60)
    wait_health(STRESS_REPORT_URL, "stress-report", timeout=60)
    wait_health(NEW_DB_URL, "new-db", timeout=60)
    wait_health(OLD_DB_URL, "old-db", timeout=60)

    # 2) 等压测产生足够回执（换库迁移有实质内容）
    def stress_has_backlog(_s, o):
        return isinstance(o, dict) and (o.get("stats") or {}).get("sends", 0) >= 150
    summ = wait_for(STRESS_REPORT_URL, "/api/summary", stress_has_backlog,
                    timeout=120, interval=1.5, label="压测回执>=150")
    print(f"[stress] 初始统计 sends={summ['stats']['sends']} "
          f"ok={summ['stats']['ok']}", flush=True)

    # 3) 发起换库并等待终态
    status, obj = http("POST", f"{WORKBENCH_URL}/api/switch/start",
                       {"target": "new"}, timeout=15)
    check(status == 200 and obj.get("ok"), "换库发起成功",
          f"status={status} body={obj}")

    sw = None
    deadline = time.time() + 240
    last_phase = None
    while time.time() < deadline:
        status, obj = http("GET", f"{WORKBENCH_URL}/api/switch", timeout=10)
        sw = obj.get("switch") if isinstance(obj, dict) else None
        if sw and sw.get("phase") != last_phase:
            print(f"[switch] phase={sw.get('phase')} "
                  f"progress={sw.get('replayed')}/{sw.get('total')} "
                  f"msg={sw.get('message')}", flush=True)
            last_phase = sw.get("phase")
        if sw and sw.get("status") in ("done", "failed", "cancelled"):
            break
        time.sleep(0.8)
    check(sw is not None and sw.get("status") == "done",
          "换库到达 done（旧库->新库，写不中断）",
          f"switch={sw}")
    check(sw and sw.get("replayed", 0) > 0, "迁移了历史请求记录",
          f"replayed={sw and sw.get('replayed')}")

    # 状态接口：活动库应为 new，且两个库都可达
    status, st = http("GET", f"{WORKBENCH_URL}/api/status", timeout=15)
    check(status == 200 and st.get("active") == "new",
          "工作台活动指针已切到新状态库", f"status={status} active={st.get('active') if isinstance(st,dict) else st}")
    check(st.get("dbs", {}).get("new", {}).get("reachable") is True,
          "新库健康可达")
    check(st.get("dbs", {}).get("old", {}).get("reachable") is True,
          "切换完成时旧库仍在运行（随后才停）")

    # 4) 停掉旧状态库容器/进程
    stop_old_db()
    time.sleep(1.5)

    # 5) 页面状态应显示旧库不可达，而活动新库照常服务
    def old_down_new_active(_s, o):
        return (isinstance(o, dict) and o.get("active") == "new"
                and o.get("active_reachable") is True
                and (o.get("dbs", {}).get("old", {}).get("reachable") is False))
    st2 = wait_for(WORKBENCH_URL, "/api/status", old_down_new_active,
                   timeout=25, interval=1.0, label="旧库停止后状态")
    check(True, "旧库已停且页面显示旧库不可达、活动新库正常")
    check(st2["dbs"]["new"]["reachable"] is True, "旧库停止后新库仍可达")

    # 直连新库确认其独立可用
    status, nhealth = http("GET", f"{NEW_DB_URL}/api/health", timeout=8)
    check(status == 200 and nhealth.get("ok") is True,
          "直连新状态库健康")

    # 6) 切库后完整业务序列（全部经工作台 -> 新库），带确定性断言
    ts = int(time.time())
    seq = 0

    def rid(tag):
        nonlocal seq
        seq += 1
        return f"e2e-{ts}-{tag}-{seq:03d}"

    def wwrite(body):
        return http("POST", f"{WORKBENCH_URL}/api/write", body, timeout=30)

    status, pools_obj = http("GET", f"{WORKBENCH_URL}/api/pools", timeout=10)
    pools = pools_obj.get("pools", []) if isinstance(pools_obj, dict) else []
    check(len(pools) >= 2, "活动库返回多池", f"pools={pools}")
    chosen = max(pools, key=lambda p: p.get("free_mib", 0))
    pool_id = chosen["id"]
    free = int(chosen["free_mib"])
    create_size = 64 if free >= 64 else max(1, free // 2)
    print(f"[e2e] 选用池 {pool_id}（余量 {free} MiB），建卷 {create_size} MiB",
          flush=True)

    r1 = {"request_id": rid("create1"), "op": "create",
          "pool": pool_id, "size_mib": create_size}
    status, resp1 = wwrite(r1)
    check(status == 200 and resp1.get("ok"), "切库后建卷成功（版号 1）",
          f"status={status} resp={resp1}")
    rc1 = (resp1 or {}).get("receipt", {})
    vid = rc1.get("volume_id")
    check(rc1.get("version") == 1 and isinstance(vid, int),
          "新卷版号=1 且获得全局卷号", f"receipt={rc1}")

    # 同号同参重送 -> 原回执
    status, resp1b = wwrite(r1)
    check(status == 200 and resp1b == resp1,
          "旧/新请求号同号同参返回原回执（幂等）",
          f"status={status} equal={resp1b == resp1}")

    # 同号改参 -> 冲突
    r1c = dict(r1)
    r1c["size_mib"] = int(r1["size_mib"]) + 64
    status, resp1c = wwrite(r1c)
    code = (resp1c or {}).get("error", {}).get("code")
    check(status == 409 and code == "REQUEST_CONFLICT",
          "同号改参报 REQUEST_CONFLICT", f"status={status} code={code}")

    # 调容（缩小，不占额外余量）版号 1->2
    new_size = max(1, create_size // 2)
    r2 = {"request_id": rid("resize"), "op": "resize", "volume_id": vid,
          "version": 1, "size_mib": new_size}
    status, resp2 = wwrite(r2)
    rc2 = (resp2 or {}).get("receipt", {})
    check(status == 200 and rc2.get("version") == 2
          and rc2.get("size_mib") == new_size,
          "凭版号 1 调容成功并递增到版号 2", f"resp={resp2}")

    # 绑定主机 版号 2->3
    host = f"e2e-host-{ts}"
    r3 = {"request_id": rid("bind"), "op": "bind", "volume_id": vid,
          "version": 2, "host": host}
    status, resp3 = wwrite(r3)
    rc3 = (resp3 or {}).get("receipt", {})
    check(status == 200 and rc3.get("version") == 3 and rc3.get("host") == host,
          "凭版号 2 独占绑定主机并递增到版号 3", f"resp={resp3}")

    # 已绑卷禁绑他机
    r3b = {"request_id": rid("bind-other"), "op": "bind", "volume_id": vid,
           "version": 3, "host": f"{host}-other"}
    status, resp3b = wwrite(r3b)
    code = (resp3b or {}).get("error", {}).get("code")
    check(status == 409 and code == "VOLUME_BOUND",
          "已绑卷绑定他机被拒 VOLUME_BOUND", f"status={status} code={code}")

    # 已绑卷禁删
    r4d = {"request_id": rid("delete-bound"), "op": "delete",
           "volume_id": vid, "version": 3}
    status, resp4d = wwrite(r4d)
    code = (resp4d or {}).get("error", {}).get("code")
    check(status == 409 and code == "VOLUME_BOUND_DELETE_FORBIDDEN",
          "已绑卷删除被拒", f"status={status} code={code}")

    # 过期版号解绑 -> VERSION_CONFLICT（用 v3 请求但当前已是 v3？
    # 注意：上面绑定成功后当前版号正是 3，所以这里先正常解绑到 v4，再测旧版号）
    r4 = {"request_id": rid("unbind"), "op": "unbind", "volume_id": vid,
          "version": 3}
    status, resp4 = wwrite(r4)
    rc4 = (resp4 or {}).get("receipt", {})
    check(status == 200 and rc4.get("version") == 4 and rc4.get("host") is None,
          "凭版号 3 解绑成功并递增到版号 4", f"resp={resp4}")

    r4stale = {"request_id": rid("unbind-stale"), "op": "unbind",
               "volume_id": vid, "version": 3}
    status, resp4s = wwrite(r4stale)
    code = (resp4s or {}).get("error", {}).get("code")
    check(status == 409 and code == "VERSION_CONFLICT",
          "过期版号操作报 VERSION_CONFLICT", f"status={status} code={code}")

    # 未绑卷凭当前版号 4 删除 -> 退回容量
    r5 = {"request_id": rid("delete"), "op": "delete", "volume_id": vid,
          "version": 4}
    status, resp5 = wwrite(r5)
    rc5 = (resp5 or {}).get("receipt", {})
    check(status == 200 and rc5.get("deleted") is True
          and rc5.get("freed_mib") == new_size,
          "未绑卷凭版号 4 删除并退回池容量", f"resp={resp5}")

    # 删除重送 -> 原删除回执
    status, resp5b = wwrite(r5)
    check(status == 200 and resp5b == resp5, "删除请求重送返原回执")

    # 删除后拒收后续改动
    r6 = {"request_id": rid("resize-deleted"), "op": "resize",
          "volume_id": vid, "version": 4, "size_mib": 1}
    status, resp6 = wwrite(r6)
    code = (resp6 or {}).get("error", {}).get("code")
    check(status == 409 and code == "VOLUME_DELETED",
          "已删卷后续改动被拒收 VOLUME_DELETED", f"status={status} code={code}")

    # 再建一卷，证明删除释放的容量可复用、卷号继续递增不重复
    r7 = {"request_id": rid("create2"), "op": "create",
          "pool": pool_id, "size_mib": max(1, new_size)}
    status, resp7 = wwrite(r7)
    rc7 = (resp7 or {}).get("receipt", {})
    check(status == 200 and isinstance(rc7.get("volume_id"), int)
          and rc7["volume_id"] > vid,
          "删后容量可复用且新卷号严格递增不重", f"resp={resp7}")
    vid2 = rc7["volume_id"]
    # 清理第二卷：解绑态直接删
    r8 = {"request_id": rid("delete2"), "op": "delete",
          "volume_id": vid2, "version": 1}
    status, resp8 = wwrite(r8)
    check(status == 200 and (resp8 or {}).get("ok") is True,
          "第二卷清理删除成功", f"resp={resp8}")

    # 7) 压测仍在并发时，运行网页同款核对
    print("[verify] 压测运行中执行 /api/verify …", flush=True)
    status, verify1 = http("GET", f"{WORKBENCH_URL}/api/verify", timeout=60)
    check(status == 200 and isinstance(verify1, dict) and verify1.get("ok"),
          "运行中核对：库内状态与压测回执一致、无 mismatch",
          f"mismatches={len(verify1.get('mismatches', [])) if isinstance(verify1,dict) else verify1}")
    if isinstance(verify1, dict) and verify1.get("mismatches"):
        for m in verify1["mismatches"][:10]:
            print("    MISMATCH:", json.dumps(m, ensure_ascii=False)[:600],
                  flush=True)
    if isinstance(verify1, dict):
        print(f"[verify1] counts={json.dumps(verify1.get('counts'), ensure_ascii=False)}",
              flush=True)
        print(f"[verify1] invariants={json.dumps(verify1.get('invariants'), ensure_ascii=False)[:900]}",
              flush=True)

    # 8) 停止压测并等待收尾
    status, _ = http("POST", f"{STRESS_REPORT_URL}/api/control",
                     {"action": "stop"}, timeout=10)
    check(status == 200, "已通知压测端停止")
    try:
        wait_for(STRESS_REPORT_URL, "/api/summary",
                 lambda s, o: isinstance(o, dict) and o.get("running") is False,
                 timeout=50, interval=1.5, label="压测收尾")
        check(True, "压测负载已优雅停止")
    except AssertionError as exc:
        check(False, "压测负载优雅停止", str(exc))

    time.sleep(2)

    # 9) 最终核对
    print("[verify] 最终 /api/verify …", flush=True)
    status, verify2 = http("GET", f"{WORKBENCH_URL}/api/verify", timeout=60)
    check(status == 200 and isinstance(verify2, dict) and verify2.get("ok"),
          "最终核对全部一致（含切库前旧请求号迁移后的回执）",
          f"mismatches={len(verify2.get('mismatches', [])) if isinstance(verify2,dict) else verify2}")
    if isinstance(verify2, dict) and verify2.get("mismatches"):
        for m in verify2["mismatches"][:20]:
            print("    MISMATCH:", json.dumps(m, ensure_ascii=False)[:800],
                  flush=True)

    # 10) 直连新库独立重算不变量 + 抽样旧请求号
    status, st_resp = http("GET", f"{NEW_DB_URL}/api/state", timeout=20)
    check(status == 200 and isinstance(st_resp, dict), "直连新库取状态")
    snap = (st_resp or {}).get("state", {})
    bad = []
    for pid, p in snap.get("pools", {}).items():
        used = sum(int(v["size_mib"]) for v in snap.get("volumes", {}).values()
                   if v.get("pool") == pid and not v.get("deleted"))
        if used > int(p["total_mib"]):
            bad.append(f"pool {pid} used {used} > total {p['total_mib']}")
    ids = sorted(int(v["id"]) for v in snap.get("volumes", {}).values())
    nxt = int(snap.get("next_volume_id", 1))
    if ids != list(range(1, nxt)):
        bad.append(f"volume id sequence broken: len={len(ids)} next={nxt}")
    check(not bad, "新库内各池已用=未删卷之和且不超总额、卷号 1..N 连续唯一",
          "; ".join(bad))

    status, report = http("GET", f"{STRESS_REPORT_URL}/api/report", timeout=30)
    records = (report or {}).get("records", [])
    sample_rids = []
    for rec in records:
        if rec.get("kind") == "op" and rec.get("rid") and rec["rid"] not in sample_rids:
            sample_rids.append(rec["rid"])
        if len(sample_rids) >= 20:
            break
    req_map = snap.get("requests", {})
    missing = [r for r in sample_rids if r not in req_map]
    check(not missing, "抽样 20 个压测旧请求号在新库请求日志中仍有效",
          f"missing={missing}")

    # 已删卷不重现：本脚本删除的 vid/vid2 必须仍为 deleted 墓碑
    vmap = snap.get("volumes", {})
    check(vmap.get(str(vid), {}).get("deleted") is True,
          f"本脚本删除的卷 #{vid} 在新库中保持已删除（不重现）")
    check(vmap.get(str(vid2), {}).get("deleted") is True,
          f"本脚本删除的卷 #{vid2} 在新库中保持已删除")

    elapsed = time.time() - t_start
    print("=" * 78)
    print(f"E2E 完成：{CHECKS - len(FAILURES)}/{CHECKS} 项断言通过，"
          f"用时 {elapsed:.1f}s")
    if FAILURES:
        print("失败项：")
        for f in FAILURES:
            print("  -", f)
        print("RESULT: FAIL")
        sys.exit(1)
    print("RESULT: PASS  ✅  换库不停写、旧库停机后续流转、幂等/冲突/版号/"
          "容量不变量/回执核对全部成立")
    print("=" * 78)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print(f"RESULT: ERROR {exc}")
        sys.exit(2)
