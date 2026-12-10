#!/usr/bin/env bash
# 无 Docker 环境时的等价验证：用系统 Python 直接启动四个服务进程
# （与容器内完全相同的 server.py / client.py），再跑 scripts/e2e_check.py。
# 端口可用环境变量覆盖：WB_PORT / OLD_PORT / NEW_PORT / STRESS_PORT。
# 启动顺序与 docker-compose 的 depends_on: service_healthy 对齐：
# 先起两个状态库与工作台，健康检查通过后才启动压测端，避免启动竞态。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_DIR="${RUN_DIR:-/tmp/storage-local-e2e}"
WB_PORT="${WB_PORT:-18080}"
OLD_PORT="${OLD_PORT:-18081}"
NEW_PORT="${NEW_PORT:-18082}"
STRESS_PORT="${STRESS_PORT:-19090}"
WORKERS="${WORKERS:-12}"
DURATION_SEC="${DURATION_SEC:-240}"
TOTAL_OPS="${TOTAL_OPS:-0}"

rm -rf "$RUN_DIR"
mkdir -p "$RUN_DIR/data-old" "$RUN_DIR/data-new" "$RUN_DIR/data-wb" "$RUN_DIR/logs"

PIDS=()
cleanup() {
  echo "[run-local] 清理进程…"
  for p in "${PIDS[@]:-}"; do
    [ -n "$p" ] && kill "$p" 2>/dev/null || true
  done
  sleep 1
  for p in "${PIDS[@]:-}"; do
    [ -n "$p" ] && kill -9 "$p" 2>/dev/null || true
  done
}
trap cleanup EXIT

start() { # name pidfile -- command...
  local name="$1" pidfile="$2"; shift 2
  "$@" >"$RUN_DIR/logs/$name.log" 2>&1 &
  local pid=$!
  echo "$pid" >"$pidfile"
  PIDS+=("$pid")
  echo "[run-local] started $name pid=$pid log=$RUN_DIR/logs/$name.log"
}

wait_health() { # url name
  local url="$1" name="$2" i
  for i in $(seq 1 120); do
    if curl -fsS --noproxy '*' --max-time 3 "$url/api/health" >/dev/null 2>&1; then
      echo "[run-local] $name 健康 ($url)"
      return 0
    fi
    sleep 0.5
  done
  echo "[run-local] ERROR: $name 健康检查超时 ($url)" >&2
  tail -40 "$RUN_DIR/logs/$name.log" 2>/dev/null || true
  return 1
}

POOLS='[{"id":"pool-ssd","total_mib":16384},{"id":"pool-hdd","total_mib":32768},{"id":"pool-nvme","total_mib":8192}]'

STATE_DB_NAME=old STATE_DB_PORT="$OLD_PORT" STATE_DATA_DIR="$RUN_DIR/data-old" \
  STATE_POOLS="$POOLS" \
  start old-db "$RUN_DIR/old.pid" python3 "$ROOT/services/state-db/server.py"

STATE_DB_NAME=new STATE_DB_PORT="$NEW_PORT" STATE_DATA_DIR="$RUN_DIR/data-new" \
  STATE_POOLS="$POOLS" \
  start new-db "$RUN_DIR/new.pid" python3 "$ROOT/services/state-db/server.py"

WORKBENCH_PORT="$WB_PORT" WORKBENCH_DATA_DIR="$RUN_DIR/data-wb" \
  OLD_DB_URL="http://127.0.0.1:$OLD_PORT" \
  NEW_DB_URL="http://127.0.0.1:$NEW_PORT" \
  STRESS_REPORT_URL="http://127.0.0.1:$STRESS_PORT" \
  start workbench "$RUN_DIR/wb.pid" python3 "$ROOT/services/workbench/server.py"

# 与 Compose 一致：后端与工作台健康后才放行压测负载
wait_health "http://127.0.0.1:$OLD_PORT" old-db
wait_health "http://127.0.0.1:$NEW_PORT" new-db
wait_health "http://127.0.0.1:$WB_PORT" workbench

WORKBENCH_URL="http://127.0.0.1:$WB_PORT" REPORT_PORT="$STRESS_PORT" \
  WORKERS="$WORKERS" DURATION_SEC="$DURATION_SEC" TOTAL_OPS="$TOTAL_OPS" \
  STRESS_POOLS='["pool-ssd","pool-hdd","pool-nvme"]' \
  start stress "$RUN_DIR/stress.pid" python3 "$ROOT/services/stress/client.py"
wait_health "http://127.0.0.1:$STRESS_PORT" stress

export WORKBENCH_URL="http://127.0.0.1:$WB_PORT"
export STRESS_REPORT_URL="http://127.0.0.1:$STRESS_PORT"
export NEW_DB_URL="http://127.0.0.1:$NEW_PORT"
export OLD_DB_URL="http://127.0.0.1:$OLD_PORT"
export OLD_PIDFILE="$RUN_DIR/old.pid"

python3 -u "$ROOT/scripts/e2e_check.py"

echo "[run-local] E2E 驱动通过；日志位于 $RUN_DIR/logs（脚本退出后自动清理进程）"
