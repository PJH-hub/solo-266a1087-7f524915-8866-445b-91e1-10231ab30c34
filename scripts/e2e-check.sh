#!/usr/bin/env bash
# Docker Compose 栈的端到端验收：
#   构建并启动四容器 -> 跑压测 -> 网页 API 发起换库 -> 停止 old-db 容器
#   -> 新库上续做管卷序列 -> 核对库内状态与压测回执。
# 用法：bash scripts/e2e-check.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if ! command -v docker >/dev/null 2>&1; then
  echo "ERROR: 未找到 docker；无 Docker 环境可改用 scripts/run-local.sh（本机直跑同一份代码）" >&2
  exit 3
fi

COMPOSE="${COMPOSE:-docker compose}"

echo "==> [1/5] 清理上次验收栈（含数据卷）并重新构建启动"
$COMPOSE down -v --remove-orphans >/dev/null 2>&1 || true
$COMPOSE up -d --build

WB_PORT="${WORKBENCH_HOST_PORT:-8080}"
STRESS_PORT="${STRESS_HOST_PORT:-19090}"
NEW_PORT="${NEW_DB_HOST_PORT:-18082}"
OLD_PORT="${OLD_DB_HOST_PORT:-18081}"

echo "==> [2/5] 等待工作台健康（宿主端口 ${WB_PORT}）"
for i in $(seq 1 90); do
  if curl -fsS --max-time 3 "http://127.0.0.1:${WB_PORT}/api/health" >/dev/null 2>&1; then
    echo "workbench healthy"; break
  fi
  sleep 2
  [ "$i" = "90" ] && { echo "workbench 启动超时" >&2; $COMPOSE logs --tail=80 workbench; exit 4; }
done

export WORKBENCH_URL="${WORKBENCH_URL:-http://127.0.0.1:${WB_PORT}}"
export STRESS_REPORT_URL="${STRESS_REPORT_URL:-http://127.0.0.1:${STRESS_PORT}}"
export NEW_DB_URL="${NEW_DB_URL:-http://127.0.0.1:${NEW_PORT}}"
export OLD_DB_URL="${OLD_DB_URL:-http://127.0.0.1:${OLD_PORT}}"
export STOP_OLD_COMMAND="${STOP_OLD_COMMAND:-$COMPOSE -f $ROOT/docker-compose.yml stop old-db}"

echo "==> [3/5] 执行 E2E 驱动（含换库与停旧库）"
python3 "$ROOT/scripts/e2e_check.py"

echo "==> [4/5] 当前容器状态"
$COMPOSE ps

echo "==> [5/5] 完成。栈仍在运行，可打开 http://localhost:8080 查看；"
echo "       清理：$COMPOSE down -v"
