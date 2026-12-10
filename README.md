# 存储集群多池 LUN 容量与主机绑定 · 不停写更换后端状态库工作台

一套可通过 **Docker Compose 一键启动**的完整演示/验收系统，包含四个互相独立、
均可离线启动的容器：

| 容器 / 服务 | 目录 | 职责 | 宿主端口（默认） |
| --- | --- | --- | --- |
| `workbench` 网页工作台 | `services/workbench/` | 网页 UI、管卷 API 代理、在线换库编排、延迟展示、回执核对 | `8080` |
| `old-db` 旧状态库 | `services/state-db/` | 初始活动后端：多池容量、卷、版号、绑定、请求号回执日志（append-only journal） | `18081` |
| `new-db` 新状态库 | `services/state-db/` | 换库目标，与旧库同一份代码、独立数据卷，初始为空 | `18082` |
| `stress` 并发压测端 | `services/stress/` | 12 线程混跑建卷/调容/绑解/删卷/重送/冲突探测，并提供确认回执报告服务 | `19090` |

> 所有服务**仅使用 Python 3 标准库**，镜像构建不需要 pip、运行期不访问任何外部服务；
> 基础镜像为 `python:3.11-slim`。

## 需求与实现对照

- **四容器独立、起初用旧库**：Compose 四个服务各自构建/启动；工作台 `active.json`
  默认 `old`，所有写请求转发旧库。
- **写操作均带请求号**：`POST /api/write` 体必含 `request_id` 与 `op`。
  - 同号同参（参数规范化指纹一致）→ 原样返回首次回执（含首次的业务拒绝）；
  - 同号改参 → `409 REQUEST_CONFLICT`，不覆盖原回执。
- **按池申请正整数 MiB**：`create {pool, size_mib}`；卷号为**全局从 1 起递增**
  （`next_volume_id` 只增不复用），新卷版号 `1`；超池余量返回
  `409 INSUFFICIENT_CAPACITY` 且**不分配卷号**。
- **凭当前版号流转**：`resize` / `bind` / `unbind` 必须带 `version`，
  版本不符返回 `409 VERSION_CONFLICT`；成功后版号 +1。
  - 调容扩容受池余量约束，缩容总是允许并释放容量；
  - `bind` 为独占：卷已绑定（无论哪台主机）返回 `409 VOLUME_BOUND`；
  - 已绑卷 `delete` 返回 `409 VOLUME_BOUND_DELETE_FORBIDDEN`，须先解绑；
  - `delete` 仅对未绑卷且版号匹配时成功：标记删除、按卷大小退回池容量；
    之后任何改动返回 `409 VOLUME_DELETED`。
- **并发压测混跑**：压测端按 worker 自持卷板，并发执行全部操作类型，
  含同号原样重送（客户端自检回执逐字段一致）与同号改参冲突探测；
  传输抖动用**同一请求号**重试。报告服务留存每条已确认回执。
- **网页发起换库、失败留旧**：工作台 `POST /api/switch/start {"target":"new"}`
  后台执行：预检新库健康 → 重置新库 → 分页拉取旧库 journal，用**原始请求体**
  经新库 `/api/write` 重放（天然幂等）→ 追平 → 在**写闸门**内最后排空、
  比对新旧状态指纹 → 原子切换活动指针并持久化。新库不可达、迁移出错或
  中途 `POST /api/switch/cancel`，活动库始终是旧库（已专项验证）。
- **不停写**：工作台用一把写闸门串行化“转发写”与“最终切换”；切换瞬间排队的写
  在切换后路由到新库，客户端只感受到极短延迟，不会收到系统错误。
- **停掉旧库容器后**：`docker compose stop old-db`；页面状态显示旧库不可达、
  活动库仍为新库且延迟正常；此后建/调/绑/解/删继续在新库上按新版号流转；
  迁移是确定性全量重放，已删卷保持墓碑不重现，全部旧请求号（含其回执）在新库有效。
- **网页能力**：管卷（建卷表单、行内调容/绑定/解绑/删除、池与已删过滤）、
  活动库与双库耗时（EMA + 探测值）、换库阶段进度与日志、三池容量条与卷明细、
  压测端实时统计；“立即核对”调用 `/api/verify`：先取压测回执快照再取活动库状态，
  逐条比对请求指纹与 HTTP 状态/响应体，并独立重算
  “各池已用 = 未删卷之和 ≤ 总额”、卷号 `1..N` 连续唯一、删除墓碑一致性等不变量。

## 快速开始（Docker Compose）

```bash
cd /workspace
docker compose up -d --build
```

- 工作台：<http://localhost:8080>
- 压测报告摘要：<http://localhost:19090/api/summary>；完整回执：<http://localhost:19090/api/report>
- 旧库直连调试：<http://localhost:18081/api/pools>；新库：<http://localhost:18082/api/pools>
- 压测默认 12 worker、运行 600 秒（`STRESS_WORKERS` / `STRESS_DURATION_SEC` 可调），
  启动后立即混跑；报告服务在负载结束后仍保留。

在网页上点击 **“发起换库（切换到新状态库）”**，观察进度条与日志；
看到“切换完成”后执行：

```bash
docker compose stop old-db        # 模拟停掉旧状态库容器
# 页面顶部旧库变红“不可达/已停止”，活动库徽章变为新状态库；继续在页面管卷即可
curl -s http://localhost:8080/api/verify | python3 -m json.tool
```

清理：`docker compose down -v`（删除数据卷，恢复全新状态）。

### 一键端到端验收脚本

```bash
bash scripts/e2e-check.sh
```

该脚本会 `docker compose up -d --build`，然后驱动 `scripts/e2e_check.py` 完成：
等待压测回执 → API 发起换库并等待 `done` → `docker compose stop old-db` →
经工作台在新库执行完整幂等/冲突/版号/绑定/删除序列 → 压测运行中核对 →
停压测 → 最终核对 → 直连新库重算不变量。全部 34 项断言通过时打印
`RESULT: PASS`，否则非零退出并列出失败项。

端口冲突时可用环境变量覆盖宿主端口：
`WORKBENCH_HOST_PORT`、`OLD_DB_HOST_PORT`、`NEW_DB_HOST_PORT`、`STRESS_HOST_PORT`
（`scripts/e2e-check.sh` 会自动读取）。

## 无 Docker 环境的等价本地验证

本仓库代码零第三方依赖，在装有 Python 3.11+ 的机器上可直接同构启动四个进程：

```bash
bash scripts/run-local.sh
```

它在 `/tmp/storage-local-e2e/` 下分别启动旧库(18081)、新库(18082)、
工作台(18080)、压测端(19090)，设置 `OLD_PIDFILE` 让验收驱动在换库后
`SIGTERM` 旧库进程（等价于 `docker compose stop old-db`），结束后自动清理。
日志在 `/tmp/storage-local-e2e/logs/`。

## HTTP API 摘要

### 工作台（同源给网页与压测使用）

- `GET  /api/health` — 工作台存活与当前活动库
- `GET  /api/status` — 活动指针、双库可达性/延迟/seq、池摘要、换库状态
- `POST /api/write` — 写命令透传到活动库（状态码与响应体原样返回）
- `GET  /api/pools`、`GET /api/volumes?include_deleted=1`、`GET /api/state`
- `POST /api/switch/start` `{"target":"new"}`
- `POST /api/switch/cancel`
- `GET  /api/switch`
- `GET  /api/stress/summary` — 压测统计摘要
- `GET  /api/verify` — 库内状态 × 压测确认回执核对 + 不变量

### 状态库（旧/新同构，容器内网 8080）

- `GET /api/health`、`/api/pools`、`/api/volumes`、`/api/state`
- `GET /api/journal?after=<seq>&limit=<n>`、`/api/journal/meta`
- `POST /api/write`
- `POST /api/admin/reset`（换库前重置目标新库）

错误码：`BAD_JSON` / `BAD_REQUEST` / `UNKNOWN_OP` / `REQUEST_CONFLICT`(409) /
`INSUFFICIENT_CAPACITY`(409) / `VOLUME_NOT_FOUND`(404) / `VERSION_CONFLICT`(409) /
`VOLUME_BOUND`(409) / `NOT_BOUND`(409) / `VOLUME_BOUND_DELETE_FORBIDDEN`(409) /
`VOLUME_DELETED`(409)。

## 换库协议为什么不丢写、不重号

1. 状态库每条**首次生效**的写命令都以单调 `seq` 追加到 `journal.log`
   （每行 JSON，`flush + fsync`），重启时确定性重放重建；请求回执日志也在状态中。
2. 迁移从旧库 journal `after=0` 全量分页重放到新库（每次换库先 `reset` 新库，
   因此可重复发起）。重放使用原始 `request_id` 与原始参数：新库幂等逻辑保证
   相同命令序列产生完全相同的卷号、版号、容量与回执；重复重放某页也安全。
3. 追平阶段允许与在线写并发；最终切换持有工作台全局写闸门：
   闸门内做最后一轮 journal 排空（此后没有任何写能提交到旧库）、
   比对双方 `{seq,pools,volumes,next_volume_id,requests}` 的 SHA-256 指纹，
   一致才把活动指针切到新库并原子写 `data/active.json`；不一致即中止留旧。
4. 写分发在同一闸门内读取活动指针，所以切换前后的写分别落到旧/新且边界清晰；
   压测端对传输错误用同号重试，进一步兜底。

## 目录结构

```
/workspace
├── docker-compose.yml            # 四服务编排、健康检查、数据卷、端口/参数
├── README.md
├── .dockerignore
├── scripts/
│   ├── e2e_check.py              # 34 项断言的端到端验收驱动（纯标准库）
│   ├── e2e-check.sh              # Docker Compose 版验收入口
│   └── run-local.sh              # 无 Docker 时四进程等价验证
└── services/
    ├── state-db/
    │   ├── Dockerfile
    │   └── server.py             # 权威状态库：领域引擎 + journal + HTTP
    ├── workbench/
    │   ├── Dockerfile
    │   └── server.py             # 工作台 API、换库编排、核对
    │   └── static/              # index.html / app.js / styles.css
    └── stress/
        ├── Dockerfile
        └── client.py            # 并发压测 worker + 回执报告服务
```

## 验证记录

在交付环境（无 Docker 守护进程、无 root/用户命名空间）中，使用与容器内
**完全相同的三份 Python 源码**以四进程方式完成：

- `scripts/run-local.sh` → `e2e_check.py`：**34/34 断言通过**。
  一次典型运行中压测产生 1768 条回执记录（12 worker），换库迁移 531 条 journal
  后停掉旧库进程；运行中与停止压测后两次 `/api/verify` 均零 mismatch：
  1675 条 op/重送回执逐字段匹配、208 条重送全部一致、93 个改参冲突探测全部符合
  `REQUEST_CONFLICT`、传输最终失败 0、5xx 0；三池已用分别为
  15808/16384、13488/32768、7840/8192 MiB，均等于未删卷之和且不超总额；
  卷号 `1..386` 连续唯一，已删卷保持墓碑。
- 换库韧性专项（4000 条历史）：新库不可达→`failed` 且留旧可写；
  迁移中取消→`cancelled` 且留旧可写；再次发起→`done`，4000+ 旧请求号与
  取消后请求全部在新库、回执一致。
- `docker compose config`（Compose v2.29.7）渲染校验通过，端口/变量插值正确；
  前端 `app.js` 通过 `node --check`。
