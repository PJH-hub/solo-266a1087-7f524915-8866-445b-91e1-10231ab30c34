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
  后台执行：预检新库健康 → 重置新库 → **按 2000 条一页批量拉取旧库 journal，
  经新库 `/api/admin/import` 以原 seq/原请求体整批导入（整批一次 fsync、
  引擎幂等）** → 并发追平 → 在**切换屏障**内等待在途写完成、做最后排空、
  比对双方紧凑状态摘要（`/api/digest`：seq/池总额/增量聚合/全部卷/
  请求指纹与回执哈希）→ 原子切换活动指针并持久化。新库不可达、迁移出错或
  中途 `POST /api/switch/cancel`（在预检后、每页后、切指针前各检查点生效），
  活动库始终是旧库。
- **不停写且不排队**：写分发与最终切换之间是一把极短的 **CutoverBarrier**
  （在途计数 + cutting 标志）：普通写**完全并发**转发，不再用一把大锁包住
  整个 HTTP 转发；只有最终切指针的百毫秒级窗口内新写在入口等待，切换后
  立即路由到新库。状态库侧用**组提交 journal 写线程**把并发写合并成批
  一次 `flush+fsync`，写处理线程在本批落盘后才回执——高吞吐且“已回执即
  持久化”；池已用/计数为增量维护的 O(1) 聚合，不再随卷数增长做全量扫描。
- **状态/核对快路径**：`/api/status` 由后台探测线程每秒维护双库可达性、
  EMA 延迟、seq 与活动池摘要缓存，接口本身毫秒级返回，停库/慢库探测不会
  拖慢状态接口；`/api/verify` 改走紧凑协议（压测端 `/api/records/compact`
  的请求/回执哈希 + 状态库 `/api/requests/lookup` 指纹索引 +
  `/api/invariants` 独立重算），并在跨切换窗口对“另一代库”做缺失兜底
  查找，从结构上消除跨切库并发核对的误报缺失；千级/万级记录下仍可在 1s 内
  返回且零不一致。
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
- `GET /api/journal?after=<seq>&limit=<n>`（响应含 `head_seq`）、`/api/journal/meta`
- `GET /api/digest` — 紧凑业务状态摘要（换库切前比对）
- `GET /api/invariants` — 池增量聚合 + 紧凑卷列表 + 卷号连续性
- `POST /api/requests/lookup` `{"rids":[...]}` — 批量取 `{fp,status,rfp}` 核对索引
- `POST /api/write`
- `POST /api/admin/reset`（换库前重置目标新库）
- `POST /api/admin/import` `{"entries":[{"seq":n,"request":{...}},...]}`
  （换库批量导入：保留 seq/原请求，整批一次 fsync）

压测端另提供 `GET /api/records/compact`（核对用紧凑记录：rid/kind/op/status/code/fp/rfp），
完整回执仍在 `GET /api/report`。

错误码：`BAD_JSON` / `BAD_REQUEST` / `UNKNOWN_OP` / `REQUEST_CONFLICT`(409) /
`INSUFFICIENT_CAPACITY`(409) / `VOLUME_NOT_FOUND`(404) / `VERSION_CONFLICT`(409) /
`VOLUME_BOUND`(409) / `NOT_BOUND`(409) / `VOLUME_BOUND_DELETE_FORBIDDEN`(409) /
`VOLUME_DELETED`(409)。

## 换库协议为什么不丢写、不重号

1. 状态库每条**首次生效**的写命令都以单调连续 `seq` 追加到 `journal.log`
   （每行 JSON）。JournalWriter 单写线程做**组提交**：把一个很短合并窗口内
   的并发提交拼成一批，一次 `write + flush + fsync`；每个写处理线程等待本批
   落盘事件后才向客户端回执。因此“已回执”的写一定已 fsync；`kill -9` 后
   挂原数据卷重启，启动时确定性重放 journal 即可重建池容量、墓碑、递增卷号
   与全部幂等回执（重放不重复落盘）。
2. 迁移从旧库 journal `after=0` 按 2000 条/页批量拉取，经新库
   `POST /api/admin/import` 导入：条目保留原 `seq` 与**原始 request_id/参数**，
   新库复用同一领域引擎与幂等回执登记，整批只 fsync 一次；相同命令序列产生
   完全相同的卷号、版号、容量与回执。换库前先 `reset` 新库（会读完并截断
   journal、重置聚合），因此可重复发起；分页拉取失败可重试，导入失败即判
   换库失败并留旧。
3. 迁移进度 `replayed` 始终等于已连续导入的最大 seq，`total` 取每页响应的
   `head_seq`（旧库当时的实时 head，单调上界），因此**迁移数永不超过实时
   总数**；完成时二者相等（`done` 时统一置为最终 seq）。
4. 追平阶段允许与在线写并发；最终切换持有工作台 **CutoverBarrier**：先置
   cutting 并等待所有在途写转发完成（这些写均已在旧库组提交落盘），新到写
   在入口短暂等待；屏障内做最后一轮 journal 排空（此时旧库经工作台的写已
   冻结），随后比对双方 `/api/digest`（覆盖 seq、池总额、增量聚合、全部卷
   字段、`next_volume_id` 与 `{request_id: [请求指纹, 状态码, 回执哈希]}`），
   一致才在屏障内原子写 `active.json` 并切指针；不一致即中止留旧。屏障临界区
   通常只有百毫秒级，排队写随后路由到新库。
5. 写分发在屏障槽内读取活动指针，切换前后的写分别落到旧/新且边界清晰；
   工作台到状态库使用 keep-alive 连接池（TCP_NODELAY），写转发对传输层
   故障还用同一原始请求体幂等重试一次；压测端对 502/503/504 与传输错误同样
   用同一请求号重试，进一步兜底。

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

交付沙箱中**没有 Docker 守护进程**（`docker` 二进制不存在、无 root），因此使用
与容器内**完全相同的三份 Python 源码**，按 `scripts/run-local.sh` 的四进程拓扑
（旧库 18081 / 新库 18082 / 工作台 18080 / 压测报告 19090，启动前先健康检查
对齐 Compose 的 `depends_on: service_healthy`）完成验证。该沙箱可见 6 核但
cgroup `cpu.max=200000/100000`（配额约 2 核），以下耗时均为该受限环境实测。

**功能验收（最终代码）**

- `bash scripts/run-local.sh` → `scripts/e2e_check.py`：**34/34 断言通过，
  全程 6.6s**（含 12 worker 压测、换库、停旧库、切库后完整业务序列、两次
  `/api/verify`、直连新库不变量与抽样旧请求号）。运行中与最终核对均零
  mismatch：重送逐字段一致、改参探测全部 `REQUEST_CONFLICT`、传输最终失败 0、
  5xx 0；卷号连续唯一，脚本删除的卷保持墓碑不重现。
- 韧性/持久化专项编排（45/45 通过）：
  - 对**活动旧库** `kill -9` 后用原数据目录重启：journal 重放 seq=6，6 条
    生命周期请求（含删除回执）经工作台同号重送回执逐字段相同，墓碑/存活卷/
    递增卷号（下一号 3）全部保留；
  - 新库 `kill -9` 不可达：`/api/switch` 快速 `failed`，活动指针仍为 old，
    写请求照常 200；重启新库后可再次换库；
  - 旧库 20016 条记录时发起换库并立即取消：`cancelled`、活动仍为 old、可写；
    再次发起换库 **2.49s 完成 20017 条迁移**，新旧 `/api/digest` 完全一致；
  - 切换后对**活动新库** `kill -9` 并原卷重启：seq=20019 不丢，新建/删除
    同号重送回执一致，墓碑 #5008 保留，卷号序列完好，后续写继续（#5009）。
- 换库性能/SLO 并发场景（12 worker 不停写 + 3~4 个并发 `/api/verify` 循环 +
  status/pools/write 探针）：
  - 旧库约 1.24 万条、后台持续写入时换库 **2.07s 到 done（≤3s）**，进度采样
    52 次无一次 `replayed>total`，完成时 12447/12447 相等；
  - 同一轮：`/api/status` 最大 170ms、`/api/pools` 最大 313ms、单笔写
    最大 458ms，**全部 ≤0.5s 且零失败**；47 次并发 `/api/verify` 全部 ok、
    最大 773ms；停旧库后单次 `/api/verify` 491ms、零不一致
    （15431 条压测记录、14486 条回执匹配、945 个冲突探测全对）。
  - 2 万条规模的非探针压力下换库 2.49s（见上）。
- 24 路并发 × 6000 笔混合提交的同机对比（同一驱动、全新栈、同一 2 核配额
  沙箱）：git HEAD 原版代码约 **16.6s / 361 ops/s（p50 60ms）**；本版经
  工作台约 **6.8s / 877 ops/s（p50 26ms，最大 83ms，零失败/零回执不一致）**；
  状态库直连约 5.4s / 1103 ops/s。原版的三处扩展性瓶颈——工作台一把大锁
  串行化全部写转发、状态库在全局锁内逐笔 fsync、每次容量判定全量扫描卷
  （O(N²)，数千卷+墓碑后显著劣化）——均已消除；在核数更多的 Docker 宿主上
  并发收益会进一步放大。交付的 `stress/client.py` 亦支持
  `STRESS_WORKERS=24 STRESS_TOTAL_OPS=6000` 固定笔数模式（实测 24×3000
  约 2.8s、客户端均延 ~18ms，零错误）。
- 前端 `app.js` 通过 `node --check`；静态页/JS/CSS 由工作台正确托管，目录
  穿越返回 404；三份 Python 与 `scripts/e2e_check.py` 均通过
  `py_compile`，shell 脚本通过 `bash -n`。
- Docker 路径：`docker-compose.yml` 四服务/健康检查/数据卷/端口变量保持不变，
  仅为 stress 增加 `TOTAL_OPS` 透传；三个 Dockerfile 仍只 COPY 单文件、
  基础镜像 `python:3.11-slim`、运行期零 pip/零外部服务依赖。当前沙箱无
  Docker 守护进程，未能在此执行 `docker compose up`，但 `run-local.sh`
  以**相同源码**完成了等价四进程验收；在有 Docker 的环境执行
  `bash scripts/e2e-check.sh` 即可复现 34 项断言。

### 历史基线记录（优化前，保留参考）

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
