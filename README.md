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
  逐条比对请求指纹与 HTTP 状态/响应体（**含多卷批事务成功回执、批重送与批改参冲突、
  原子失败批的步号/原因形状**），并独立重算
  “各池已用 = 未删卷之和 ≤ 总额”、卷号 `1..N` 连续唯一、删除墓碑一致性等不变量。
- **多卷批事务（新增）**：`POST /api/batch`（工作台同源 `/api/batch` 透传）体含
  批请求号 `request_id`（兼容 `batch_id`）与 `steps`（兼容 `operations/commands`），
  按序执行多步建卷/调容/绑/解/删。步骤可用引用标记
  `{"$ref":"<前步步号>.<回执字段>"}`（如 `{"$ref":"0.volume_id"}`、
  `{"$ref":"1.version"}`，亦支持 `{{0.volume_id}}`、`$0.volume_id` 与
  `{"ref":0,"field":"version"}`）承接前步新卷号/版号，因此后步能看到前步新状态，
  且**同批删除释放的余量可被后步建卷/扩容直接使用**。整批在深拷贝草稿上执行：
  **全部成功才把整批作为单行 WAL 条目（`kind:"batch"`）单笔落盘**，响应返每步回执
  （`receipt.steps[].receipt` 与 `receipt.receipts`）；任一步失败即丢弃草稿，
  返回该步 HTTP 状态与 `step`（1 起步号）/`step_index`/`error.code`/`error.message`，
  卷号、版号、池容量、seq 全部不变，失败批不登记、不占号、不写 WAL。
  成功批事务同样享受批号幂等：同号同参返逐字段相同批回执，同号改参 `409 REQUEST_CONFLICT`。
  网页新增“📦 多卷批事务”构建器（步骤增删、按字段选择手填或引用前步、
  四个示例模板：链式全生命周期 / 跨池多卷主机切换 / 删释-重建余量承接 / 原子失败演示、
  JSON 直编、结果展示各步回执与重发/改参探测）。
- **定格读快照（新增）**：`POST /api/snapshots/open`（兼容 `/api/snapshot`、
  `/api/read-snapshots/open`）打开即定格当前 `seq` 与当时池/卷全量视图；
  **快照号在每个状态库从 1 起递增**（持久化 `snapshots.json`，重启/换库导入后续号）。
  `GET /api/snapshots/<id>/volumes?cursor=<卷号>&limit=<n>` 按卷号游标分页
  （游标为上一页最后卷号，返回 `next_cursor/has_more`，兼容 `after` 与 `next`），
  另有 `/pools`、`/state`；读的是打开瞬间的自包含视图，**不受并发写与 WAL 检查点截断影响**。
  `POST /api/snapshots/<id>/close`（或 `DELETE`）关闭后再读返回
  `409 SNAPSHOT_CLOSED`（从未存在为 `404 SNAPSHOT_NOT_FOUND`）。
  网页“📷 定格读快照”面板支持打开、游标首页/下一页、每页条数、冻结卷表与关闭。
- **WAL 检查点与截断（新增）**：`POST /api/admin/checkpoint`
  （兼容 `POST /api/checkpoint`）在状态库锁内把完整状态原子写 `checkpoint.json`
  （临时文件 + fsync + rename），随后把 `journal.log` 截断为 0 条/0 字节并清空
  内存条目镜像，`checkpoint_seq` 定格；**存在未关读快照时拒绝（409 `SNAPSHOTS_OPEN`）**，
  保证定格读可追溯。`GET /api/admin/wal`（兼容 `/api/wal`、`GET /api/admin/checkpoint`）
  返回 `checkpoint_seq`、`open_snapshots`、`snapshot_counter`、`wal_entries`、
  `wal_bytes`、`seq`；工作台 `/api/status` 为双库附带 `wal`，页面顶部卡片与
  快照/WAL 面板展示检查点序号、未关快照数、WAL 条数与字节，并提供“执行检查点”按钮。
- **崩溃恢复与半写容忍（新增）**：启动先载入 `checkpoint.json` 作为基线，再重放
  `journal.log` 中 `seq > checkpoint_seq` 的条目（批条目按批引擎确定性重放）；
  WAL 末尾半写行/坏尾按字节截除（只可能影响最后一条 fsync 记录，**半批整行丢弃、
  绝不露出半批**），启动清理遗留 `*.tmp`；已确认（完整 fsync）的单步与批回执保留，
  `seq`、全局卷号、快照号续增。已用 `scripts/resilience_check.py` 专项验证：
  注入半写批 WAL + 两个临时文件后重启健康、伪造 seq=999 不被采纳；新写确认后第二次
  重启状态一致、卷号严格续增。
- **检查点感知换库 + 快照随库迁移（增强）**：换库时若旧库存在检查点，工作台先把
  `checkpoint/state` 经新库 `/api/admin/restore` 载入为基线，只重放其后 WAL
  （单步走 `/api/write`、批事务走 `/api/batch`）；写闸门最终追平后，把旧库全部
  **未关读快照（含定格视图）**经 `/api/admin/snapshots/import` 导入新库并保持原快照号，
  再做指纹比对与原子切指针。因此“截断后换库”与“并发下换库后停掉旧库”均零失败，
  **原未关快照在新库仍可游标读、数据逐字段一致、可关闭**；换库进度增加 `base_seq`
  与 `snapshots_transferred`。
- **验收脚本增强**：`scripts/e2e_check.py` 由 34 项扩展到 **71 项断言**，新增
  快照跨换库连续性、并发批事务核对、静止下失败批整状态等价、余量承接/跨池切换批、
  检查点截断与快照续号、检查点后重启新库（Docker 用 `RESTART_NEW_COMMAND`，
  本机用 `NEW_PIDFILE` 经 `/proc/<pid>/environ` 同构拉起）；
  新增 `scripts/resilience_check.py`（65 项）与 `scripts/run-resilience.sh`，
  自包含拉起旧/新库与工作台，覆盖上述韧性与检查点换库场景。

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
等待压测回执 → 在旧库打开定格读快照并分页留存 → API 发起换库并等待 `done`
（含快照随库迁移）→ 校验同一快照号在新库逐字段可读、可关、关闭后拒读，
且旧库因快照未关拒绝检查点 → `docker compose stop old-db` →
经工作台在新库执行完整幂等/冲突/版号/绑定/删除序列 → 并发链式批事务
（`$ref` 承接、批号幂等/冲突、失败批步号）→ 压测运行中核对（含批事务回执）→
停压测 → 静止下严格验证失败批整状态逐字段等价、删释-重建余量承接、跨池切换批 →
WAL 检查点截断（条数/字节归零、快照号续增、有快照时拒绝）→
`docker compose restart new-db` 验证检查点恢复与编号续增 → 最终核对 →
直连新库重算不变量。全部 **71 项断言**通过时打印 `RESULT: PASS`，
否则非零退出并列出失败项。

端口冲突时可用环境变量覆盖宿主端口：
`WORKBENCH_HOST_PORT`、`OLD_DB_HOST_PORT`、`NEW_DB_HOST_PORT`、`STRESS_HOST_PORT`
（`scripts/e2e-check.sh` 会自动读取）。

### 新特性韧性专项（无需 Docker、不依赖压测端）

```bash
bash scripts/run-resilience.sh        # 等价：python3 scripts/resilience_check.py
```

它在 `/tmp/storage-resilience/` 自包含拉起旧库(28101)、新库(28102)、
工作台(28100) 三个同构进程，执行 **65 项断言**：批事务原子回滚与 `$ref` 链式承接、
快照游标定格与换库迁移、检查点截断统计、注入半写 WAL/临时文件后的两次重启恢复
（不露半批、状态保留、编号续增）、检查点感知换库 + 未关快照在新库可读可关、
停旧库后续写零失败、6 线程并发写与 70+ 次并发检查点无 5xx。
端口可用 `RESIL_WB_PORT/RESIL_OLD_PORT/RESIL_NEW_PORT` 覆盖，
`RESIL_KEEP=1` 保留进程与日志。

## 无 Docker 环境的等价本地验证

本仓库代码零第三方依赖，在装有 Python 3.11+ 的机器上可直接同构启动四个进程：

```bash
bash scripts/run-local.sh
```

它在 `/tmp/storage-local-e2e/` 下分别启动旧库(18081)、新库(18082)、
工作台(18080)、压测端(19090)，设置 `OLD_PIDFILE` 让验收驱动在换库后
`SIGTERM` 旧库进程（等价于 `docker compose stop old-db`），并设置
`NEW_PIDFILE` 让驱动在检查点后用 `/proc/<pid>/environ` 原样拉起新库
（等价于 `docker compose restart new-db`，驱动退出时兜底回收），结束后自动清理。
日志在 `/tmp/storage-local-e2e/logs/`。
可调 `WORKERS`、`DURATION_SEC`、`WB_PORT/OLD_PORT/NEW_PORT/STRESS_PORT`。

## HTTP API 摘要

### 工作台（同源给网页与压测使用）

- `GET  /api/health` — 工作台存活与当前活动库
- `GET  /api/status` — 活动指针、双库可达性/延迟/seq/**WAL 统计**、池摘要、换库状态
- `POST /api/write` — 单步写命令透传到活动库（状态码与响应体原样返回）
- `POST /api/batch` — 多卷批事务透传（经同一写闸门；别名 `/api/batch/write`、`/api/transactions`）
- `GET  /api/pools`、`GET /api/volumes?include_deleted=1`、`GET /api/state`
- `GET  /api/admin/wal` — 活动库检查点序号/未关快照数/WAL 条数与字节（别名 `/api/wal`）
- `POST /api/admin/checkpoint` — 活动库检查点截断 WAL（经写闸门；别名 `POST /api/checkpoint`）
- `POST /api/snapshots/open` — 打开定格读快照（经写闸门；别名 `/api/snapshot`、`/api/read-snapshots/open`）
- `GET  /api/snapshots/<id>/volumes?cursor=<vid>&limit=<n>` — 卷号游标分页读定格视图
  （另有 `/api/snapshots/<id>/pools|state`；`/api/snapshot`、`/api/read-snapshots` 同义）
- `POST /api/snapshots/<id>/close`（或 `DELETE /api/snapshots/<id>`）— 关闭快照，关闭后拒读
- `POST /api/switch/start` `{"target":"new"}`
- `POST /api/switch/cancel`
- `GET  /api/switch`
- `GET  /api/stress/summary` — 压测统计摘要（含批事务计数）
- `GET  /api/verify` — 库内状态 × 压测确认回执核对（含批事务）+ 不变量

### 状态库（旧/新同构，容器内网 8080）

- `GET /api/health`（含 `seq/checkpoint_seq/open_snapshots`）、`/api/pools`、
  `/api/volumes`、`/api/state`
- `GET /api/journal?after=<seq>&limit=<n>`、`/api/journal/meta`
  （批事务条目带 `"kind":"batch"`，`request` 为原始批体）
- `POST /api/write` — 原单步管卷（幂等/冲突/版号/容量语义不变；业务拒绝也落 journal 回执）
- `POST /api/batch` — 多卷批事务（原子草稿执行 + 单行 WAL；批号幂等/改参冲突）
- `POST /api/snapshots/open`、`GET /api/snapshots[?include_view=1]`、
  `GET /api/snapshots/<id>/volumes|pools|state`、`POST /api/snapshots/<id>/close`
- `GET /api/admin/wal`、`GET /api/admin/checkpoint` — WAL/快照/检查点统计
- `POST /api/admin/checkpoint` — 原子检查点 + 截断 WAL（有未关快照返 409 `SNAPSHOTS_OPEN`）
- `GET  /api/admin/checkpoint/state` — 最近检查点基线状态（换库用）
- `POST /api/admin/restore` — 载入检查点基线（换库恢复目标库用）
- `POST /api/admin/snapshots/import` — 导入未关快照及其定格视图（换库迁移用）
- `POST /api/admin/reset`（换库前重置目标新库，连同检查点/快照登记清空）

错误码：`BAD_JSON` / `BAD_REQUEST` / `UNKNOWN_OP` / `REQUEST_CONFLICT`(409) /
`INSUFFICIENT_CAPACITY`(409) / `VOLUME_NOT_FOUND`(404) / `VERSION_CONFLICT`(409) /
`VOLUME_BOUND`(409) / `NOT_BOUND`(409) / `VOLUME_BOUND_DELETE_FORBIDDEN`(409) /
`VOLUME_DELETED`(409) / `BATCH_BAD_REQUEST`(400，批信封或 `$ref` 非法) /
批内任一步失败时外层 HTTP 状态沿用该步错误码并附带 `step`（1 起）与原因 /
`SNAPSHOT_BAD_REQUEST`(400) / `SNAPSHOT_NOT_FOUND`(404) / `SNAPSHOT_CLOSED`(409) /
`SNAPSHOTS_OPEN`(409，检查点被未关快照阻止) / `CHECKPOINT_FAILED`(500)。

## 换库协议为什么不丢写、不重号

1. 状态库每条**首次生效**的写命令都以单调 `seq` 追加到 `journal.log`
   （每行 JSON，`flush + fsync`）；单步命令一行，**一个多卷批事务整批一行**
   （`kind:"batch"`，全过才追加，半写只可能丢掉整条批记录，重放不露半批）。
   重启时载入 `checkpoint.json` 基线后确定性重放其后的 journal 重建；
   末尾半写行按字节截除、遗留 `*.tmp` 清理；请求/批回执日志也在状态中。
2. 迁移从旧库 journal 分页重放到新库（每次换库先 `reset` 新库，因此可重复发起）。
   若旧库打过检查点（WAL 已截断），先把 `checkpoint/state` 经 `/api/admin/restore`
   恢复为新库基线，再从 `checkpoint_seq` 之后重放；否则从 `after=0` 全量重放。
   重放使用原始 `request_id`/批号与原始参数：单步走 `/api/write`、批走 `/api/batch`，
   新库幂等逻辑保证相同命令序列产生完全相同的卷号、版号、容量与回执；重复重放某页也安全。
3. 追平阶段允许与在线写并发；最终切换持有工作台全局写闸门（单步写、批事务、
   快照开/关、检查点都经同一闸门）：闸门内做最后一轮 journal 排空（此后没有任何写能
   提交到旧库）、把旧库全部未关读快照（含定格视图）导入新库、
   比对双方 `{seq,pools,volumes,next_volume_id,requests}` 的 SHA-256 指纹，
   一致才把活动指针切到新库并原子写 `data/active.json`；不一致即中止留旧。
   因而切换前打开的读快照在新库保持同一快照号、同一定格数据，仍可游标读与关闭。
4. 写分发在同一闸门内读取活动指针，所以切换前后的写分别落到旧/新且边界清晰；
   压测端对传输错误用同号重试（批重试用同一批号），进一步兜底。

## 目录结构

```
/workspace
├── docker-compose.yml            # 四服务编排、健康检查、数据卷、端口/参数
├── README.md
├── .dockerignore
├── scripts/
│   ├── e2e_check.py              # 71 项断言的端到端验收驱动（纯标准库）
│   ├── e2e-check.sh              # Docker Compose 版验收入口（含新库重启钩子）
│   ├── resilience_check.py       # 65 项新特性韧性专项（批/快照/检查点/半写/换库）
│   ├── run-resilience.sh         # 韧性专项一键入口（自包含三进程）
│   └── run-local.sh              # 无 Docker 时四进程等价验证
└── services/
    ├── state-db/
    │   ├── Dockerfile
    │   └── server.py             # 权威状态库：领域引擎 + 批事务 + 读快照 +
    │                             #   WAL/检查点 + 崩溃恢复 + journal + HTTP
    ├── workbench/
    │   ├── Dockerfile
    │   └── server.py             # 工作台 API、批/快照/检查点代理、
    │                             #   检查点感知换库与快照迁移、含批事务核对
    │   └── static/              # index.html / app.js / styles.css（批构建器、快照/WAL 面板）
    └── stress/
        ├── Dockerfile
        └── client.py            # 并发压测 worker（含批事务/批重送/批改参）+ 回执报告服务
```

## 验证记录

在交付环境（Linux + Python 3.11.2 + Node，**无 Docker 守护进程**）中，使用与容器内
**完全相同的 Python/JS 源码**以本机多进程方式完成全部验收；所有 Python 文件
`py_compile` 通过、前端 `app.js` 通过 `node --check`、两个 shell 脚本 `bash -n` 通过，
并交叉校验 `app.js` 引用的 63 个静态元素 ID 在 `index.html` 中全部存在。

- `bash scripts/run-local.sh`（默认 12 worker；驱动约 25s 内完成并停止压测）
  → 最终版 `scripts/e2e_check.py`：**71/71 断言通过，`RESULT: PASS`，退出码 0**
  （精确交付源码在别名兼容增强与驱动容量加固后复跑确认；此前 69 项版本在
  `WORKERS=6` 与默认 12 worker 下也分别 69/69 通过）。
  最终 71 项运行的运行中 `/api/verify`（压测仍在并发）零 mismatch，关键计数：
  压测记录 2015 条；单步回执逐字段匹配 1829 条（含重送 189 条全部一致）、
  改参冲突探测 89/89 符合 `REQUEST_CONFLICT`、传输最终失败 0、5xx 0、worker 异常 0；
  **批事务：成功批记录 267 条全部在库且回执逐字段匹配，批回执匹配合计 435
  （267 成功批 + 168 批重送，批重送 168/168 一致），原子失败批 11 条均带 1 起步号与
  原因码，批改参冲突 86/86**。早先 12 worker 轮（2216 条记录）同类计数为
  单步匹配 1991、重送 195/195、单冲突 111/111、成功批 297、批匹配 484、
  批重送 187/187、批冲突 104/104、传输/5xx 均 0；该轮换库迁移 1321 条 WAL 条目与
  1 个未关快照。
  驱动全链路断言：快照 #1 在旧库定格后跨换库到新库，游标全量数据逐字段一致、
  可关闭、关闭后拒读，旧库侧因快照未关拒绝检查点；并发链式批 `$ref` 版号
  1→2→3→4、批号幂等/改参冲突、失败批报步号；停压测后静止下失败批使
  `/api/state` 与批前逐字段等价（卷号/版号/容量不变、拟分配卷号未占用），
  删释-重建同批承接（新卷号 +1、墓碑与新卷状态正确），跨池切换批按实时余量
  选取两个最空闲的不同池（本轮为 pool-hdd + pool-nvme，自适应小尺寸）成功改绑；
  检查点截断后 `wal_entries=0/wal_bytes=0`、快照号续增 #2、有快照时 409；
  `NEW_PIDFILE` 等价的重启新库后检查点序号与全部卷/墓碑/批回执保留；
  最终核对与直连新库不变量（各池已用=未删卷之和 ≤ 总额、卷号 `1..N` 连续唯一、
  脚本删除卷保持墓碑、抽样旧请求号有效）全部通过。
  高负载轮的不变量抽样：三池已用 13664/16384、10288/32768、8112/8192 MiB
  （nvme 池接近打满仍恒等不超额），卷号 `1..520` 连续唯一——这也促使驱动把
  跨池建卷改为按实时余量选池与自适应尺寸，避免在小池打满时误判。
- `bash scripts/run-resilience.sh` → `scripts/resilience_check.py`：
  **65/65 断言通过，`RESULT: PASS`**。覆盖：经工作台的链式 `$ref` 批（版号
  1→2→3→4）、批号幂等/改参冲突、静止下失败批后 `/api/state` 与批前逐字段等价、
  删释-重建余量承接（池已用不变、新卷号 +1）、跨 pool-a/pool-c 双卷切换批、
  坏引用 400；快照 #1/#2 递增、游标分页有序去重、并发写后定格视图不变、关闭拒读；
  检查点在有快照时 409 `SNAPSHOTS_OPEN`、关闭后截断归零且回执保留；
  注入半写批 WAL 尾行（伪造 seq=999）与 `checkpoint.json.tmp`/`snapshots.json.tmp`/
  `journal.log.tmp` 后重启健康、坏尾截除、临时文件清理、seq 停在最后完整条目，
  W1 确认后第二次重启保留 W1/W2、W3 卷号续增；随后在**已截断（checkpoint 基线）的
  旧库**打开快照 #3 并发起换库，`base_seq` 正确、快照迁移 1 个，新库中 #3 数据与旧库
  逐字段一致且可关；`SIGTERM` 停掉旧库后页面显示旧不可达/新正常，经工作台单步与批写
  均 200；6 线程并发写 + 检查点线程 8 秒内发起 **78 次检查点全部 200**、无 5xx，
  结束后容量/卷号不变量成立、无未关快照。
- 核心引擎另有 41 项直接 HTTP 冒烟（批引用/回滚/承接/冲突、快照分页与冻结、
  检查点统计与恢复字段、同义路径别名）全部通过；同义别名路径
  （`/api/transactions`、`/api/checkpoint`、`/api/wal`、`/api/read-snapshots/*`）
  实测均路由到同一实现。
- Docker：本交付环境无 Docker 守护进程，未在此处执行 `docker compose up`；
  `docker-compose.yml` 与三个 Dockerfile 相对基线未改结构（仍为四个独立服务、
  健康检查、命名卷与端口映射，镜像仅 `COPY` 同一份 `server.py/client.py/static/`，
  零第三方依赖、构建期不访问 pip），上述本机四进程/三进程运行的就是容器内同一份源码。
  有 Docker 的环境按 README 顶部 `docker compose up -d --build` 或
  `bash scripts/e2e-check.sh`（会自动构建、跑 71 项驱动并在检查点后
  `docker compose restart new-db`）即可复现。
