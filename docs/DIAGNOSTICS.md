# 配送日报请求诊断：实现说明、实测结果与未完成项

日期：2026-12-02
范围：在既有 FastAPI + PostgreSQL + 固定 2 连接池的配送日报服务上，新增
**按请求编号的状态诊断与 PostgreSQL 实测锁阻塞链**能力。

---

## 1. 需求与交付对照

| 任务要求 | 实现 | 验证 |
| --- | --- | --- |
| 日报查询可带请求编号 | `GET /reports/daily` 新增 `request_id` 查询参数与 `X-Request-ID` 头；都不传时服务端生成 `req-<hex>` 并在响应 `request_id` 返回 | 自测 [0] 6 项 PASS；`/docs` OpenAPI 含该参数 |
| 诊断 API 按编号返回 等连接/运行中/等数据库锁/已结束 | `GET /diagnostics/requests/{id}`（另有简写 `/diagnostics/{id}`）返回四态码 `waiting_connection` / `running` / `waiting_lock` / `finished` 与中文标签 | 54 项诊断自测全部 PASS |
| 保留最近 100 条结束记录 | `RequestRegistry` 用 `deque(maxlen=100)` 存结束记录（含失败），活动请求另存字典；`GET /diagnostics/requests` 可列表 | 连发 105 条，恰保留最新 100 条（`ret-005..ret-104`），最旧 5 条 404 |
| 等锁时返回 PostgreSQL 实测阻塞链，列出各级阻塞会话号 | `LockChainSampler` 实时查 `pg_stat_activity` / `pg_locks` / `pg_blocking_pids()`，BFS 逐级展开，输出 `levels`（每级 PID 列表）与 `blocking_chain`（每节点 PID、角色、等待事件、锁模式、查询文本、application_name） | 真实 psql `LOCK TABLE waybills` 场景：level0=`[630]`（日报后端），level1=`[702]`（psql 持锁会话）；与 psql 直查 `pg_blocking_pids={702}` 一致 |
| 两条日报连接都在用时也能诊断 | 诊断采样使用**独立的第三条数据库连接**（`LockChainSampler` 自持），不经过 size=2 的报告池 | 两条日报请求同时阻塞时 `/debug/pool` `checked_out=2`，两个诊断请求均 200 返回锁链 |
| 采样期间连接归还/被下一条日报借走/重连，锁等待仍属于原请求 | 受理后借到连接时把**物理后端 PID 复制进请求记录**，诊断只按该不可变 PID 采样；每连接 `SET application_name='daily-report req=<id>'` 作第二锚点；结束记录不再按旧 PID 实时采样（PID 可能已复用），只返回在途最后一次锁链快照；采样返回后复检记录是否已结束 | 换手实验：R4 借到 R1/R2 用过的同一 PID 并在新锁 L2 下等待；诊断已结束的 R1 仍返回原锁链（L1 pid 817），不含 L2 pid 832。重连实验：`fail=true` 后 conn#2 旧 PID 812 被关闭、同逻辑槽重开为新 PID 838，失败记录仍绑定 812 |
| 数据库采样失败时提示诊断暂不可用，日报照常处理 | 采样异常经一次重连重试后包装为 `DiagnosticsUnavailable`；端点返回 HTTP 200、`diagnostics_available:false` 与中文提示“数据库采样失败，诊断暂不可用……”；报告路径不依赖采样器；新增 `DIAG_DATABASE_URL` 可让采样器指向独立库 | 另起 8001 实例（`DIAG_DATABASE_URL` 指向死端口 5599）：普通日报 200；运行中诊断返回不可用提示；3s 延时日报仍 200；结束后诊断正常返回 finished |
| 用现有 Docker Compose 启动，在 /docs 带编号查日报并发起诊断，可用 psql 锁运单表演示 | `docker-compose.yml` / `Dockerfile` 无需改动：新模块都在 `app/` 内，随 `COPY app ./app` 进入镜像，无新增依赖；`/docs` 返回 200 且分组“日报查询 / 请求诊断” | 见第 3 节操作步骤；本沙箱无 Docker daemon，改用等价本地栈完成实测（见 4.1 诚实说明） |
| 收尾核对改动、自测排队/锁等待/连接换手、写明实现与结果和未完成项 | 新增 `scripts/selftest_diagnostics.py`（54 断言），原 `scripts/selftest.py` 保持 37 断言全绿；本报告 | 见第 4、5 节 |

---

## 2. 实现内容

### 2.1 新增模块

| 文件 | 职责 |
| --- | --- |
| `app/diagnostics.py`（新，296 行） | 请求编号登记表 `RequestRegistry` 与 `RequestRecord`：四态常量与中文标签；活动请求字典 + `deque(maxlen=100)` 结束环；FIFO 队列位置；记录的序列化（`summary` / `detail`）；重复活动编号异常 |
| `app/lockchain.py`（新，273 行） | `LockChainSampler`：独占一条 psycopg 异步连接（与报告池隔离、带 `asyncio.Lock` 串行化）、失败重连一次、`sample_request(pid)` 返回实测锁链；`DiagnosticsUnavailable` |
| `app/main.py`（改，389 行） |  lifespan 中创建 registry/sampler（采样器初始连接失败不阻断启动）；`/reports/daily` 接入编号与生命周期回调；新增 `GET /diagnostics/requests`、`GET /diagnostics/requests/{id}`、别名 `GET /diagnostics/{id}` 与统一 `_diagnose_by_id` / `_build_diagnostic_payload`；`ReportOut` 增加 `request_id`；版本号 1.1.0，OpenAPI 描述更新 |
| `app/pool.py`（改，240 行） | `PooledConnection` 增加 `application_name` 字段与 `mark_request_marker(request_id)`（`SET application_name`，用 `psycopg.sql.Literal` 安全拼接）；`snapshot()` 带出该标记 |
| `app/service.py`（改，104 行） | `run_report` 增加 `request_id/record/registry` 参数；借到连接后先打后端标记、再 `registry.mark_running(record, pc)`，把 `conn_no` 与 `backend_pid` 绑定进记录 |
| `scripts/selftest_diagnostics.py`（新，661 行） | 仅用标准库的端到端诊断自测；自动发现 `psql` 驱动真实表锁；含可选 psycopg 采样失败单元检查 |
| `README.md`（改） | 接口表、诊断快速示例、目录结构、两套自测说明 |
| `docs/DIAGNOSTICS.md`（本文件，新） | 实现/实测/未完成项 |

`docker-compose.yml`、`Dockerfile`、`requirements.txt`、`app/calibers.py`、
`app/db.py`、`app/__init__.py`、`scripts/selftest.py` 均未改动。

### 2.2 诊断 API 契约

`GET /diagnostics/requests/{request_id}` 返回（节选）：

```json
{
  "request_id": "demo-lock-1",
  "status": "waiting_lock",
  "status_label": "等数据库锁",
  "phase 由服务端按实测给出": "...",
  "site_code": "SHA",
  "caliber_version": 20,
  "created_at": "...", "started_at": "...", "finished_at": null,
  "connection": {"conn_no": 2, "backend_pid": 630},
  "queue_position": null,
  "application_name": "daily-report req=demo-lock-1",
  "diagnostics_available": true,
  "sampling": {"target_pid": 630, "target_exists": true,
               "wait_event_type": "Lock", "wait_event": "relation",
               "sampled_at": "..."},
  "lock_wait": {
    "waiting_pid": 630,
    "wait_event_type": "Lock", "wait_event": "relation",
    "blocking_pids": [702],
    "levels": [{"level": 0, "pids": [630]}, {"level": 1, "pids": [702]}],
    "blocking_chain": [ { "...每个会话的实测详情..." } ]
  }
}
```

状态判定规则：

1. 记录不存在（或编号已被 100 条环淘汰）→ HTTP 404 + 中文提示；
2. `phase=waiting_connection`（已受理、未借到连接，`backend_pid=None`）→
   `waiting_connection`，带 `queue_position`（按受理序号的 FIFO 位置）；
3. 已借连接 → 用记录里**固化的 PID** 实时采样：
   - PG 显示该后端 `wait_event_type='Lock'` 或存在未授予 `pg_locks` 行 →
     `waiting_lock`，附带锁链；同时把样本存档到记录；
   - 否则 → `running`，附本次采样的 wait event；
4. 请求结束（成功/失败）→ `finished`，带 `outcome`、`duration_ms`、
   `error`/`report` 摘要；若在途观察到过锁等待，返回
   `lock_wait_source="archived_during_request"` 的原快照；
5. 采样抛错 → HTTP 200 + `diagnostics_available=false` +
   `message="数据库采样失败，诊断暂不可用；日报查询仍在正常处理，请稍后重试诊断。"`。

`GET /diagnostics/requests?limit=100` 返回 `counts`
（active/waiting_connection/running/waiting_lock/finished_kept/
finished_retention=100）、`active[]` 与 `finished_recent[]`（最新在前）。

编号规则：`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`；非法格式 FastAPI 直接 422。
同一编号已有**活动**请求时返回 409；编号只存在于结束环时允许复用（覆盖旧记录），
便于固定 demo 编号反复演示。

### 2.3 阻塞链构造（PostgreSQL 实测，非推测）

对目标 PID 逐层执行：

- `pg_stat_activity`：`state / wait_event_type / wait_event / query /
  application_name / usename / query_start 年龄`；
- `pg_locks`：该会话全部锁的 `locktype / relation::regclass / mode /
  granted / waitstart`，用于区分“在等哪把锁”和“持有哪把锁”；
- `SELECT pg_blocking_pids(%s)`：PostgreSQL 锁管理器给出的直接阻塞者
  （已正确处理锁模式冲突与等待队列）。

BFS 从目标 PID（level 0）出发，把每个节点的直接阻塞者作为下一层，
去重并设 8 层上限；输出 `levels[].pids` 即“各级阻塞会话号”。
实测验证过两种形态：

- 演示场景（单个 psql `LOCK TABLE ... ACCESS EXCLUSIVE`）：
  日报 `AccessShareLock` 等待 ← psql 持 `AccessExclusiveLock`，两级链；
- 复杂队列（探针 `/tmp/diagtest/drivers/probe_chain.py`，3 个会话）：
  发现 `pg_blocking_pids(W2)=[L,W1]`（后来的排他锁请求同时被持锁者和
  先到的共享锁等待者阻塞），BFS 去重后正确分层，说明通用逻辑不只支持单阻塞者。

### 2.4 为什么换手后锁等待仍属于原请求（核心正确性）

朴素做法是诊断时按 `conn_no` 去池里查“当前 backend_pid”再采样——连接归还、
被下一条日报借走（同一物理后端 PID 复用）或 `fail=true` 触发同槽重连
（同 `conn_no`、新 PID）后，就会把新请求的锁等待算到旧请求头上。本实现：

1. **PID 在借连接瞬间固化进记录**：`registry.mark_running(record, pc)`
   复制 `pc.backend_pid`，之后记录不再与池对象联动；
2. **后端标记**：同一时刻把该物理连接的 `application_name` 设为
   `daily-report req=<request_id>`，PG 侧活动行可独立交叉核对；
3. **结束记录不做 PID 实时采样**： finished 视图只回放该请求活动期间
   诊断接口抓到并存档的最后一次锁链；
4. **采样竞态复检**：采样查询期间请求可能刚好结束，采样返回后检查
   `record.phase == finished`，一致地回退到终态视图；
5. **PID 消失不猜测**：若采样时 `pg_stat_activity` 已找不到固化 PID
   （极端重连窗口），返回 `target_exists=false` 与说明，绝不去抓
   “任意一个锁等待会话”。

### 2.5 失败隔离

- 采样器是池外的独立连接；它慢或挂不占用两条报告连接，诊断调用本身有
  串行锁与 5s 连接超时；
- 采样失败先重连重试一次，仍失败抛 `DiagnosticsUnavailable`，由端点转成
  降级响应；`daily_report` 的执行路径完全不调用采样器；
- `DIAG_DATABASE_URL` 可把诊断采样指向另一个库/端点（默认等于
  `DATABASE_URL`，Compose 下即 `postgresql://report:report@db:5432/report`）。

---

## 3. 在现有 Docker Compose 下启动与 /docs 演示

```bash
cd /workspace
docker compose up --build          # API http://localhost:8000 ；/docs ；PG 宿主端口 55432
```

**A. 带编号查日报（/docs 操作等价于）**

```bash
curl "http://localhost:8000/reports/daily?site_code=SHA&request_id=demo-lock-1"
# /docs: GET /reports/daily  → 填 site_code=SHA, request_id=demo-lock-1 → Execute
```

**B. 用 psql 锁住运单表（另开终端）**

```bash
docker compose exec db psql -U report -d report
```

```sql
BEGIN;
LOCK TABLE waybills IN ACCESS EXCLUSIVE MODE;
-- 保持这个 psql 会话：它就是“挡住查询的事务”，状态 idle in transaction
```

此时 A 的日报请求会挂住（其 `SELECT ... FROM waybills` 等 AccessShareLock）。

**C. 在 /docs 发起诊断**

```bash
curl "http://localhost:8000/diagnostics/requests/demo-lock-1"
# /docs: GET /diagnostics/requests/{request_id} → request_id=demo-lock-1 → Execute
```

预期 `status="waiting_lock"`，`lock_wait.levels` 为
`[{"level":0,"pids":[<日报后端PID>]},{"level":1,"pids":[<psql会话PID>]}]`，
链节点里能看到 psql 的 `LOCK TABLE waybills ...` 查询与
`AccessExclusiveLock granted=true`。也可在 psql 里用
`SELECT pid, pg_blocking_pids(<日报PID>);` 对照。

**D. 解除**：在锁 psql 里 `ROLLBACK;`（或 `\q`），挂起的日报立即返回 200；
再查诊断为 `finished`，且 `lock_wait_source="archived_during_request"`。

**E. 排队演示**（两条连接占满，第三个编号请求等连接）：

```bash
curl "http://localhost:8000/reports/daily?site_code=SHA&delay_ms=8000&request_id=q1" &
curl "http://localhost:8000/reports/daily?site_code=SHA&delay_ms=8000&request_id=q2" &
sleep 1
curl "http://localhost:8000/reports/daily?site_code=SHA&request_id=q3" &
curl "http://localhost:8000/diagnostics/requests/q3"   # status=waiting_connection, queue_position=1
wait
```

**F. 自测**（宿主有 Python 3 即可跑 HTTP 部分；装了 psql 会自动加锁场景）：

```bash
python scripts/selftest.py                     # 基线 37 项
python scripts/selftest_diagnostics.py           # 诊断 54 项
# 锁场景连接参数可用环境变量覆盖：PSQL=/path/psql PGPORT=55432 ...
```

---

## 4. 实测结果

### 4.1 验证环境（重要诚实说明）

本工作沙箱是 Debian 12 容器（uid 1001，无 root、无 sudo、无 docker CLI、
无 `/var/run/docker.sock`，且 user namespace 被禁（`unshare -U` EPERM），
因此**无法在沙箱内真正执行 `docker compose up --build`**。为完成真实验证，
我在 `/tmp/diagtest`（与 /workspace 交付目录隔离）搭建了等价运行栈：

- 用 `get-pip.py` 在独立 venv 安装 `requirements.txt` 的**同一批锁定版本**：
  fastapi 0.165.0 / uvicorn[standard] 0.55.0 / psycopg[binary] 3.3.9 /
  pydantic 2.14.4（Python 3.11.2，与 `python:3.11-slim` 同次版本）；
- `apt-get download postgresql-15 postgresql-client-15`（15.20-0+deb12u1，
  与 Compose 的 `postgres:15` 同主版本），`dpkg-deb -x` 解包到本地，
  用附带 `initdb/postgres/psql` 以非 root 运行（配了一个 LD_PRELOAD
  passwd 垫片解决 uid 1001 无 `/etc/passwd` 条目），监听
  `127.0.0.1:55432`，建超级用户 `report` 与库 `report`——
  端口、账号、库名与 `docker-compose.yml` 的宿主映射 `55432:5432` 完全一致；
- 应用以 `DATABASE_URL=postgresql://report:report@127.0.0.1:55432/report`
  用 uvicorn 启动 `app.main:app`（端口 8000），启动时自动建表播种 9 条运单
  与口径，行为与 Compose 内一致。

因此功能与 SQL 行为均在**真实 PostgreSQL 15 + 真实 psql + 锁定依赖**上
实测；唯一未执行的是 Docker 镜像构建/Compose 编排本身（Dockerfile/compose
未改，新代码无新依赖，风险极低；建议在有 Docker 的环境按第 3 节复跑一次）。

### 4.2 自动化自测汇总（最终代码，2026-12-02 22:1x UTC）

| 套件 | 结果 | 说明 |
| --- | --- | --- |
| `scripts/selftest.py`（基线，最终代码） | **37 passed, 0 failed** | 口径快照/排队换版/双连接/预备语句唯一与复用/报错恢复全部不回归 |
| `scripts/selftest_diagnostics.py` 第 1 次（tag `53c9b5288f90`） | **54 passed, 0 failed, 0 skipped** | 含真实 psql 锁与换手 |
| 同套件第 2 次（tag `bfe456de5686`，同一长驻服务、历史已被污染） | **54 passed, 0 failed, 0 skipped** | 可重复运行 |
| 同套件第 3 次（tag `8a9edd9ae007`，加入别名路由后的最终代码、全新进程） | **54 passed, 0 failed, 0 skipped** | 本报告引用数据取自该次 |
| 两套合计 | **91 项断言全绿** | 脚本退出码均为 0 |

诊断套件覆盖的 54 项包括：编号 query/header/自动生成、非法编号 422、
未知编号 404、活动同号 409、排队 `waiting_connection`+队列位置、列表计数、
锁场景双请求 `waiting_lock`、锁链根 PID=各自记录 PID、level-1 含 locker PID、
阻塞节点 application_name/查询/角色正确、PG 侧独立交叉核对、两请求 PID 不同、
`checked_out=2` 时诊断可用、锁释放后 200、R4 借到旧 PID、原 R1/R2 结束记录
归档链仍指向原 locker、`fail=true` 后同槽重连新 PID、105 条→100 条保留与
淘汰 404、采样器坏 DSN 抛 `DiagnosticsUnavailable`。

### 4.3 锁等待与阻塞链实测（人工 /docs 风格驱动，完整 JSON 存档
`/tmp/diagtest/manual-chain.json`，转录 `/tmp/diagtest/manual_demo_output.txt`）

- psql 锁会话：`pid=702`，`application_name=manual-demo-locker`，
  查询 `LOCK TABLE waybills IN ACCESS EXCLUSIVE MODE;`，
  状态 `idle in transaction` / `Client/ClientRead`，持有
  `waybills AccessExclusiveLock granted=true`；
- 编号请求 `manual-demo-report`（SHA，当前口径 v20 按重量）落到
  conn#2 / 后端 **pid=630**，活动查询 `EXECUTE report_stmt_v20 ('SHA')`，
  等待事件 `Lock/relation`，`pg_locks` 中
  `waybills AccessShareLock granted=false`；
- 诊断返回 `status=waiting_lock`，`blocking_pids=[702]`，
  `levels=[{level:0,pids:[630]},{level:1,pids:[702]}]`；
- psql 直查交叉验证完全一致：

```
630|active|Lock|relation|{702}|daily-report req=manual-demo-report|EXECUTE report_stmt_v20 ('SHA')
702|idle in transaction|Client|ClientRead|{}|manual-demo-locker|LOCK TABLE waybills IN ACCESS EXCLUSIVE MODE;
```

- psql `ROLLBACK` + `pg_terminate_backend(702)` 释放后，日报 HTTP 200，
  `report_value="51.500"`（SHA 四条运单重量和 12.5+3.25+27+8.75），
  `prepared_statement_reused=true`；
- 再查诊断：`status=finished, outcome=succeeded,
  lock_wait_source=archived_during_request, archived waiting_pid=630`。

### 4.4 排队实测（最终跑次，tag `8a9edd9ae007`）

两个 `delay_ms=2500` 编号请求占满池（`/debug/pool` `checked_out=2 opened=2`），
第三个 `q-wait-8a9edd9ae007` 诊断首先返回
`status=waiting_connection`、中文标签“等连接（排队等待连接池名额）”、
`connection=null`、`queue_position>=1`；`/diagnostics/requests` 计数
`waiting_connection>=1`；随后三个请求均 200，队列清空后
`checked_out=0 waiters=0`，该编号终态 `finished/succeeded`。

### 4.5 两条连接都在用 + 连接换手身份实测（最终跑次）

- L1 锁器 pid=**817**（`diag-locker-8a9edd9ae007-1`）；R1=`lock-r1-...`
  根 PID、R2=`lock-r2-...` 根 PID=**812**，二者不同，均 `waiting_lock`，
  level-1 都含 817；psql 按 `application_name='daily-report req=lock-r1-...'`
  独立查到 `812|Lock|relation`（R2 同理）；此时池 `checked_out=2`，
  两个诊断调用与列表接口均正常。
- 释放 L1 后 R1/R2 返回 200；起 L2 锁器 pid=**832**
  （`...-2`），新请求 R4=`handoff-r4-...` 阻塞，诊断其 level-1 含 832，
  且断言 **R4 的后端 PID 属于 `{R1 PID, R2 PID}`**——即连接归还后被下一条
  日报借走、同一物理后端复用。
- 此刻诊断已结束的 R1：`status=finished`、
  `lock_wait_source=archived_during_request`、归档根 PID=R1 自己的 PID，
  归档链 level-1 仍是 **L1=817 且 application_name 为 L1 标记**，链中
  **不存在 L2=832**；R2 同理（归档根 812，阻塞者 817）。
  这就是“连接换手后锁等待仍属于原请求”的直接证据。

### 4.6 重连身份实测

`GET /reports/daily?...&fail=true&request_id=reconn-8a9edd9ae007` → 500
（`division by zero`，日志中仅有 3 条这类**预期**错误）；诊断该编号为
`finished/outcome=failed` 且绑定旧 PID；`/debug/pool` 仍 `opened=2
checked_out=0`，其中 conn#2 的空闲后端已变为 **new=838**（记录里的旧
**old=812** 被关闭重开，逻辑 conn_no 不变）；随后 `after-reconn-...`
日报 200 且诊断 finished。

### 4.7 100 条结束记录保留实测

连发 `ret100-8a9edd9ae007-000..104` 共 105 条：
`GET /diagnostics/requests?limit=100` 返回恰 100 条，
`counts.finished_kept=100 / finished_retention=100`，ID 集合恰为
`ret100-...-005..104`（最新在前，首条 `-104`）；`-000/-001/-004` 直查 404，
`-005/-104` 直查 200 finished。

### 4.8 采样失败降级实测（独立 8001 实例）

以 `DATABASE_URL=...127.0.0.1:55432/report`（健康）与
`DIAG_DATABASE_URL=postgresql://report:report@127.0.0.1:5599/report`
（无监听）启动第二实例：启动日志
`WARNING report.lockchain: lock-chain sampler initial connect failed; will retry on demand`
且 API 正常就绪。随后：

- `GET /reports/daily?request_id=deg-ok-...` → 200
  （`report_value=51.500`，conn#1 pid=684），日报不受采样库故障影响；
- 后台发起 `delay_ms=3000&request_id=deg-run-...`，运行中诊断返回 HTTP 200：
  `"status":"running"`、`"diagnostics_available":false`、
  `"message":"数据库采样失败，诊断暂不可用；日报查询仍在正常处理，请稍后重试诊断。"`；
- 该延时日报最终 200；结束后诊断为 `finished/succeeded`。
- 诊断套件第 [7] 项还在进程内用不可达 DSN（127.0.0.1:1）验证采样器抛出
  `DiagnosticsUnavailable`（日志可见 connection refused 与一次重连）。

### 4.9 /docs 与 OpenAPI 核对

- `GET /docs` → HTTP 200；`/openapi.json` 包含
  `/reports/daily`（含 `request_id` 参数）、
  `/diagnostics/requests`、`/diagnostics/requests/{request_id}`、
  `/diagnostics/{request_id}`，新接口归入中文 tag“请求诊断”，日报接口归入
  “日报查询”。
- 别名路由不影响列表路由：`/diagnostics/requests` 仍返回列表（计数正确），
  `/diagnostics/alias-smoke` 命中别名返回同一记录，`/diagnostics/nope` → 404。

---

## 5. 改动核对清单

工作区 `/workspace`（git 索引存在基线归档时的 `D`/`??` 状态快照，未改动
git 索引、未提交；交付物均在工作树）：

- 新增：`app/diagnostics.py`、`app/lockchain.py`、
  `scripts/selftest_diagnostics.py`、`docs/DIAGNOSTICS.md`；
- 修改：`app/main.py`、`app/pool.py`、`app/service.py`、`README.md`；
- 未改：`docker-compose.yml`、`Dockerfile`、`requirements.txt`、
  `app/calibers.py`、`app/db.py`、`app/__init__.py`、`scripts/selftest.py`、
  `.gitignore`、`.dockerignore`；
- 验证命令与结果：
  - `python -m compileall app scripts` → 通过；
  - `scripts/selftest.py` → 37/37；
  - `scripts/selftest_diagnostics.py` → 54/54（三次，含真实 psql 锁/换手/重连）；
  - 手工锁链演示与降级实例实测见 4.3、4.8；
  - 测试结束后 `pg_stat_activity` 无残留 `diag-locker*` 会话、
    `pg_locks` 中 waybills 无未授予锁；API 日志中除 3 次预期
    `fail=true` 的 division-by-zero 外无 ERROR/Traceback。

---

## 6. 未完成项 / 限制

1. **未在本沙箱跑真实 `docker compose up --build`**（环境无 Docker daemon、
   无 root、user namespace 被禁）。已用同主版本 PostgreSQL 15.20 + 锁定的
   同一批 Python 依赖 + 相同端口/账号/库名做等价实测；Compose/Dockerfile
   无需改动且新代码无新依赖。建议在有 Docker 的环境按第 3 节执行一次
   完整编排与 `python scripts/selftest_diagnostics.py`（宿主有 psql 时
   锁场景自动启用；容器内可用 `docker compose exec db psql` 手工演示）。
2. 诊断为**按需实时采样**，没有后台高频采样器与锁等待时间序列；结束记录
   只保留该请求在途最后一次锁链快照（`last_lock_wait`），不保留每次采样历史。
3. 请求登记表为**进程内存**，服务重启后编号与 100 条历史清空（任务只要求
   保留最近 100 条结束记录，未要求持久化）。
4. 诊断/日报接口沿用现有服务的**无鉴权**设计，面向内网值班场景；未加
   速率限制或访问控制。
5. 锁链 BFS 设 8 层上限、链节点查询文本截断 1000 字符；已用探针验证
   多级/多阻塞者语义，但自动化自测的锁场景以运单表表级锁为主，行锁等待链
   （同一行多事务）未纳入 54 项断言。
6. 诊断路径以规范路径 `/diagnostics/requests/{id}` 为准，
   `/diagnostics/{id}` 仅为兼容简写；若值班台已有固定调用路径，以
   `/docs` 中“请求诊断”分组展示为准。
7. 本地验证用的 PostgreSQL 是从 Debian 包解包运行的临时实例（位于 `/tmp`，
   非交付物）；它与 Compose 的 `postgres:15` 在小版本上可能不同
   （实测 15.20 vs 镜像 tag 浮动版本），所用视图/函数
   （`pg_blocking_pids`、`pg_stat_activity.wait_event_type`、
   `pg_locks.waitstart`）均为 PostgreSQL 15 稳定接口。
