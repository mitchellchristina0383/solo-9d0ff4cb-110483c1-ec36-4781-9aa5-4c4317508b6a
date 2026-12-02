# 配送日报报表 API（按件数 → 按重量，口径可切换；带请求编号诊断）

FastAPI + PostgreSQL 实现的配送日报服务。口径（metric）可在 **按件数** 与
**按重量(kg)** 之间发布新版本；查询在**受理时即锁定口径**，排队等连接期间
即使发布新版，也按受理时的旧口径执行。

日报查询可携带 **请求编号**（`request_id` 查询参数或 `X-Request-ID` 头），
诊断 API 按编号返回 **等连接 / 运行中 / 等数据库锁 / 已结束** 四种状态；
等锁时返回 PostgreSQL 实测的**逐级阻塞链（各级阻塞会话号）**，并保留最近
100 条结束记录。诊断采样走独立数据库连接，两条日报连接都在用时照样可诊断；
采样失败时提示“诊断暂不可用”，日报照常处理。完整设计、演示步骤与实测报告见
[`docs/DIAGNOSTICS.md`](docs/DIAGNOSTICS.md)。

## 核心约束与实现

| 约束 | 实现 |
| --- | --- |
| 池里只有两条连接，超出排队 | `app/pool.py` 固定 `size=2`，第三条请求在 `asyncio.Queue` 上 FIFO 等待 |
| 受理时认定口径，排队换版不影响在途查询 | `GET /reports/daily` 在获取连接**之前**抓取 `Caliber` 快照（不可变 dataclass） |
| 旧版在跑时新版可用空闲连接 | 两条连接相互独立，发布口径不影响已借出的连接；新请求直接取空闲连接 |
| 每条连接最多保留一条 PostgreSQL 预备语句 | 每条 `PooledConnection` 只缓存一个口径的语句；换口径先 `DEALLOCATE ALL` 再 `PREPARE`；并关闭 psycopg 自动 prepare（`prepare_threshold=None`），数据库侧 `pg_prepared_statements` 可见且仅有一条 |
| 同连接同口径连续查询复用预备语句 | 命中 `prepared_caliber == caliber.version` 时直接 `EXECUTE`，不再 `PREPARE` |
| 报错返回错误且池恢复可用名额 | 异常向上抛为 HTTP 500；`finally` 中关闭坏连接并用**同一 conn_no 重开**，随后请求照常 |
| 样例查询可持连接延时 | `?delay_ms=` 在持有连接时执行 `pg_sleep`，用于复现排队 |

口径本身落库在 `report_calibers` 表，每次发布 `version + 1`，重启后从库里
读取当前版本。

## 用 Docker Compose 启动

```bash
docker compose up --build
# API:   http://localhost:8000
# 文档:  http://localhost:8000/docs   （可直接在页面上试用）
# PostgreSQL 映射到宿主机 55432
```

启动时自动建表并写入 9 条运单样例（站点 SHA / BJ / GZ）和两个口径
（v1 按件数、v2 按重量）。

## 接口

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /waybills` | 内置运单样例 |
| `GET /calibers/current` | 当前口径 |
| `POST /calibers/publish` | 发布新口径（body 可空 = 件数/重量互换；也可传 `{"metric":"total_weight_kg"}`） |
| `GET /reports/daily?site_code=SHA` | 按站点查日报，返回汇总值、口径、数据库连接号、`request_id` |
| `GET /reports/daily?site_code=SHA&request_id=demo-1` | 带请求编号查日报；编号用于下面的诊断 API（也可用 `X-Request-ID` 头；不传则服务端生成） |
| `GET /reports/daily?site_code=SHA&delay_ms=3000` | 持连接延时，复现排队 |
| `GET /reports/daily?site_code=SHA&fail=true` | 触发一次报错，验证池恢复 |
| `GET /diagnostics/requests/{request_id}` | 按编号诊断：`waiting_connection` / `running` / `waiting_lock` / `finished`；等锁时含 `lock_wait.blocking_chain` 逐级阻塞链 |
| `GET /diagnostics/{request_id}` | 上面的简写别名 |
| `GET /diagnostics/requests` | 在途请求列表 + 最近 100 条结束记录（含计数） |
| `GET /debug/pool` | 池状态；含每条连接在 `pg_prepared_statements` 里的真实语句名与当前请求标记 |

查询响应示例：

```json
{
  "request_id": "demo-1",
  "site_code": "SHA",
  "report_value": "51.500",
  "caliber": {"version": 2, "metric": "total_weight_kg", "label": "按重量(kg)统计"},
  "connection": {"conn_no": 1, "backend_pid": 1018},
  "prepared_statement_reused": true,
  "prepares_on_connection": 1,
  "executions_on_connection": 5,
  "queued": false,
  "delay_ms": 0
}
```

## 请求诊断快速示例

```bash
# 1) 带编号发起日报（在 /docs 里填 request_id 等价）
curl "http://localhost:8000/reports/daily?site_code=SHA&request_id=demo-lock-1"

# 2) 按编号诊断（日报被锁挡住时返回 waiting_lock + 阻塞链）
curl "http://localhost:8000/diagnostics/requests/demo-lock-1"
```

等锁响应的关键部分（实测）：

```json
{
  "request_id": "manual-demo-report",
  "status": "waiting_lock",
  "status_label": "等数据库锁",
  "connection": {"conn_no": 2, "backend_pid": 630},
  "diagnostics_available": true,
  "lock_wait": {
    "waiting_pid": 630,
    "wait_event_type": "Lock",
    "wait_event": "relation",
    "blocking_pids": [702],
    "levels": [{"level": 0, "pids": [630]}, {"level": 1, "pids": [702]}],
    "blocking_chain": [
      {"level": 0, "pid": 630, "role": "request",
       "application_name": "daily-report req=manual-demo-report",
       "query": "EXECUTE report_stmt_v20 ('SHA')",
       "locks": [{"relation": "waybills", "mode": "AccessShareLock", "granted": false}]},
      {"level": 1, "pid": 702, "role": "lock_holder",
       "application_name": "manual-demo-locker",
       "state": "idle in transaction",
       "query": "LOCK TABLE waybills IN ACCESS EXCLUSIVE MODE;",
       "locks": [{"relation": "waybills", "mode": "AccessExclusiveLock", "granted": true}]}
    ]
  }
}
```

用 psql 复现锁等待（Docker Compose）：

```bash
docker compose exec db psql -U report -d report
# psql 内：
BEGIN;
LOCK TABLE waybills IN ACCESS EXCLUSIVE MODE;   -- 保持会话，这就是挡住日报的事务
```

然后在 `/docs` 带 `request_id` 查日报并调用诊断；在 psql 里 `ROLLBACK;`
（或退出）后日报立即返回。排队场景用两个 `delay_ms=8000` 请求占满两条连接，
第三个带编号请求的诊断状态即为 `waiting_connection`。

身份归属：请求受理时把它实际借到的 PostgreSQL 后端 PID 复制进记录，诊断只按
这个 PID 实测；每条池连接还会 `SET application_name='daily-report req=<编号>'`
作为第二重锚点。请求结束后不再按旧 PID 实时采样（PID 可能已被下一条日报复用），
而是返回该请求在途时最后一次锁链快照——因此连接归还、被下一条日报借走或重连，
诊断到的锁等待仍属于原请求。采样数据库不可用时接口返回
`diagnostics_available=false` 与“数据库采样失败，诊断暂不可用”提示，日报不受影响。

## 目录结构

```
app/
  main.py          FastAPI 路由、口径发布、受理时快照、请求诊断 API 与降级
  diagnostics.py  请求编号登记表、四态记录、最近 100 条结束记录环
  lockchain.py     独立诊断连接；pg_stat_activity/pg_locks/pg_blocking_pids 逐级阻塞链
  pool.py          固定 2 条连接的异步池、排队、故障恢复、请求编号后端标记
  service.py       预备语句 PREPARE/EXECUTE 与复用逻辑、请求跟踪绑定
  calibers.py      口径定义与各口径 SQL
  db.py            建表与样例数据
docs/
  DIAGNOSTICS.md   诊断功能实现说明、/docs+psql 演示步骤、实测结果与未完成项
scripts/
  selftest.py              基线端到端自测（37 项断言，仅标准库）
  selftest_diagnostics.py  诊断自测：排队/锁链/换手/重连/100 条保留/降级（54 项断言）
Dockerfile
docker-compose.yml
```

## 自测

```bash
python scripts/selftest.py                 # 基线：口径快照、排队换版、预备语句、池恢复（37 项）
python scripts/selftest_diagnostics.py     # 诊断：编号四态、排队、psql 锁链、连接换手、重连、100 条保留（54 项）
```

诊断脚本的 HTTP 部分仅用标准库；若 `PATH` 中有 `psql`（或设置 `PSQL=`，
连接参数默认 `PGHOST=127.0.0.1 PGPORT=55432 PGUSER=report PGDATABASE=report
PGPASSWORD=report`，与 Compose 端口映射一致），会自动执行真实锁等待与
连接换手场景；没有 psql 时锁相关用例标记 SKIP，其余照常。装好 psycopg 的
环境还会额外验证采样器在数据库不可达时包装为 `DiagnosticsUnavailable`。
两套脚本均可重复运行（编号带随机 tag，不写死版本号/计数器）。
