"""FastAPI application: delivery daily-report API.

Key behavior:

* ``GET /reports/daily`` snapshots the current caliber **at admission time**,
  before waiting for a pool connection, so a caliber change while queued does
  not affect the admitted query.
* ``POST /calibers/publish`` publishes a new caliber version (piece count ->
  weight, or vice versa); queries already admitted keep their old caliber.
"""
from __future__ import annotations

import logging
import os
import uuid
from contextlib import asynccontextmanager
from typing import Optional

import asyncio
import psycopg
from fastapi import FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

from .calibers import Caliber, next_caliber
from .db import init_db
from .diagnostics import (
    STATUS_FINISHED,
    STATUS_RUNNING,
    STATUS_WAITING_CONNECTION,
    STATUS_WAITING_LOCK,
    STATUS_LABELS_ZH,
    DuplicateRequestError,
    RequestRegistry,
)
from .lockchain import DiagnosticsUnavailable, LockChainSampler
from .pool import TwoConnectionPool
from .service import run_report

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("report.api")

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://report:report@db:5432/report"
)
# The lock-chain sampler uses its own connection; it may point at the same
# database (default) or a separate endpoint. When it cannot sample, the
# diagnostic API reports "诊断暂不可用" while the report pool keeps working.
DIAG_DATABASE_URL = os.getenv("DIAG_DATABASE_URL", DATABASE_URL)


class CaliberOut(BaseModel):
    version: int
    metric: str
    label: str


class PublishIn(BaseModel):
    metric: Optional[str] = Field(default=None, pattern="^(piece_count|total_weight_kg)$")
    label: Optional[str] = None


class ReportOut(BaseModel):
    request_id: str
    site_code: str
    report_value: str
    caliber: CaliberOut
    connection: dict
    prepared_statement_reused: bool
    prepares_on_connection: int
    executions_on_connection: int
    queued: bool
    delay_ms: int


state: dict = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    admin = await psycopg.AsyncConnection.connect(DATABASE_URL, autocommit=True)
    admin.prepare_threshold = None  # only the pool's report statements are prepared
    await init_db(admin)
    pool = TwoConnectionPool(DATABASE_URL, size=2)
    registry = RequestRegistry(finished_keep=100)
    # Dedicated sampling connection: independent of the two report pool
    # connections, so diagnostics works while both slots are checked out.
    sampler = LockChainSampler(DIAG_DATABASE_URL)
    try:
        await sampler.start()
    except Exception:
        # Sampling is best-effort for diagnostics; the report API must still
        # start and serve. The sampler retries (reconnect) on each call.
        logger.warning("lock-chain sampler initial connect failed; will retry on demand",
                       exc_info=True)
    state["admin"] = admin
    state["pool"] = pool
    state["registry"] = registry
    state["sampler"] = sampler
    state["caliber_lock"] = asyncio.Lock()
    state["caliber"] = await _load_current_caliber(admin)
    logger.info("startup complete, current caliber: %s", state["caliber"])
    yield
    await sampler.aclose()
    await pool.close()
    await admin.close()


app = FastAPI(
    title="配送日报报表 API",
    description=(
        "按站点查询配送日报；口径可从按件数切换为按重量，连接池固定 2 条连接。\n\n"
        "**请求诊断**：查询日报时带 `request_id`（或 `X-Request-ID` 头），"
        "随后调用 `GET /diagnostics/requests/{request_id}` 可按编号返回 "
        "等连接 / 运行中 / 等数据库锁 / 已结束 四种状态；等锁时返回 PostgreSQL "
        "实测的逐级阻塞链（含各级阻塞会话号）。最近 100 条结束记录保留可查。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


async def _load_current_caliber(admin) -> Caliber:
    cur = await admin.execute(
        "SELECT version, metric, label FROM report_calibers "
        "ORDER BY version DESC LIMIT 1"
    )
    row = await cur.fetchone()
    if row is None:  # pragma: no cover - init_db always seeds calibers
        raise RuntimeError("no caliber found in report_calibers")
    return Caliber(version=row[0], metric=row[1], label=row[2])


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/calibers/current", response_model=CaliberOut)
async def current_caliber():
    return state["caliber"]


@app.post("/calibers/publish", response_model=CaliberOut)
async def publish_caliber(body: PublishIn):
    """Publish a new caliber version.

    Default: toggle between piece count and weight. Already-admitted (queued
    or running) queries are unaffected because they hold a caliber snapshot.
    """
    lock = state["caliber_lock"]
    admin = state["admin"]
    async with lock:
        current: Caliber = state["caliber"]
        if body.metric and body.metric != current.metric:
            metric, label = body.metric, body.label or (
                "按重量(kg)统计" if metric == "total_weight_kg" else "按件数统计"
            )
        elif body.metric == current.metric:
            raise HTTPException(409, f"caliber {body.metric} is already the current metric")
        else:
            metric, label = next_caliber(current)
        new_version = current.version + 1
        await admin.execute(
            "INSERT INTO report_calibers(version, metric, label) VALUES (%s, %s, %s)",
            (new_version, metric, label),
        )
        new_caliber = Caliber(version=new_version, metric=metric, label=label)
        state["caliber"] = new_caliber
        logger.info("published new caliber: %s", new_caliber)
        return new_caliber


_REQUEST_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$"


@app.get("/reports/daily", response_model=ReportOut, tags=["日报查询"])
async def daily_report(
    site_code: str = Query(..., description="站点编码，如 SHA / BJ / GZ"),
    delay_ms: int = Query(0, ge=0, le=30000, description="持有连接的延时（毫秒），便于试排队"),
    fail: bool = Query(False, description="置 true 触发一次报错，验证连接池名额恢复"),
    request_id: Optional[str] = Query(
        None,
        pattern=_REQUEST_ID_PATTERN,
        description="请求编号：用于 /diagnostics/requests/{request_id} 诊断；"
        "不传则服务端生成并在响应 request_id 字段返回",
    ),
    x_request_id: Optional[str] = Header(
        None, alias="X-Request-ID",
        description="请求编号（与 request_id 查询参数二选一；查询参数优先）",
    ),
):
    pool: TwoConnectionPool = state["pool"]
    registry: RequestRegistry = state["registry"]
    # 请求编号：query 优先，其次 X-Request-ID 头，最后服务端生成。
    rid = (request_id or (x_request_id.strip() if x_request_id else None)
           or f"req-{uuid.uuid4().hex[:12]}")
    # 受理即认定口径：在排队等连接之前抓取口径快照。
    caliber: Caliber = state["caliber"]
    admitted_version = caliber.version
    queued = pool.checked_out >= pool.size and pool.idle_count == 0
    try:
        record = registry.admit(rid, site_code, caliber)
    except DuplicateRequestError:
        raise HTTPException(
            status_code=409,
            detail=f"请求编号 {rid} 已有正在执行的日报请求；请换一个编号或等其结束",
        )
    logger.info(
        "admit query request_id=%s site=%s caliber=v%s queued=%s (checked_out=%s)",
        rid, site_code, admitted_version, queued, pool.checked_out,
    )
    try:
        result = await run_report(
            pool, caliber, site_code, delay_ms=delay_ms, fail=fail,
            request_id=rid, record=record, registry=registry,
        )
    except Exception as exc:
        logger.exception("report query failed request_id=%s: %s", rid, exc)
        registry.finish(record, outcome="failed", error=f"query execution error: {exc}")
        raise HTTPException(status_code=500, detail=f"query execution error: {exc}")

    if result.caliber.version != state["caliber"].version:
        logger.info(
            "query executed under admitted v%s while current caliber is v%s",
            result.caliber.version,
            state["caliber"].version,
        )

    registry.finish(
        record,
        outcome="succeeded",
        report={
            "site_code": site_code,
            "report_value": str(result.value),
            "caliber_version": result.caliber.version,
            "caliber_metric": result.caliber.metric,
            "conn_no": result.conn_no,
            "backend_pid": result.backend_pid,
        },
    )

    return ReportOut(
        request_id=rid,
        site_code=site_code,
        report_value=str(result.value),
        caliber=CaliberOut(
            version=result.caliber.version,
            metric=result.caliber.metric,
            label=result.caliber.label,
        ),
        connection={
            "conn_no": result.conn_no,
            "backend_pid": result.backend_pid,
        },
        prepared_statement_reused=result.prepared_reused,
        prepares_on_connection=result.prepares,
        executions_on_connection=result.executions,
        queued=queued,
        delay_ms=delay_ms,
    )


@app.get("/diagnostics/requests", tags=["请求诊断"],
         summary="列出在途请求与最近结束记录（默认最近 100 条）")
async def list_diagnostics(
    limit: int = Query(100, ge=1, le=100, description="返回最近结束记录的条数上限"),
):
    """Operator overview: active requests plus the finished ring buffer."""
    registry: RequestRegistry = state["registry"]
    return {
        "retention": {"finished_keep": 100},
        "counts": registry.counts(),
        "active": [r.summary() for r in registry.active()],
        "finished_recent": [r.summary() for r in registry.finished()[:limit]],
    }


@app.get("/diagnostics/requests/{request_id}", tags=["请求诊断"],
         summary="按请求编号诊断：等连接 / 运行中 / 等数据库锁 / 已结束")
async def diagnose_request(request_id: str):
    """Return the request's current diagnostic state.

    * ``waiting_connection`` -- admitted but queued on the fixed-size pool;
    * ``running`` -- holding a pool connection and executing;
    * ``waiting_lock`` -- the bound PostgreSQL backend is measured waiting on
      a lock; ``lock_wait.blocking_chain`` is the live chain with per-level
      blocking session PIDs from PostgreSQL itself;
    * ``finished`` -- completed (succeeded/failed); the last lock snapshot
      observed for the original request is archived.

    If PostgreSQL sampling fails, ``diagnostics_available=false`` with a
    Chinese "诊断暂不可用" message; report processing is unaffected.
    """
    return await _diagnose_by_id(request_id)


@app.get("/diagnostics/{request_id}", tags=["请求诊断"],
         summary="按请求编号诊断（简写别名 /diagnostics/{request_id}）")
async def diagnose_request_short(request_id: str):
    """Shorthand alias of ``GET /diagnostics/requests/{request_id}``."""
    return await _diagnose_by_id(request_id)


async def _diagnose_by_id(request_id: str) -> dict:
    registry: RequestRegistry = state["registry"]
    record = registry.get(request_id)
    if record is None:
        raise HTTPException(
            status_code=404,
            detail=(
                f"未找到请求编号 {request_id}：编号需与日报查询携带的 request_id 一致，"
                "且服务只保留最近 100 条已结束记录"
            ),
        )
    return await _build_diagnostic_payload(record)


async def _build_diagnostic_payload(record) -> dict:
    registry: RequestRegistry = state["registry"]

    # Finished: return the archived record. We must NOT live-sample the old
    # backend PID here — the physical connection may have been returned and
    # borrowed by a later report (same PID) or replaced by a reconnect.
    if record.phase == STATUS_FINISHED:
        return record.detail()

    # Still waiting for a pool slot: no backend PID exists yet.
    if record.phase == STATUS_WAITING_CONNECTION or record.backend_pid is None:
        return record.detail(live_status=STATUS_WAITING_CONNECTION)

    sampler: LockChainSampler = state["sampler"]
    try:
        sample = await sampler.sample_request(record.backend_pid)
    except DiagnosticsUnavailable as exc:
        logger.warning("diagnostics sampling unavailable for %s: %s",
                       record.request_id, exc)
        return record.detail(
            diagnostics_available=False,
            message="数据库采样失败，诊断暂不可用；日报查询仍在正常处理，请稍后重试诊断。",
        )

    # The request may have finished while the sampling queries were in flight.
    # Finish is synchronous in the event loop once the worker resumes, so the
    # phase check here gives a consistent terminal view.
    if record.phase == STATUS_FINISHED:
        return record.detail()

    sampling = {
        "available": True,
        "target_pid": sample["target_pid"],
        "target_exists": sample["target_exists"],
        "wait_event_type": sample.get("wait_event_type"),
        "wait_event": sample.get("wait_event"),
        "sampled_at": sample.get("sampled_at"),
    }

    if sample.get("is_waiting_lock"):
        registry.mark_lock_observed(record, sample)
        payload = record.detail(
            live_status=STATUS_WAITING_LOCK,
            lock_wait=sample,
            sampling=sampling,
        )
        return payload

    registry.mark_running_again(record)
    return record.detail(live_status=STATUS_RUNNING, sampling=sampling)


@app.get("/waybills")
async def list_waybills():
    admin = state["admin"]
    cur = await admin.execute(
        "SELECT waybill_no, site_code, weight_kg FROM waybills ORDER BY id"
    )
    rows = await cur.fetchall()
    return [
        {"waybill_no": r[0], "site_code": r[1], "weight_kg": str(r[2])} for r in rows
    ]


@app.get("/debug/pool")
async def pool_status():
    """Inspect pool slots and the (single) prepared statement per connection.

    Server-side statement names come straight from pg_prepared_statements,
    proving each physical connection holds at most one prepared statement.
    """
    return await state["pool"].astatus()
