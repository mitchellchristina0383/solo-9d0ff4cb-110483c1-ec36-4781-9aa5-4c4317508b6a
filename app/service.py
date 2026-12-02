"""Report query execution on top of the two-connection pool."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Optional

from psycopg import sql

from .calibers import Caliber
from .diagnostics import RequestRecord, RequestRegistry
from .pool import PooledConnection, TwoConnectionPool

logger = logging.getLogger("report.service")


@dataclass
class ReportResult:
    value: Decimal
    caliber: Caliber
    conn_no: int
    backend_pid: int | None
    prepared_reused: bool
    prepares: int
    executions: int


async def _ensure_prepared(pc: PooledConnection, caliber: Caliber) -> bool:
    """Make sure ``caliber``'s statement is the one prepared on this connection.

    Returns True when an existing prepared statement was reused, False when a
    fresh PREPARE had to run. At most one statement stays prepared per
    connection, so a caliber switch deallocates the previous one first.
    """
    if pc.prepared_caliber == caliber.version:
        return True

    if pc.prepared_caliber is not None:
        # Different caliber: the per-connection statement budget is one.
        await pc.deallocate_all()

    await pc.conn.execute(caliber.prepare_sql)
    pc.prepared_caliber = caliber.version
    pc.prepares += 1
    logger.info(
        "conn#%s PREPARE statement for caliber v%s (%s)",
        pc.conn_no,
        caliber.version,
        caliber.metric,
    )
    return False


async def run_report(
    pool: TwoConnectionPool,
    caliber: Caliber,
    site_code: str,
    delay_ms: int = 0,
    fail: bool = False,
    request_id: Optional[str] = None,
    record: Optional[RequestRecord] = None,
    registry: Optional[RequestRegistry] = None,
) -> ReportResult:
    async with pool.acquire() as pc:
        # Bind this request to the exact physical backend it checked out and
        # tag that backend's application_name with the request number. Both
        # anchors make later lock-chain sampling attributable to this request
        # even after the connection is returned/reused/reconnected.
        if request_id:
            await pc.mark_request_marker(request_id)
        if record is not None and registry is not None:
            registry.mark_running(record, pc)

        reused = await _ensure_prepared(pc, caliber)

        if delay_ms:
            # Hold the connection while sleeping, so callers can reproduce
            # queueing (and publish a new caliber while queries wait).
            await pc.conn.execute("SELECT pg_sleep(%s)", (delay_ms / 1000.0,))

        if fail:
            # Deterministic failure path for self-testing slot recovery.
            await pc.conn.execute("SELECT 1 / 0")

        # SQL-level EXECUTE cannot infer an extended-protocol bind type, so
        # the site code is passed as a safely-quoted literal via psycopg.sql.
        # The statement name is derived from the integer caliber version.
        query = sql.SQL("EXECUTE {} ({})").format(
            sql.SQL(caliber.statement_name), sql.Literal(site_code)
        )
        cur = await pc.conn.execute(query)
        row = await cur.fetchone()
        pc.executions += 1
        value: Any = row[0]
        return ReportResult(
            value=Decimal(str(value)),
            caliber=caliber,
            conn_no=pc.conn_no,
            backend_pid=pc.backend_pid,
            prepared_reused=reused,
            prepares=pc.prepares,
            executions=pc.executions,
        )
