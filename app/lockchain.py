"""Live PostgreSQL lock-wait sampling and blocking-chain construction.

The sampler owns a **dedicated** PostgreSQL connection that is deliberately
not part of the size-2 report pool. The diagnostic API therefore keeps
working when both daily-report connections are checked out.

For a request bound to backend PID ``target_pid`` (copied into the request
record when the connection was acquired), every sample is a fresh read of:

* ``pg_stat_activity`` -- state / wait event / query of each chain node;
* ``pg_locks`` -- granted vs. ungranted locks and the locked relation;
* ``pg_blocking_pids(pid)`` -- PostgreSQL's own wait-for relationship.

The chain is expanded level by level (BFS): level 0 is the original request
backend, level 1 its direct blockers, level 2 the sessions blocking those
blockers, ... Cycles and repeated PIDs are de-duplicated.

If sampling fails (database unreachable, query error),
:class:`DiagnosticsUnavailable` is raised; the API turns that into a
"诊断暂不可用" response and the report path never touches this sampler.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

import psycopg
from psycopg import sql

from .diagnostics import now_iso

logger = logging.getLogger("report.lockchain")

#: Safety bound for chain expansion (a real lock chain is rarely > 4).
CHAIN_MAX_DEPTH = 8


class DiagnosticsUnavailable(RuntimeError):
    """Raised when PostgreSQL lock state cannot be sampled."""


_ACTIVITY_COLUMNS = (
    "pid",
    "usename",
    "application_name",
    "state",
    "wait_event_type",
    "wait_event",
    "query_age_seconds",
    "xact_age_seconds",
    "query",
)

_ACTIVITY_SQL = """
SELECT pid,
       usename,
       application_name,
       state,
       wait_event_type,
       wait_event,
       round(EXTRACT(EPOCH FROM (now() - query_start))::numeric, 2) AS query_age_s,
       round(EXTRACT(EPOCH FROM (now() - xact_start))::numeric, 2) AS xact_age_s,
       left(coalesce(query, ''), 1000) AS query
FROM pg_stat_activity
WHERE pid = %s
"""

_LOCKS_SQL = """
SELECT locktype,
       coalesce(relation::regclass::text, ''),
       mode,
       granted,
       coalesce(waitstart IS NOT NULL, false)
FROM pg_locks
WHERE pid = %s
ORDER BY granted ASC, mode
"""


class LockChainSampler:
    """One serialized diagnostic connection plus chain queries."""

    def __init__(self, dsn: str, *, application_name: str = "report-diagnostics"):
        self._dsn = dsn
        self._application_name = application_name
        self._conn: Optional[psycopg.AsyncConnection] = None
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        self._conn = await self._connect()

    async def _connect(self) -> psycopg.AsyncConnection:
        conn = await psycopg.AsyncConnection.connect(
            self._dsn,
            autocommit=True,
            connect_timeout=5,
        )
        # No psycopg auto-prepared statements on the diagnostic connection.
        conn.prepare_threshold = None
        await conn.execute(
            sql.SQL("SET application_name = {}").format(
                sql.Literal(self._application_name)
            )
        )
        logger.info(
            "lock-chain sampler connected to %s as %s",
            self._dsn.split("@")[-1],
            self._application_name,
        )
        return conn

    async def aclose(self) -> None:
        if self._conn is not None:
            try:
                await self._conn.close()
            except Exception:  # pragma: no cover - shutdown best effort
                logger.debug("error closing sampler connection", exc_info=True)
            self._conn = None

    async def _reconnect(self) -> None:
        await self.aclose()
        self._conn = await self._connect()

    async def sample_request(self, target_pid: int) -> dict[str, Any]:
        """Return the measured lock state/chain for ``target_pid``.

        Raises :class:`DiagnosticsUnavailable` after one reconnect retry.
        """
        async with self._lock:
            try:
                return await self._sample_locked(target_pid)
            except (psycopg.Error, OSError, TimeoutError, asyncio.TimeoutError) as exc:
                logger.warning(
                    "lock sampling for pid=%s failed (%s); reconnecting once",
                    target_pid, exc,
                )
                try:
                    await self._reconnect()
                    return await self._sample_locked(target_pid)
                except Exception as exc2:  # noqa: BLE001 - wrapped for the API
                    raise DiagnosticsUnavailable(
                        f"PostgreSQL 锁状态采样失败（目标 pid={target_pid}）: {exc2}"
                    ) from exc2

    async def _sample_locked(self, target_pid: int) -> dict[str, Any]:
        if self._conn is None or getattr(self._conn, "closed", False):
            await self._reconnect()
        assert self._conn is not None

        target_activity = await self._fetch_activity(self._conn, target_pid)
        if target_activity is None:
            # The exact backend bound to this request no longer exists. We
            # deliberately do NOT fall back to "any waiting session": a PID
            # may have been recycled by the next report after handoff.
            return {
                "available": True,
                "target_pid": target_pid,
                "target_exists": False,
                "is_waiting_lock": False,
                "waiting_pid": None,
                "wait_event_type": None,
                "wait_event": None,
                "blocking_pids": [],
                "blocking_chain": [],
                "levels": [],
                "sampled_at": now_iso(),
                "note": (
                    "pg_stat_activity 中已找不到该请求绑定的后端会话 "
                    f"pid={target_pid}（连接可能已归还、被下一条日报借走或重连）；"
                    "不按 pid 猜测其他会话的锁等待，以免张冠李戴。"
                ),
            }

        chain_nodes: list[dict[str, Any]] = []
        levels: list[dict[str, Any]] = []
        seen: set[int] = set()
        frontier: list[int] = [target_pid]
        level_no = 0

        while frontier and level_no <= CHAIN_MAX_DEPTH:
            pids_at_level: list[int] = []
            next_frontier: list[int] = []
            for pid in frontier:
                if pid in seen:
                    continue
                seen.add(pid)
                node = await self._build_node(self._conn, pid, level_no, target_pid)
                if node is None:
                    continue
                chain_nodes.append(node)
                pids_at_level.append(pid)
                for blocker_pid in node["blocking_pids"]:
                    if blocker_pid not in seen and blocker_pid not in next_frontier:
                        next_frontier.append(blocker_pid)
            if pids_at_level:
                levels.append({"level": level_no, "pids": pids_at_level})
            frontier = next_frontier
            level_no += 1

        target_node = chain_nodes[0] if chain_nodes else None
        is_waiting = bool(target_node and target_node["is_waiting_lock"])
        direct_blockers = list(target_node["blocking_pids"]) if target_node else []
        return {
            "available": True,
            "target_pid": target_pid,
            "target_exists": True,
            "is_waiting_lock": is_waiting,
            "waiting_pid": target_pid if is_waiting else None,
            "wait_event_type": target_node["wait_event_type"] if target_node else None,
            "wait_event": target_node["wait_event"] if target_node else None,
            "blocking_pids": direct_blockers,
            "blocking_chain": chain_nodes,
            "levels": levels,
            "sampled_at": now_iso(),
        }

    async def _fetch_activity(self, conn, pid: int) -> Optional[dict[str, Any]]:
        cur = await conn.execute(_ACTIVITY_SQL, (pid,))
        row = await cur.fetchone()
        if row is None:
            return None
        return dict(zip(_ACTIVITY_COLUMNS, row))

    async def _build_node(
        self,
        conn,
        pid: int,
        level: int,
        target_pid: int,
    ) -> Optional[dict[str, Any]]:
        activity = await self._fetch_activity(conn, pid)
        if activity is None:
            return None

        cur = await conn.execute("SELECT pg_blocking_pids(%s)", (pid,))
        row = await cur.fetchone()
        blockers = [int(p) for p in (row[0] or [])] if row else []

        lock_cur = await conn.execute(_LOCKS_SQL, (pid,))
        lock_rows = await lock_cur.fetchall()
        locks = [
            {
                "locktype": r[0],
                "relation": r[1] or None,
                "mode": r[2],
                "granted": bool(r[3]),
                "waiting": bool(r[4]),
            }
            for r in lock_rows
        ]
        ungranted = [lock for lock in locks if not lock["granted"]]
        waiting_lock = (
            activity["wait_event_type"] == "Lock" or bool(ungranted)
        )

        if pid == target_pid:
            role = "request"
        elif waiting_lock:
            role = "waiting_session"  # an intermediate waiter in a longer chain
        else:
            role = "lock_holder"

        activity.update(
            {
                "level": level,
                "role": role,
                "is_waiting_lock": waiting_lock,
                "blocking_pids": blockers,
                "locks": locks,
            }
        )
        return activity
