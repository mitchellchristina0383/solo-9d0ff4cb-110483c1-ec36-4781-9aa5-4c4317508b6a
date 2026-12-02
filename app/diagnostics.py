"""Request-number registry and diagnostic state for the daily-report API.

Every ``GET /reports/daily`` request may carry a caller-supplied request
number (``request_id`` query parameter or ``X-Request-ID`` header); when it
is omitted the API generates one and returns it in the response body.

The registry keeps:

* one :class:`RequestRecord` per active request, keyed by request id;
* a bounded history of the **most recent 100 finished records**
  (``collections.deque(maxlen=100)``), including failed requests, because a
  failed report is also a request that has ended.

Identity rule under pool churn
------------------------------
When a request checks out a pool connection we copy that physical
connection's PostgreSQL backend PID into the record (``backend_pid``) and
never re-derive it from the pool at diagnostic time. The lock-chain
sampler keys exclusively off that stored PID. Consequently, even if during
sampling the connection is returned to the pool, borrowed by the next
daily report (same backend PID reused), or replaced by a reconnect (same
logical ``conn_no``, new PID), the lock wait reported for this request is
the one that belonged to the original request's backend.

Finished records are never live-sampled by PID again: a pooled backend PID
can be reused by a later request, so a live query for an old PID could
describe someone else's lock wait. A finished record instead carries the
last lock-wait snapshot that was sampled while the original request was
still active (``last_lock_wait``).
"""
from __future__ import annotations

import itertools
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

#: Waiting for a pool connection (FIFO queue).
STATUS_WAITING_CONNECTION = "waiting_connection"
#: Connection acquired; report SQL is running (lock state is sampled live).
STATUS_RUNNING = "running"
#: Live PostgreSQL sampling shows this request's backend waiting on a lock.
STATUS_WAITING_LOCK = "waiting_lock"
#: Request completed (succeeded or failed); retained in the 100-record ring.
STATUS_FINISHED = "finished"

STATUS_LABELS_ZH: dict[str, str] = {
    STATUS_WAITING_CONNECTION: "等连接（排队等待连接池名额）",
    STATUS_RUNNING: "运行中",
    STATUS_WAITING_LOCK: "等数据库锁",
    STATUS_FINISHED: "已结束",
}

#: Number of finished records retained (requirement: 最近 100 条结束记录).
FINISHED_KEEP = 100


class DuplicateRequestError(Exception):
    """An active request already uses the supplied request id."""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class RequestRecord:
    """Mutable lifecycle record for one request number."""

    request_id: str
    seq: int
    site_code: str
    caliber_version: int
    caliber_metric: str
    created_at: str = field(default_factory=now_iso)

    #: Lifecycle phase tracked by the request worker. ``waiting_lock`` is
    #: additionally set from live diagnostic sampling.
    phase: str = STATUS_WAITING_CONNECTION

    #: Logical pool slot (1/2) and the *immutable-for-this-request* PG PID.
    conn_no: Optional[int] = None
    backend_pid: Optional[int] = None
    application_name: Optional[str] = None

    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    duration_ms: Optional[float] = None

    outcome: Optional[str] = None  # "succeeded" | "failed"
    error: Optional[str] = None
    report: Optional[dict[str, Any]] = None

    #: Last measured lock-chain snapshot while this request was active.
    last_lock_wait: Optional[dict[str, Any]] = None
    last_sampled_at: Optional[str] = None

    #: 1-based FIFO position among requests currently waiting for a slot.
    queue_position: Optional[int] = None

    def mark_running(self, pc: Any) -> None:
        """Bind the record to the exact physical backend it checked out."""
        self.phase = STATUS_RUNNING
        self.conn_no = pc.conn_no
        self.backend_pid = pc.backend_pid
        self.application_name = getattr(pc, "application_name", None)
        self.started_at = now_iso()

    def finish(
        self,
        outcome: str,
        *,
        error: Optional[str] = None,
        report: Optional[dict[str, Any]] = None,
    ) -> None:
        self.phase = STATUS_FINISHED
        self.finished_at = now_iso()
        self.outcome = outcome
        self.error = error
        self.report = report
        if self.started_at is not None:
            try:
                t0 = datetime.fromisoformat(self.started_at)
                t1 = datetime.fromisoformat(self.finished_at)
                self.duration_ms = round((t1 - t0).total_seconds() * 1000, 1)
            except ValueError:  # pragma: no cover - our own ISO format
                pass

    def connection_dict(self) -> Optional[dict[str, Any]]:
        if self.conn_no is None:
            return None
        return {"conn_no": self.conn_no, "backend_pid": self.backend_pid}

    def summary(self) -> dict[str, Any]:
        """Compact view for list endpoints."""
        return {
            "request_id": self.request_id,
            "seq": self.seq,
            "site_code": self.site_code,
            "caliber_version": self.caliber_version,
            "caliber_metric": self.caliber_metric,
            "status": self.phase,
            "status_label": STATUS_LABELS_ZH[self.phase],
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_ms": self.duration_ms,
            "outcome": self.outcome,
            "connection": self.connection_dict(),
            "queue_position": self.queue_position,
            "observed_lock_wait": self.last_lock_wait is not None,
        }

    def detail(
        self,
        *,
        live_status: Optional[str] = None,
        lock_wait: Optional[dict[str, Any]] = None,
        diagnostics_available: bool = True,
        message: Optional[str] = None,
        sampling: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        """Full by-id diagnostic payload."""
        status = live_status or self.phase
        payload = self.summary()
        payload["status"] = status
        payload["status_label"] = STATUS_LABELS_ZH.get(status, status)
        payload["application_name"] = self.application_name
        payload["error"] = self.error
        payload["report"] = self.report
        payload["diagnostics_available"] = diagnostics_available
        if message:
            payload["message"] = message
        if sampling is not None:
            payload["sampling"] = sampling
        if lock_wait is not None:
            payload["lock_wait"] = lock_wait
        elif self.phase == STATUS_FINISHED and self.last_lock_wait is not None:
            # Never re-sample a recycled PID: return the snapshot captured
            # while this original request was active.
            payload["lock_wait"] = self.last_lock_wait
            payload["lock_wait_source"] = "archived_during_request"
        elif self.last_lock_wait is not None and not diagnostics_available:
            payload["lock_wait"] = self.last_lock_wait
            payload["lock_wait_source"] = "last_known_before_sampling_failure"
        return payload


class RequestRegistry:
    """In-memory request table with a 100-record finished ring buffer."""

    def __init__(self, finished_keep: int = FINISHED_KEEP):
        self._active: dict[str, RequestRecord] = {}
        self._finished: deque[RequestRecord] = deque(maxlen=finished_keep)
        self._seq = itertools.count(1)

    def admit(
        self,
        request_id: str,
        site_code: str,
        caliber: Any,
    ) -> RequestRecord:
        """Create the record at admission time (before pool acquisition)."""
        if request_id in self._active:
            raise DuplicateRequestError(request_id)
        # A repeated id that only survives in finished history supersedes the
        # old record, so fixed demo/rerun ids keep working.
        if any(r.request_id == request_id for r in self._finished):
            self._finished = deque(
                (r for r in self._finished if r.request_id != request_id),
                maxlen=self._finished.maxlen or FINISHED_KEEP,
            )
        rec = RequestRecord(
            request_id=request_id,
            seq=next(self._seq),
            site_code=site_code,
            caliber_version=caliber.version,
            caliber_metric=caliber.metric,
        )
        self._active[request_id] = rec
        self._refresh_queue_positions()
        return rec

    def mark_running(self, rec: RequestRecord, pc: Any) -> None:
        rec.mark_running(pc)
        self._refresh_queue_positions()

    def mark_lock_observed(self, rec: RequestRecord, sample: dict[str, Any]) -> None:
        rec.phase = STATUS_WAITING_LOCK
        rec.last_lock_wait = sample
        rec.last_sampled_at = sample.get("sampled_at")

    def mark_running_again(self, rec: RequestRecord) -> None:
        if rec.phase == STATUS_WAITING_LOCK:
            rec.phase = STATUS_RUNNING

    def finish(
        self,
        rec: RequestRecord,
        outcome: str,
        *,
        error: Optional[str] = None,
        report: Optional[dict[str, Any]] = None,
    ) -> None:
        rec.finish(outcome, error=error, report=report)
        self._active.pop(rec.request_id, None)
        self._finished.append(rec)  # deque(maxlen=100) evicts the oldest
        self._refresh_queue_positions()

    def get(self, request_id: str) -> Optional[RequestRecord]:
        rec = self._active.get(request_id)
        if rec is not None:
            return rec
        for old in reversed(self._finished):
            if old.request_id == request_id:
                return old
        return None

    def active(self) -> list[RequestRecord]:
        return sorted(self._active.values(), key=lambda r: r.seq)

    def finished(self) -> list[RequestRecord]:
        """Finished records, newest first."""
        return list(reversed(self._finished))

    def counts(self) -> dict[str, int]:
        return {
            "active": len(self._active),
            "waiting_connection": sum(
                1 for r in self._active.values()
                if r.phase == STATUS_WAITING_CONNECTION
            ),
            "running": sum(
                1 for r in self._active.values()
                if r.phase in (STATUS_RUNNING, STATUS_WAITING_LOCK)
            ),
            "waiting_lock": sum(
                1 for r in self._active.values()
                if r.phase == STATUS_WAITING_LOCK
            ),
            "finished_kept": len(self._finished),
            "finished_retention": self._finished.maxlen or FINISHED_KEEP,
        }

    def _refresh_queue_positions(self) -> None:
        waiting = sorted(
            (r for r in self._active.values()
             if r.phase == STATUS_WAITING_CONNECTION),
            key=lambda r: r.seq,
        )
        for position, rec in enumerate(waiting, start=1):
            rec.queue_position = position
        for rec in self._active.values():
            if rec.phase != STATUS_WAITING_CONNECTION:
                rec.queue_position = None
