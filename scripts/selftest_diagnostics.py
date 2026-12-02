"""End-to-end self-test for request-number diagnostics.

Verifies the diagnostic contract added to the delivery-report API:

1. A daily-report query carries a request number (``request_id`` query param
   or ``X-Request-ID`` header; the server also generates one when omitted).
2. ``GET /diagnostics/requests/{id}`` returns exactly one of
   ``waiting_connection`` / ``running`` / ``waiting_lock`` / ``finished``.
3. Queueing: with both pool connections busy, the third numbered request is
   diagnosed as ``waiting_connection`` with a queue position.
4. Lock waiting: a real ``psql`` session holds ``LOCK TABLE waybills``; two
   numbered reports occupying BOTH pool connections are both diagnosed
   ``waiting_lock``, and the measured PostgreSQL blocking chain lists the
   locker session PID at level 1 -- rooted at each request's own backend PID.
5. Connection handoff / identity: after the lock is released and the original
   requests finish, a later report may borrow the same backend PID under a
   new lock. Diagnosing the ORIGINAL ids still returns their archived lock
   wait (original locker), never the new request's chain.
6. Reconnect identity: a ``fail=true`` request records the old backend PID;
   pool recovery reopens the same logical conn_no with a NEW PID; the failed
   request is ``finished`` and later queries work.
7. Retention: 105 numbered finished records leave exactly the latest 100 in
   the history ring; the oldest five are gone (404).
8. Optional unit check (when ``psycopg`` is importable): an unreachable
   diagnostic database makes the sampler raise ``DiagnosticsUnavailable``
   (the API maps that to "诊断暂不可用" without touching report processing).

HTTP parts use only the Python standard library. Lock parts need a ``psql``
binary on ``PATH`` (or ``$PSQL``); connection parameters default to the
Docker Compose host mapping (``127.0.0.1:55432``, report/report). Without
psql the lock/handoff sections are reported SKIP while everything else runs.

Usage:
    python scripts/selftest_diagnostics.py [base_url]
    PSQL=/path/to/psql PGPORT=55432 python scripts/selftest_diagnostics.py
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
import uuid
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
SITE = "SHA"
TAG = uuid.uuid4().hex[:12]
PASS = 0
FAIL = 0
SKIP = 0

PGHOST = os.environ.get("PGHOST", "127.0.0.1")
PGPORT = os.environ.get("PGPORT", "55432")
PGUSER = os.environ.get("PGUSER", "report")
PGDATABASE = os.environ.get("PGDATABASE", "report")
PGPASSWORD = os.environ.get("PGPASSWORD", "report")
PSQL_BIN = os.environ.get("PSQL") or shutil.which("psql")


# --------------------------------------------------------------------------- #
# HTTP helpers
# --------------------------------------------------------------------------- #
def call(method: str, path: str, body: dict | None = None,
         timeout: float = 40, headers: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"detail": raw}


def get(path: str, **kw):
    return call("GET", path, **kw)


def check(name: str, ok: bool, detail: str = "") -> None:
    global PASS, FAIL
    if ok:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def skip(name: str, why: str) -> None:
    global SKIP
    SKIP += 1
    print(f"  [SKIP] {name} ({why})")


def wait_healthy() -> None:
    for _ in range(60):
        try:
            status, _ = get("/health", timeout=5)
            if status == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"API did not become healthy at {BASE}")


def diag(rid: str) -> tuple[int, dict]:
    return get(f"/diagnostics/requests/{rid}", timeout=15)


def wait_diag_status(rid: str, wanted: str, timeout: float = 15.0,
                    interval: float = 0.35) -> dict:
    """Poll the diagnostic endpoint until status == wanted (or timeout)."""
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        status, payload = diag(rid)
        last = payload if status == 200 else {"http_status": status, "body": payload}
        if status == 200 and payload.get("status") == wanted:
            return payload
        time.sleep(interval)
    raise AssertionError(f"request {rid} never reached status {wanted}; last={last}")


def wait_pool_checked_out(n: int, timeout: float = 8.0) -> dict:
    deadline = time.time() + timeout
    snap = {}
    while time.time() < deadline:
        status, snap = get("/debug/pool", timeout=10)
        if status == 200 and snap.get("checked_out") == n:
            return snap
        time.sleep(0.25)
    raise AssertionError(f"pool checked_out never became {n}; last={snap}")


# --------------------------------------------------------------------------- #
# psql lock holder (drives a real PostgreSQL session that locks waybills)
# --------------------------------------------------------------------------- #
def psql_env(application_name: str | None = None) -> dict:
    env = os.environ.copy()
    env["PGHOST"] = PGHOST
    env["PGPORT"] = PGPORT
    env["PGUSER"] = PGUSER
    env["PGDATABASE"] = PGDATABASE
    env["PGPASSWORD"] = PGPASSWORD
    if application_name:
        env["PGAPPNAME"] = application_name
    return env


def psql_query(sql: str, timeout: float = 15.0) -> str | None:
    if not PSQL_BIN:
        return None
    argv = [
        PSQL_BIN, "-h", PGHOST, "-p", PGPORT, "-U", PGUSER,
        "-d", PGDATABASE, "-tAc", sql,
    ]
    proc = subprocess.run(argv, env=psql_env(), capture_output=True,
                          text=True, timeout=timeout)
    if proc.returncode != 0:
        print(f"    psql query failed: {proc.stderr.strip()}")
    return proc.stdout.strip()


class LockHolder:
    """A psql session holding ACCESS EXCLUSIVE on waybills, idle in txn.

    The lock SQL is fed over stdin and the pipe is kept open so psql stays
    alive after ``LOCK TABLE`` (exactly the interactive demo). ``stop``
    rolls back and force-terminates the backend to guarantee release.
    """

    def __init__(self, tag: str):
        self.marker = f"diag-locker-{tag}"
        self.proc: subprocess.Popen | None = None
        self.pid: int | None = None

    def start(self) -> int:
        assert PSQL_BIN, "psql binary required"
        argv = [
            PSQL_BIN, "-h", PGHOST, "-p", PGPORT, "-U", PGUSER,
            "-d", PGDATABASE, "-v", "ON_ERROR_STOP=1",
        ]
        self.proc = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=psql_env(self.marker),
            text=True,
        )
        assert self.proc.stdin is not None
        self.proc.stdin.write("BEGIN;\n")
        self.proc.stdin.write("LOCK TABLE waybills IN ACCESS EXCLUSIVE MODE;\n")
        self.proc.stdin.flush()

        deadline = time.time() + 15
        while time.time() < deadline:
            out = psql_query(
                f"SELECT pid FROM pg_stat_activity "
                f"WHERE application_name = '{self.marker}' "
                f"AND pid <> pg_backend_pid()"
            )
            if out:
                self.pid = int(out.splitlines()[0].strip())
                break
            if self.proc.poll() is not None:
                err = self.proc.stderr.read() if self.proc.stderr else ""
                raise RuntimeError(f"locker psql exited early: {err}")
            time.sleep(0.25)
        if self.pid is None:
            raise RuntimeError("could not find locker backend pid")

        # Confirm the exclusive lock is actually granted.
        deadline = time.time() + 10
        while time.time() < deadline:
            out = psql_query(
                f"SELECT count(*) FROM pg_locks WHERE pid = {self.pid} "
                f"AND relation = 'waybills'::regclass AND mode = 'AccessExclusiveLock' "
                f"AND granted"
            )
            if out and out.splitlines()[0].strip() == "1":
                return self.pid
            time.sleep(0.25)
        raise RuntimeError(f"locker pid={self.pid} did not acquire the table lock")

    def stop(self) -> None:
        if self.proc is None:
            return
        try:
            if self.proc.stdin:
                self.proc.stdin.write("ROLLBACK;\n")
                self.proc.stdin.flush()
        except Exception:
            pass
        time.sleep(0.4)
        # Guarantee the backend (and thus the lock) is gone even if the
        # client is stuck; this is what ending the psql session does.
        if self.pid is not None:
            try:
                psql_query(f"SELECT pg_terminate_backend({self.pid})", timeout=10)
            except Exception:
                pass
        try:
            self.proc.terminate()
            self.proc.wait(timeout=5)
        except Exception:
            try:
                self.proc.kill()
            except Exception:
                pass
        self.proc = None


def chain_level_pids(payload: dict, level: int) -> list[int]:
    for lvl in payload.get("lock_wait", {}).get("levels", []):
        if lvl.get("level") == level:
            return list(lvl.get("pids", []))
    return []


def chain_node(payload: dict, pid: int) -> dict | None:
    for node in payload.get("lock_wait", {}).get("blocking_chain", []):
        if node.get("pid") == pid:
            return node
    return None


# --------------------------------------------------------------------------- #
# Optional in-process unit checks (only when the venv has psycopg + app code)
# --------------------------------------------------------------------------- #
def unit_sampler_failure() -> None:
    try:
        import psycopg  # noqa: F401
    except ImportError:
        skip("unit: sampler DiagnosticsUnavailable", "psycopg not importable in this python")
        return
    app_root = Path(__file__).resolve().parent.parent
    if str(app_root) not in sys.path:
        sys.path.insert(0, str(app_root))
    try:
        import asyncio
        from app.lockchain import LockChainSampler, DiagnosticsUnavailable

        async def probe():
            sampler = LockChainSampler(
                "postgresql://report:report@127.0.0.1:1/report",
                application_name="unit-bad-dsn",
            )
            try:
                await sampler.sample_request(12345)
                return None
            except DiagnosticsUnavailable as exc:
                return str(exc)
            finally:
                await sampler.aclose()

        err = asyncio.run(probe())
        check("sampler DB failure is wrapped as DiagnosticsUnavailable",
              bool(err), str(err))
    except Exception as exc:  # noqa: BLE001
        check("sampler DB failure is wrapped as DiagnosticsUnavailable",
              False, f"unexpected {type(exc).__name__}: {exc}")


# --------------------------------------------------------------------------- #
# Main scenario
# --------------------------------------------------------------------------- #
def main() -> int:
    print(f"== diagnostics self-test against {BASE} (tag={TAG}) ==")
    print(f"   psql: {PSQL_BIN or 'not found'} "
          f"({PGHOST}:{PGPORT}/{PGDATABASE} as {PGUSER})")
    wait_healthy()

    # ------------------------------------------- [0] id plumbing & 404
    print("[0] request number plumbing and lookup errors")
    status, r = get(f"/reports/daily?site_code={SITE}&request_id=hdr-probe-{TAG}",
                    headers={"X-Request-ID": f"header-id-{TAG}"})
    # query param wins over header
    check("request_id query param is echoed in response",
          status == 200 and r.get("request_id") == f"hdr-probe-{TAG}", f"{status} {r}")

    status, r = get(f"/reports/daily?site_code=BJ",
                    headers={"X-Request-ID": f"header-only-{TAG}"})
    check("X-Request-ID header is accepted when no query id",
          status == 200 and r.get("request_id") == f"header-only-{TAG}", f"{status} {r}")

    status, r = get("/reports/daily?site_code=GZ")
    generated = r.get("request_id", "")
    check("missing id is server-generated and returned",
          status == 200 and generated.startswith("req-"), f"{status} {r}")

    status, r = get("/reports/daily?site_code=SHA&request_id=bad%20id")
    check("malformed request_id is rejected with 422", status == 422, f"{status} {r}")

    status, r = diag(f"no-such-id-{TAG}")
    check("unknown request id -> 404 with Chinese hint",
          status == 404 and "未找到请求编号" in r.get("detail", ""), f"{status} {r}")

    status, d = diag(generated)
    check("generated id is diagnosable as finished",
          status == 200 and d.get("status") == "finished"
          and d.get("outcome") == "succeeded", f"{status} {d}")

    # ----------------------------- duplicate active id -> 409 uniqueness
    print("[1] duplicate active request number is rejected")
    dup_id = f"dup-{TAG}"
    with ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(call, "GET",
                       f"/reports/daily?site_code={SITE}&delay_ms=2000&request_id={dup_id}",
                       timeout=30)
        time.sleep(0.4)  # let the first admit and occupy a connection
        f2 = ex.submit(call, "GET",
                       f"/reports/daily?site_code={SITE}&delay_ms=0&request_id={dup_id}",
                       timeout=30)
        s1, b1 = f1.result()
        s2, b2 = f2.result()
    codes = sorted([s1, s2])
    check("two concurrent same-id requests: one 200, one 409",
          codes == [200, 409], f"statuses={codes} bodies={b1} {b2}")
    check("409 body explains duplicate active number",
          409 in (s1, s2) and "已有正在执行" in json.dumps([b1, b2], ensure_ascii=False),
          f"{s1} {b1} | {s2} {b2}")

    # ------------------------------------------------------- queue states
    print("[2] queueing: third numbered request waits for a pool connection")
    busy_ids = [f"q-busy-a-{TAG}", f"q-busy-b-{TAG}"]
    wait_id = f"q-wait-{TAG}"
    with ThreadPoolExecutor(max_workers=4) as ex:
        bfuts = [
            ex.submit(call, "GET",
                      f"/reports/daily?site_code={SITE}&delay_ms=2500&request_id={bid}",
                      timeout=40)
            for bid in busy_ids
        ]
        snap = wait_pool_checked_out(2)
        check("both pool connections checked out",
              snap["checked_out"] == 2 and snap["opened"] == 2, str(snap))

        wfut = ex.submit(call, "GET",
                         f"/reports/daily?site_code={SITE}&request_id={wait_id}",
                         timeout=40)
        qd = wait_diag_status(wait_id, "waiting_connection", timeout=8)
        check("queued request diagnosed as waiting_connection",
              qd["status"] == "waiting_connection"
              and qd["status_label"] == "等连接（排队等待连接池名额）", str(qd))
        check("queued request has no backend pid yet and a queue position",
              qd.get("connection") is None and isinstance(qd.get("queue_position"), int)
              and qd["queue_position"] >= 1, str(qd))

        status, listing = get("/diagnostics/requests", timeout=10)
        active_ids = [a["request_id"] for a in listing.get("active", [])]
        check("list endpoint shows the queued id and counts waiters",
              status == 200 and wait_id in active_ids
              and listing["counts"]["waiting_connection"] >= 1, str(listing.get("counts")))

        wstatus, wbody = wfut.result()
        busy_results = [f.result() for f in bfuts]
        check("queued request eventually returns 200",
              wstatus == 200 and wbody.get("request_id") == wait_id,
              f"{wstatus} {wbody}")
        check("both busy requests return 200",
              all(s == 200 for s, _ in busy_results), str(busy_results))

    time.sleep(0.3)
    status, qd2 = diag(wait_id)
    check("queued id ends as finished/succeeded",
          status == 200 and qd2["status"] == "finished"
          and qd2["outcome"] == "succeeded", f"{status} {qd2}")
    _, pool_after = get("/debug/pool")
    check("pool drains back to zero checked out",
          pool_after["checked_out"] == 0 and pool_after["waiters"] == 0, str(pool_after))

    # --------------------------------------------- lock chain + both conns
    lock_enabled = PSQL_BIN is not None
    locker1 = LockHolder(TAG + "-1") if lock_enabled else None
    locker2 = LockHolder(TAG + "-2") if lock_enabled else None
    r1_id = f"lock-r1-{TAG}"
    r2_id = f"lock-r2-{TAG}"
    r4_id = f"handoff-r4-{TAG}"
    r1_pid = r2_pid = r4_pid = None
    l1_pid = l2_pid = None

    if lock_enabled:
        print("[3] lock waiting: psql locks waybills; both report conns block")
        try:
            l1_pid = locker1.start()
            print(f"    locker L1 pid={l1_pid} app={locker1.marker}")

            with ThreadPoolExecutor(max_workers=3) as ex:
                f_r1 = ex.submit(call, "GET",
                                 f"/reports/daily?site_code={SITE}&request_id={r1_id}",
                                 timeout=90)
                f_r2 = ex.submit(call, "GET",
                                 f"/reports/daily?site_code={SITE}&request_id={r2_id}",
                                 timeout=90)

                d1 = wait_diag_status(r1_id, "waiting_lock", timeout=20)
                d2 = wait_diag_status(r2_id, "waiting_lock", timeout=20)
                r1_pid = d1["connection"]["backend_pid"]
                r2_pid = d2["connection"]["backend_pid"]

                check("R1 diagnosed waiting_lock with diagnostics available",
                      d1["status"] == "waiting_lock"
                      and d1["status_label"] == "等数据库锁"
                      and d1.get("diagnostics_available") is True, str(d1)[:400])
                check("R2 diagnosed waiting_lock with diagnostics available",
                      d2["status"] == "waiting_lock"
                      and d2.get("diagnostics_available") is True, str(d2)[:400])

                for name, d, own_pid, locker_pid, locker_marker in (
                    ("R1", d1, r1_pid, l1_pid, locker1.marker),
                    ("R2", d2, r2_pid, l1_pid, locker1.marker),
                ):
                    lw = d.get("lock_wait", {})
                    check(f"{name}: chain root is the request's OWN backend pid",
                          lw.get("waiting_pid") == own_pid
                          and lw.get("target_pid") == own_pid
                          and chain_level_pids(d, 0) == [own_pid],
                          f"own={own_pid} chain={lw.get('levels')}")
                    check(f"{name}: level-1 lists the psql locker session pid {locker_pid}",
                          locker_pid in chain_level_pids(d, 1),
                          f"levels={lw.get('levels')}")
                    node = chain_node(d, locker_pid)
                    check(f"{name}: blocker node is the LOCK TABLE psql session",
                          node is not None
                          and node.get("application_name") == locker_marker
                          and "LOCK TABLE waybills" in (node.get("query") or "")
                          and node.get("role") == "lock_holder",
                          f"node={node}")
                    check(f"{name}: chain contains >=2 levels/nodes and PG wait event",
                          len(lw.get("blocking_chain", [])) >= 2
                          and lw.get("wait_event_type") == "Lock"
                          and lw.get("wait_event") == "relation",
                          f"wait={lw.get('wait_event_type')}/{lw.get('wait_event')}")

                check("the two blocked reports use DIFFERENT backend pids (both pool conns)",
                      r1_pid != r2_pid, f"r1={r1_pid} r2={r2_pid}")

                # Independent cross-check straight from PostgreSQL.
                out = psql_query(
                    f"SELECT pid || '|' || coalesce(wait_event_type,'') || '|' "
                    f"|| coalesce(wait_event,'') FROM pg_stat_activity "
                    f"WHERE application_name = 'daily-report req={r1_id}'"
                )
                check("PG-side: R1 backend carries the request marker and waits on Lock",
                      bool(out) and out.splitlines()[0].startswith(f"{r1_pid}|Lock|"),
                      f"pg_stat_activity={out!r}")
                out2 = psql_query(
                    f"SELECT pid || '|' || coalesce(wait_event_type,'') "
                    f"FROM pg_stat_activity WHERE application_name = 'daily-report req={r2_id}'"
                )
                check("PG-side: R2 backend carries its own request marker and waits on Lock",
                      bool(out2) and out2.splitlines()[0] == f"{r2_pid}|Lock",
                      f"pg_stat_activity={out2!r}")

                _, busy_pool = get("/debug/pool", timeout=10)
                check("diagnostics works while both report connections are checked out",
                      busy_pool["checked_out"] == 2, str(busy_pool))
                _, listing = get("/diagnostics/requests", timeout=10)
                check("list endpoint counts 2 waiting-lock active requests",
                      listing["counts"].get("waiting_lock") >= 2,
                      str(listing["counts"]))

                # --------------------------------- [4] release + handoff identity
                print("[4] lock release, connection handoff and original-request identity")
                locker1.stop()
                l1_pid_after = l1_pid
                s_r1, b_r1 = f_r1.result(timeout=60)
                s_r2, b_r2 = f_r2.result(timeout=60)
                check("R1 returns 200 after lock release", s_r1 == 200, f"{s_r1} {b_r1}")
                check("R2 returns 200 after lock release", s_r2 == 200, f"{s_r2} {b_r2}")

            time.sleep(0.5)

            # New lock + new request; the pool will hand a recycled backend to it.
            l2_pid = locker2.start()
            print(f"    locker L2 pid={l2_pid} app={locker2.marker}")
            with ThreadPoolExecutor(max_workers=1) as ex:
                f_r4 = ex.submit(call, "GET",
                                 f"/reports/daily?site_code={SITE}&request_id={r4_id}",
                                 timeout=90)
                d4 = wait_diag_status(r4_id, "waiting_lock", timeout=20)
                r4_pid = d4["connection"]["backend_pid"]
                check("R4 (next report) is diagnosed waiting on the NEW locker L2",
                      l2_pid in chain_level_pids(d4, 1)
                      and d4["lock_wait"]["waiting_pid"] == r4_pid,
                      f"r4={r4_pid} levels={d4['lock_wait'].get('levels')}")
                check("R4 borrowed a backend previously used by R1/R2 (PID handoff)",
                      r4_pid in (r1_pid, r2_pid),
                      f"r4={r4_pid} r1={r1_pid} r2={r2_pid}")

                # THE key identity clause: diagnose the ORIGINAL finished ids
                # while their old PID may now serve R4 under a different lock.
                st1, d1f = diag(r1_id)
                st2, d2f = diag(r2_id)
                check("original R1 diagnose is finished with archived chain",
                      st1 == 200 and d1f["status"] == "finished"
                      and d1f.get("lock_wait_source") == "archived_during_request"
                      and d1f["lock_wait"]["waiting_pid"] == r1_pid,
                      f"{st1} {str(d1f)[:500]}")
                archived_l1 = chain_node(d1f, l1_pid)
                check("R1 archived chain still names ORIGINAL locker L1 (pid %s), not L2"
                      % l1_pid,
                      archived_l1 is not None
                      and archived_l1.get("application_name") == locker1.marker
                      and chain_node(d1f, l2_pid) is None,
                      f"archived chain pids={[n['pid'] for n in d1f.get('lock_wait',{}).get('blocking_chain',[])]}")
                check(f"original R2 archived chain also belongs to R2 (root pid {r2_pid})",
                      st2 == 200 and d2f["status"] == "finished"
                      and d2f["lock_wait"]["waiting_pid"] == r2_pid
                      and l1_pid in chain_level_pids(d2f, 1)
                      and chain_node(d2f, l2_pid) is None,
                      f"{st2} {str(d2f)[:500]}")

                locker2.stop()
                s_r4, b_r4 = f_r4.result(timeout=60)
                check("R4 returns 200 after L2 release", s_r4 == 200, f"{s_r4} {b_r4}")

            time.sleep(0.3)
        finally:
            locker1.stop()
            locker2.stop()
    else:
        for name in ("[3] lock waiting chain", "[4] connection handoff identity"):
            skip(name, "psql not found on PATH (set PSQL or install postgresql-client)")

    # --------------------------------------------- [5] reconnect identity
    print("[5] failure reconnect: record keeps old PID; pool reopens same conn_no")
    reconn_id = f"reconn-{TAG}"
    status, err = get(f"/reports/daily?site_code=SHA&fail=true&request_id={reconn_id}",
                      timeout=30)
    check("fail=true report returns 500", status == 500
          and "query execution error" in err.get("detail", ""), f"{status} {err}")
    time.sleep(0.8)  # let pool recovery reopen the replacement connection
    status, dr = diag(reconn_id)
    old_pid = dr.get("connection", {}).get("backend_pid") if status == 200 else None
    reconn_conn_no = dr.get("connection", {}).get("conn_no") if status == 200 else None
    failed_error = (dr.get("error") or "") if status == 200 else ""
    check("failed request is diagnosed finished/outcome=failed with its bound PID",
          status == 200 and dr.get("status") == "finished"
          and dr.get("outcome") == "failed" and old_pid is not None
          and "query execution error" in failed_error,
          f"{status} {str(dr)[:400]}")

    _, pool_rec = get("/debug/pool")
    idle_by_no = {c["conn_no"]: c for c in pool_rec.get("idle_connections", [])}
    check("pool still has exactly 2 logical slots, zero checked out",
          pool_rec.get("opened") == 2 and pool_rec.get("checked_out") == 0
          and pool_rec.get("waiters") == 0, str(pool_rec))
    if reconn_conn_no in idle_by_no:
        new_pid = idle_by_no[reconn_conn_no]["backend_pid"]
        check(f"conn#{reconn_conn_no} reopened with a NEW backend pid "
              f"(old={old_pid}, new={new_pid})",
              new_pid is not None and new_pid != old_pid,
              f"old={old_pid} idle={idle_by_no[reconn_conn_no]}")
    else:
        check("recovered conn slot is idle and inspectable", False, str(pool_rec))

    status, ok = get(f"/reports/daily?site_code=SHA&request_id=after-reconn-{TAG}",
                     timeout=30)
    check("normal report after reconnect recovery works", status == 200, f"{status} {ok}")
    status, da = diag(f"after-reconn-{TAG}")
    check("post-reconnect request diagnosed finished",
          status == 200 and da["status"] == "finished", f"{status} {da}")

    # --------------------------------------------- [6] 100-record retention
    print("[6] finished history retains exactly the latest 100 records")
    n_ret = 105
    ret_ids = [f"ret100-{TAG}-{i:03d}" for i in range(n_ret)]
    for rid in ret_ids:
        s, _ = get(f"/reports/daily?site_code=SHA&request_id={rid}", timeout=30)
        if s != 200:
            check(f"retention batch request {rid} succeeds", False, f"status={s}")
            break
    else:
        check(f"fired {n_ret} numbered reports successfully", True)

    status, listing = get("/diagnostics/requests?limit=100", timeout=20)
    finished_ids = [r["request_id"] for r in listing.get("finished_recent", [])]
    check("list returns exactly 100 finished records",
          status == 200 and len(finished_ids) == 100
          and listing["counts"]["finished_kept"] == 100
          and listing["counts"]["finished_retention"] == 100,
          f"len={len(finished_ids)} counts={listing.get('counts')}")
    expected_kept = set(ret_ids[5:])  # newest 100 of the 105
    check("kept records are the newest 100 of the batch (oldest 5 evicted)",
          set(finished_ids) == expected_kept
          and finished_ids[0] == ret_ids[-1],
          f"first={finished_ids[:3]} last={finished_ids[-3:]}")
    for evicted in (ret_ids[0], ret_ids[1], ret_ids[4]):
        s, _ = diag(evicted)
        check(f"evicted record {evicted} is now 404", s == 404, f"status={s}")
    for kept in (ret_ids[5], ret_ids[-1]):
        s, d = diag(kept)
        check(f"retained record {kept} is diagnosable as finished",
              s == 200 and d.get("status") == "finished", f"status={s}")

    # --------------------------------------------- [7] sampler failure unit
    print("[7] diagnostic sampling failure handling (optional unit)")
    unit_sampler_failure()

    print(f"\n== result: {PASS} passed, {FAIL} failed, {SKIP} skipped ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
