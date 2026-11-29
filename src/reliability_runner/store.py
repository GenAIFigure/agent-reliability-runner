"""Run and trial storage in SQLite.

One connection, guarded by a lock, in WAL mode with foreign keys on. The
async methods run the SQLite calls on the store's own single thread, so the
event loop never waits on the disk and the default executor is not used.

The database belongs to one process: the connection runs in exclusive
locking mode and takes the lock when it opens, so a second server on the
same file fails at startup with StoreLockedError instead of waiting.

The stored run spec is the validated RunSpec. It holds environment variable
names for secrets, never their values, and nothing else is stored that a
spec did not contain. Trial details are the short texts produced by targets
and checkers, redacted and cut by the runner before they get here.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from reliability_runner.models import Outcome, RunStatus, RunSummary, TrialView

__all__ = ["INTERRUPTED_ERROR", "RunRow", "Store", "StoreLockedError", "utc_now"]

INTERRUPTED_ERROR = "interrupted by a server restart"

_UNFINISHED = (RunStatus.QUEUED.value, RunStatus.RUNNING.value, RunStatus.CANCELLING.value)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    error TEXT,
    trials_total INTEGER NOT NULL,
    gate TEXT
);
CREATE INDEX IF NOT EXISTS runs_status ON runs (status);
CREATE INDEX IF NOT EXISTS runs_created ON runs (created_at);
CREATE TABLE IF NOT EXISTS trials (
    run_id TEXT NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    case_id TEXT NOT NULL,
    trial INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    detail TEXT,
    duration_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, case_id, trial)
);
"""


def utc_now() -> str:
    """Current time as ISO 8601 UTC with milliseconds, for example 2026-11-29T10:00:00.000Z."""
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


_RUN_COLUMNS = "id, name, spec_json, status, created_at, updated_at, error, trials_total, gate"

GateValue = Literal["pass", "fail"]


class StoreLockedError(RuntimeError):
    """Another process holds the database."""


@dataclass(frozen=True)
class RunRow:
    id: str
    name: str
    spec_json: str
    status: RunStatus
    created_at: str
    updated_at: str
    error: str | None
    trials_total: int
    # Gate verdict, stored when a run with a gate completes.
    gate: GateValue | None = None


class Store:
    """SQLite store for runs and their trials.

    ``path`` ":memory:" gives a private in-memory database (local mode).
    """

    def __init__(self, path: str) -> None:
        self._path = path
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._executor: ThreadPoolExecutor | None = None

    # --- lifecycle ----------------------------------------------------------------

    def open(self) -> int:
        """Open the database, take its lock, create the schema and fail interrupted runs.

        Raises StoreLockedError when another process holds the database.
        Runs left in queued, running or cancelling by a previous process are
        marked failed with INTERRUPTED_ERROR. Returns how many were marked.
        """
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        # timeout=0: a database held by another process fails at once.
        conn = sqlite3.connect(self._path, check_same_thread=False, isolation_level=None, timeout=0)
        try:
            # Set before the first access, so WAL runs without shared memory
            # and the lock taken below is held until close.
            conn.execute("PRAGMA locking_mode=EXCLUSIVE")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN EXCLUSIVE")
            conn.execute("COMMIT")
        except sqlite3.OperationalError as exc:
            conn.close()
            if "locked" in str(exc) or "busy" in str(exc):
                raise StoreLockedError(
                    f"the database {self._path} is in use by another process; "
                    "run one server per database (RUNNER_DB_PATH)"
                ) from None
            raise
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.executescript(_SCHEMA)
        columns = {str(row[1]) for row in conn.execute("PRAGMA table_info(runs)")}
        if "gate" not in columns:
            # Databases written before the gate column existed.
            conn.execute("ALTER TABLE runs ADD COLUMN gate TEXT")
        self._conn = conn
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="store")
        with self._lock:
            cursor = conn.execute(
                "UPDATE runs SET status = ?, error = ?, updated_at = ? WHERE status IN (?, ?, ?)",
                (RunStatus.FAILED.value, INTERRUPTED_ERROR, utc_now(), *_UNFINISHED),
            )
            return cursor.rowcount

    def close(self) -> None:
        executor = self._executor
        self._executor = None
        if executor is not None:
            executor.shutdown(wait=True)
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _db(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("the store is not open")
        return self._conn

    async def _call[T](self, fn: Callable[..., T], *args: object) -> T:
        executor = self._executor
        if executor is None:
            raise RuntimeError("the store is not open")
        return await asyncio.get_running_loop().run_in_executor(executor, fn, *args)

    # --- synchronous core ---------------------------------------------------------------

    def create_run_sync(
        self, run_id: str, name: str, spec_json: str, trials_total: int, now: str
    ) -> None:
        with self._lock:
            self._db().execute(
                "INSERT INTO runs (id, name, spec_json, status, created_at, updated_at, error, "
                "trials_total) VALUES (?, ?, ?, ?, ?, ?, NULL, ?)",
                (run_id, name, spec_json, RunStatus.QUEUED.value, now, now, trials_total),
            )

    def set_status_sync(
        self,
        run_id: str,
        status: RunStatus,
        error: str | None = None,
        gate: GateValue | None = None,
    ) -> None:
        with self._lock:
            self._db().execute(
                "UPDATE runs SET status = ?, error = ?, gate = ?, updated_at = ? WHERE id = ?",
                (status.value, error, gate, utc_now(), run_id),
            )

    def add_trial_sync(
        self,
        run_id: str,
        case_id: str,
        trial: int,
        outcome: Outcome,
        detail: str | None,
        duration_ms: int,
    ) -> None:
        with self._lock:
            conn = self._db()
            conn.execute("BEGIN")
            try:
                conn.execute(
                    "INSERT INTO trials (run_id, case_id, trial, outcome, detail, duration_ms) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (run_id, case_id, trial, outcome.value, detail, duration_ms),
                )
                conn.execute("UPDATE runs SET updated_at = ? WHERE id = ?", (utc_now(), run_id))
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def get_run_sync(self, run_id: str) -> RunRow | None:
        with self._lock:
            row = (
                self._db()
                .execute(f"SELECT {_RUN_COLUMNS} FROM runs WHERE id = ?", (run_id,))  # noqa: S608 (constant column list)
                .fetchone()
            )
        return None if row is None else _run_row(row)

    def load_sync(self, run_id: str) -> tuple[RunRow, list[TrialView]] | None:
        """The run and its trials, read in one transaction.

        Trials are ordered by the case order of the spec, then by trial number.
        """
        with self._lock:
            conn = self._db()
            conn.execute("BEGIN")
            try:
                row = conn.execute(
                    f"SELECT {_RUN_COLUMNS} FROM runs WHERE id = ?",  # noqa: S608 (constant column list)
                    (run_id,),
                ).fetchone()
                trials = conn.execute(
                    "SELECT case_id, trial, outcome, detail, duration_ms FROM trials "
                    "WHERE run_id = ?",
                    (run_id,),
                ).fetchall()
            finally:
                conn.execute("COMMIT")
        if row is None:
            return None
        run = _run_row(row)
        return run, _ordered(run.spec_json, [_trial_view(item) for item in trials])

    def trials_sync(self, run_id: str) -> list[TrialView] | None:
        """Trials of a run in case order, then trial order; None for an unknown run."""
        loaded = self.load_sync(run_id)
        return None if loaded is None else loaded[1]

    def list_runs_sync(self, limit: int) -> list[RunSummary]:
        """The newest ``limit`` runs, newest first."""
        with self._lock:
            rows = (
                self._db()
                .execute(
                    "SELECT id, name, status, created_at, gate FROM runs "
                    "ORDER BY created_at DESC, rowid DESC LIMIT ?",
                    (limit,),
                )
                .fetchall()
            )
        return [
            RunSummary(
                id=str(run_id),
                name=str(name),
                status=RunStatus(str(status)),
                created_at=str(created_at),
                gate=_gate_value(gate),
            )
            for run_id, name, status, created_at, gate in rows
        ]

    # --- async wrappers (on the store's own thread) -----------------------------------

    async def create_run(
        self, run_id: str, name: str, spec_json: str, trials_total: int, now: str
    ) -> None:
        await self._call(self.create_run_sync, run_id, name, spec_json, trials_total, now)

    async def set_status(
        self,
        run_id: str,
        status: RunStatus,
        error: str | None = None,
        gate: GateValue | None = None,
    ) -> None:
        await self._call(self.set_status_sync, run_id, status, error, gate)

    async def add_trial(
        self,
        run_id: str,
        case_id: str,
        trial: int,
        outcome: Outcome,
        detail: str | None,
        duration_ms: int,
    ) -> None:
        await self._call(self.add_trial_sync, run_id, case_id, trial, outcome, detail, duration_ms)

    async def get_run(self, run_id: str) -> RunRow | None:
        return await self._call(self.get_run_sync, run_id)

    async def load(self, run_id: str) -> tuple[RunRow, list[TrialView]] | None:
        return await self._call(self.load_sync, run_id)

    async def trials(self, run_id: str) -> list[TrialView] | None:
        return await self._call(self.trials_sync, run_id)

    async def list_runs(self, limit: int) -> list[RunSummary]:
        return await self._call(self.list_runs_sync, limit)


def _gate_value(value: object) -> GateValue | None:
    if value == "pass":
        return "pass"
    if value == "fail":
        return "fail"
    return None


def _ordered(spec_json: str, trials: list[TrialView]) -> list[TrialView]:
    """Sort by the position of the case in the spec, then by trial number."""
    try:
        cases = json.loads(spec_json).get("cases", [])
        order = {str(case["id"]): index for index, case in enumerate(cases)}
    except (ValueError, AttributeError, KeyError, TypeError):
        order = {}
    last = len(order)
    return sorted(trials, key=lambda t: (order.get(t.case_id, last), t.case_id, t.trial))


def _run_row(row: Iterable[object]) -> RunRow:
    run_id, name, spec_json, status, created_at, updated_at, error, total, gate = tuple(row)
    return RunRow(
        id=str(run_id),
        name=str(name),
        spec_json=str(spec_json),
        status=RunStatus(str(status)),
        created_at=str(created_at),
        updated_at=str(updated_at),
        error=None if error is None else str(error),
        trials_total=int(str(total)),
        gate=_gate_value(gate),
    )


def _trial_view(row: Iterable[object]) -> TrialView:
    case_id, trial, outcome, detail, duration_ms = tuple(row)
    return TrialView(
        case_id=str(case_id),
        trial=int(str(trial)),
        outcome=Outcome(str(outcome)),
        detail=None if detail is None else str(detail),
        duration_ms=None if duration_ms is None else int(str(duration_ms)),
    )
