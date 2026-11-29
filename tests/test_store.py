"""SQLite store: schema, pragmas, lock, trials, run list, restart recovery."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from reliability_runner.models import Outcome, RunStatus
from reliability_runner.store import INTERRUPTED_ERROR, Store, StoreLockedError, utc_now


def _open(path: Path) -> Store:
    store = Store(str(path))
    store.open()
    return store


def _spec_json(*case_ids: str) -> str:
    return json.dumps({"cases": [{"id": case_id} for case_id in case_ids]})


def test_wal_and_foreign_keys(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    store = _open(path)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            # A trial of an unknown run violates the foreign key.
            store.add_trial_sync("missing", "case", 0, Outcome.PASSED, None, 1)
    finally:
        store.close()
    # WAL is a property of the file; read it once the store let go of its lock.
    conn = sqlite3.connect(path)
    try:
        assert conn.execute("PRAGMA journal_mode").fetchone() == ("wal",)
    finally:
        conn.close()


def test_second_open_of_the_same_database_fails_fast(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    store = _open(path)
    try:
        started = time.monotonic()
        with pytest.raises(StoreLockedError, match="in use by another process"):
            Store(str(path)).open()
        assert time.monotonic() - started < 1.0
        # Another process is refused the same way.
        code = (
            "import sys\n"
            "from reliability_runner.store import Store, StoreLockedError\n"
            "try:\n"
            f"    Store({str(path)!r}).open()\n"
            "except StoreLockedError as exc:\n"
            "    print(exc)\n"
            "    sys.exit(3)\n"
        )
        result = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, timeout=30, check=False
        )
        assert result.returncode == 3, result.stderr
        assert "run one server per database" in result.stdout
    finally:
        store.close()
    # Released on close.
    _open(path).close()


async def test_async_calls_run_on_the_store_thread(tmp_path: Path) -> None:
    store = _open(tmp_path / "db.sqlite")
    seen: list[str] = []
    original = store.get_run_sync

    def spy(run_id: str) -> object:
        seen.append(threading.current_thread().name)
        return original(run_id)

    store.get_run_sync = spy  # type: ignore[method-assign]
    try:
        await store.get_run("x")
        await store.get_run("y")
    finally:
        store.close()
    assert len(seen) == 2
    assert all(name.startswith("store") for name in seen), seen


def test_trials_in_case_order_then_trial_order(tmp_path: Path) -> None:
    store = _open(tmp_path / "db.sqlite")
    try:
        store.create_run_sync("r1", "demo", _spec_json("zeta", "alpha"), 4, utc_now())
        store.add_trial_sync("r1", "alpha", 1, Outcome.FAILED, "value differs", 5)
        store.add_trial_sync("r1", "zeta", 1, Outcome.PASSED, None, 4)
        store.add_trial_sync("r1", "alpha", 0, Outcome.PASSED, None, 3)
        store.add_trial_sync("r1", "zeta", 0, Outcome.ERRORED, "HTTP 500", 2)
        trials = store.trials_sync("r1")
        assert trials is not None
        assert [(t.case_id, t.trial) for t in trials] == [
            ("zeta", 0),
            ("zeta", 1),
            ("alpha", 0),
            ("alpha", 1),
        ]
        assert trials[0].outcome is Outcome.ERRORED
        assert trials[0].detail == "HTTP 500"
        assert trials[0].duration_ms == 2
        assert store.trials_sync("nope") is None
    finally:
        store.close()


def test_run_list_newest_first(tmp_path: Path) -> None:
    store = _open(tmp_path / "db.sqlite")
    try:
        same_time = utc_now()
        for run_id in ("a", "b", "c"):
            store.create_run_sync(run_id, f"run-{run_id}", "{}", 1, same_time)
        store.set_status_sync("b", RunStatus.COMPLETED, None, "pass")
        runs = store.list_runs_sync(10)
        assert [r.id for r in runs] == ["c", "b", "a"]
        assert runs[1].gate == "pass"
        assert runs[1].status is RunStatus.COMPLETED
        assert runs[0].gate is None
        assert [r.id for r in store.list_runs_sync(1)] == ["c"]
    finally:
        store.close()


def test_gate_column_added_to_an_older_database(tmp_path: Path) -> None:
    path = tmp_path / "old.sqlite"
    conn = sqlite3.connect(path)
    conn.executescript(
        "CREATE TABLE runs (id TEXT PRIMARY KEY, name TEXT NOT NULL, spec_json TEXT NOT NULL, "
        "status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, error TEXT, "
        "trials_total INTEGER NOT NULL);"
        "INSERT INTO runs VALUES ('old', 'old', '{}', 'completed', 't', 't', NULL, 1);"
    )
    conn.commit()
    conn.close()
    store = _open(path)
    try:
        row = store.get_run_sync("old")
        assert row is not None
        assert row.gate is None
        assert row.status is RunStatus.COMPLETED
    finally:
        store.close()


def test_run_and_trials_round_trip(tmp_path: Path) -> None:
    store = _open(tmp_path / "db.sqlite")
    try:
        store.create_run_sync("r1", "demo", "{}", 4, utc_now())
        store.add_trial_sync("r1", "b", 1, Outcome.FAILED, "value differs", 12)
        store.add_trial_sync("r1", "b", 0, Outcome.PASSED, None, 10)
        store.add_trial_sync("r1", "a", 0, Outcome.TIMED_OUT, "timed out after 1 s", 1000)
        with pytest.raises(sqlite3.IntegrityError):
            store.add_trial_sync("r1", "a", 0, Outcome.PASSED, None, 1)
        loaded = store.load_sync("r1")
        assert loaded is not None
        row, trials = loaded
        assert row.status is RunStatus.QUEUED
        assert row.trials_total == 4
        assert [(t.case_id, t.trial, t.outcome) for t in trials] == [
            ("a", 0, Outcome.TIMED_OUT),
            ("b", 0, Outcome.PASSED),
            ("b", 1, Outcome.FAILED),
        ]
        assert trials[2].detail == "value differs"
        assert trials[2].duration_ms == 12
        store.set_status_sync("r1", RunStatus.FAILED, "boom")
        failed = store.get_run_sync("r1")
        assert failed is not None
        assert failed.status is RunStatus.FAILED
        assert failed.error == "boom"
        assert store.load_sync("nope") is None
    finally:
        store.close()


def test_restart_marks_unfinished_runs_failed(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    store = _open(path)
    for run_id, status in [
        ("q", RunStatus.QUEUED),
        ("r", RunStatus.RUNNING),
        ("c", RunStatus.CANCELLING),
        ("done", RunStatus.COMPLETED),
        ("x", RunStatus.CANCELLED),
    ]:
        store.create_run_sync(run_id, run_id, "{}", 1, utc_now())
        store.set_status_sync(run_id, status)
    store.close()

    reopened = Store(str(path))
    assert reopened.open() == 3
    try:
        statuses = {}
        for run_id in ("q", "r", "c", "done", "x"):
            row = reopened.get_run_sync(run_id)
            assert row is not None
            statuses[run_id] = row.status
        assert statuses == {
            "q": RunStatus.FAILED,
            "r": RunStatus.FAILED,
            "c": RunStatus.FAILED,
            "done": RunStatus.COMPLETED,
            "x": RunStatus.CANCELLED,
        }
        row = reopened.get_run_sync("r")
        assert row is not None
        assert row.error == INTERRUPTED_ERROR == "interrupted by a server restart"
        done = reopened.get_run_sync("done")
        assert done is not None
        assert done.error is None
    finally:
        reopened.close()


async def test_async_wrappers(tmp_path: Path) -> None:
    store = _open(tmp_path / "db.sqlite")
    try:
        await store.create_run("r1", "demo", "{}", 1, utc_now())
        await store.add_trial("r1", "a", 0, Outcome.ERRORED, "exit code 1", 3)
        await store.set_status("r1", RunStatus.COMPLETED)
        loaded = await store.load("r1")
        assert loaded is not None
        assert loaded[0].status is RunStatus.COMPLETED
        assert loaded[1][0].outcome is Outcome.ERRORED
    finally:
        store.close()


def test_closed_store_refuses(tmp_path: Path) -> None:
    store = _open(tmp_path / "db.sqlite")
    store.close()
    with pytest.raises(RuntimeError, match="not open"):
        store.get_run_sync("x")
