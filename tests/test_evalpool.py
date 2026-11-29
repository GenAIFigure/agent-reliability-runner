"""The evaluation pool: hard time limits, replacement, no blocking, clean shutdown."""

from __future__ import annotations

import asyncio
import multiprocessing
import os
import resource
import signal
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import AsyncIterator
from typing import Any

import pytest

from reliability_runner.evalpool import EvalError, EvalPool, EvalTimeout
from reliability_runner.jsonpath import TooManyMatches

# Catastrophic backtracking: runs far longer than any limit used here.
BURN = {"pattern": r"^(a|aa)+$", "text": "a" * 60 + "b"}
QUICK = {"pattern": r"\d+", "text": "order 42"}


async def wait_for(condition: Any, seconds: float = 5.0) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        await asyncio.sleep(0.02)
    return bool(condition())


def gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def child_pids() -> set[int]:
    """Live child processes of this process, from ps (works on macOS and Linux).

    Other pools alive in the session (conftest.eval_pool) are in the baseline
    each test takes first.
    """
    with subprocess.Popen(
        ["ps", "-A", "-o", "pid=,ppid="], stdout=subprocess.PIPE, text=True
    ) as ps:
        out, _ = ps.communicate(timeout=30)
    me = os.getpid()
    children = set()
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 2 and int(parts[1]) == me:
            children.add(int(parts[0]))
    # ps itself is a child while it runs.
    return children - {ps.pid}


def resource_tracker_pid() -> int | None:
    # The spawn start method starts one multiprocessing resource tracker per
    # interpreter; it is not a pool worker and exits with the interpreter.
    from multiprocessing import resource_tracker

    pid = getattr(resource_tracker._resource_tracker, "_pid", None)
    return pid if isinstance(pid, int) else None


class Ticker:
    """Counts event loop ticks and records the longest gap between two ticks."""

    def __init__(self, interval: float = 0.01) -> None:
        self.interval = interval
        self.ticks = 0
        self.max_gap = 0.0
        self._task: asyncio.Task[None] | None = None

    async def _run(self) -> None:
        last = time.monotonic()
        while True:
            await asyncio.sleep(self.interval)
            now = time.monotonic()
            self.max_gap = max(self.max_gap, now - last)
            last = now
            self.ticks += 1

    def __enter__(self) -> Ticker:
        self._task = asyncio.get_running_loop().create_task(self._run())
        return self

    def __exit__(self, *exc: object) -> None:
        assert self._task is not None
        self._task.cancel()


@pytest.fixture
async def pool() -> AsyncIterator[EvalPool]:
    async with EvalPool(1, 0.5) as p:
        yield p


# --- the time limit does not block anything ----------------------------------------------------


async def test_event_loop_keeps_ticking_while_a_worker_burns_cpu(pool: EvalPool) -> None:
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    old_pid = pool.worker_pids()[0]
    started = time.monotonic()
    with Ticker() as ticker, pytest.raises(EvalTimeout):
        await pool.run("regex_match", BURN)
    elapsed = time.monotonic() - started
    assert 0.5 <= elapsed < 1.5
    # About elapsed / interval ticks; at least half of them, and no long stall.
    assert ticker.ticks >= int(elapsed / ticker.interval) // 2
    assert ticker.max_gap < 0.1
    # The worker really burned CPU: its user time shows once it is reaped.
    assert await wait_for(lambda: gone(old_pid))
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    assert after.ru_utime - before.ru_utime >= 0.3


async def test_default_executor_stays_free_while_every_worker_is_busy() -> None:
    async with EvalPool(2, 1.0) as pool:
        burners = [asyncio.create_task(pool.run("regex_match", BURN)) for _ in range(2)]
        await asyncio.sleep(0.2)
        started = time.monotonic()
        assert await asyncio.wait_for(asyncio.to_thread(lambda: 42), 0.5) == 42
        assert time.monotonic() - started < 0.2
        pool_threads = [t.name for t in threading.enumerate() if t.name.startswith("evalpool")]
        assert pool_threads
        results = await asyncio.gather(*burners, return_exceptions=True)
        assert all(isinstance(r, EvalTimeout) for r in results)


# --- timeouts, crashes and cancellation replace the worker -------------------------------------


async def test_timed_out_worker_is_replaced_and_the_pool_keeps_working(pool: EvalPool) -> None:
    seen = set(pool.worker_pids())
    for _ in range(3):
        old = pool.worker_pids()[0]
        started = time.monotonic()
        with pytest.raises(EvalTimeout, match=r"longer than 0\.5 s"):
            await pool.run("regex_match", BURN)
        assert time.monotonic() - started < 1.5
        assert await pool.run("regex_match", QUICK) is True
        assert await wait_for(lambda old=old: gone(old))
        new = pool.worker_pids()
        assert len(new) == 1
        assert new[0] not in seen
        seen.update(new)


async def test_reviewer_regex_compile_is_bounded(pool: EvalPool) -> None:
    started = time.monotonic()
    with Ticker() as ticker, pytest.raises(EvalTimeout):
        await pool.run("regex_compile", {"pattern": "((((a{100}){100}){100}){100})"})
    elapsed = time.monotonic() - started
    assert 0.5 <= elapsed < 1.5
    assert ticker.max_gap < 0.1
    assert await pool.run("regex_compile", {"pattern": "a{100}"}) is None


async def test_worker_crash_is_eval_error_not_timeout() -> None:
    async with EvalPool(1, 5.0) as pool:
        pid = pool.worker_pids()[0]
        task = asyncio.create_task(pool.run("regex_match", BURN))
        await asyncio.sleep(0.3)
        started = time.monotonic()
        os.kill(pid, signal.SIGKILL)
        with pytest.raises(EvalError) as info:
            await task
        assert not isinstance(info.value, EvalTimeout)
        assert "stopped unexpectedly" in str(info.value)
        assert time.monotonic() - started < 2
        assert await pool.run("regex_match", QUICK) is True
        assert pool.worker_pids() != [pid]


async def test_worker_killed_while_idle_is_replaced(pool: EvalPool) -> None:
    pid = pool.worker_pids()[0]
    os.kill(pid, signal.SIGKILL)
    await asyncio.sleep(0.1)
    # The next caller finds the dead worker, which is replaced before use.
    assert await pool.run("regex_match", QUICK) is True
    assert pool.worker_pids() != [pid]
    assert await wait_for(lambda: gone(pid))


async def test_cancelled_caller_does_not_leave_a_stale_reply() -> None:
    async with EvalPool(1, 5.0) as pool:
        pid = pool.worker_pids()[0]
        task = asyncio.create_task(pool.run("regex_match", BURN))
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        started = time.monotonic()
        # A new caller gets its own answer, from a fresh worker, without waiting
        # for the cancelled evaluation.
        assert await pool.run("jsonpath_extract", {"path": "$.a", "document": {"a": 7}}) == (
            True,
            7,
        )
        assert time.monotonic() - started < 2
        assert pool.worker_pids() != [pid]


# --- results and errors ------------------------------------------------------------------------


async def test_every_task(pool: EvalPool) -> None:
    assert await pool.run("regex_compile", {"pattern": "a+", "ignore_case": True}) is None
    assert await pool.run("regex_match", {"pattern": "A+", "ignore_case": True, "text": "a"})
    assert not await pool.run("regex_match", {"pattern": "a", "fullmatch": True, "text": "ab"})
    schema = {"properties": {"n": {"type": "integer"}}}
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": {"n": 1}}) is None
    assert (
        await pool.run("schema_validate", {"schema": schema, "instance": {"n": "x"}})
        == "schema validation failed: /properties/n/type"
    )
    assert await pool.run("jsonpath_validate", {"path": "$..a"}) is None
    assert await pool.run("jsonpath_extract", {"path": "$.a[*]", "document": {"a": [1, 2]}}) == (
        True,
        [1, 2],
    )
    assert await pool.run("jsonpath_extract", {"path": "$.b", "document": {}}) == (False, None)


async def test_rejections_and_bounds(pool: EvalPool) -> None:
    with pytest.raises(ValueError, match="invalid regex"):
        await pool.run("regex_compile", {"pattern": "(x"})
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        await pool.run("schema_check", {"schema": {"type": 5}})
    with pytest.raises(ValueError, match="at most 1 descendant"):
        await pool.run("jsonpath_validate", {"path": "$..*..*"})
    with pytest.raises(TooManyMatches):
        await pool.run("jsonpath_extract", {"path": "$[*]", "document": list(range(10_001))})
    with pytest.raises(ValueError, match="unknown evaluation task"):
        await pool.run("eval", {})
    # A payload that cannot be sent leaves the worker untouched.
    pid = pool.worker_pids()
    with pytest.raises(ValueError, match="cannot be passed to the evaluator"):
        await pool.run("regex_match", {"pattern": "a", "text": lambda: None})
    assert pool.worker_pids() == pid
    assert await pool.run("regex_match", QUICK) is True


async def test_many_concurrent_callers_get_their_own_answers() -> None:
    async with EvalPool(2, 2.0) as pool:

        async def one(i: int) -> tuple[int, Any]:
            return i, await pool.run("jsonpath_extract", {"path": "$.v", "document": {"v": i}})

        results = await asyncio.gather(*(one(i) for i in range(300)))
        assert all(found == (True, i) for i, found in results)


# --- lifecycle ---------------------------------------------------------------------------------


async def test_not_started_and_closed_pools_refuse_work() -> None:
    pool = EvalPool(1, 1.0)
    with pytest.raises(EvalError, match="not started"):
        await pool.run("regex_match", QUICK)
    await pool.start()
    await pool.close()
    await pool.close()  # idempotent
    with pytest.raises(EvalError, match="closed"):
        await pool.run("regex_match", QUICK)


async def test_close_leaves_no_child_process() -> None:
    baseline = child_pids()
    other_pools = set(multiprocessing.active_children())
    pool = EvalPool(3, 5.0)
    await pool.start()
    pids = pool.worker_pids()
    assert len(pids) == 3
    assert set(pids) <= child_pids()
    # Close while every worker is busy and one more caller waits.
    busy = [asyncio.create_task(pool.run("regex_match", BURN)) for _ in range(4)]
    await asyncio.sleep(0.3)
    started = time.monotonic()
    await pool.close()
    assert time.monotonic() - started < 3
    results = await asyncio.gather(*busy, return_exceptions=True)
    assert all(isinstance(r, EvalError) for r in results)
    assert pool.worker_pids() == []
    assert all(gone(pid) for pid in pids)
    assert set(multiprocessing.active_children()) <= other_pools
    leftover = child_pids() - baseline - {resource_tracker_pid()}
    assert leftover == set()


async def test_close_during_a_replacement_leaves_no_child_process() -> None:
    baseline = child_pids()
    other_pools = set(multiprocessing.active_children())
    pool = EvalPool(1, 0.3)
    await pool.start()
    with pytest.raises(EvalTimeout):
        await pool.run("regex_match", BURN)
    # The replacement worker is starting now.
    await pool.close()
    assert set(multiprocessing.active_children()) <= other_pools
    assert child_pids() - baseline - {resource_tracker_pid()} == set()


async def test_start_failure_is_eval_error_and_cleans_up() -> None:
    baseline = child_pids()
    other_pools = set(multiprocessing.active_children())
    pool = EvalPool(2, 1.0, start_timeout_s=0.001)
    with pytest.raises(EvalError, match="did not start"):
        await pool.start()
    assert pool.closed
    assert set(multiprocessing.active_children()) <= other_pools
    assert child_pids() - baseline - {resource_tracker_pid()} == set()


def test_works_without_a_writable_temp_dir_or_home(tmp_path: Any) -> None:
    # Stand-in for the container: no usable TMPDIR or HOME, no bytecode
    # writes, working directory not writable by the pool.
    code = textwrap.dedent(
        """
        import asyncio
        from reliability_runner.evalpool import EvalPool, EvalTimeout

        async def main():
            async with EvalPool(1, 0.5) as pool:
                assert await pool.run("regex_match", {"pattern": "a", "text": "a"})
                try:
                    await pool.run("regex_match", {"pattern": "^(a|aa)+$", "text": "a" * 60 + "b"})
                except EvalTimeout:
                    pass
                assert await pool.run("regex_match", {"pattern": "b", "text": "b"})
            print("ok")

        if __name__ == "__main__":
            asyncio.run(main())
        """
    )
    script = tmp_path / "probe.py"
    script.write_text(code)
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "TMPDIR": "/nonexistent-tmp",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": os.pathsep.join(sys.path),
    }
    result = subprocess.run(
        [sys.executable, str(script)],
        cwd="/",
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.strip() == "ok"


def test_validates_its_arguments() -> None:
    with pytest.raises(ValueError):
        EvalPool(0, 1.0)
    with pytest.raises(ValueError):
        EvalPool(1, 0)
