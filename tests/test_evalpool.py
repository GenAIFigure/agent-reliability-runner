"""The evaluation pool: hard time limits, replacement, no blocking, clean shutdown."""

from __future__ import annotations

import asyncio
import functools
import multiprocessing
import os
import re
import resource
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
import urllib.request
from collections.abc import AsyncIterator, Iterator
from typing import Any

import jsonschema
import jsonschema.validators
import pytest
import referencing

from reliability_runner import evalpool
from reliability_runner.evalpool import (
    WAIT_TIMEOUT_FACTOR,
    EvalBusy,
    EvalError,
    EvalPool,
    EvalTimeout,
)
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


async def test_regex_that_expands_while_compiling_is_bounded(pool: EvalPool) -> None:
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


# --- replacement after OS errors, bounded wait for a free worker ------------------------------


class _FlakyContext:
    """Multiprocessing context whose Pipe or Process.start fails ``failures`` times."""

    def __init__(self, inner: Any, where: str, failures: int) -> None:
        self._inner = inner
        self._where = where
        self.failures = failures

    def _fail(self) -> bool:
        if self.failures > 0:
            self.failures -= 1
            return True
        return False

    def Pipe(self, duplex: bool = True) -> Any:
        if self._where == "pipe" and self._fail():
            raise OSError(24, "Too many open files")
        return self._inner.Pipe(duplex=duplex)

    def Process(self, *args: Any, **kwargs: Any) -> Any:
        process = self._inner.Process(*args, **kwargs)
        if self._where == "start" and self._fail():

            def start() -> None:
                raise OSError(11, "Resource temporarily unavailable")

            process.start = start
        return process


@pytest.mark.parametrize("where", ["pipe", "start"])
async def test_one_worker_pool_recovers_after_a_transient_os_error(where: str) -> None:
    async with EvalPool(1, 0.5) as pool:
        pid = pool.worker_pids()[0]
        flaky = _FlakyContext(pool._ctx, where, failures=2)
        pool._ctx = flaky  # type: ignore[assignment]
        os.kill(pid, signal.SIGKILL)
        await asyncio.sleep(0.1)
        # The dead worker is replaced; the first two attempts fail with OSError.
        # The wait is long enough for the retries and a slow start under load.
        assert await pool.run("regex_match", QUICK, wait_timeout_s=30) is True
        assert flaky.failures == 0
        assert len(pool.worker_pids()) == 1


async def test_waiting_for_a_busy_pool_is_bounded() -> None:
    async with EvalPool(1, 5.0, wait_timeout_s=0.3) as pool:
        assert pool.wait_timeout_s == 0.3
        busy = asyncio.create_task(pool.run("regex_match", BURN))
        await asyncio.sleep(0.2)
        started = time.monotonic()
        with pytest.raises(EvalBusy, match=r"no evaluation worker was free within 0\.3 s"):
            await pool.run("regex_match", QUICK)
        assert time.monotonic() - started < 1.5
        # EvalBusy is an EvalTimeout, so callers that only know EvalTimeout still stop.
        with pytest.raises(EvalTimeout):
            await pool.run("regex_match", QUICK, wait_timeout_s=0.05)
        busy.cancel()
        await asyncio.gather(busy, return_exceptions=True)
        # The worker given back after the timeouts is used by the next caller.
        assert await pool.run("regex_match", QUICK, wait_timeout_s=10) is True


def test_default_wait_is_a_multiple_of_the_time_limit() -> None:
    assert EvalPool(1, 2.0).wait_timeout_s == WAIT_TIMEOUT_FACTOR * 2.0
    with pytest.raises(ValueError, match="wait_timeout_s"):
        EvalPool(1, 2.0, wait_timeout_s=0)


# --- a replacement step that finds no thread is retried ---------------------------------------


@pytest.mark.parametrize("step", ["_stop_processes", "_spawn"])
async def test_replacement_survives_no_new_thread(
    step: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with EvalPool(1, 0.5) as pool:
        pid = pool.worker_pids()[0]
        submit = pool._threads.submit
        failures = [2]

        def flaky_submit(fn: Any, /, *args: Any, **kwargs: Any) -> Any:
            if getattr(fn, "__name__", "") == step and failures[0] > 0:
                failures[0] -= 1
                raise RuntimeError("can't start new thread")
            return submit(fn, *args, **kwargs)

        monkeypatch.setattr(pool._threads, "submit", flaky_submit)
        os.kill(pid, signal.SIGKILL)
        await asyncio.sleep(0.1)
        # The dead worker is replaced; the first two attempts find no thread.
        assert await pool.run("regex_match", QUICK, wait_timeout_s=30) is True
        assert failures[0] == 0
        assert len(pool.worker_pids()) == 1


# --- a thread hand-off that fails after the work was queued ------------------------------------


class _QueuedThenRefused:
    """Executor ``submit`` that queues the call, then raises "can't start new thread".

    CPython's ThreadPoolExecutor puts the work item on its queue before it
    tries to start a thread, so a call can still run after ``submit`` raised.
    This stand-in does the same for the first ``failures`` calls named
    ``name``. With ``hold`` the queued call waits for ``release`` before it
    runs, so it runs after the caller has given up on it. With ``started``
    (an Event the queued work sets as soon as it begins) the queued call runs
    at once and ``submit`` raises only once a pool thread has taken it, so
    the refusal comes after the call was claimed.
    """

    def __init__(
        self,
        executor: Any,
        name: str,
        failures: int,
        hold: bool,
        started: threading.Event | None = None,
    ) -> None:
        self._submit = executor.submit
        self._name = name
        self.failures = failures
        self.hold = hold
        self.started = started
        self.release = threading.Event()
        self.queued = 0
        self._finished = 0
        self._lock = threading.Lock()

    @property
    def finished(self) -> int:
        with self._lock:
            return self._finished

    def __call__(self, fn: Any, /, *args: Any, **kwargs: Any) -> Any:
        if getattr(fn, "__name__", "") != self._name or self.failures <= 0:
            return self._submit(fn, *args, **kwargs)
        self.failures -= 1

        def queued() -> None:
            if self.hold:
                self.release.wait(60)
            try:
                fn(*args, **kwargs)
            finally:
                with self._lock:
                    self._finished += 1

        self.queued += 1
        if self.started is not None:
            self.started.clear()
        self._submit(queued)
        if self.started is not None:
            assert self.started.wait(30), "no pool thread took the queued call"
        raise RuntimeError("can't start new thread")


def pool_children(baseline: set[int]) -> set[int]:
    return child_pids() - baseline - {resource_tracker_pid()}


@pytest.mark.parametrize("os_error", [None, "pipe", "start"])
@pytest.mark.parametrize("order", ["claimed-before-the-refusal", "withdrawn-by-the-refusal"])
async def test_replacement_starts_one_worker_when_a_queued_spawn_was_refused_a_thread(
    order: str, os_error: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    claimed = order == "claimed-before-the-refusal"
    baseline = child_pids()
    async with EvalPool(1, 0.5) as pool:
        # Counts the spawns that really ran; a withdrawn call never gets this far.
        spawn = pool._spawn
        began = threading.Event()
        spawns = [0]

        @functools.wraps(spawn)
        def counted_spawn() -> Any:
            spawns[0] += 1
            began.set()
            return spawn()

        monkeypatch.setattr(pool, "_spawn", counted_spawn)
        # Claimed: a pool thread takes each queued spawn before submit raises,
        # and the pool adopts it. Withdrawn: each queued spawn waits until
        # after the refusal, so the pool withdraws it and asks again.
        refused = _QueuedThenRefused(
            pool._threads,
            "_spawn",
            failures=2,
            hold=not claimed,
            started=began if claimed else None,
        )
        try:
            monkeypatch.setattr(pool._threads, "submit", refused)
            if os_error is not None:
                pool._ctx = _FlakyContext(pool._ctx, os_error, failures=1)  # type: ignore[assignment]
            old = pool.worker_pids()[0]
            os.kill(old, signal.SIGKILL)
            await asyncio.sleep(0.1)
            # The dead worker is replaced.
            assert await pool.run("regex_match", QUICK, wait_timeout_s=30) is True
            # Claimed, the first hand-off is adopted (a second one follows only
            # when that spawn met the OS error); withdrawn, both refused
            # hand-offs are withdrawn and a third, normal one starts the worker.
            assert refused.queued == (2 if os_error is not None or not claimed else 1)
            # Every queued call has run, also the ones that waited.
            refused.release.set()
            assert await wait_for(lambda: refused.finished == refused.queued, 30)
            await asyncio.sleep(0.2)
            # One spawn, plus one for the OS error: a withdrawn call never spawned.
            assert spawns[0] == (1 if os_error is None else 2)
            # Exactly one live worker: no second spawn, no process outside the pool.
            assert len(pool.worker_pids()) == 1
            assert old not in pool.worker_pids()
            assert await wait_for(lambda: pool_children(baseline) == set(pool.worker_pids()), 10)
            assert pool._idle is not None and pool._idle.qsize() == 1
            for _ in range(3):
                assert await pool.run("regex_match", QUICK, wait_timeout_s=10) is True
        finally:
            refused.release.set()
    assert pool_children(baseline) == set()


@pytest.mark.parametrize(
    "hold", [False, True], ids=["queued-call-runs-now", "queued-call-runs-late"]
)
async def test_refused_thread_for_an_evaluation_keeps_the_worker_in_the_pool(
    hold: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    baseline = child_pids()
    async with EvalPool(1, 0.5) as pool:
        refused = _QueuedThenRefused(pool._threads, "_exchange", failures=1, hold=hold)
        try:
            monkeypatch.setattr(pool._threads, "submit", refused)
            pid = pool.worker_pids()
            # With hold no thread takes the queued call, so it is withdrawn and
            # nothing is sent; without, a thread may take it first and answer.
            first: Any
            try:
                first = await pool.run("regex_match", QUICK)
            except EvalError as exc:
                first = exc
            refused.release.set()
            assert await wait_for(lambda: refused.finished == refused.queued, 30)
            # The worker is back in the pool and serves the next caller.
            assert await pool.run("regex_match", QUICK, wait_timeout_s=10) is True
            assert pool.worker_pids() == pid
            assert pool._idle is not None and pool._idle.qsize() == 1
            assert await wait_for(lambda: pool_children(baseline) == set(pid), 10)
            if hold or isinstance(first, EvalError):
                assert isinstance(first, EvalError)
                assert "no thread" in str(first)
            else:
                assert first is True
        finally:
            refused.release.set()
    assert pool_children(baseline) == set()


async def test_failed_start_stops_every_worker_already_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    baseline = child_pids()
    other_pools = set(multiprocessing.active_children())
    pool = EvalPool(3, 1.0)
    # The second worker's hand-off is queued, then refused; the queued call
    # waits and runs half a second later, while the failed start shuts down.
    refused = _QueuedThenRefused(pool._threads, "_spawn", failures=1, hold=True)
    calls = [0]

    def second_refused(fn: Any, /, *args: Any, **kwargs: Any) -> Any:
        calls[0] += 1
        if calls[0] == 2:
            return refused(fn, *args, **kwargs)
        return refused._submit(fn, *args, **kwargs)

    monkeypatch.setattr(pool._threads, "submit", second_refused)
    asyncio.get_running_loop().call_later(0.5, refused.release.set)
    try:
        with pytest.raises(EvalError, match="did not start"):
            await pool.start()
        assert pool.closed
        assert await wait_for(lambda: refused.finished == refused.queued == 1, 30)
        await asyncio.sleep(0.5)
        assert set(multiprocessing.active_children()) <= other_pools
        assert await wait_for(lambda: pool_children(baseline) == set(), 10)
    finally:
        refused.release.set()
        await pool.close()


async def test_close_while_a_replacement_waits_for_a_thread_leaves_no_process(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    baseline = child_pids()
    pool = EvalPool(1, 0.5)
    await pool.start()
    refused = _QueuedThenRefused(pool._threads, "_spawn", failures=1000, hold=True)
    try:
        monkeypatch.setattr(pool._threads, "submit", refused)
        os.kill(pool.worker_pids()[0], signal.SIGKILL)
        await asyncio.sleep(0.1)
        with pytest.raises(EvalBusy):
            await pool.run("regex_match", QUICK, wait_timeout_s=0.5)
        # The replacement keeps retrying; each attempt left a queued call behind.
        assert await wait_for(lambda: refused.queued >= 2, 10)
        closing = asyncio.create_task(pool.close())
        await asyncio.sleep(0.3)
        # The queued calls run only now, while the pool shuts down.
        refused.release.set()
        started = time.monotonic()
        await asyncio.wait_for(closing, 30)
        assert time.monotonic() - started < 10
        assert refused.finished == refused.queued
    finally:
        refused.release.set()
        await pool.close()
    assert pool.worker_pids() == []
    assert pool_children(baseline) == set()


# --- schema preflight: the subschemas the validator really applies -----------------------------

D7 = "http://json-schema.org/draft-07/schema#"
D2020 = "https://json-schema.org/draft/2020-12/schema"
# Compiles for far longer than any limit used here (in the regex module).
SLOW = "((((a{100}){100}){100}){100})"
BAD = {"pattern": "["}


def preflight(schema: dict[str, Any]) -> None:
    """The submit-time schema check, in this process (never with a slow pattern)."""
    evalpool._schema_check({"schema": schema})


def installed_validator(schema: dict[str, Any]) -> Any:
    """The installed validator for ``schema``, with no remote retrieval."""
    cls = jsonschema.validators.validator_for(schema, default=jsonschema.Draft202012Validator)
    return cls(schema, registry=referencing.Registry())


# Valid schemas whose keyword is not a schema keyword in the dialect that reads it.
@pytest.mark.parametrize(
    ("schema", "instance"),
    [
        pytest.param(
            {"$schema": D7, "$dynamicRef": "#/examples/0", "examples": [BAD]},
            "text",
            id="draft-7-has-no-dynamic-ref",
        ),
        pytest.param(
            {"$schema": D7, "patternProperties": {"^a": {}}, "unevaluatedProperties": False},
            {"b": 1},
            id="draft-7-has-no-unevaluated-properties",
        ),
        pytest.param(
            {"properties": {"a": {"$schema": D7, "$dynamicRef": "#/x"}}, "x": BAD},
            {"a": "text"},
            id="draft-7-subschema-inside-2020-12",
        ),
        pytest.param({"$schema": D7, "$defs": {"a": BAD}}, "text", id="draft-7-has-no-defs"),
        pytest.param(
            {"$schema": D7, "dependentSchemas": {"a": BAD}, "prefixItems": [BAD]},
            {"a": ["text"]},
            id="draft-7-has-no-2020-12-applicators",
        ),
        pytest.param(
            {"additionalItems": BAD, "items": True},
            ["text"],
            id="2020-12-has-no-additional-items",
        ),
    ],
)
async def test_keyword_the_dialect_does_not_define_is_not_a_subschema(
    schema: dict[str, Any], instance: Any, pool: EvalPool
) -> None:
    # The installed validator accepts the schema and the instance.
    assert installed_validator(schema).is_valid(instance)
    preflight(schema)
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": instance}) is None


# Schemas whose ``target`` the validator applies; ``good`` passes the const twin, ``bad`` not.
APPLIED = [
    pytest.param(
        lambda t: {"$schema": D7, "$ref": "#/examples/0", "examples": [t]},
        5,
        4,
        id="draft-7-ref-into-examples",
    ),
    pytest.param(
        lambda t: {"$dynamicRef": "#/examples/0", "examples": [t]},
        5,
        4,
        id="2020-12-dynamic-ref-into-examples",
    ),
    pytest.param(
        lambda t: {
            "$schema": D7,
            "properties": {"a": {"$schema": D2020, "$dynamicRef": "#/x"}},
            "x": t,
        },
        {"a": 5},
        {"a": 4},
        id="2020-12-subschema-inside-draft-7-dynamic-ref",
    ),
    pytest.param(
        lambda t: {"$schema": D7, "properties": {"a": {"$schema": D2020, "prefixItems": [t]}}},
        {"a": [5]},
        {"a": [4]},
        id="2020-12-subschema-inside-draft-7-prefix-items",
    ),
    pytest.param(
        lambda t: {"examples": [t], "$ref": "#/examples/-1"},
        5,
        4,
        id="pointer-with-a-negative-index",
    ),
]


@pytest.mark.parametrize(("make", "good", "bad"), APPLIED)
def test_subschema_the_dialect_applies_is_still_checked(make: Any, good: Any, bad: Any) -> None:
    validator = installed_validator(make({"const": 5}))
    assert validator.is_valid(good)
    assert not validator.is_valid(bad)
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight(make(BAD))


def embedded_id(target: Any) -> dict[str, Any]:
    """A $ref whose JSON pointer crosses a subschema with its own $id; "#/y" is relative to it."""
    return {
        "$id": "https://schemas.example.com/root",
        "$defs": {"inner": {"$id": "inner", "x": {"$ref": "#/y"}, "y": target}},
        "$ref": "#/$defs/inner/x",
    }


EMBEDDED = [
    pytest.param(embedded_id, 5, 4, id="pointer-crosses-an-embedded-id"),
    pytest.param(
        lambda t: {
            "$id": "https://schemas.example.com/root",
            "$defs": {
                "a": {"$id": "a/", "$defs": {"b": {"$id": "b", "x": {"$ref": "#/y"}, "y": t}}}
            },
            "$ref": "#/$defs/a/$defs/b/x",
        },
        5,
        4,
        id="pointer-crosses-two-embedded-ids",
    ),
    pytest.param(
        # Draft 7 ignores an $id beside $ref, so "#/y" stays in the outer resource.
        lambda t: {
            "$schema": D7,
            "$id": "http://schemas.example.com/root",
            "definitions": {"d": {"$id": "inner", "$ref": "#/y", "y": {"const": 1}}},
            "y": t,
            "properties": {"a": {"$ref": "#/definitions/d"}},
        },
        {"a": 5},
        {"a": 1},
        id="draft-7-id-beside-ref-is-not-a-base",
    ),
    pytest.param(
        # The dynamic scope picks the anchor in the outer resource, and the
        # validator resolves its "#/y" against the resource that holds the
        # $dynamicRef, so the target sits in that resource.
        lambda t: {
            "$id": "https://schemas.example.com/r",
            "$ref": "c/c",
            "$defs": {
                "n": {"$dynamicAnchor": "m", "$ref": "#/y"},
                "c": {
                    "$id": "https://schemas.example.com/c/c",
                    "$dynamicRef": "#m",
                    "$defs": {"m": {"$dynamicAnchor": "m"}},
                    "y": t,
                },
            },
        },
        5,
        4,
        id="dynamic-anchor-in-another-resource",
    ),
    # jsonschema applies "not", "if" and "contains" with the parent's base
    # URI, so "#/y" in a subschema with its own $id still means the root's y.
    pytest.param(
        lambda t: {
            "$id": "https://schemas.example.com/root",
            "not": {"$id": "inner", "$ref": "#/y"},
            "y": t,
        },
        4,
        5,
        id="id-inside-not",
    ),
    pytest.param(
        lambda t: {
            "$id": "https://schemas.example.com/root",
            "if": {"$id": "inner", "$ref": "#/y"},
            "then": False,
            "y": t,
        },
        4,
        5,
        id="id-inside-if",
    ),
    pytest.param(
        lambda t: {
            "$schema": D7,
            "$id": "http://schemas.example.com/root",
            "contains": {"$id": "inner", "allOf": [{"$ref": "#/y"}]},
            "y": t,
        },
        [5],
        [4],
        id="id-inside-draft-7-contains",
    ),
]


@pytest.mark.parametrize(("make", "good", "bad"), EMBEDDED)
def test_schema_reached_in_the_resource_the_validator_uses_is_checked(
    make: Any, good: Any, bad: Any
) -> None:
    # The installed validator really applies the target through that resource.
    validator = installed_validator(make({"const": 5}))
    assert validator.is_valid(good)
    assert not validator.is_valid(bad)
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight(make(BAD))


async def test_safe_pattern_reached_through_an_embedded_id_is_accepted_and_applied(
    pool: EvalPool,
) -> None:
    schema = embedded_id({"pattern": "^a"})
    preflight(schema)
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": "abc"}) is None
    detail = await pool.run("schema_validate", {"schema": schema, "instance": "bcd"})
    assert detail is not None and detail.startswith("schema validation failed: ")


async def test_slow_pattern_reached_through_an_embedded_id_is_refused(pool: EvalPool) -> None:
    with pytest.raises(EvalTimeout):
        await pool.run("schema_check", {"schema": embedded_id({"pattern": SLOW})})
    assert await pool.run("regex_match", QUICK) is True


async def test_slow_pattern_in_draft_7_dependencies_after_a_property_list_is_refused(
    pool: EvalPool,
) -> None:
    schema = {"$schema": D7, "dependencies": {"a": ["b"], "c": {"pattern": SLOW}}}
    with pytest.raises(EvalTimeout):
        await pool.run("schema_check", {"schema": schema})


def test_reference_to_the_meta_schema_is_accepted() -> None:
    schema = {"$ref": D2020}
    assert installed_validator(schema).is_valid({"type": "string"})
    preflight(schema)
    assert evalpool._schema_validate({"schema": schema, "instance": {"type": "string"}}) is None
    assert evalpool._schema_validate({"schema": schema, "instance": {"type": 5}}) is not None


def test_schema_check_never_fetches_a_remote_reference(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_network(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a remote schema was fetched")

    monkeypatch.setattr(urllib.request, "urlopen", no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    schema = {
        "$id": "https://schemas.example.com/root",
        "$defs": {"d": {"$id": "https://other.example.com/d", "x": {"$ref": "remote.json#/y"}}},
        "$ref": "https://other.example.com/d#/x",
        "properties": {"p": {"$ref": "https://schemas.example.com/missing.json"}},
    }
    # Accepted at submit; the reference cannot resolve, so the check errors at trial time.
    preflight(schema)
    with pytest.raises(ValueError, match="cannot be resolved"):
        evalpool._schema_validate({"schema": schema, "instance": {"p": 1}})


def test_reference_cycle_across_resources_ends() -> None:
    schema = {
        "$id": "https://schemas.example.com/a",
        "$ref": "b#/x",
        "y": {"$ref": "b#/x", "pattern": "^a"},
        "$defs": {"b": {"$id": "b", "x": {"$ref": "a#/y"}}},
    }
    started = time.monotonic()
    preflight(schema)
    assert time.monotonic() - started < 5
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight({**schema, "y": {"$ref": "b#/x", "pattern": "["}})


def test_subschema_in_another_dialect_is_refused() -> None:
    # The validator would apply these subschemas in a dialect the runner does not support.
    for declared in (
        "http://json-schema.org/draft-04/schema#",
        "https://json-schema.org/draft/2019-09/schema",
    ):
        with pytest.raises(ValueError, match=r"unsupported \$schema in a subschema"):
            preflight({"properties": {"a": {"$schema": declared, "type": "string"}}})
        with pytest.raises(ValueError, match=r"unsupported \$schema in a subschema"):
            preflight({"x": {"$schema": declared}, "$ref": "#/x"})
    # A $schema in data changes nothing.
    preflight({"examples": [{"$schema": "http://json-schema.org/draft-04/schema#"}]})


def test_schema_walk_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(evalpool, "_MAX_SCHEMA_VISITS", 50)
    preflight({"properties": {f"p{i}": {"type": "string"} for i in range(40)}})
    with pytest.raises(ValueError, match="more than 50 subschema visits"):
        preflight({"properties": {f"p{i}": {"type": "string"} for i in range(60)}})


# --- every subschema runs on the runner's validator classes ------------------------------------

# A letter class the regex module knows and the re module refuses ("bad escape \p").
LETTERS = r"^\p{L}+$"


@pytest.mark.parametrize(
    ("schema", "good", "bad"),
    [
        pytest.param(
            {"x": {"$schema": D2020, "pattern": LETTERS}, "$ref": "#/x"},
            "été",
            "42",
            id="subschema-declares-2020-12",
        ),
        pytest.param(
            {
                "x": {"$schema": D7, "patternProperties": {r"^\p{Lu}": {"type": "integer"}}},
                "$ref": "#/x",
            },
            {"Été": 1},
            {"Été": "text"},
            id="subschema-declares-draft-7",
        ),
        pytest.param(
            {
                "$schema": D7,
                "properties": {"a": {"$ref": "#"}, "b": {"$ref": "#/x"}},
                "x": {"pattern": LETTERS},
            },
            {"a": {"b": "été"}},
            {"a": {"b": "42"}},
            id="reference-back-to-a-root-that-declares-schema",
        ),
    ],
)
async def test_subschema_with_its_own_schema_runs_on_the_runner_regex_engine(
    schema: dict[str, Any], good: Any, bad: Any, pool: EvalPool
) -> None:
    # The stock keywords use re, which cannot even compile these patterns.
    with pytest.raises(re.error):
        re.compile(LETTERS)
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": good}) is None
    detail = await pool.run("schema_validate", {"schema": schema, "instance": bad})
    assert detail is not None and detail.startswith("schema validation failed: ")


def test_reference_cycle_through_an_id_with_a_fragment_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Draft 7 takes "x#frag" as a base URI: "#/y" and "#" resolve in that
    # resource although "x" alone names no document.
    def make(target: Any) -> dict[str, Any]:
        return {
            "$schema": D7,
            "properties": {"q": {"$ref": "#/definitions/a"}},
            "definitions": {
                "a": {
                    "$id": "x#frag",
                    "properties": {"p": {"$ref": "#/y"}, "r": {"$ref": "#"}},
                    "y": target,
                }
            },
        }

    validator = installed_validator(make({"const": 5}))
    assert validator.is_valid({"q": {"p": 5, "r": {"p": 5}}})
    assert not validator.is_valid({"q": {"r": {"p": 4}}})
    monkeypatch.setattr(evalpool, "_MAX_SCHEMA_VISITS", 100)
    preflight(make({"pattern": "^a"}))
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight(make(BAD))


# --- a subschema with its own $id: the base URI its applicator gives it ------------------------

D4 = "http://json-schema.org/draft-04/schema#"
BOTH = (D7, D2020)
OBJECTS = ({"a": "l"}, {"a": "p"})


def with_own_id(dialect: str, body: Any, own: Any, parent: Any) -> dict[str, Any]:
    """A root whose applicator ``body`` holds a subschema with its own $id.

    The subschema refers to "#/y": its own y is ``own``, the root's y is ``parent``.
    """
    child = {"$id": "inner", "allOf": [{"$ref": "#/y"}], "y": own}
    scheme = "http" if dialect == D7 else "https"
    root = {"$schema": dialect, "$id": f"{scheme}://schemas.example.com/root", "y": parent}
    return root | body(child)


def own_id_case(
    name: str,
    dialects: tuple[str, ...],
    body: Any,
    instance: Any,
    used: str,
    *,
    negated: bool = False,
    exact: bool = True,
    values: tuple[Any, Any] = ("l", "p"),
) -> list[Any]:
    """One case per dialect: ``instance(v)`` puts v where the subschema sees it.

    ``used`` is the y the validator applies ("own" or "parent"); ``negated``
    when a match fails the instance; ``exact`` when the preflight must not
    check the other y either.
    """
    return [
        pytest.param(
            dialect,
            body,
            instance,
            used,
            negated,
            exact,
            values,
            id=f"{'draft-7' if dialect == D7 else '2020-12'}-{name}",
        )
        for dialect in dialects
    ]


OWN_ID = [
    *own_id_case("properties", BOTH, lambda c: {"properties": {"a": c}}, lambda v: {"a": v}, "own"),
    *own_id_case(
        "pattern-properties",
        BOTH,
        lambda c: {"patternProperties": {"^a": c}},
        lambda v: {"a": v},
        "own",
    ),
    *own_id_case(
        "additional-properties",
        BOTH,
        lambda c: {"additionalProperties": c},
        lambda v: {"a": v},
        "own",
    ),
    *own_id_case("property-names", BOTH, lambda c: {"propertyNames": c}, lambda v: {v: 1}, "own"),
    *own_id_case("items", BOTH, lambda c: {"items": c}, lambda v: [v], "own"),
    *own_id_case("items-list", (D7,), lambda c: {"items": [c]}, lambda v: [v], "own"),
    *own_id_case(
        "additional-items",
        (D7,),
        lambda c: {"items": [True], "additionalItems": c},
        lambda v: [0, v],
        "own",
    ),
    *own_id_case("prefix-items", (D2020,), lambda c: {"prefixItems": [c]}, lambda v: [v], "own"),
    *own_id_case("then", BOTH, lambda c: {"if": True, "then": c}, lambda v: v, "own"),
    *own_id_case("else", BOTH, lambda c: {"if": False, "else": c}, lambda v: v, "own"),
    *own_id_case("all-of", BOTH, lambda c: {"allOf": [c]}, lambda v: v, "own"),
    *own_id_case("any-of", BOTH, lambda c: {"anyOf": [c]}, lambda v: v, "own"),
    *own_id_case("only-one-of-entry", BOTH, lambda c: {"oneOf": [c]}, lambda v: v, "own"),
    *own_id_case(
        "dependencies",
        (D7,),
        lambda c: {"dependencies": {"a": c}},
        lambda v: v,
        "own",
        values=OBJECTS,
    ),
    *own_id_case(
        "dependent-schemas",
        (D2020,),
        lambda c: {"dependentSchemas": {"a": c}},
        lambda v: v,
        "own",
        values=OBJECTS,
    ),
    *own_id_case(
        "unevaluated-properties",
        (D2020,),
        lambda c: {"unevaluatedProperties": c},
        lambda v: {"a": v},
        "own",
    ),
    # Applied through Validator.evolve, with the base URI of the schema around them.
    *own_id_case("contains", BOTH, lambda c: {"contains": c}, lambda v: [v], "parent"),
    *own_id_case("not", BOTH, lambda c: {"not": c}, lambda v: v, "parent", negated=True),
    *own_id_case(
        "if", BOTH, lambda c: {"if": c, "then": False}, lambda v: v, "parent", negated=True
    ),
    *own_id_case(
        "unevaluated-items", (D2020,), lambda c: {"unevaluatedItems": c}, lambda v: [v], "parent"
    ),
    # A later oneOf entry is entered while no earlier entry matched, and
    # applied with the parent's base URI once one did, so both are checked.
    *own_id_case(
        "later-one-of-entry-after-a-failing-one",
        BOTH,
        lambda c: {"oneOf": [False, c]},
        lambda v: v,
        "own",
        exact=False,
    ),
    *own_id_case(
        "later-one-of-entry-after-a-matching-one",
        BOTH,
        lambda c: {"oneOf": [True, c]},
        lambda v: v,
        "parent",
        negated=True,
        exact=False,
    ),
]


@pytest.mark.parametrize(
    ("dialect", "body", "instance", "used", "negated", "exact", "values"), OWN_ID
)
def test_subschema_with_its_own_id_is_checked_with_the_base_uri_its_applicator_gives_it(
    dialect: str,
    body: Any,
    instance: Any,
    used: str,
    negated: bool,
    exact: bool,
    values: tuple[Any, Any],
) -> None:
    other = "parent" if used == "own" else "own"
    own_value, parent_value = values
    # The installed validator resolves "#/y" in the subschema ("own") or in the root ("parent").
    validator = installed_validator(
        with_own_id(dialect, body, own={"const": own_value}, parent={"const": parent_value})
    )
    seen, unseen = (own_value, parent_value) if used == "own" else (parent_value, own_value)
    assert validator.is_valid(instance(seen)) is not negated
    assert validator.is_valid(instance(unseen)) is negated
    # The preflight checks the y the validator applies...
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight(with_own_id(dialect, body, **{used: BAD, other: True}))
    if exact:
        # ...and not the other one, which the validator never applies there.
        preflight(with_own_id(dialect, body, **{used: True, other: {"$schema": D4}}))


async def test_subschema_with_its_own_id_resolves_its_references_in_its_own_resource(
    pool: EvalPool,
) -> None:
    # "#/x" in the property resolves in the property's own resource; the root's
    # unrelated x, a Draft 4 annotation the runner would refuse, is never applied.
    schema = {
        "x": {"$schema": D4},
        "properties": {"a": {"$id": "urn:example:child", "$ref": "#/x", "x": {"const": 5}}},
    }
    validator = installed_validator(schema)
    assert validator.is_valid({"a": 5})
    assert not validator.is_valid({"a": 4})
    preflight(schema)
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": {"a": 5}}) is None
    detail = await pool.run("schema_validate", {"schema": schema, "instance": {"a": 4}})
    assert detail is not None and detail.startswith("schema validation failed: ")


# --- what unevaluatedItems and unevaluatedProperties apply while they collect ------------------

ROOT = "https://schemas.example.com/root"

# Schemas whose pattern the validator applies only while unevaluatedItems or
# unevaluatedProperties collects what the subschemas evaluated. That pass
# keeps the base URI and dialect of the schema that holds the keyword below
# it, whatever $id or $schema the subschemas there declare.
COLLECTED = [
    pytest.param(
        {
            "$id": ROOT,
            "unevaluatedItems": False,
            "allOf": [{"$id": "inner", "if": {"$ref": "#/y"}, "y": False}],
            "y": {"items": BAD},
        },
        ["a"],
        "invalid JSON Schema",
        id="items-if-below-an-id",
    ),
    pytest.param(
        {
            "$id": ROOT,
            "unevaluatedItems": False,
            "allOf": [{"$id": "inner", "contains": {"$ref": "#/y"}, "y": True}],
            "y": BAD,
        },
        ["a"],
        "invalid JSON Schema",
        id="items-contains-below-an-id",
    ),
    pytest.param(
        {
            "$id": ROOT,
            "unevaluatedItems": False,
            "allOf": [{"$id": "inner", "if": True, "then": {"$ref": "#/y"}, "y": True}],
            "y": {"contains": BAD},
        },
        ["a"],
        "invalid JSON Schema",
        id="items-reference-below-an-id",
    ),
    pytest.param(
        {
            "unevaluatedItems": False,
            "allOf": [{"$schema": D7, "if": {"prefixItems": [{"$ref": "#/x"}]}}],
            "x": BAD,
        },
        ["a"],
        "invalid JSON Schema",
        id="items-if-below-another-dialect",
    ),
    pytest.param(
        {
            "$id": ROOT,
            "unevaluatedProperties": False,
            "allOf": [{"$id": "inner", "if": {"$ref": "#/y"}, "y": False}],
            "y": {"properties": {"a": BAD}},
        },
        {"a": "x"},
        "invalid JSON Schema",
        id="properties-if-below-an-id",
    ),
    pytest.param(
        {
            "$id": ROOT,
            "unevaluatedProperties": False,
            "allOf": [{"$id": "inner", "if": True, "then": {"$ref": "#/y"}, "y": True}],
            "y": {"patternProperties": {"[": True}},
        },
        {"a": 1},
        "unevaluatedProperties together with patternProperties",
        id="properties-pattern-properties-below-an-id",
    ),
]


@pytest.mark.parametrize(("schema", "instance", "message"), COLLECTED)
def test_schema_applied_while_unevaluated_keywords_collect_is_checked(
    schema: dict[str, Any], instance: Any, message: str
) -> None:
    # The installed validator applies the pattern there: its stock keywords use
    # the re module, which cannot compile it.
    with pytest.raises(re.error):
        installed_validator(schema).is_valid(instance)
    with pytest.raises(ValueError, match=message):
        preflight(schema)


# --- a subschema's own $schema must name draft-07 or 2020-12 -----------------------------------

UNKNOWN_DIALECT = "https://example.invalid/dialect"


@pytest.mark.parametrize("around", [D2020, D7])
def test_subschema_that_declares_an_unknown_dialect_is_refused(around: str) -> None:
    child = {"$id": "urn:example:child", "$schema": UNKNOWN_DIALECT, "prefixItems": [{"const": 5}]}
    schema = {"$schema": around, "properties": {"a": child}}
    # The installed validator reads the child in the dialect around it, which
    # the child did not ask for: prefixItems applies in 2020-12, not in Draft 7.
    assert installed_validator(schema).is_valid({"a": [4]}) is (around == D7)
    with pytest.raises(ValueError, match=r"unsupported \$schema in a subschema"):
        preflight(schema)


@pytest.mark.parametrize(
    "declared",
    [UNKNOWN_DIALECT, "https://schemas.example.com/meta", None, "http://[", 5, ["x"]],
    ids=["unknown-uri", "other-unknown-uri", "null", "invalid-uri", "number", "list"],
)
def test_subschema_whose_schema_names_no_supported_dialect_is_refused(declared: Any) -> None:
    # Reached through a reference, so the meta-schema does not check it first.
    # The validator would read it in the dialect around it, or fail at trial time.
    with pytest.raises(ValueError, match=r"unsupported \$schema in a subschema"):
        preflight({"x": {"$schema": declared, "type": "string"}, "$ref": "#/x"})


@pytest.mark.parametrize(
    ("schema", "good", "bad"),
    [
        pytest.param(
            {"x": {"$schema": D7, "items": [{"const": 5}]}, "$ref": "#/x"},
            [5],
            [4],
            id="draft-07",
        ),
        pytest.param(
            {"x": {"$schema": D7.rstrip("#"), "items": [{"const": 5}]}, "$ref": "#/x"},
            [5],
            [4],
            id="draft-07-without-empty-fragment",
        ),
        pytest.param(
            {"$schema": D7, "properties": {"a": {"$schema": D2020, "prefixItems": [{"const": 5}]}}},
            {"a": [5]},
            {"a": [4]},
            id="2020-12",
        ),
        pytest.param(
            {
                "$schema": D7,
                "properties": {"a": {"$schema": D2020 + "#", "prefixItems": [{"const": 5}]}},
            },
            {"a": [5]},
            {"a": [4]},
            id="2020-12-with-empty-fragment",
        ),
    ],
)
async def test_subschema_that_declares_draft_7_or_2020_12_is_accepted_and_applied(
    schema: dict[str, Any], good: Any, bad: Any, pool: EvalPool
) -> None:
    # The keywords only that dialect defines decide the result.
    validator = installed_validator(schema)
    assert validator.is_valid(good)
    assert not validator.is_valid(bad)
    preflight(schema)
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": good}) is None
    detail = await pool.run("schema_validate", {"schema": schema, "instance": bad})
    assert detail is not None and detail.startswith("schema validation failed: ")


# --- Draft 7 applies only the $ref of a schema that has one ------------------------------------

# A schema that names this $schema is read in the dialect around it by the
# validator; the preflight refuses it wherever the validator applies it.
UNUSED_DIALECT = "urn:unused"


# Valid schemas whose $ref siblings the validator never applies: Draft 7
# ignores every sibling of $ref. Which rule holds is decided by the validator
# that enters the schema: the one around it for a subschema it descends into
# (properties, $ref targets), the schema's own for one it applies through
# Validator.evolve ("not", "if", "contains"). ``bad`` is None when no
# instance fails.
@pytest.mark.parametrize(
    ("schema", "good", "bad"),
    [
        pytest.param(
            {
                "$schema": D7,
                "$ref": "#/definitions/t",
                "definitions": {"t": True},
                "properties": {"x": {"$schema": UNUSED_DIALECT}},
            },
            5,
            None,
            id="sibling-declares-an-unknown-dialect",
        ),
        pytest.param(
            {
                "$schema": D7,
                "$ref": "#/definitions/t",
                "definitions": {"t": {"type": "integer"}},
                "properties": {"x": {"$ref": "#/z"}},
                "z": BAD,
            },
            5,
            "text",
            id="sibling-refers-to-a-bad-pattern",
        ),
        pytest.param(
            {
                "$schema": D7,
                "properties": {
                    "a": {"$ref": "#/definitions/t", "properties": {"x": {"$ref": "#/z"}}}
                },
                "definitions": {"t": {"type": "integer"}},
                "z": {"$schema": UNUSED_DIALECT, **BAD},
            },
            {"a": 5},
            {"a": "text"},
            id="subschema-with-ref",
        ),
        pytest.param(
            {
                "$schema": D7,
                "properties": {
                    "a": {
                        "$schema": D2020,
                        "$ref": "#/definitions/t",
                        "properties": {"x": {"$ref": "#/z"}},
                    }
                },
                "definitions": {"t": {"type": "integer"}},
                "z": BAD,
            },
            {"a": 5},
            {"a": "text"},
            id="2020-12-subschema-entered-from-draft-7",
        ),
        pytest.param(
            {
                "$schema": D7,
                "properties": {
                    "a": {
                        "$schema": D2020,
                        "$ref": "#/definitions/t",
                        "unevaluatedProperties": False,
                    }
                },
                "patternProperties": {"^b": {"type": "string"}},
                "definitions": {"t": {"type": "object"}},
            },
            {"a": {"c": 1}, "b": "text"},
            {"a": 5},
            id="2020-12-unevaluated-properties-entered-from-draft-7",
        ),
        pytest.param(
            {
                "not": {"$schema": D7, "$ref": "#/$defs/t", "properties": {"x": {"$ref": "#/z"}}},
                "$defs": {"t": {"type": "string"}},
                "z": BAD,
            },
            5,
            "text",
            id="draft-7-subschema-applied-through-not",
        ),
    ],
)
async def test_draft_7_ref_siblings_are_not_checked_and_the_schema_is_applied(
    schema: dict[str, Any], good: Any, bad: Any, pool: EvalPool
) -> None:
    # The installed validator never applies the siblings: "[" would raise re.error.
    validator = installed_validator(schema)
    assert validator.is_valid(good)
    if bad is not None:
        assert not validator.is_valid(bad)
    preflight(schema)
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": good}) is None
    if bad is not None:
        detail = await pool.run("schema_validate", {"schema": schema, "instance": bad})
        assert detail is not None and detail.startswith("schema validation failed: ")


async def test_slow_pattern_in_an_ignored_draft_7_ref_sibling_is_accepted(pool: EvalPool) -> None:
    # The validator never compiles the sibling's pattern, so the check does not either.
    schema = {
        "$schema": D7,
        "$ref": "#/definitions/t",
        "definitions": {"t": {"type": "integer"}},
        "properties": {"x": {"pattern": SLOW}},
    }
    assert installed_validator(schema).is_valid({"x": "a"}) is False
    assert await pool.run("schema_check", {"schema": schema}) is None
    assert await pool.run("schema_validate", {"schema": schema, "instance": 5}) is None
    detail = await pool.run("schema_validate", {"schema": schema, "instance": {"x": "a"}})
    assert detail is not None and detail.startswith("schema validation failed: ")


# Draft 7 schemas whose $ref target (a "definitions" entry beside ignored
# siblings) the validator applies; ``good`` passes the const twin, ``bad`` not.
DRAFT_7_REF_TARGETS = [
    pytest.param(
        lambda t: {
            "$schema": D7,
            "$ref": "#/definitions/t",
            "definitions": {"t": {"$ref": "#/w"}},
            "properties": {"x": True},
            "w": t,
        },
        5,
        4,
        id="root-ref-into-its-definitions",
    ),
    pytest.param(
        lambda t: {
            "$schema": D7,
            "properties": {
                "a": {
                    "$ref": "#/properties/a/definitions/t",
                    "definitions": {"t": {"allOf": [{"$ref": "#/w"}]}},
                }
            },
            "w": t,
        },
        {"a": 5},
        {"a": 4},
        id="subschema-ref-into-its-own-definitions",
    ),
    pytest.param(
        # The $id beside $ref is ignored too, so "#/w" in the target means the root's w.
        lambda t: {
            "$schema": D7,
            "$id": "http://schemas.example.com/root",
            "properties": {
                "a": {
                    "$id": "inner",
                    "$ref": "#/properties/a/definitions/t",
                    "definitions": {"t": {"$ref": "#/w"}},
                    "w": {"const": 1},
                }
            },
            "w": t,
        },
        {"a": 5},
        {"a": 4},
        id="definitions-beside-an-ignored-id",
    ),
]


@pytest.mark.parametrize(("make", "good", "bad"), DRAFT_7_REF_TARGETS)
def test_draft_7_ref_target_beside_ignored_siblings_is_checked(
    make: Any, good: Any, bad: Any
) -> None:
    validator = installed_validator(make({"const": 5}))
    assert validator.is_valid(good)
    assert not validator.is_valid(bad)
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight(make(BAD))


async def test_slow_pattern_in_the_definitions_entry_a_draft_7_ref_targets_is_refused(
    pool: EvalPool,
) -> None:
    schema = {
        "$schema": D7,
        "$ref": "#/definitions/t",
        "definitions": {"t": {"pattern": SLOW}},
        "properties": {"x": True},
    }
    with pytest.raises(EvalTimeout):
        await pool.run("schema_check", {"schema": schema})
    assert await pool.run("regex_match", QUICK) is True


# $ref siblings the validator applies: every 2020-12 schema, and a Draft 7
# schema entered by a 2020-12 validator (a subschema it descends into) or
# applied with its own 2020-12 rule (through "not").
REF_SIBLINGS_APPLIED = [
    pytest.param(
        lambda t: {
            "$ref": "#/$defs/t",
            "$defs": {"t": True},
            "properties": {"x": {"$ref": "#/z"}},
            "z": t,
        },
        {"x": 5},
        {"x": 4},
        id="2020-12",
    ),
    pytest.param(
        lambda t: {
            "properties": {
                "a": {"$schema": D7, "$ref": "#/$defs/t", "properties": {"x": {"$ref": "#/z"}}}
            },
            "$defs": {"t": True},
            "z": t,
        },
        {"a": {"x": 5}},
        {"a": {"x": 4}},
        id="draft-7-subschema-entered-from-2020-12",
    ),
    pytest.param(
        lambda t: {
            "$schema": D7,
            "not": {
                "$schema": D2020,
                "$ref": "#/definitions/t",
                "properties": {"x": {"$ref": "#/z"}},
            },
            "definitions": {"t": True},
            "z": t,
        },
        {"x": 4},
        {"x": 5},
        id="2020-12-subschema-applied-through-not",
    ),
]


@pytest.mark.parametrize(("make", "good", "bad"), REF_SIBLINGS_APPLIED)
def test_ref_siblings_the_validator_applies_are_checked(make: Any, good: Any, bad: Any) -> None:
    validator = installed_validator(make({"const": 5}))
    assert validator.is_valid(good)
    assert not validator.is_valid(bad)
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight(make(BAD))


# --- dynamic anchors: only the resources in the dynamic scope -----------------------------------


def anchor_in_an_unused_resource(meta: Any, *, refers_to_itself: bool = False) -> dict[str, Any]:
    """The root and an unused $id resource both define the dynamic anchor "m".

    "#m" is reached from the root only, so the validator always picks the
    root. The unused anchor refers to "#/meta", which in the root is plain
    metadata that the validator never applies.
    """
    unused: dict[str, Any] = {
        "$id": "unused",
        "$defs": {"a": {"$dynamicAnchor": "m", "$ref": "#/meta"}},
    }
    if refers_to_itself:
        unused["allOf"] = [{"$ref": "#/$defs/a"}]
    return {
        "$id": ROOT,
        "$dynamicAnchor": "m",
        "type": ["string", "object"],
        "properties": {"p": {"$dynamicRef": "#m"}},
        "$defs": {"u": unused},
        "meta": meta,
    }


@pytest.mark.parametrize(
    "refers_to_itself", [False, True], ids=["unused", "unused-refers-to-itself"]
)
async def test_dynamic_anchor_outside_every_dynamic_scope_is_not_checked(
    refers_to_itself: bool, pool: EvalPool
) -> None:
    schema = anchor_in_an_unused_resource(BAD, refers_to_itself=refers_to_itself)
    # The installed validator accepts a string and rejects a number, and never
    # compiles the metadata's pattern (re would raise on "[").
    validator = installed_validator(schema)
    assert validator.is_valid("text")
    assert validator.is_valid({"p": "text"})
    assert not validator.is_valid(5)
    assert not validator.is_valid({"p": 5})
    preflight(schema)
    assert await pool.run("schema_check", {"schema": schema}) is None
    for good in ("text", {"p": {"p": "text"}}):
        assert await pool.run("schema_validate", {"schema": schema, "instance": good}) is None
    for bad in (5, {"p": 5}):
        detail = await pool.run("schema_validate", {"schema": schema, "instance": bad})
        assert detail is not None and detail.startswith("schema validation failed: ")


def anchor_through_two_references(target: Any) -> dict[str, Any]:
    """The root refers to "mid", which refers to "list"; the list's items use "#m".

    The dynamic scope there holds the root and "mid"; the outermost resource
    with the anchor (mid) wins, and the validator resolves that anchor's
    "#/y" in the list resource, where ``target`` sits.
    """
    return {
        "$id": ROOT,
        "$ref": "mid",
        "$defs": {
            "mid": {
                "$id": "mid",
                "$ref": "list",
                "$defs": {"holder": {"$dynamicAnchor": "m", "$ref": "#/y"}},
            },
            "list": {
                "$id": "list",
                "type": "array",
                "items": {"$dynamicRef": "#m"},
                "$defs": {"m": {"$dynamicAnchor": "m"}},
                "y": target,
            },
        },
    }


def anchor_on_two_paths(target: Any, where: str) -> dict[str, Any]:
    """One "#m" reached through "one" and through "two": each path picks its own anchor.

    The anchor of "one" refers to "#/y1", the anchor of "two" to "#/y2"; both
    resolve in the list resource, and ``target`` sits at ``where``.
    """

    def middle(name: str, pointer: str) -> dict[str, Any]:
        return {
            "$id": name,
            "$ref": "list",
            "$defs": {"holder": {"$dynamicAnchor": "m", "$ref": pointer}},
        }

    others = {"y1": True, "y2": True}
    others[where] = target
    return {
        "$id": ROOT,
        "properties": {"a": {"$ref": "one"}, "b": {"$ref": "two"}},
        "$defs": {
            "one": middle("one", "#/y1"),
            "two": middle("two", "#/y2"),
            "list": {
                "$id": "list",
                "type": "array",
                "items": {"$dynamicRef": "#m"},
                "$defs": {"m": {"$dynamicAnchor": "m"}},
                **others,
            },
        },
    }


DYNAMIC_SCOPE_TARGETS = [
    pytest.param(anchor_through_two_references, [5], [4], id="anchor-two-references-out"),
    pytest.param(
        functools.partial(anchor_on_two_paths, where="y1"),
        {"a": [5]},
        {"a": [4]},
        id="first-of-two-paths",
    ),
    pytest.param(
        functools.partial(anchor_on_two_paths, where="y2"),
        {"b": [5]},
        {"b": [4]},
        id="second-of-two-paths",
    ),
]


@pytest.mark.parametrize(("make", "good", "bad"), DYNAMIC_SCOPE_TARGETS)
def test_dynamic_anchor_a_dynamic_scope_reaches_is_checked(make: Any, good: Any, bad: Any) -> None:
    # The installed validator really applies the target through that anchor.
    validator = installed_validator(make({"const": 5}))
    assert validator.is_valid(good)
    assert not validator.is_valid(bad)
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        preflight(make(BAD))


async def test_slow_pattern_a_dynamic_scope_reaches_is_refused(pool: EvalPool) -> None:
    with pytest.raises(EvalTimeout):
        await pool.run("schema_check", {"schema": anchor_through_two_references({"pattern": SLOW})})
    assert await pool.run("regex_match", QUICK) is True


# --- closing when no new thread can be started -------------------------------------------------


@pytest.fixture
def no_new_thread(monkeypatch: pytest.MonkeyPatch) -> Iterator[threading.Event]:
    """While the Event is set, starting any new thread raises "can't start new thread"."""
    exhausted = threading.Event()
    start = threading.Thread.start

    def refused_start(self: threading.Thread) -> None:
        if exhausted.is_set():
            raise RuntimeError("can't start new thread")
        start(self)

    monkeypatch.setattr(threading.Thread, "start", refused_start)
    yield exhausted
    exhausted.clear()


def count_reaps(pool: EvalPool, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Counts the calls that stop and reap worker processes."""
    stop = pool._stop_processes
    calls = [0]

    def counted(processes: Any) -> None:
        calls[0] += 1
        stop(processes)

    monkeypatch.setattr(pool, "_stop_processes", counted)
    return calls


async def test_failed_start_reaps_every_worker_when_no_thread_can_start(
    no_new_thread: threading.Event, monkeypatch: pytest.MonkeyPatch
) -> None:
    baseline = child_pids()
    pool = EvalPool(2, 1.0)
    started: list[int] = []
    spawn = pool._spawn

    @functools.wraps(spawn)
    def recorded_spawn() -> Any:
        worker = spawn()
        started.append(worker.pid)
        return worker

    monkeypatch.setattr(pool, "_spawn", recorded_spawn)
    submit = pool._threads.submit
    calls = [0]

    def refuse_from_the_second(fn: Any, /, *args: Any, **kwargs: Any) -> Any:
        # The first worker starts; from the second hand-off on, no thread starts.
        calls[0] += 1
        if calls[0] >= 2:
            no_new_thread.set()
            raise RuntimeError("can't start new thread")
        return submit(fn, *args, **kwargs)

    monkeypatch.setattr(pool._threads, "submit", refuse_from_the_second)
    reaps = count_reaps(pool, monkeypatch)
    try:
        with pytest.raises(EvalError, match="did not start"):
            await pool.start()
        assert no_new_thread.is_set()
        assert pool.closed
        assert len(started) == 1
        # Reaped although no thread could start: no process is left, not even a zombie.
        assert all(gone(pid) for pid in started)
        assert pool_children(baseline) == set()
        done = reaps[0]
        assert done >= 1
        await pool.close()
        assert reaps[0] == done
    finally:
        no_new_thread.clear()


async def test_close_reaps_every_worker_when_no_thread_can_start(
    no_new_thread: threading.Event, monkeypatch: pytest.MonkeyPatch
) -> None:
    baseline = child_pids()
    pool = EvalPool(2, 5.0)
    await pool.start()
    pids = pool.worker_pids()
    # One worker burns CPU, so its exchange thread waits while the pool closes.
    busy = asyncio.create_task(pool.run("regex_match", BURN))
    await asyncio.sleep(0.3)
    reaps = count_reaps(pool, monkeypatch)
    no_new_thread.set()
    try:
        started = time.monotonic()
        await pool.close()
        assert time.monotonic() - started < 15
        result = (await asyncio.gather(busy, return_exceptions=True))[0]
        assert isinstance(result, EvalError)
        assert pool.closed
        assert all(gone(pid) for pid in pids)
        assert pool_children(baseline) == set()
        done = reaps[0]
        assert done >= 1
        await pool.close()
        assert reaps[0] == done
    finally:
        no_new_thread.clear()
        await asyncio.gather(busy, return_exceptions=True)


async def test_close_retries_a_cleanup_that_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    baseline = child_pids()
    pool = EvalPool(2, 1.0)
    await pool.start()
    pids = pool.worker_pids()
    stop = pool._stop_processes
    failures = [1]

    def fails_once(processes: Any) -> None:
        if failures[0] > 0:
            failures[0] -= 1
            raise OSError("stand-in for a failed cleanup")
        stop(processes)

    monkeypatch.setattr(pool, "_stop_processes", fails_once)
    with pytest.raises(OSError, match="stand-in"):
        await pool.close()
    assert pool.closed
    # The retry runs the cleanup again instead of returning at once.
    await pool.close()
    assert all(gone(pid) for pid in pids)
    assert pool_children(baseline) == set()
