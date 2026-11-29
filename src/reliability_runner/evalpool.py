"""Bounded evaluation of regex, JSON Schema and JSONPath work in worker processes.

Regex compile and match, JSON Schema checks and JSONPath lookups can take
unbounded CPU time on hostile input (catastrophic backtracking, a pattern that
expands to a huge program, ``$ref`` fan-out, ``uniqueItems`` on a large
array). None of them can be interrupted from inside the process, so they run
in a pool of long-lived worker processes with a hard wall-clock limit:

- each worker is a "spawn" process with one duplex Pipe to the parent;
- a task is sent, and the answer awaited, by a thread of a ThreadPoolExecutor
  owned by the pool, so the event loop and the default executor never wait on
  a worker;
- a worker that passes the limit, or whose caller is cancelled, is terminated
  (SIGTERM, then SIGKILL), reaped and replaced in the background, and the
  caller gets EvalTimeout;
- a worker that dies gives EvalError and is replaced the same way;
- a replacement that cannot start (the worker does not report ready, the
  OS refuses a pipe or a process, or no thread can be started to do the
  work) is retried with a growing pause, so the pool regains its size once
  the OS recovers;
- every call handed to a pool thread is tracked by its own future, also when
  the hand-off fails after the executor queued the call, so a retry never
  runs next to a call that may still start, and no worker is lost or added;
- a caller waits at most ``wait_timeout_s`` for a free worker and then gets
  EvalBusy (an EvalTimeout); a caller that passes ``bounded=False`` (a trial,
  which is bounded by the run time limit and cancellation instead) waits
  until a worker is free;
- close() stops and reaps every worker in a thread of its own, or in the
  calling thread when no thread can be started (a failed start closes the
  pool the same way), and a close that failed stops the rest on the next
  call.

Workers write no files and need no temporary directory, so they run under a
read-only root file system as a non-root user. Workers ignore SIGINT and exit
when the parent end of their pipe closes, so they do not outlive the server.

The task functions at the end of this module run inside the workers. They
cache compiled regexes and JSON Schema validators per pattern and schema text.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import multiprocessing
import os
import pickle
import signal
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import lru_cache, wraps
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess
from typing import Any, Protocol, cast

import jsonschema
import jsonschema.exceptions
import jsonschema.protocols
import jsonschema.validators
import referencing
import referencing.exceptions
import referencing.jsonschema
import regex
from jsonschema_specifications import REGISTRY as _BUNDLED_META_SCHEMAS  # type: ignore[import-untyped]

from reliability_runner.config import Settings
from reliability_runner.jsonpath import TooManyMatches, extract, validate_path

log = logging.getLogger("reliability_runner.evalpool")

TASKS = frozenset(
    {
        "regex_compile",
        "regex_match",
        "schema_check",
        "schema_validate",
        "jsonpath_extract",
        "jsonpath_validate",
    }
)

# Time a new worker may take to import its modules and report ready.
START_TIMEOUT_S = 60.0
# Extra time the event loop allows the exchange thread beyond the limit before
# it stops the worker itself (the thread normally reports the timeout first).
_GRACE_S = 1.0
# Time a terminated worker gets to exit before it is killed.
_TERM_WAIT_S = 0.2
_KILL_WAIT_S = 5.0
# Longest pause between attempts to start a replacement worker.
_MAX_RESTART_DELAY_S = 5.0
# Default longest wait for a free worker, as a multiple of the time limit.
WAIT_TIMEOUT_FACTOR = 4.0


class EvalError(Exception):
    """The evaluation did not complete: the worker died or the pool is not running."""


class EvalTimeout(EvalError):
    """The evaluation passed the pool's time limit; its worker was replaced."""


class EvalBusy(EvalTimeout):
    """No worker became free within the wait limit; nothing was evaluated."""


@dataclass(eq=False)
class _Worker:
    process: BaseProcess
    conn: Connection[Any, Any]
    pid: int = field(init=False)

    def __post_init__(self) -> None:
        self.pid = self.process.pid or 0


def _exchange(conn: Connection[Any, Any], task: str, payload: Any, timeout_s: float) -> Any:
    """Send one task and wait for its reply. Runs in a pool thread.

    Returns the worker's reply tuple, ("timeout", None) when the limit passes,
    or ("unsendable", None) when the payload cannot be pickled. Raises
    EOFError or OSError when the worker is gone.
    """
    try:
        data = pickle.dumps((task, payload), protocol=pickle.HIGHEST_PROTOCOL)
    except (RecursionError, pickle.PicklingError, TypeError, AttributeError):
        return ("unsendable", None)
    deadline = time.monotonic() + timeout_s
    conn.send_bytes(data)
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not conn.poll(remaining):
        return ("timeout", None)
    return pickle.loads(conn.recv_bytes())  # noqa: S301 (written by our own worker)


def _run_off_loop[T](fn: Callable[[], T]) -> asyncio.Future[T]:
    """Run ``fn`` in a new thread (not the default executor); await the result."""
    loop = asyncio.get_running_loop()
    future: asyncio.Future[T] = loop.create_future()

    def settle(result: T | None, error: BaseException | None) -> None:
        if future.done():
            return
        if error is not None:
            future.set_exception(error)
        else:
            future.set_result(cast(T, result))

    def target() -> None:
        try:
            result = fn()
        except BaseException as exc:
            with contextlib.suppress(RuntimeError):  # the loop is already closed
                loop.call_soon_threadsafe(settle, None, exc)
        else:
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(settle, result, None)

    threading.Thread(target=target, name="evalpool-close", daemon=True).start()
    return future


class EvalPool:
    """Worker processes that run CPU-heavy evaluation with a hard time limit.

    Use ``await start()`` once, ``await run(task, payload)`` from any number
    of coroutines (at most ``workers`` run at a time, the rest wait), and
    ``await close()`` at shutdown. ``run`` raises EvalTimeout past
    ``timeout_s``, EvalBusy (an EvalTimeout) when no worker is free within
    ``wait_timeout_s`` (default WAIT_TIMEOUT_FACTOR times ``timeout_s``;
    not with ``bounded=False``),
    EvalError when the worker dies or the pool is closed,
    TooManyMatches for a JSONPath with too many matches, and ValueError for
    input the task rejects (an invalid regex, schema or path). Messages never
    quote the payload.
    """

    def __init__(
        self,
        workers: int,
        timeout_s: float,
        *,
        start_timeout_s: float = START_TIMEOUT_S,
        wait_timeout_s: float | None = None,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be at least 1")
        if timeout_s <= 0:
            raise ValueError("timeout_s must be positive")
        if wait_timeout_s is not None and wait_timeout_s <= 0:
            raise ValueError("wait_timeout_s must be positive")
        self.workers = workers
        self.timeout_s = float(timeout_s)
        # Longest wait of one caller for a free worker.
        self.wait_timeout_s = (
            WAIT_TIMEOUT_FACTOR * self.timeout_s if wait_timeout_s is None else wait_timeout_s
        )
        self._start_timeout_s = start_timeout_s
        self._ctx = multiprocessing.get_context("spawn")
        # One exchange per worker, plus starting and reaping workers, so a
        # thread is always free to stop a stuck worker.
        self._threads = ThreadPoolExecutor(
            max_workers=2 * workers + 2, thread_name_prefix="evalpool"
        )
        self._lock = threading.Lock()
        # Serialises reaping, so each process is waited for by one thread only
        # and is never signalled after it was reaped (its pid may be reused).
        self._reap_lock = threading.Lock()
        self._processes: set[BaseProcess] = set()
        self._workers: set[_Worker] = set()
        self._idle: asyncio.Queue[_Worker | None] | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._started = False
        # Closed: no new work. Stopped: every worker reaped and the threads
        # stopped, which a close that failed has not done yet.
        self._closed = False
        self._stopped = False
        self._stopping: asyncio.Future[None] | None = None

    @classmethod
    def from_settings(cls, settings: Settings) -> EvalPool:
        """Pool sized by ``settings.eval_workers`` and limited by ``settings.eval_timeout_s``."""
        return cls(settings.eval_workers, float(settings.eval_timeout_s))

    async def __aenter__(self) -> EvalPool:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    @property
    def closed(self) -> bool:
        return self._closed

    def worker_pids(self) -> list[int]:
        """Process ids of the current workers (for diagnostics and tests)."""
        with self._lock:
            return sorted(worker.pid for worker in self._workers)

    # --- lifecycle ---------------------------------------------------------------

    async def start(self) -> None:
        """Start every worker and wait until each one reports ready.

        Raises EvalError when a worker cannot start; the pool is then closed.
        """
        if self._started:
            raise RuntimeError("the evaluation pool is already started")
        self._started = True
        self._idle = asyncio.Queue()
        spawns: list[asyncio.Future[_Worker]] = []
        failure: BaseException | None = None
        for _ in range(self.workers):
            try:
                spawns.append(asyncio.wrap_future(self._submit(self._spawn)))
            except RuntimeError as exc:  # no thread, and the call will not run
                failure = exc
                break
        results = await asyncio.gather(*spawns, return_exceptions=True)
        if failure is None:
            failure = next((r for r in results if isinstance(r, BaseException)), None)
        for result in results:
            if isinstance(result, _Worker):
                self._idle.put_nowait(result)
        if failure is not None:
            await self.close()
            raise EvalError("evaluation workers did not start") from failure

    async def close(self) -> None:
        """Stop every worker and the pool threads. Safe to call more than once.

        Callers waiting in ``run`` get EvalError. When this returns, every
        worker process has exited and been reaped. The workers are stopped
        in a thread of their own; when no thread can be started, in the
        calling thread, which blocks the event loop meanwhile (each stop
        waits at most _TERM_WAIT_S + _KILL_WAIT_S, then the pool threads
        end). A close that raises has not stopped everything: the next call
        stops what is left. Once everything is stopped, close returns at once.
        """
        with self._lock:
            first = not self._closed
            self._closed = True
        if first:
            if self._idle is not None:
                # Wakes every waiter in _acquire; each one puts it back for the next.
                self._idle.put_nowait(None)
            for task in list(self._tasks):
                task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        while not self._stopped:
            if self._stopping is None or self._stopping.done():
                if self._stopping is not None:
                    _consume(self._stopping)  # its error reached the close that awaited it
                try:
                    self._stopping = _run_off_loop(self._shutdown_sync)
                except RuntimeError:  # can't start new thread
                    log.warning("no thread to stop the evaluation workers; stopping them here")
                    self._stopping = None
                    self._shutdown_sync()
                    continue
            # Shielded: a caller that is cancelled leaves the stop running for the next one.
            await asyncio.shield(self._stopping)

    def _stop_processes(self, processes: Iterable[BaseProcess]) -> None:
        """Terminate, then kill, and reap ``processes``. Blocks; runs in a thread."""
        with self._reap_lock:
            running: list[BaseProcess] = []
            for process in processes:
                try:
                    if process.exitcode is None:
                        process.terminate()
                        running.append(process)
                    else:
                        process.close()
                except ValueError:
                    continue  # already reaped and closed
            deadline = time.monotonic() + _TERM_WAIT_S
            for process in running:
                process.join(max(0.0, deadline - time.monotonic()))
            for process in running:
                if process.exitcode is None:
                    process.kill()
            deadline = time.monotonic() + _KILL_WAIT_S
            for process in running:
                process.join(max(0.0, deadline - time.monotonic()))
            for process in running:
                try:
                    process.close()
                except ValueError:
                    log.warning("evaluation worker %s did not exit after SIGKILL", process.pid)

    def _shutdown_sync(self) -> None:
        """Stop and reap every worker and stop the pool threads, then set _stopped. Blocks.

        A process leaves the pool's records only once it is reaped, so after
        a failure a second call stops whatever the first one left.
        """
        with self._lock:
            processes = list(self._processes)
        self._stop_processes(processes)
        # Exchange threads return once their worker is gone; start threads see
        # the closed flag within a poll interval and stop their own process.
        self._threads.shutdown(wait=True)
        with self._lock:
            leftover = list(self._processes)
            workers = list(self._workers)
        self._stop_processes(leftover)
        with self._lock:
            self._processes.difference_update(leftover)
            self._workers.difference_update(workers)
        for worker in workers:
            worker.conn.close()
        self._stopped = True

    def _submit[T](self, fn: Callable[..., T], /, *args: Any) -> Future[T]:
        """Hand ``fn(*args)`` to a pool thread; the future returned tracks that one call.

        ThreadPoolExecutor.submit puts the call on its queue before it starts
        a thread, so when no thread can be started (RuntimeError "can't start
        new thread") the call can still run later, on a thread that becomes
        free. The future returned here belongs to the call, not to submit: the
        call claims it before it runs and does nothing once it is cancelled.
        So a failed hand-off is withdrawn (cancelled) and raises RuntimeError,
        and the caller may retry without a second copy ever running; when a
        thread took the call first, the hand-off counts as done and the
        future is returned. Cancelling the future (also through
        asyncio.wrap_future) withdraws a call that no thread has taken yet.
        """
        future: Future[T] = Future()

        @wraps(fn)  # keeps the name of fn, for tracebacks and tests
        def call() -> None:
            if not future.set_running_or_notify_cancel():
                return  # withdrawn before a thread took it
            try:
                result = fn(*args)
            except BaseException as exc:
                future.set_exception(exc)
            else:
                future.set_result(result)

        try:
            self._threads.submit(call)
        except RuntimeError:
            if future.cancel():
                raise
        return future

    async def _in_thread[T](self, fn: Callable[..., T], /, *args: Any) -> T:
        """Run ``fn(*args)`` in a pool thread and wait for it (see _submit)."""
        return await asyncio.wrap_future(self._submit(fn, *args))

    def _spawn(self) -> _Worker:
        """Start one worker and wait until it is ready. Blocks; runs in a pool thread.

        Raises EvalError when the worker cannot start, also when the OS
        refuses the pipe or the process (OSError, for example too many open
        files or processes); every resource created so far is closed first.
        """
        try:
            parent_conn, child_conn = self._ctx.Pipe(duplex=True)
        except OSError:
            raise EvalError("evaluation worker did not start: no pipe") from None
        try:
            process = self._ctx.Process(
                target=_worker_main, args=(child_conn,), name="reliability-eval", daemon=True
            )
            with self._lock:
                if self._closed:
                    raise EvalError("evaluation pool is closed")
                process.start()
                self._processes.add(process)
        except BaseException as exc:
            parent_conn.close()
            child_conn.close()
            if isinstance(exc, OSError):
                raise EvalError("evaluation worker did not start: no process") from None
            raise
        child_conn.close()
        deadline = time.monotonic() + self._start_timeout_s
        try:
            while not self._closed and time.monotonic() < deadline:
                # Short polls notice close() soon; none waits past the deadline.
                if parent_conn.poll(max(0.0, min(0.1, deadline - time.monotonic()))):
                    reply = pickle.loads(parent_conn.recv_bytes())  # noqa: S301 (our worker)
                    if reply == ("ready", process.pid):
                        worker = _Worker(process, parent_conn)
                        with self._lock:
                            if not self._closed:
                                self._workers.add(worker)
                                return worker
                    break
        except (EOFError, OSError):
            pass
        self._stop_processes([process])
        parent_conn.close()
        with self._lock:
            self._processes.discard(process)
        raise EvalError("evaluation worker did not start")

    # --- running tasks -----------------------------------------------------------

    async def run(
        self,
        task: str,
        payload: Any,
        *,
        wait_timeout_s: float | None = None,
        bounded: bool = True,
    ) -> Any:
        """Run ``task`` on ``payload`` in a worker and return its result.

        Waits at most ``wait_timeout_s`` (default: the pool's
        ``wait_timeout_s``) for a free worker, then raises EvalBusy. With
        ``bounded=False`` it waits until a worker is free, however long that
        takes; the caller bounds the wait by cancelling. Submit-time checks
        use the bounded wait, trials the unbounded one, so heavy load from
        one run delays the trials of other runs but does not fail them.
        """
        if task not in TASKS:
            raise ValueError("unknown evaluation task")
        limit = self.wait_timeout_s if wait_timeout_s is None else wait_timeout_s
        worker = await self._acquire(limit if bounded else None)
        try:
            future = asyncio.wrap_future(
                self._submit(_exchange, worker.conn, task, payload, self.timeout_s)
            )
        except RuntimeError:
            # Nothing was sent and nothing will be: the worker goes back as it was.
            self._release(worker)
            if self._closed:
                raise EvalError("evaluation pool is closed") from None
            raise EvalError("evaluation did not start: no thread is available") from None
        try:
            done, _ = await asyncio.wait({future}, timeout=self.timeout_s + _GRACE_S)
        except BaseException:
            # Cancelled while the worker may still be busy: its reply would
            # reach the next caller, so the worker is replaced.
            self._retire(worker, future)
            raise
        if not done:
            self._retire(worker, future)
            raise self._timeout_error()
        try:
            kind, value = future.result()
        except (EOFError, OSError):
            self._retire(worker, future)
            if self._closed:
                raise EvalError("evaluation pool is closed") from None
            raise EvalError("evaluation worker stopped unexpectedly") from None
        except Exception as exc:
            self._retire(worker, future)
            raise EvalError(f"evaluation failed: {type(exc).__name__}") from None
        if kind == "timeout":
            self._retire(worker, future)
            raise self._timeout_error()
        self._release(worker)
        if kind == "ok":
            return value
        if kind == "value":
            raise ValueError(value)
        if kind == "too_many":
            raise TooManyMatches(value)
        if kind == "unsendable":
            raise ValueError("value cannot be passed to the evaluator (too deeply nested)")
        raise EvalError(f"evaluation failed: {value}")

    def _timeout_error(self) -> EvalTimeout:
        return EvalTimeout(f"evaluation took longer than {self.timeout_s:g} s")

    async def _acquire(self, wait_timeout_s: float | None) -> _Worker:
        """A free, live worker. ``wait_timeout_s`` None waits without a limit."""
        if not self._started or self._idle is None:
            raise EvalError("evaluation pool is not started")
        loop = asyncio.get_running_loop()
        deadline = None if wait_timeout_s is None else loop.time() + wait_timeout_s
        while True:
            if self._closed:
                raise EvalError("evaluation pool is closed")
            try:
                # Cancelling a Queue.get never loses an item: a worker put
                # back after the timeout stays queued for the next caller.
                async with asyncio.timeout_at(deadline):
                    worker = await self._idle.get()
            except TimeoutError:
                raise EvalBusy(
                    f"no evaluation worker was free within {wait_timeout_s:g} s"
                ) from None
            if worker is None or self._closed:
                self._idle.put_nowait(None)
                raise EvalError("evaluation pool is closed")
            if worker.process.is_alive():
                return worker
            # Died while idle (for example killed from outside): replace it.
            self._retire(worker, None)

    def _release(self, worker: _Worker) -> None:
        if self._idle is not None and not self._closed:
            self._idle.put_nowait(worker)

    def _retire(self, worker: _Worker, future: asyncio.Future[Any] | None) -> None:
        """Stop ``worker`` now and replace it in the background. Never blocks."""
        if self._closed:
            # close() stops every process; only consume the pending reply.
            if future is not None:
                future.add_done_callback(_consume)
            return
        # SIGTERM right away frees the exchange thread; _replace reaps the
        # process and kills it if it is still running.
        with contextlib.suppress(OSError, ValueError):
            worker.process.terminate()
        task = asyncio.get_running_loop().create_task(self._replace(worker, future))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _replace(self, old: _Worker, future: asyncio.Future[Any] | None) -> None:
        """Reap ``old`` and start a worker in its place, retrying until the pool closes.

        OSError, EvalError and RuntimeError (for example "can't start new
        thread" when the executor cannot add a thread) are retried with a
        pause that doubles from 0.1 s up to _MAX_RESTART_DELAY_S, so a
        transient shortage never loses a worker for good. This task is the
        only owner of the slot: one call at a time, each tracked by _submit,
        so a retry never starts a second worker next to a spawn that was
        queued and may still run, and the slot ends with exactly one worker.
        Cancelled by close(), it withdraws a queued call; a spawn that already
        runs sees the closed flag and stops its own process.
        """
        delay = 0.1
        while True:
            try:
                await self._in_thread(self._stop_processes, [old.process])
                break
            except RuntimeError:
                if self._closed:
                    return  # close() stops every process
                log.warning("no thread to reap an evaluation worker; retrying in %.1f s", delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, _MAX_RESTART_DELAY_S)
        if future is not None:
            # The exchange thread returns once the worker is gone.
            await asyncio.wait({future})
            _consume(future)
        with self._lock:
            self._workers.discard(old)
            self._processes.discard(old.process)
        old.conn.close()
        delay = 0.1
        while not self._closed:
            try:
                worker = await self._in_thread(self._spawn)
            except (EvalError, OSError, RuntimeError):
                if self._closed:
                    return
                log.warning("evaluation worker did not start; retrying in %.1f s", delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, _MAX_RESTART_DELAY_S)
                continue
            self._release(worker)
            return


def _consume(future: asyncio.Future[Any]) -> None:
    """Mark a finished future's exception as retrieved."""
    if future.done() and not future.cancelled():
        future.exception()


# --- worker process ------------------------------------------------------------------


def _worker_main(conn: Connection[Any, Any]) -> None:
    """Entry point of a worker process: answer tasks until the pipe closes."""
    # Ctrl+C reaches the whole process group; the parent decides when workers stop.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _register_runner_classes()
    _warm_up()
    conn.send_bytes(pickle.dumps(("ready", os.getpid())))
    while True:
        try:
            data = conn.recv_bytes()
        except (EOFError, OSError):
            return
        task, payload = pickle.loads(data)  # noqa: S301 (written by the parent)
        reply = _perform(task, payload)
        try:
            out = pickle.dumps(reply, protocol=pickle.HIGHEST_PROTOCOL)
        except (RecursionError, pickle.PicklingError):
            out = pickle.dumps(("value", "result is too deeply nested to return"))
        try:
            conn.send_bytes(out)
        except OSError:
            return


def _perform(task: str, payload: Any) -> tuple[str, Any]:
    try:
        return ("ok", _TASK_FUNCTIONS[task](payload))
    except TooManyMatches as exc:
        return ("too_many", str(exc))
    except ValueError as exc:
        return ("value", str(exc))
    except RecursionError:
        return ("value", "value is too deeply nested to evaluate")
    except Exception as exc:
        return ("error", type(exc).__name__)


def _warm_up() -> None:
    # Load parser tables and meta-schemas before reporting ready, so the
    # first task does not spend its time limit on imports.
    _compile_regex("a", False)
    validate_path("$.a")
    for cls in _DIALECTS.values():
        cls.check_schema({"type": "object"})
    _schema_validate({"schema": {"type": "object"}, "instance": {}})


# --- regex -----------------------------------------------------------------------------


@lru_cache(maxsize=256)
def _compile_regex(pattern: str, ignore_case: bool) -> regex.Pattern[str]:
    try:
        return regex.compile(pattern, regex.IGNORECASE if ignore_case else 0)
    except regex.error as exc:
        message = getattr(exc, "msg", None) or "syntax error"
        position = getattr(exc, "pos", None)
        where = f" at position {position}" if isinstance(position, int) else ""
        raise ValueError(f"invalid regex: {message}{where}") from None


def _regex_compile(payload: Mapping[str, Any]) -> None:
    _compile_regex(payload["pattern"], bool(payload.get("ignore_case", False)))


def _regex_match(payload: Mapping[str, Any]) -> bool:
    compiled = _compile_regex(payload["pattern"], bool(payload.get("ignore_case", False)))
    text = payload["text"]
    if payload.get("fullmatch", False):
        return compiled.fullmatch(text) is not None
    return compiled.search(text) is not None


# --- JSON Schema -------------------------------------------------------------------------

_DIALECTS: dict[str, type[jsonschema.protocols.Validator]] = {
    "https://json-schema.org/draft/2020-12/schema": jsonschema.Draft202012Validator,
    "http://json-schema.org/draft-07/schema": jsonschema.Draft7Validator,
}

# Explicit registry: without one, jsonschema falls back to a registry that
# fetches unknown http(s) references with urllib. A Registry built without a
# retrieve hook raises NoSuchResource for every unknown URI and fetches
# nothing. The validator adds the bundled meta-schemas to it.
_NO_RETRIEVAL: referencing.Registry[Any] = referencing.Registry()


def _schema_search(pattern: str, text: str) -> bool:
    try:
        compiled = _compile_regex(pattern, False)
    except ValueError:
        raise jsonschema.exceptions.SchemaError("invalid pattern") from None
    return compiled.search(text) is not None


def _kw_pattern(
    validator: Any, pattern: Any, instance: Any, schema: Any
) -> Iterator[jsonschema.exceptions.ValidationError]:
    if validator.is_type(instance, "string") and not _schema_search(pattern, instance):
        yield jsonschema.exceptions.ValidationError("string does not match the pattern")


def _kw_pattern_properties(
    validator: Any, pattern_properties: Any, instance: Any, schema: Any
) -> Iterator[jsonschema.exceptions.ValidationError]:
    if not validator.is_type(instance, "object"):
        return
    for pattern, subschema in pattern_properties.items():
        for key, value in instance.items():
            if _schema_search(pattern, key):
                yield from validator.descend(value, subschema, path=key, schema_path=pattern)


def _additional_keys(instance: Mapping[str, Any], schema: Mapping[str, Any]) -> list[str]:
    properties = schema.get("properties", {})
    patterns = list(schema.get("patternProperties", {}))
    return [
        key
        for key in instance
        if key not in properties and not any(_schema_search(p, key) for p in patterns)
    ]


def _kw_additional_properties(
    validator: Any, additional: Any, instance: Any, schema: Any
) -> Iterator[jsonschema.exceptions.ValidationError]:
    if not validator.is_type(instance, "object"):
        return
    extras = _additional_keys(instance, schema)
    if validator.is_type(additional, "object"):
        for extra in extras:
            yield from validator.descend(instance[extra], additional, path=extra)
    elif not additional and extras:
        yield jsonschema.exceptions.ValidationError("additional properties are not allowed")


# The stock implementations of these keywords use the re module; these use
# the regex package, the same engine as the regex checker, with its cache.
_SAFE_KEYWORDS = {
    "pattern": _kw_pattern,
    "patternProperties": _kw_pattern_properties,
    "additionalProperties": _kw_additional_properties,
}


@lru_cache(maxsize=len(_DIALECTS))
def _safe_validator_class(
    base: type[jsonschema.protocols.Validator],
) -> type[jsonschema.protocols.Validator]:
    extended = jsonschema.validators.extend(base, validators=_SAFE_KEYWORDS)  # type: ignore[no-untyped-call]
    return cast(type[jsonschema.protocols.Validator], extended)


def _pointer(parts: Iterable[Any]) -> str:
    """JSON Pointer for a schema location; "(root)" for the schema itself."""
    items = [str(part).replace("~", "~0").replace("/", "~1") for part in parts]
    return "/" + "/".join(items) if items else "(root)"


def _dialect(schema: Mapping[str, Any]) -> type[jsonschema.protocols.Validator]:
    declared = schema.get("$schema")
    if declared is None:
        return jsonschema.Draft202012Validator
    if isinstance(declared, str):
        cls = _DIALECTS.get(declared.rstrip("#"))
        if cls is not None:
            return cls
    raise ValueError("unsupported $schema (use draft-07 or 2020-12)")


# The registry the validator resolves references in: jsonschema adds the
# bundled meta-schemas to the registry it is given, and the schema's own
# resources go on top. It has no retrieve hook, so nothing is ever fetched.
_VALIDATOR_REGISTRY: referencing.Registry[Any] = _BUNDLED_META_SCHEMAS.combine(_NO_RETRIEVAL)
# Reference keywords; a dialect has the ones its validator class implements
# (Draft 7 has no $dynamicRef).
_REF_KEYWORDS = ("$ref", "$dynamicRef")
# Applicators jsonschema applies through Validator.evolve, which keeps the
# resolver of the schema they sit in, so their subschema resolves references
# against that schema's base URI even when it has its own $id: "contains",
# "not" and "if" in both dialects, and 2020-12 "unevaluatedItems" (applied
# only while the evaluated items are collected). "oneOf" applies an entry
# that way too once an earlier entry matched (its second pass), so every
# entry after the first is checked both ways. Every other applicator goes
# through Validator.descend, which enters the subschema's own $id.
_PARENT_BASE = frozenset({"contains", "if", "not", "unevaluatedItems"})
# Steps of the walk: a schema the validator applies, or a schema it reads
# while it collects the items or properties that unevaluatedItems or
# unevaluatedProperties may skip.
_APPLY, _ITEMS, _PROPERTIES = "apply", "items", "properties"
_UNEVALUATED_PATTERNS = "unevaluatedProperties together with patternProperties is not supported"
# Most visits in one walk. A subschema is visited once per context it can be
# reached in (base URI and dialect), and once more per collecting pass that
# reads it, so a schema can need more visits than it has objects; one that
# needs more than this is refused.
_MAX_SCHEMA_VISITS = 200_000
# What the validator raises for a reference or $id it cannot use. It raises
# the same at trial time and applies nothing there, so the walk skips it. A
# $schema it cannot use is refused instead (see _class_for).
_UNUSABLE = (
    referencing.exceptions.Unresolvable,
    LookupError,
    TypeError,
    ValueError,
    AttributeError,
)


class _Resolver(Protocol):
    """The part of a referencing resolver the walk uses (referencing does not export the class)."""

    def lookup(self, ref: str) -> Any: ...

    def in_subresource(self, subresource: referencing.Resource[Any]) -> _Resolver: ...

    def dynamic_scope(self) -> Iterable[tuple[str, Any]]: ...


# (step, schema, resolver, base context, validator class, entered by). For
# _APPLY the class is the one around the schema, which its own $schema may
# change, and "entered by" is the class of the validator that descends into
# the schema (Validator.descend), or None when the schema is applied with
# its own class (the root, and Validator.evolve). See _ref_hides_siblings.
_Step = tuple[
    str,
    Any,
    _Resolver,
    object,
    type[jsonschema.protocols.Validator],
    type[jsonschema.protocols.Validator] | None,
]


@lru_cache(maxsize=len(_DIALECTS))
def _ref_hides_siblings(cls: type[jsonschema.protocols.Validator]) -> bool:
    """Whether ``cls`` applies only the $ref of a schema that has one.

    Draft 7 ignores every keyword beside $ref, 2020-12 applies them all.
    jsonschema decides this per class (its applicable_validators), with the
    class of the validator that enters the schema: for a subschema it
    descends into (an applicator's subschema, a reference's target) that is
    the class of the schema around it, for one it applies through
    Validator.evolve ("contains", "not", "if", a later oneOf entry) and for
    the root it is the schema's own. The $schema beside $ref still picks the
    class that applies $ref, and so the rule for its target. jsonschema does
    not expose the rule, so the class is asked: a schema whose $ref allows
    everything and whose const allows only 0 accepts 1 when const is ignored.
    """
    probe = {"$ref": "#/definitions/any", "definitions": {"any": True}, "const": 0}
    return bool(cls(probe, registry=_NO_RETRIEVAL).is_valid(1))


def _dynamic_anchor_names(document: Any) -> frozenset[str]:
    """Every string a "$dynamicAnchor" key holds anywhere in ``document`` (also in plain data)."""
    names: set[str] = set()
    stack = [document]
    while stack:
        value = stack.pop()
        if isinstance(value, dict):
            name = value.get("$dynamicAnchor")
            if isinstance(name, str):
                names.add(name)
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)
    return frozenset(names)


def _runner_class(
    cls: type[jsonschema.protocols.Validator],
) -> type[jsonschema.protocols.Validator] | None:
    """The runner's validator class for the dialect of ``cls``; None for another dialect."""
    base = _DIALECTS.get(str(cls.META_SCHEMA.get("$id", "")).rstrip("#"))
    return None if base is None else _safe_validator_class(base)


def _class_for(
    node: dict[str, Any], outer: type[jsonschema.protocols.Validator]
) -> type[jsonschema.protocols.Validator]:
    """The runner's class for the dialect the validator applies ``node`` in.

    That is the dialect ``node`` names in its own $schema, else ``outer``.
    jsonschema treats a $schema URI it does not know (or null) like no
    $schema and applies the dialect around the subschema, which reads its
    keywords in a dialect it did not ask for, and it fails at trial time on
    a value it cannot look up (a number, a list, a malformed URI). So a
    subschema that declares anything but a URI jsonschema maps to draft-07
    or 2020-12 is refused. Raises ValueError.
    """
    if "$schema" not in node:
        return outer
    try:
        declared = jsonschema.validators.validator_for(node, default=cast(Any, None))
    except _UNUSABLE:
        declared = None  # not a URI jsonschema can look up
    cls = None if declared is None else _runner_class(declared)
    if cls is None:
        raise ValueError("unsupported $schema in a subschema (use draft-07 or 2020-12)")
    return cls


def _register_runner_classes() -> None:
    """Make jsonschema use the runner's classes wherever a $schema names draft-07 or 2020-12.

    jsonschema picks the class for every subschema it enters from that
    subschema's own $schema (validator_for, called on each descend and
    reference), also when a reference leads back to a root that declares
    $schema. It picks among the classes registered for each meta-schema id,
    by default its stock classes, whose pattern keywords use the re module.
    Registering the runner's classes there (jsonschema.validators.validates,
    the public hook for this) keeps every subschema on the regex engine. It
    changes jsonschema for the whole process, so only workers call it.
    """
    for version, base in (
        ("draft7", jsonschema.Draft7Validator),
        ("draft2020-12", jsonschema.Draft202012Validator),
    ):
        # The stubs type the decorated class as an instance of their own _Validator.
        jsonschema.validators.validates(version)(cast(Any, _safe_validator_class(base)))


@lru_cache(maxsize=len(_DIALECTS))
def _specification(cls: type[jsonschema.protocols.Validator]) -> referencing.Specification[Any]:
    """Where the dialect of ``cls`` puts subschemas, $id and anchors.

    The Specification jsonschema itself picks for the class (by the id of its
    meta-schema), which it uses to resolve references and find embedded
    resources.
    """
    return referencing.jsonschema.specification_with(str(cls.META_SCHEMA["$id"]))


def _child_schemas(
    node: dict[str, Any], cls: type[jsonschema.protocols.Validator]
) -> Iterator[tuple[str, int, Any]]:
    """The subschemas of ``node`` in the dialect of ``cls``, as (keyword, position, subschema).

    These are the subresource positions of the dialect's Specification: the
    applicators, and $defs, definitions and contentSchema, which apply only
    through a reference. A keyword of another dialect is plain data (Draft 7
    has no prefixItems or $defs, 2020-12 no additionalItems), and so is every
    other keyword value (const, enum, examples, unknown keywords). Each
    keyword is read on its own, so a malformed value, which the validator
    cannot apply either, does not hide the others. The position is the
    index within the keyword's value (the entry of a list such as oneOf).
    """
    specification = _specification(cls)
    for key, value in node.items():
        try:
            children = list(specification.subresources_of({key: value}))
        except (AttributeError, TypeError):
            continue
        for position, child in enumerate(children):
            yield key, position, child
    # The Specification lists Draft 7 "dependencies" only when the first value
    # is a schema; the validator applies every value that is one.
    dependencies = node.get("dependencies")
    if "dependencies" in cls.VALIDATORS and isinstance(dependencies, dict):
        for position, child in enumerate(dependencies.values()):
            yield "dependencies", position, child


def _base_context(resolver: _Resolver) -> object:
    """What decides where references from a schema resolve: its base URI, by its effects.

    referencing keeps a resolver's base URI private, so the walk identifies
    it by what two lookups see: the document at the base URI without its
    fragment (what "" resolves to, and what every reference with a path
    resolves against) and the document the base itself names (what "#"
    resolves to, and what every fragment-only reference resolves in). A
    document is held under one URI only, so two resolvers that see the same
    documents resolve every reference the same way. A base that names no
    document gets a context of its own, never shared, so nothing is skipped.
    """
    seen: list[int | None] = []
    for probe in ("", "#"):
        try:
            seen.append(id(resolver.lookup(probe).contents))
        except _UNUSABLE:
            seen.append(None)
    if seen == [None, None]:
        return object()
    return tuple(seen)


def _descended(
    child: Any, resolver: _Resolver, context: object, cls: type[jsonschema.protocols.Validator]
) -> _Step | None:
    """``child`` as Validator.descend applies it, entering its own $id; None if it cannot."""
    if not isinstance(child, dict):
        return None  # true, false, absent, or a value the validator cannot apply
    try:
        inner = resolver.in_subresource(_specification(cls).create_resource(child))
    except _UNUSABLE:
        return None  # the validator raises the same at trial time
    return (_APPLY, child, inner, context if inner is resolver else _base_context(inner), cls, cls)


def _is_dynamic_anchor(registry: referencing.Registry[Any], uri: str, name: str) -> bool:
    """Whether the resource at ``uri`` defines the dynamic anchor ``name``, as lookups see it."""
    try:
        anchor = registry.anchor(uri, name).value
    except _UNUSABLE:
        return False
    return isinstance(anchor, referencing.jsonschema.DynamicAnchor)


class _SchemaWalk:
    """Every schema the validator can apply, from one root schema (see _subschemas)."""

    def __init__(self, root: dict[str, Any], cls: type[jsonschema.protocols.Validator]) -> None:
        resource = _specification(cls).create_resource(root)
        # As the validator does: the root is registered under its $id, or "".
        resolver: _Resolver = _VALIDATOR_REGISTRY.resolver_with_root(resource)
        outer = _runner_class(cls)
        if outer is None:
            raise ValueError("unsupported $schema (use draft-07 or 2020-12)")
        self._root: _Step = (_APPLY, root, resolver, _base_context(resolver), outer, None)
        self._registry = _VALIDATOR_REGISTRY.with_resource(resource.id() or "", resource)
        self._crawled: referencing.Registry[Any] | None = None
        self._crawl_done = False
        # Names of the dynamic anchors the schema can define, and whether the
        # resource at a URI defines the one of a name.
        self._anchor_names = _dynamic_anchor_names(root)
        self._holders: dict[tuple[str, str], bool] = {}

    def nodes(self) -> Iterator[tuple[dict[str, Any], type[jsonschema.protocols.Validator]]]:
        """Each schema object with the validator class that applies it, once per pair.

        A schema of which the validator applies only $ref (see
        _ref_hides_siblings) is not listed: none of its other keywords is
        used. Its reference is followed.
        """
        Class = type[jsonschema.protocols.Validator]
        stack: list[_Step] = [self._root]
        visited: set[tuple[str, int, object, Class, bool, object]] = set()
        reported: set[tuple[int, Class]] = set()
        while stack:
            step, node, resolver, context, cls, entered_by = stack.pop()
            if not isinstance(node, dict):
                continue  # true, false, or a value the validator cannot apply
            only_ref = False
            if step == _APPLY:
                # As in the validator, a subschema with its own $schema is
                # applied in that dialect (and any other $schema is refused).
                cls = _class_for(node, cls)
                only_ref = node.get("$ref") is not None and _ref_hides_siblings(entered_by or cls)
            key = (step, id(node), context, cls, only_ref, self._scope(resolver))
            if key in visited:
                continue
            if len(visited) >= _MAX_SCHEMA_VISITS:
                raise ValueError(
                    f"JSON Schema needs more than {_MAX_SCHEMA_VISITS} subschema visits to check"
                )
            visited.add(key)
            if step != _APPLY:
                stack.extend(self._collected(step, node, resolver, context, cls))
                continue
            if only_ref:
                stack.extend(self._references(node, cls, resolver, ("$ref",)))
                continue
            if (id(node), cls) not in reported:
                reported.add((id(node), cls))
                yield node, cls
            stack.extend(self._applied(node, resolver, context, cls))

    def _applied(
        self,
        node: dict[str, Any],
        resolver: _Resolver,
        context: object,
        cls: type[jsonschema.protocols.Validator],
    ) -> Iterator[_Step]:
        """What the validator applies next when it applies ``node`` with ``resolver``.

        Each subschema comes with the resolver its applicator gives it: the
        one of ``node`` for the _PARENT_BASE applicators and for later oneOf
        entries (applied through Validator.evolve, with their own class), its
        own $id for every other one (entered through Validator.descend by
        ``cls``, also oneOf entries, which the first pass enters), so a
        reference inside resolves where the validator resolves it. Then the
        targets of the references of ``node``, and the collecting passes of
        unevaluatedItems and unevaluatedProperties.
        """
        for keyword, position, child in _child_schemas(node, cls):
            if not isinstance(child, dict):
                continue
            if keyword in _PARENT_BASE or (keyword == "oneOf" and position > 0):
                yield (_APPLY, child, resolver, context, cls, None)
            if keyword not in _PARENT_BASE:
                entered = _descended(child, resolver, context, cls)
                if entered is not None:
                    yield entered
        yield from self._references(node, cls, resolver, _REF_KEYWORDS)
        for step, keyword in ((_ITEMS, "unevaluatedItems"), (_PROPERTIES, "unevaluatedProperties")):
            if keyword in node and keyword in cls.VALIDATORS:
                yield (step, node, resolver, context, cls, None)

    def _collected(
        self,
        step: str,
        node: dict[str, Any],
        resolver: _Resolver,
        context: object,
        cls: type[jsonschema.protocols.Validator],
    ) -> Iterator[_Step]:
        """What the validator applies while it collects what ``node`` evaluated.

        unevaluatedItems and unevaluatedProperties first collect the items or
        properties their schema evaluated, with jsonschema's
        find_evaluated_item_indexes_by_schema and
        find_evaluated_property_keys_by_schema (jsonschema/_utils.py). These
        read the schema below the keyword (if, then, else, allOf, anyOf,
        oneOf, and dependentSchemas for properties) with the validator of
        the schema that holds the keyword, so its base URI and dialect stay
        in use there whatever $id or $schema those subschemas declare; only
        a reference ($ref and $dynamicRef in every dialect, also beside
        other keywords) moves to the resolver and dialect of its target.
        They apply "if", "contains" and "unevaluatedItems" with that resolver
        (Validator.evolve) and enter the subschemas of allOf, anyOf, oneOf,
        additionalProperties and unevaluatedProperties from it
        (Validator.descend). The properties pass matches patternProperties
        with the re module, so a patternProperties it reads is refused.
        """
        if step == _ITEMS and "items" in node:
            return  # every item counts as evaluated; nothing else is read
        for keyword in _REF_KEYWORDS:
            ref = node.get(keyword)
            if not isinstance(ref, str):
                continue
            found = self._target(ref, resolver)
            if found is not None and isinstance(found[0], dict):
                target, target_resolver = found
                target_context = _base_context(target_resolver)
                yield (
                    step,
                    target,
                    target_resolver,
                    target_context,
                    _class_for(target, cls),
                    None,
                )
        if step == _PROPERTIES:
            for keyword in ("additionalProperties", "unevaluatedProperties"):
                entered = _descended(node.get(keyword), resolver, context, cls)
                if entered is not None:
                    yield entered
            if "patternProperties" in node:
                raise ValueError(_UNEVALUATED_PATTERNS)
            dependent = node.get("dependentSchemas")
            if isinstance(dependent, dict):
                for child in dependent.values():
                    yield (step, child, resolver, context, cls, None)
        else:
            for keyword in ("contains", "unevaluatedItems"):
                if keyword in node:
                    yield (_APPLY, node[keyword], resolver, context, cls, None)
        if "if" in node:
            yield (_APPLY, node["if"], resolver, context, cls, None)
            for keyword in ("if", "then", "else"):
                if keyword in node:
                    yield (step, node[keyword], resolver, context, cls, None)
        for keyword in ("allOf", "oneOf", "anyOf"):
            children = node.get(keyword)
            if not isinstance(children, list):
                continue
            for child in children:
                entered = _descended(child, resolver, context, cls)
                if entered is not None:
                    yield entered
                yield (step, child, resolver, context, cls, None)

    def _references(
        self,
        node: dict[str, Any],
        cls: type[jsonschema.protocols.Validator],
        resolver: _Resolver,
        keywords: Iterable[str],
    ) -> Iterator[_Step]:
        """The targets of the ``keywords`` references of ``node``, as the validator applies them.

        The validator of ``node`` (class ``cls``) descends into each target
        with the resolver its lookup returns.
        """
        for keyword in keywords:
            ref = node.get(keyword)
            if keyword in cls.VALIDATORS and isinstance(ref, str):
                found = self._target(ref, resolver)
                if found is not None:
                    target, target_resolver = found
                    yield (
                        _APPLY,
                        target,
                        target_resolver,
                        _base_context(target_resolver),
                        cls,
                        cls,
                    )

    def _target(self, ref: str, resolver: _Resolver) -> tuple[Any, _Resolver] | None:
        """The schema ``ref`` resolves to from ``resolver``, with the resolver used there.

        This is the validator's own lookup, also for a reference to a dynamic
        anchor: referencing picks the anchor in the dynamic scope that
        ``resolver`` carries, which the walk tells apart (see _scope). None
        when the validator cannot resolve ``ref``.
        """
        try:
            resolved = resolver.lookup(ref)
        except _UNUSABLE:
            return None
        return resolved.contents, resolved.resolver

    def _scope(self, resolver: _Resolver) -> object:
        """What decides, besides the base URI, where the references below ``resolver`` lead.

        A reference to a dynamic anchor resolves to the anchor of that name in
        the outermost resource of the dynamic scope that defines one, else to
        the anchor it names. The dynamic scope is the base URIs the
        evaluation left by a reference on its way here (referencing's
        Resolver.dynamic_scope); the resolvers of the walk carry it, as the
        validator's do, because the walk makes the same lookups. A resource
        that enters later never becomes the outermost one, so what can change
        a result is, per anchor name the schema uses, the outermost resource
        that defines it, and whether the scope is still empty (the first
        reference from a resource adds that resource also when it stays
        there). The walk visits a schema once per such scope it reaches it
        with, so it takes every anchor the validator can pick and no other
        one. None when the schema defines no dynamic anchor: then every
        scope gives the same result (a bundled meta-schema's anchors stay
        among the meta-schemas, which never refer to the schema).
        """
        if not self._anchor_names:
            return None
        uris = [uri for uri, _ in resolver.dynamic_scope()]
        outermost: dict[str, str] = {}
        for uri in reversed(uris):  # the outermost first
            for name in self._anchor_names:
                if name not in outermost and self._defines_dynamic_anchor(uri, name):
                    outermost[name] = uri
        return bool(uris), tuple(sorted(outermost.items()))

    def _defines_dynamic_anchor(self, uri: str, name: str) -> bool:
        """Whether the resource at ``uri`` defines the dynamic anchor ``name``."""
        key = (uri, name)
        if key not in self._holders:
            registry = self._crawl()
            self._holders[key] = registry is not None and _is_dynamic_anchor(registry, uri, name)
        return self._holders[key]

    def _crawl(self) -> referencing.Registry[Any] | None:
        """The registry with every embedded resource and anchor; None when it cannot be built."""
        if not self._crawl_done:
            self._crawl_done = True
            try:
                self._crawled = self._registry.crawl()
            except _UNUSABLE:
                self._crawled = None  # the validator fails the same way on every anchor lookup
        return self._crawled


def _subschemas(
    root: dict[str, Any], cls: type[jsonschema.protocols.Validator]
) -> list[tuple[dict[str, Any], type[jsonschema.protocols.Validator]]]:
    """Every schema object the validator can apply from ``root``, with its validator class.

    The walk follows the validator itself: the dialect's Specification for
    where subschemas sit, the validator class for which reference keywords
    exist, the $schema of a subschema for its dialect, and the validator's
    own registry and resolver for references, so a JSON pointer that crosses
    an embedded $id resolves in that resource, as it does at trial time. A
    reference makes its target a schema wherever it sits, also under a
    non-schema key such as "x" or "examples". A schema of which the validator
    applies only $ref (Draft 7 ignores the keywords beside $ref) is not
    listed and its other keywords are not walked; its target is. Every
    subschema is visited once per context it can be applied in (base URI,
    dialect, and the dynamic scope when the schema defines a dynamic
    anchor): a subschema with its own $id with the base URI its applicator
    gives it (its own, or its parent's for "contains", "not", "if",
    "unevaluatedItems" and later oneOf entries), the schemas the collecting
    passes of unevaluatedItems and unevaluatedProperties apply with the base
    URI and dialect of the schema that holds the keyword, and a reference to
    a dynamic anchor with each dynamic scope it is reached with, so it leads
    to the anchors the validator can pick there and not to the anchor of a
    resource that is in no such scope. Reference cycles end. A reference to
    another document is not followed: nothing is fetched, the reference
    cannot resolve, and the check errors at trial time. Raises ValueError
    for a subschema that declares a $schema other than draft-07 or 2020-12,
    for a patternProperties that unevaluatedProperties matches with the re
    module, and for a walk past _MAX_SCHEMA_VISITS.
    """
    return list(_SchemaWalk(root, cls).nodes())


def _compile_schema_patterns(nodes: Iterable[dict[str, Any]]) -> None:
    """Compile every ``pattern`` and ``patternProperties`` regex of the schemas ``nodes``."""
    for node in nodes:
        pattern = node.get("pattern")
        if isinstance(pattern, str):
            _compile_regex(pattern, False)
        pattern_properties = node.get("patternProperties")
        if isinstance(pattern_properties, dict):
            for key in pattern_properties:
                _compile_regex(key, False)


def _schema_class(schema: dict[str, Any]) -> type[jsonschema.protocols.Validator]:
    """Check the schema itself and return the validator class for it. Raises ValueError."""
    if not isinstance(schema, dict):
        raise ValueError("a JSON Schema must be an object")
    base = _dialect(schema)
    try:
        base.check_schema(schema)
    except jsonschema.exceptions.SchemaError as exc:
        raise ValueError(f"invalid JSON Schema at {_pointer(exc.path)}: {exc.validator}") from None
    nodes = _subschemas(schema, base)
    if any(
        "unevaluatedProperties" in node and "unevaluatedProperties" in cls.VALIDATORS
        for node, cls in nodes
    ) and any("patternProperties" in node for node, _ in nodes):
        # jsonschema evaluates patternProperties for unevaluatedProperties with
        # the re module directly, not through the keyword replacements above.
        raise ValueError(_UNEVALUATED_PATTERNS)
    try:
        _compile_schema_patterns(node for node, _ in nodes)
    except ValueError as exc:
        raise ValueError(f"invalid JSON Schema: {exc}") from None
    return _safe_validator_class(base)


def _schema_key(schema: Any) -> str:
    return json.dumps(schema, sort_keys=True, separators=(",", ":"))


@lru_cache(maxsize=64)
def _validator_for(schema_text: str) -> jsonschema.protocols.Validator:
    schema = json.loads(schema_text)
    cls = _schema_class(schema)
    return cls(schema, registry=_NO_RETRIEVAL)


def _schema_check(payload: Mapping[str, Any]) -> None:
    _validator_for(_schema_key(payload["schema"]))


def _schema_validate(payload: Mapping[str, Any]) -> str | None:
    """None when the instance is valid, else the schema path and keyword of the first error.

    The detail never contains the instance path or any instance key or value.
    """
    validator = _validator_for(_schema_key(payload["schema"]))
    try:
        error = next(iter(validator.iter_errors(payload["instance"])), None)
    except referencing.exceptions.Unresolvable:
        raise ValueError("schema reference cannot be resolved") from None
    except jsonschema.exceptions.SchemaError:
        raise ValueError("invalid JSON Schema: a pattern is not a valid regex") from None
    if error is None:
        return None
    return f"schema validation failed: {_pointer(error.schema_path)}"


# --- JSONPath ----------------------------------------------------------------------------


def _jsonpath_validate(payload: Mapping[str, Any]) -> None:
    validate_path(payload["path"])


def _jsonpath_extract(payload: Mapping[str, Any]) -> tuple[bool, Any]:
    return extract(payload["document"], payload["path"])


_TASK_FUNCTIONS: dict[str, Callable[[Mapping[str, Any]], Any]] = {
    "regex_compile": _regex_compile,
    "regex_match": _regex_match,
    "schema_check": _schema_check,
    "schema_validate": _schema_validate,
    "jsonpath_extract": _jsonpath_extract,
    "jsonpath_validate": _jsonpath_validate,
}
