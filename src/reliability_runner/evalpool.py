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
- a worker that dies gives EvalError and is replaced the same way.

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
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import lru_cache
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess
from typing import Any, cast

import jsonschema
import jsonschema.exceptions
import jsonschema.protocols
import jsonschema.validators
import referencing
import referencing.exceptions
import regex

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


class EvalError(Exception):
    """The evaluation did not complete: the worker died or the pool is not running."""


class EvalTimeout(EvalError):
    """The evaluation passed the pool's time limit; its worker was replaced."""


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
    ``timeout_s``, EvalError when the worker dies or the pool is closed,
    TooManyMatches for a JSONPath with too many matches, and ValueError for
    input the task rejects (an invalid regex, schema or path). Messages never
    quote the payload.
    """

    def __init__(
        self, workers: int, timeout_s: float, *, start_timeout_s: float = START_TIMEOUT_S
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be at least 1")
        if timeout_s <= 0:
            raise ValueError("timeout_s must be positive")
        self.workers = workers
        self.timeout_s = float(timeout_s)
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
        self._closed = False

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
        loop = asyncio.get_running_loop()
        results = await asyncio.gather(
            *(loop.run_in_executor(self._threads, self._spawn) for _ in range(self.workers)),
            return_exceptions=True,
        )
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
        worker process has exited and been reaped.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
            processes = list(self._processes)
        if self._idle is not None:
            # Wakes every waiter in _acquire; each one puts it back for the next.
            self._idle.put_nowait(None)
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await _run_off_loop(lambda: self._shutdown_sync(processes))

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

    def _shutdown_sync(self, processes: Iterable[BaseProcess]) -> None:
        self._stop_processes(processes)
        # Exchange threads return once their worker is gone; start threads see
        # the closed flag within a poll interval and stop their own process.
        self._threads.shutdown(wait=True)
        with self._lock:
            leftover = list(self._processes)
            workers = list(self._workers)
            self._processes.clear()
            self._workers.clear()
        self._stop_processes(leftover)
        for worker in workers:
            worker.conn.close()

    def _spawn(self) -> _Worker:
        """Start one worker and wait until it is ready. Blocks; runs in a pool thread."""
        parent_conn, child_conn = self._ctx.Pipe(duplex=True)
        process = self._ctx.Process(
            target=_worker_main, args=(child_conn,), name="reliability-eval", daemon=True
        )
        with self._lock:
            if self._closed:
                parent_conn.close()
                child_conn.close()
                raise EvalError("evaluation pool is closed")
            process.start()
            self._processes.add(process)
        child_conn.close()
        deadline = time.monotonic() + self._start_timeout_s
        try:
            while not self._closed and time.monotonic() < deadline:
                if parent_conn.poll(0.1):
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

    async def run(self, task: str, payload: Any) -> Any:
        """Run ``task`` on ``payload`` in a worker and return its result."""
        if task not in TASKS:
            raise ValueError("unknown evaluation task")
        worker = await self._acquire()
        loop = asyncio.get_running_loop()
        try:
            future = loop.run_in_executor(
                self._threads, _exchange, worker.conn, task, payload, self.timeout_s
            )
        except RuntimeError:  # the executor is shut down: the pool is closing
            raise EvalError("evaluation pool is closed") from None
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

    async def _acquire(self) -> _Worker:
        if not self._started or self._idle is None:
            raise EvalError("evaluation pool is not started")
        while True:
            if self._closed:
                raise EvalError("evaluation pool is closed")
            worker = await self._idle.get()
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
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(self._threads, self._stop_processes, [old.process])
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
                worker = await loop.run_in_executor(self._threads, self._spawn)
            except EvalError:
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


def _contains_key(node: Any, key: str) -> bool:
    if isinstance(node, dict):
        return key in node or any(_contains_key(value, key) for value in node.values())
    if isinstance(node, list):
        return any(_contains_key(item, key) for item in node)
    return False


def _compile_schema_patterns(node: Any) -> None:
    """Compile every ``pattern`` and ``patternProperties`` regex in a schema."""
    if isinstance(node, dict):
        pattern = node.get("pattern")
        if isinstance(pattern, str):
            _compile_regex(pattern, False)
        pattern_properties = node.get("patternProperties")
        if isinstance(pattern_properties, dict):
            for key in pattern_properties:
                _compile_regex(key, False)
        for value in node.values():
            _compile_schema_patterns(value)
    elif isinstance(node, list):
        for item in node:
            _compile_schema_patterns(item)


def _schema_class(schema: dict[str, Any]) -> type[jsonschema.protocols.Validator]:
    """Check the schema itself and return the validator class for it. Raises ValueError."""
    if not isinstance(schema, dict):
        raise ValueError("a JSON Schema must be an object")
    base = _dialect(schema)
    try:
        base.check_schema(schema)
    except jsonschema.exceptions.SchemaError as exc:
        raise ValueError(f"invalid JSON Schema at {_pointer(exc.path)}: {exc.validator}") from None
    if _contains_key(schema, "unevaluatedProperties") and _contains_key(
        schema, "patternProperties"
    ):
        # jsonschema evaluates patternProperties for unevaluatedProperties with
        # the re module directly, not through the keyword replacements above.
        raise ValueError("unevaluatedProperties together with patternProperties is not supported")
    try:
        _compile_schema_patterns(schema)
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
