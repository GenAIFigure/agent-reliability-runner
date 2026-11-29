"""Run execution: queueing, concurrency limits, trials and cancellation.

State machine of a run:

    queued -> running -> completed | failed
    queued -> cancelled
    running -> cancelling -> cancelled

Concurrency has three limits:

- at most ``settings.max_active_runs`` runs execute at once; further runs wait
  in a FIFO queue;
- each run executes at most ``spec.parallelism`` trials at once (one worker
  task per slot);
- at most ``settings.max_concurrency`` trials are in flight across all runs
  (a global semaphore).

Trials are scheduled interleaved: trial 0 of every case in spec order, then
trial 1 of every case, and so on. A partial score therefore covers every case
early instead of finishing one case before the next starts.

Cancelling a running run stops starting trials and cancels the trials in
flight; those are not recorded. The score of a cancelled run covers the
recorded trials only, and its gate is not evaluated. A cancel accepted with
202 always ends the run cancelled, also when it arrives while the final score
is computed; once the run is terminal a cancel is refused (409).

A run ends failed, without a gate verdict, when none of its trials produced
an answer (every trial errored or timed out: NO_ANSWER_ERROR), or when it
runs longer than ``settings.max_run_seconds`` (RUN_TIME_ERROR; the trials in
flight are cancelled). At most ``settings.max_queued_runs`` runs wait in the
queue; reserve() and submit raise QueueFullError beyond that. A submission
reserves its slot before it is validated (reserve), so a full queue refuses
it before any pattern or schema is compiled.

Every trial detail is redacted (settings.redact) and cut to
MAX_DETAIL_CHARS in one place, ``RunManager._record``, before it is stored.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import secrets
import time
from collections import Counter, deque
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Literal

import httpx
from pydantic import ValidationError
from pydantic_core import PydanticSerializationError

from reliability_runner.checkers import CheckerError, check, validate_checker_for_submit
from reliability_runner.config import Settings
from reliability_runner.evalpool import EvalPool
from reliability_runner.junit import to_junit_xml
from reliability_runner.metrics import score_outcomes
from reliability_runner.models import (
    MAX_DETAIL_CHARS,
    TERMINAL_STATUSES,
    Case,
    Outcome,
    RunCreated,
    RunSpec,
    RunStatus,
    RunSummary,
    RunView,
    ScoreResult,
    TrialView,
)
from reliability_runner.store import GateValue, RunRow, Store, utc_now
from reliability_runner.targets import TrialFailure, call_target, validate_target_for_submit

__all__ = [
    "NO_ANSWER_ERROR",
    "RUN_TIME_ERROR",
    "JunitLayout",
    "NotTerminalError",
    "QueueFullError",
    "Reservation",
    "RunManager",
    "SpecStorageError",
    "TerminalError",
    "build_junit",
    "build_view",
    "run_trial",
    "spec_json_for_storage",
    "stored_detail",
    "validate_for_submit",
]

log = logging.getLogger("reliability_runner.runner")

NO_ANSWER_ERROR = "no trial produced an answer"
RUN_TIME_ERROR = "run exceeded RUNNER_MAX_RUN_SECONDS"

JunitLayout = Literal["cases", "trials"]


class TerminalError(Exception):
    """The run is already completed, cancelled or failed."""


class NotTerminalError(Exception):
    """The run has not finished yet."""


class QueueFullError(Exception):
    """RUNNER_MAX_QUEUED_RUNS runs are already waiting."""


class SpecStorageError(ValueError):
    """The spec cannot be stored as JSON and read back unchanged."""


class Reservation:
    """A queue slot held by one submission from before its validation until it is queued.

    Taken with RunManager.reserve(); release() gives the slot back and does
    nothing once the run was queued or the slot was already released, so it
    can sit in a ``finally`` of every submit path (rejection, cancellation).
    """

    def __init__(self, manager: RunManager) -> None:
        self._manager: RunManager | None = manager

    @property
    def held(self) -> bool:
        return self._manager is not None

    def release(self) -> None:
        manager, self._manager = self._manager, None
        if manager is not None:
            manager._reserved -= 1


# --- submit-time checks ------------------------------------------------------------


async def validate_for_submit(spec: RunSpec, settings: Settings, pool: EvalPool) -> None:
    """Server-side checks a RunSpec cannot do alone. Raises ValueError.

    The message starts with "target: ", "checker: " or "case <id>: checker: ".
    """
    try:
        await validate_target_for_submit(spec.target, settings, pool=pool)
    except ValueError as exc:
        raise ValueError(f"target: {exc}") from None
    # With the target, an HTTP checker is also refused when it may not receive
    # output of a target that uses secrets (checkers.validate_checker_for_submit).
    if spec.checker is not None:
        try:
            await validate_checker_for_submit(spec.checker, settings, pool=pool, target=spec.target)
        except ValueError as exc:
            raise ValueError(f"checker: {exc}") from None
    for case in spec.cases:
        if case.checker is None:
            continue
        try:
            await validate_checker_for_submit(case.checker, settings, pool=pool, target=spec.target)
        except ValueError as exc:
            raise ValueError(f"case {case.id}: checker: {exc}") from None


def spec_json_for_storage(spec: RunSpec) -> str:
    """The spec as stored JSON. Raises SpecStorageError.

    JSON has no NaN or infinity: they would be stored as null and change the
    spec, so a spec that does not read back equal is refused.
    """
    try:
        text = spec.model_dump_json()
        same = RunSpec.model_validate_json(text) == spec
    except (PydanticSerializationError, ValidationError, ValueError, RecursionError):
        same = False
        text = ""
    if not same:
        raise SpecStorageError(
            "the spec cannot be stored as JSON (NaN or infinite numbers are not allowed)"
        )
    return text


@dataclass
class _RunState:
    id: str
    spec: RunSpec
    status: RunStatus = RunStatus.QUEUED
    cancel_requested: bool = False
    task: asyncio.Task[None] | None = None
    workers: list[asyncio.Task[None]] = field(default_factory=list)
    counts: Counter[Outcome] = field(default_factory=Counter)
    # Serialises the status writes of this run, so they land in the order
    # they were made even though each runs in a worker thread.
    status_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


def _schedule(spec: RunSpec) -> Iterator[tuple[Case, int]]:
    """Interleaved order: trial 0 of every case, then trial 1, and so on."""
    for trial in range(spec.n):
        for case in spec.cases:
            yield case, trial


async def run_trial(
    spec: RunSpec,
    case: Case,
    trial: int,
    settings: Settings,
    client: httpx.AsyncClient,
    pool: EvalPool,
) -> tuple[Outcome, str | None]:
    """One trial: call the target, then the checker. Never raises, except on cancellation.

    TrialFailure gives its outcome and detail, CheckerError gives ERRORED with
    its detail, and any other exception gives ERRORED with only the exception
    class name, because its message may quote request or response contents.
    """
    checker = case.checker if case.checker is not None else spec.checker
    if checker is None:
        # RunSpec validation makes this unreachable.
        return Outcome.ERRORED, "no checker"
    try:
        output = await call_target(
            spec.target, case, trial, settings, client, spec.timeout_s, pool=pool
        )
        passed, detail = await check(
            checker, case, trial, output, settings, client, pool=pool, target=spec.target
        )
    except TrialFailure as exc:
        return exc.outcome, exc.detail
    except CheckerError as exc:
        return Outcome.ERRORED, exc.detail
    except Exception as exc:
        name = type(exc).__name__
        log.warning("trial %s of case %s raised %s", trial, case.id, name)
        return Outcome.ERRORED, name
    return (Outcome.PASSED, None) if passed else (Outcome.FAILED, detail)


def stored_detail(settings: Settings, detail: str | None) -> str | None:
    """A trial detail as stored: secrets redacted first, then cut to MAX_DETAIL_CHARS."""
    if detail is None:
        return None
    return settings.redact(detail)[:MAX_DETAIL_CHARS]


def _by_case(spec: RunSpec, trials: Sequence[TrialView]) -> dict[str, list[TrialView]]:
    grouped: dict[str, list[TrialView]] = {case.id: [] for case in spec.cases}
    for row in trials:
        grouped.setdefault(row.case_id, []).append(row)
    for rows in grouped.values():
        rows.sort(key=lambda row: row.trial)
    return grouped


def _score(status: RunStatus, spec: RunSpec, trials: Sequence[TrialView]) -> ScoreResult:
    grouped = _by_case(spec, trials)
    outcomes = {case_id: [item.outcome for item in rows] for case_id, rows in grouped.items()}
    # The gate is only evaluated on a completed run; a partial, cancelled or
    # failed run would otherwise report a verdict on trials that are missing.
    gate = spec.gate if status is RunStatus.COMPLETED else None
    return score_outcomes(outcomes, spec.k, spec.error_policy, gate)


def _gate_of(spec: RunSpec, trials: Sequence[TrialView]) -> GateValue | None:
    """Gate verdict of a run that completes with these trials."""
    if spec.gate is None:
        return None
    gate = _score(RunStatus.COMPLETED, spec, trials).gate
    return None if gate is None else gate.result


def build_view(row: RunRow, trials: Sequence[TrialView]) -> RunView:
    spec = RunSpec.model_validate_json(row.spec_json)
    score = _score(row.status, spec, trials) if trials else None
    gate = None
    if row.status is RunStatus.COMPLETED and score is not None and score.gate is not None:
        gate = score.gate.result
    return RunView(
        id=row.id,
        name=row.name,
        status=row.status,
        created_at=row.created_at,
        updated_at=row.updated_at,
        error=row.error,
        trials_total=row.trials_total,
        trials_done=len(trials),
        score=score,
        gate=gate,
    )


def build_junit(row: RunRow, trials: Sequence[TrialView], layout: JunitLayout = "cases") -> bytes:
    spec = RunSpec.model_validate_json(row.spec_json)
    # A run without recorded trials still gets a report, with empty suites.
    score = _score(row.status, spec, trials)
    # The run status and error go in as well: a failed or cancelled run must
    # not read as green to a CI system that only looks at the XML.
    return to_junit_xml(
        row.name,
        score,
        _by_case(spec, trials),
        layout=layout,
        run_status=row.status,
        run_error=row.error,
    )


class RunManager:
    """Owns the queue and the executing runs of one server process (or one local run).

    ``pool`` evaluates regex, JSON Schema and JSONPath work for every trial.
    """

    def __init__(
        self, settings: Settings, store: Store, client: httpx.AsyncClient, pool: EvalPool
    ) -> None:
        self._settings = settings
        self._store = store
        self._client = client
        self._pool = pool
        self._global = asyncio.Semaphore(settings.max_concurrency)
        self._queue: deque[str] = deque()
        self._states: dict[str, _RunState] = {}
        self._active: set[str] = set()
        # Queue slots held by submissions that are not queued yet (validation,
        # storage); they count as waiting runs.
        self._reserved = 0
        self._closing = False

    # --- public API ----------------------------------------------------------------

    def reserve(self) -> Reservation:
        """Hold a queue slot for one submission. Raises QueueFullError.

        Taken before any expensive check of the spec, so a full queue answers
        at once and the number of submissions being validated is bounded by
        the free run slots plus RUNNER_MAX_QUEUED_RUNS. Runs queued, runs
        being submitted and held reservations all count as waiting.
        """
        free = self._settings.max_active_runs - len(self._active)
        waiting = len(self._queue) + self._reserved
        if self._closing or waiting >= max(free, 0) + self._settings.max_queued_runs:
            raise QueueFullError
        self._reserved += 1
        return Reservation(self)

    async def submit(self, spec: RunSpec, reservation: Reservation | None = None) -> RunCreated:
        """Store and queue a run. Raises SpecStorageError and QueueFullError.

        ``reservation`` is the slot taken with reserve() before validation;
        without one a slot is reserved here. The slot is turned into the
        queue entry, or released when storing fails.
        """
        if reservation is None or not reservation.held:
            reservation = self.reserve()
        try:
            spec_json = spec_json_for_storage(spec)
            run_id = secrets.token_hex(16)
            total = len(spec.cases) * spec.n
            await self._store.create_run(run_id, spec.name, spec_json, total, utc_now())
        except BaseException:
            reservation.release()
            raise
        # From reservation to queue entry without an await in between.
        reservation.release()
        self._states[run_id] = _RunState(id=run_id, spec=spec)
        self._queue.append(run_id)
        log.info("run %s queued: %d cases, n=%d, %d trials", run_id, len(spec.cases), spec.n, total)
        self._dispatch()
        return RunCreated(id=run_id, status=RunStatus.QUEUED)

    async def view(self, run_id: str) -> RunView | None:
        loaded = await self._store.load(run_id)
        if loaded is None:
            return None
        row, trials = loaded
        return await asyncio.to_thread(build_view, row, trials)

    async def trials(self, run_id: str) -> list[TrialView] | None:
        """Recorded trials in case order, then trial order. None when unknown."""
        return await self._store.trials(run_id)

    async def list_runs(self, limit: int) -> list[RunSummary]:
        return await self._store.list_runs(limit)

    async def junit(self, run_id: str, layout: JunitLayout = "cases") -> bytes | None:
        """JUnit XML of a terminal run. None when unknown; NotTerminalError while it runs."""
        loaded = await self._store.load(run_id)
        if loaded is None:
            return None
        row, trials = loaded
        if row.status not in TERMINAL_STATUSES:
            raise NotTerminalError
        return await asyncio.to_thread(build_junit, row, trials, layout)

    async def cancel(self, run_id: str) -> RunView | None:
        """Cancel a queued or running run. None when unknown; TerminalError when finished."""
        state = self._states.get(run_id)
        if state is None:
            # Every unfinished run is owned by this process (startup recovery
            # fails the others), so a known run without state has finished.
            if await self._store.get_run(run_id) is None:
                return None
            raise TerminalError
        if state.status in TERMINAL_STATUSES:
            raise TerminalError
        if state.status is RunStatus.QUEUED:
            with contextlib.suppress(ValueError):
                self._queue.remove(run_id)
            self._states.pop(run_id, None)
            await self._set_status(state, RunStatus.CANCELLED)
            log.info("run %s cancelled while queued", run_id)
        elif state.status is RunStatus.RUNNING:
            state.cancel_requested = True
            for worker in state.workers:
                worker.cancel()
            await self._set_status(state, RunStatus.CANCELLING)
            log.info("run %s cancelling", run_id)
        # CANCELLING: already on its way; answer with the current view.
        return await self.view(run_id)

    async def shutdown(self) -> None:
        """Stop executing runs. Their rows stay unfinished and are failed at the next start."""
        self._closing = True
        self._queue.clear()
        tasks = [state.task for state in self._states.values() if state.task is not None]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=10.0)

    # --- execution -----------------------------------------------------------------

    def _dispatch(self) -> None:
        while (
            not self._closing and self._queue and len(self._active) < self._settings.max_active_runs
        ):
            run_id = self._queue.popleft()
            state = self._states.get(run_id)
            if state is None or state.status is not RunStatus.QUEUED:
                continue
            self._active.add(run_id)
            # Set before the task starts, so a cancel in between takes the
            # running path and the task sees the request.
            state.status = RunStatus.RUNNING
            state.task = asyncio.create_task(self._execute(state), name=f"run-{run_id}")

    async def _execute(self, state: _RunState) -> None:
        try:
            if not state.cancel_requested:
                await self._set_status(state, RunStatus.RUNNING)
                log.info("run %s running", state.id)
            jobs = _schedule(state.spec)
            total = len(state.spec.cases) * state.spec.n
            state.workers = [
                asyncio.create_task(self._worker(state, jobs))
                for _ in range(min(state.spec.parallelism, total))
            ]
            try:
                async with asyncio.timeout(self._settings.max_run_seconds):
                    await self._wait_workers(state)
            except TimeoutError:
                await self._stop_workers(state)
                log.warning("run %s passed RUNNER_MAX_RUN_SECONDS", state.id)
                await self._finish(state, RunStatus.FAILED, RUN_TIME_ERROR)
                return
            if state.cancel_requested:
                await self._finish(state, RunStatus.CANCELLED, None)
            elif state.counts[Outcome.PASSED] + state.counts[Outcome.FAILED] == 0:
                await self._finish(state, RunStatus.FAILED, NO_ANSWER_ERROR)
            else:
                loaded = await self._store.load(state.id)
                trials = [] if loaded is None else loaded[1]
                gate = await asyncio.to_thread(_gate_of, state.spec, trials)
                await self._finish(state, RunStatus.COMPLETED, None, gate)
        except asyncio.CancelledError:
            # Server shutdown: stop the workers and leave the row unfinished.
            await self._stop_workers(state)
            raise
        except Exception as exc:
            await self._stop_workers(state)
            log.error("run %s failed: %s", state.id, type(exc).__name__)
            with contextlib.suppress(Exception):
                await self._finish(state, RunStatus.FAILED, f"internal error: {type(exc).__name__}")
        finally:
            self._active.discard(state.id)
            self._states.pop(state.id, None)
            self._dispatch()

    async def _wait_workers(self, state: _RunState) -> None:
        pending = set(state.workers)
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_EXCEPTION)
            for task in done:
                if task.cancelled():
                    continue
                error = task.exception()
                if error is not None:
                    raise error

    async def _stop_workers(self, state: _RunState) -> None:
        for worker in state.workers:
            worker.cancel()
        if state.workers:
            await asyncio.wait(state.workers)

    async def _set_status(
        self,
        state: _RunState,
        status: RunStatus,
        error: str | None = None,
        gate: GateValue | None = None,
    ) -> None:
        # The in-memory status changes at once; the row follows in call order.
        state.status = status
        async with state.status_lock:
            await self._store.set_status(state.id, status, error, gate)

    async def _finish(
        self,
        state: _RunState,
        status: RunStatus,
        error: str | None,
        gate: GateValue | None = None,
    ) -> None:
        # A cancel accepted while the run was finalising (final score loading
        # and the gate run off the event loop) wins: the run ends cancelled,
        # without a verdict. The check and the in-memory status change below
        # run without an await in between, and cancel() reads and writes the
        # status the same way, so on the event loop they cannot interleave:
        # either the cancel came first and is honoured here, or this status
        # is terminal first and the cancel answers TerminalError (409).
        if state.cancel_requested and status is not RunStatus.CANCELLED:
            status, error, gate = RunStatus.CANCELLED, None, None
        await self._set_status(state, status, error, gate)
        counts = state.counts
        log.info(
            "run %s %s: passed=%d failed=%d errored=%d timed_out=%d",
            state.id,
            status.value,
            counts[Outcome.PASSED],
            counts[Outcome.FAILED],
            counts[Outcome.ERRORED],
            counts[Outcome.TIMED_OUT],
        )

    async def _worker(self, state: _RunState, jobs: Iterator[tuple[Case, int]]) -> None:
        # The iterator is shared by the workers of a run. next() runs without
        # an await, so two workers never take the same job.
        for case, trial in jobs:
            if state.cancel_requested:
                return
            async with self._global:
                if state.cancel_requested:
                    return
                started = time.monotonic()
                outcome, detail = await run_trial(
                    state.spec, case, trial, self._settings, self._client, self._pool
                )
                duration_ms = round((time.monotonic() - started) * 1000)
            await self._record(state, case.id, trial, outcome, detail, duration_ms)

    async def _record(
        self,
        state: _RunState,
        case_id: str,
        trial: int,
        outcome: Outcome,
        detail: str | None,
        duration_ms: int,
    ) -> None:
        # The one place where details are made safe to store.
        detail = stored_detail(self._settings, detail)
        # A finished trial is written even when the run is cancelled meanwhile:
        # the write is shielded and awaited, so no row lands after the run
        # reached its final status.
        write = asyncio.ensure_future(
            self._store.add_trial(state.id, case_id, trial, outcome, detail, duration_ms)
        )
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await write
            if write.done() and not write.cancelled() and write.exception() is None:
                state.counts[outcome] += 1
            raise
        state.counts[outcome] += 1
