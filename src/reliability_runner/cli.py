"""Command line interface.

Exit codes: 0 when the gate passes or there is no gate, 1 when the gate fails,
2 on a usage or input error (a duration flag out of range included), a failed
or cancelled run, an interrupt, a run that passed --wait-timeout, a server
answer this client cannot read, a final run view that does not match the
submitted spec, a server command that could not serve (a port in use, for
example), or any other error (the message goes to stderr). Exit 1 means a
failed gate and nothing else.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import ipaddress
import json
import logging
import math
import os
import re
import signal
import socket
import sys
import threading
import time
import warnings
from collections.abc import Awaitable, Callable, Coroutine, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, NoReturn

import httpx
from pydantic import ValidationError

from reliability_runner import __version__
from reliability_runner.config import ConfigError, Settings
from reliability_runner.evalpool import EvalError, EvalPool
from reliability_runner.gate import EXCLUDED_METRIC, evaluate_gate, threshold_ok
from reliability_runner.junit import to_junit_xml
from reliability_runner.matrix import matrix_trials, parse_matrix, score_request
from reliability_runner.metrics import score_outcomes
from reliability_runner.models import (
    MAX_TRIALS_PER_RUN,
    TERMINAL_STATUSES,
    CaseMetrics,
    ErrorPolicy,
    Gate,
    GateResult,
    Outcome,
    RunSpec,
    RunStatus,
    RunView,
    ScoreRequest,
    ScoreResult,
    ThresholdResult,
)
from reliability_runner.netguard import make_client
from reliability_runner.runner import (
    NO_ANSWER_ERROR,
    RunManager,
    TerminalError,
    validate_for_submit,
)
from reliability_runner.store import Store

__all__ = [
    "DETAILS_PER_CASE",
    "EXIT_ERROR",
    "EXIT_GATE_FAILED",
    "EXIT_OK",
    "MAX_DURATION_S",
    "MAX_POLL_FAILURES",
    "CliError",
    "build_parser",
    "failure_details",
    "format_gate",
    "format_table",
    "is_loopback",
    "main",
    "parse_k",
    "run_and_exit",
    "serve_settings",
]

EXIT_OK = 0
EXIT_GATE_FAILED = 1
EXIT_ERROR = 2

# Failed polls in a row after which `run` gives up and sends a cancel.
MAX_POLL_FAILURES = 5
_MAX_POLL_PAUSE_S = 10.0
# Distinct failure details printed per case after the table.
DETAILS_PER_CASE = 3

# Case column label of the overall row; the case id pattern cannot produce it.
OVERALL_LABEL = "(overall)"

Handler = Callable[[argparse.Namespace], int]


class CliError(Exception):
    """A usage or input error, reported on stderr with exit code 2."""


# --- formatting ----------------------------------------------------------------


def _fmt(value: float | None) -> str:
    return "-" if value is None else f"{value:.3f}"


def _fmt_interval(low: float | None, high: float | None) -> str:
    if low is None or high is None:
        return "-"
    return f"[{low:.3f}, {high:.3f}]"


def format_gate(gate: GateResult) -> str:
    """One line per check, with its reason when there is one, then the gate result.

    The excluded trials check prints its count and the allowed maximum.
    """
    lines = []
    for check in gate.checks:
        metric = check.metric if check.k is None else f"{check.metric}[k={check.k}]"
        scope = "mean" if check.case_id is None else check.case_id
        status = "ok" if check.ok else "FAIL"
        if check.metric == EXCLUDED_METRIC:
            value = "-" if check.value is None else str(int(check.value))
            line = f"{status:<4}  {scope}: {metric} = {value} (max {int(check.min)})"
        else:
            line = f"{status:<4}  {scope}: {metric} = {_fmt(check.value)} (min {check.min:g})"
        if check.reason:
            line += f": {check.reason}"
        lines.append(line)
    lines.append(f"gate ({gate.scope}): {gate.result}")
    return "\n".join(lines)


def format_table(score: ScoreResult) -> str:
    """Plain text table of the case metrics and the overall row, then the gate lines.

    Columns: case, trials, passed, failed, errored, timed_out, rate, ci95,
    pass@k for every k, pass^k for every k. The overall row shows summed
    counts, the mean of the per-case pass rates (no interval: "-"), and the
    mean pass@k and pass^k over the cases that have a value. The pooled rate
    with its 95% interval follows on its own line. Missing values print as "-".
    """
    ks = [str(k) for k in score.k]
    header = ["case", "trials", "passed", "failed", "errored", "timed_out", "rate", "ci95"]
    header += [f"pass@{k}" for k in ks] + [f"pass^{k}" for k in ks]

    rows: list[list[str]] = []
    for case in score.cases:
        counts = case.counts
        ci = case.ci95
        row = [
            case.case_id,
            str(counts.trials),
            str(counts.passed),
            str(counts.failed),
            str(counts.errored),
            str(counts.timed_out),
            _fmt(case.pass_rate),
            _fmt_interval(None if ci is None else ci.low, None if ci is None else ci.high),
        ]
        row += [_fmt(case.pass_at_k.get(k)) for k in ks]
        row += [_fmt(case.pass_hat_k.get(k)) for k in ks]
        rows.append(row)

    overall = score.overall
    counts = overall.counts
    ci = overall.ci95
    total = [
        OVERALL_LABEL,
        str(counts.trials),
        str(counts.passed),
        str(counts.failed),
        str(counts.errored),
        str(counts.timed_out),
        _fmt(overall.pass_rate),
        "-",
    ]
    total += [_fmt(overall.pass_at_k.get(k)) for k in ks]
    total += [_fmt(overall.pass_hat_k.get(k)) for k in ks]

    widths = [len(h) for h in header]
    for row in [*rows, total]:
        widths = [max(w, len(cell)) for w, cell in zip(widths, row, strict=True)]

    def render(row: list[str]) -> str:
        cells = [row[0].ljust(widths[0])]
        cells += [cell.rjust(width) for cell, width in zip(row[1:], widths[1:], strict=True)]
        return "  ".join(cells).rstrip()

    lines = [render(header), render(["-" * w for w in widths])]
    lines += [render(row) for row in rows]
    lines.append(render(total))
    lines.append(
        f"pooled: rate {_fmt(overall.pooled_pass_rate)}, ci95 "
        f"{_fmt_interval(None if ci is None else ci.low, None if ci is None else ci.high)} "
        f"over {counts.counted} counted trials"
    )

    notes = []
    if overall.cases_with_trials < overall.cases:
        notes.append(
            f"mean rate covers {overall.cases_with_trials} of {overall.cases} cases "
            "(the others have no counted trial)"
        )
    for k in ks:
        covered = overall.cases_covered.get(k, 0)
        if covered < overall.cases:
            notes.append(f"mean at k={k} covers {covered} of {overall.cases} cases")
    if score.error_policy is ErrorPolicy.EXCLUDE and (counts.errored or counts.timed_out):
        notes.append("errored and timed out trials are excluded from n (error_policy=exclude)")
    if notes:
        lines.append("")
        lines += [f"note: {note}" for note in notes]
    if score.gate is not None:
        lines.append("")
        lines.append(format_gate(score.gate))
    return "\n".join(lines)


# --- input helpers ---------------------------------------------------------------


def parse_k(text: str) -> list[int]:
    """Parse "1,3,5" into [1, 3, 5]. Raises argparse.ArgumentTypeError when invalid."""
    values: list[int] = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            value = int(part)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f"invalid k value {part!r}") from exc
        if value < 1:
            raise argparse.ArgumentTypeError(f"k must be at least 1, got {value}")
        values.append(value)
    if not values:
        raise argparse.ArgumentTypeError("give at least one k, for example --k 1,3")
    return values


def _read_json(path: str, what: str) -> Any:
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise CliError(f"cannot read {what} {path}: {exc.strerror or exc}") from exc
    except UnicodeDecodeError as exc:
        raise CliError(f"{what} {path} is not UTF-8 text") from exc
    try:
        return _json_loads(text)
    except json.JSONDecodeError as exc:
        raise CliError(f"{what} {path} is not valid JSON: {exc}") from exc
    except ValueError as exc:
        raise CliError(f"{what} {path} cannot be read as JSON: {exc}") from None


def _json_loads(text: str | bytes) -> Any:
    """json.loads that raises ValueError for every input it cannot take.

    Besides JSONDecodeError, the parser raises RecursionError for nesting
    deeper than the interpreter's recursion limit and a plain ValueError for
    an integer longer than the conversion limit (4300 digits by default).
    """
    try:
        return json.loads(text)
    except RecursionError:
        raise ValueError("nested too deeply") from None
    except json.JSONDecodeError:
        raise
    except ValueError as exc:
        # The text names the limit and suggests raising it; the limit is enough.
        raise ValueError(str(exc).split(":", 1)[0]) from None


def _validation_message(exc: ValidationError) -> str:
    parts = []
    for error in exc.errors()[:5]:
        location = ".".join(str(item) for item in error["loc"]) or "(root)"
        parts.append(f"{location}: {error['msg']}")
    more = len(exc.errors()) - len(parts)
    if more > 0:
        parts.append(f"and {more} more")
    return "; ".join(parts)


def _write_bytes(path: str, data: bytes) -> None:
    try:
        Path(path).write_bytes(data)
    except OSError as exc:
        raise CliError(f"cannot write {path}: {exc.strerror or exc}") from exc


def _exit_code(score: ScoreResult) -> int:
    if score.gate is not None and score.gate.result == "fail":
        return EXIT_GATE_FAILED
    return EXIT_OK


# --- score -----------------------------------------------------------------------


def _build_score_request(args: argparse.Namespace) -> ScoreRequest:
    data = _read_json(args.matrix, "matrix file")
    if not isinstance(data, dict):
        raise CliError("the matrix file must hold a JSON object with a 'matrix' key")
    if "matrix" not in data:
        raise CliError("the matrix file has no 'matrix' key")
    if args.k is not None:
        data["k"] = args.k
    if args.error_policy is not None:
        data["error_policy"] = args.error_policy
    if args.gate is not None:
        gate_data = _read_json(args.gate, "gate file")
        # Accept a bare gate object or one wrapped as {"gate": {...}}.
        if isinstance(gate_data, dict) and set(gate_data) == {"gate"}:
            gate_data = gate_data["gate"]
        try:
            data["gate"] = Gate.model_validate(gate_data).model_dump()
        except ValidationError as exc:
            raise CliError(f"invalid gate: {_validation_message(exc)}") from exc
    if "k" not in data:
        raise CliError("no k given: pass --k (for example --k 1,3) or put k in the matrix file")
    try:
        return ScoreRequest.model_validate(data)
    except ValidationError as exc:
        raise CliError(f"invalid score request: {_validation_message(exc)}") from exc


def _cmd_score(args: argparse.Namespace) -> int:
    request = _build_score_request(args)
    try:
        by_case = parse_matrix(request)
        score = score_request(request, by_case)
    except ValueError as exc:
        raise CliError(str(exc)) from exc
    if args.junit is not None:
        report = to_junit_xml(
            Path(args.matrix).stem, score, matrix_trials(by_case), layout=args.junit_layout
        )
        _write_bytes(args.junit, report)
    if args.json:
        print(score.model_dump_json(indent=2))
    else:
        print(format_table(score))
    return _exit_code(score)


def _add_score_command(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    parser = subparsers.add_parser(
        "score",
        help="score an imported success matrix",
        description=(
            "Score a success matrix: a JSON object with a 'matrix' key mapping case ids to "
            "trial outcomes (a string of P, F, E, T or a list of booleans or outcome names). "
            "It may also hold k, error_policy and gate; the options override them."
        ),
    )
    parser.add_argument("matrix", metavar="MATRIX.json", help="matrix or score request file")
    parser.add_argument("--k", type=parse_k, default=None, help="k values, for example 1,3")
    parser.add_argument(
        "--error-policy",
        choices=[policy.value for policy in ErrorPolicy],
        default=None,
        help="how errored and timed out trials enter n (default: fail)",
    )
    parser.add_argument("--gate", metavar="GATE.json", default=None, help="gate file")
    parser.add_argument("--json", action="store_true", help="print the score as JSON")
    parser.add_argument("--junit", metavar="OUT.xml", default=None, help="write a JUnit report")
    parser.add_argument(
        "--junit-layout",
        choices=["cases", "trials"],
        default="cases",
        help=(
            "cases: one test per case, failing only on a failed gate check for that case; "
            "trials: one test per trial, without durations (default: cases)"
        ),
    )
    parser.set_defaults(handler=_cmd_score)


# --- run -------------------------------------------------------------------------

# Longest server error text printed on stderr.
_MAX_SERVER_DETAIL = 500
# Wall-clock limit of one API call outside the polling (submit, reports).
_REQUEST_TIMEOUT_S = 30.0
_REPORT_TIMEOUT_S = 120.0
# A cancel is best effort: short, so it never holds the exit for long.
_CANCEL_TIMEOUT_S = 2.0
# Largest answer read from each kind of endpoint. Bounded by the server's own
# limits with room to spare: a run view holds at most 500 case scores, the
# trials list and the JUnit report at most 10,000 trials with 200-character
# details. A larger answer is refused, not buffered.
_MAX_SMALL_BYTES = 1024 * 1024
_MAX_VIEW_BYTES = 8 * 1024 * 1024
_MAX_TRIALS_BYTES = 32 * 1024 * 1024
_MAX_JUNIT_BYTES = 32 * 1024 * 1024

_KNOWN_STATUSES = frozenset(item.value for item in RunStatus)
# A run id as it goes into a URL path; the server makes 32 hex digits.
_RUN_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


@dataclasses.dataclass(frozen=True)
class _Answer:
    """A server answer read within a byte and a time limit."""

    status_code: int
    content: bytes
    reason_phrase: str

    def json(self) -> Any:
        """The body as JSON. Raises ValueError, also for nesting or numbers it cannot take."""
        return _json_loads(self.content)


class _ResponseTooLarge(CliError):
    def __init__(self, limit: int) -> None:
        super().__init__(f"the server answered with more than {limit} bytes; nothing was read")


class _ResponseTooSlow(Exception):
    """The answer did not arrive completely within its wall-clock limit."""


class _ResponseEncoded(CliError):
    def __init__(self) -> None:
        super().__init__("the server answered with a compressed body; nothing was read")


_MIN_TIMEOUT_S = 0.001


class _TimeLeft(Mapping[str, float]):
    """The timeout extension of one request: each phase gets the time left when it starts.

    httpcore reads the pool, connect, write and read timeouts when the phase
    that uses them begins (waiting for a connection, connecting, sending,
    reading the headers, reading the body). Each read gives at most the time
    left until ``deadline`` then, and at most ``cap``.
    """

    _KEYS = ("connect", "read", "write", "pool")

    def __init__(self, deadline: float, cap: float) -> None:
        self._deadline = deadline
        self._cap = cap

    def __getitem__(self, key: str) -> float:
        if key not in self._KEYS:
            raise KeyError(key)
        left = self._deadline - time.monotonic()
        return min(self._cap, max(left, _MIN_TIMEOUT_S))

    def __iter__(self) -> Iterator[str]:
        return iter(self._KEYS)

    def __len__(self) -> int:
        return len(self._KEYS)


def _shut_down(sock: socket.socket) -> None:
    """Shut both directions of ``sock`` down; a recv or send blocked on it in another thread
    then returns or fails at once. A socket already closed or detached is left alone."""
    with contextlib.suppress(OSError):
        # The plain socket call, also for an SSLSocket: SSLSocket.shutdown
        # would first drop the TLS object that the reading thread still uses.
        socket.socket.shutdown(sock, socket.SHUT_RDWR)


class _Sockets:
    """The sockets of one request, so that the waiting thread can cut its I/O.

    Filled from httpcore's trace extension, which reports each new
    connection (connect_tcp) and each TLS upgrade (start_tls) of the request
    with its network stream once it is set up. After cut(), a socket that is
    reported later, for example once a slow name lookup returned, is shut
    down as soon as it is reported.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sockets: list[socket.socket] = []
        self._cut = False

    def trace(self, event: str, info: Mapping[str, Any]) -> None:
        """The trace callback, called in the request thread."""
        if not event.endswith(".complete"):
            return
        get_extra_info = getattr(info.get("return_value"), "get_extra_info", None)
        if get_extra_info is None:
            return
        sock = get_extra_info("socket")
        if not isinstance(sock, socket.socket):
            return
        with self._lock:
            self._sockets.append(sock)
            cut = self._cut
        if cut:
            _shut_down(sock)

    def cut(self) -> None:
        """Shut down every socket of the request, now and as they are reported."""
        with self._lock:
            self._cut = True
            sockets = list(self._sockets)
        for sock in sockets:
            _shut_down(sock)


def _fetch(
    client: httpx.Client,
    method: str,
    path: str,
    *,
    limit: int,
    wall_s: float,
    body: bytes | None = None,
) -> _Answer:
    """One request, its answer streamed and cut off past ``limit`` bytes or ``wall_s`` seconds.

    Raises httpx.HTTPError, _ResponseTooLarge, _ResponseEncoded and
    _ResponseTooSlow. ``body`` is sent as JSON as it is. The request runs in
    a daemon thread and the caller waits for it at most ``wall_s`` seconds of
    wall-clock time, so nothing holds the caller past that limit: not a slow
    name lookup or connect, not a read that stalls, not an answer that
    trickles in byte by byte. A request given up this way (or on Ctrl-C)
    raises _ResponseTooSlow, and its connection is shut down at that moment
    (_Sockets), so a read or write blocked in its thread fails at once and
    the thread ends. Each request asks for a connection of its own
    (Connection: close), so the connection shut down is never one that
    another request uses. A system name lookup cannot be interrupted: a
    thread inside one runs until the lookup returns, then its new connection
    is shut down at once. Every phase is also limited to the time left
    (_TimeLeft, at most _REQUEST_TIMEOUT_S). The request asks for an
    uncompressed answer and the bytes are counted as received: a compressed
    answer is refused before anything is decoded, since one small
    compressed chunk can expand to far more than ``limit`` in memory.
    """
    deadline = time.monotonic() + max(wall_s, 0.0)
    outcome: list[_Answer | BaseException] = []
    done = threading.Event()
    given_up = threading.Event()
    sockets = _Sockets()

    def work() -> None:
        try:
            answer = _read_answer(client, method, path, limit, deadline, body, given_up, sockets)
            outcome.append(answer)
        except BaseException as exc:  # handed to the waiting thread
            outcome.append(exc)
        finally:
            done.set()

    threading.Thread(target=work, name="reliability-runner-request", daemon=True).start()
    try:
        finished = done.wait(max(deadline - time.monotonic(), 0.0))
    finally:
        # Also on Ctrl-C: the request ends now, not at its next timeout.
        if not done.is_set():
            given_up.set()
            sockets.cut()
    if not finished:
        raise _ResponseTooSlow
    result = outcome[0]
    if isinstance(result, BaseException):
        raise result
    return result


def _read_answer(
    client: httpx.Client,
    method: str,
    path: str,
    limit: int,
    deadline: float,
    body: bytes | None,
    given_up: threading.Event,
    sockets: _Sockets,
) -> _Answer:
    """The request of _fetch, run in its thread."""
    extensions = {"timeout": _TimeLeft(deadline, _REQUEST_TIMEOUT_S), "trace": sockets.trace}
    headers = {"Accept-Encoding": "identity", "Connection": "close"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    with client.stream(
        method, path, headers=headers, content=body, extensions=extensions
    ) as response:
        encoding = response.headers.get("content-encoding", "").strip().lower()
        if encoding not in ("", "identity"):
            raise _ResponseEncoded
        declared = response.headers.get("content-length", "")
        if declared.isdigit() and int(declared) > limit:
            raise _ResponseTooLarge(limit)
        chunks: list[bytes] = []
        size = 0
        # With no content encoding, iter_bytes yields the bytes as received.
        for chunk in response.iter_bytes():
            size += len(chunk)
            if size > limit:
                raise _ResponseTooLarge(limit)
            if given_up.is_set() or time.monotonic() > deadline:
                raise _ResponseTooSlow
            chunks.append(chunk)
        if time.monotonic() > deadline:
            raise _ResponseTooSlow
        return _Answer(response.status_code, b"".join(chunks), response.reason_phrase)


def _server_detail(answer: _Answer) -> str:
    try:
        data = answer.json()
    except ValueError:
        return answer.reason_phrase or "no detail"
    if isinstance(data, dict) and "detail" in data:
        detail = data["detail"]
        text = detail if isinstance(detail, str) else json.dumps(detail)
        return text[:_MAX_SERVER_DETAIL]
    return answer.reason_phrase or "no detail"


def _call(
    client: httpx.Client,
    method: str,
    path: str,
    expect: int,
    body: bytes | None = None,
    *,
    limit: int = _MAX_SMALL_BYTES,
    wall_s: float = _REQUEST_TIMEOUT_S,
) -> _Answer:
    """One API call. Raises CliError with the server's detail, never a header value."""
    try:
        answer = _fetch(client, method, path, limit=limit, wall_s=wall_s, body=body)
    except httpx.HTTPError as exc:
        # Only the class name: transport exception text can quote request
        # headers, the Authorization header included.
        raise CliError(f"cannot reach the server ({type(exc).__name__})") from None
    except _ResponseTooSlow:
        raise CliError(f"{method} {path} did not answer within {wall_s:g} s") from None
    if answer.status_code != expect:
        raise CliError(f"{method} {path} answered {answer.status_code}: {_server_detail(answer)}")
    return answer


def _json_object(answer: _Answer) -> dict[str, Any]:
    try:
        data = answer.json()
    except ValueError:
        raise CliError("the server answered with something that is not JSON") from None
    if not isinstance(data, dict):
        raise CliError("the server answered with an unexpected JSON value")
    return data


def _send_cancel(client: httpx.Client, run_id: str) -> bool:
    """One best-effort cancel of ``run_id``, given up after _CANCEL_TIMEOUT_S.

    True when the server took it: 202 (cancelling) or 409 (the run had
    finished in the meantime). Never raises an Exception: a cancel that
    cannot be sent, or that the server refuses, is reported on stderr by run
    id and HTTP status only, and gives False.
    """
    try:
        answer = _fetch(
            client,
            "POST",
            f"/runs/{run_id}/cancel",
            limit=_MAX_VIEW_BYTES,
            wall_s=_CANCEL_TIMEOUT_S,
        )
    except Exception:
        print(f"reliability-runner: could not send cancel for run {run_id}", file=sys.stderr)
        return False
    if answer.status_code not in (202, 409):
        print(
            f"reliability-runner: cancel for run {run_id} answered HTTP {answer.status_code}",
            file=sys.stderr,
        )
        return False
    return True


class _Interrupted(Exception):
    """Ctrl-C or SIGTERM while waiting; ``confirmed`` tells whether the cancel was taken."""

    def __init__(self, confirmed: bool) -> None:
        super().__init__("interrupted")
        self.confirmed = confirmed


def _cancel_note(confirmed: bool, local: bool = False) -> str:
    """What happened to the cancel, for the end of an error message."""
    if confirmed:
        return "cancel was sent"
    if local:
        return (
            f"the cancel was not confirmed within {_CANCEL_TIMEOUT_S:g} s; "
            "the run stops when this process exits"
        )
    return "the cancel was not confirmed"


def _interrupted_message(run_id: str, confirmed: bool | None, local: bool = False) -> str:
    if confirmed is None:
        # A final view was seen first, or a second interrupt cut the cancel short.
        return f"reliability-runner: interrupted; no cancel confirmed for run {run_id}"
    if confirmed:
        return f"reliability-runner: interrupted, cancel sent for run {run_id}"
    return f"reliability-runner: interrupted, run {run_id}: {_cancel_note(False, local)}"


class _PollFailed(Exception):
    """A poll that may succeed when repeated: no connection, 429 or a 5xx answer."""


def _as_count(value: object, low: int, high: int) -> int | None:
    """``value`` when it is a JSON integer (not a boolean or a float) from low to high."""
    if type(value) is int and low <= value <= high:
        return value
    return None


def _shown(view: Mapping[str, Any], name: str) -> str:
    """A field of a server answer for an error message, escaped and short."""
    if name not in view:
        return "(missing)"
    return json.dumps(view[name])[:40]


@dataclasses.dataclass(frozen=True)
class _Progress:
    """The fields of a run view that the wait reads, validated."""

    status: str
    trials_done: int
    trials_total: int

    @property
    def final(self) -> bool:
        return self.status in _TERMINAL_VALUES


def _progress_fields(view: Mapping[str, Any], run_id: str, where: str) -> _Progress:
    """Status and trial counts of a run view. Raises CliError when one is malformed.

    Every field is checked for its type before it is compared or printed, so
    a list, an object, null, a boolean, a float, a string count or a count out
    of range is an error (exit 2), never an exception out of the CLI.
    """
    if "id" in view and view["id"] != run_id:
        raise CliError(f"{where} answered a view of another run, id {_shown(view, 'id')}")
    status = view.get("status")
    if not isinstance(status, str) or status not in _KNOWN_STATUSES:
        raise CliError(f"{where} answered an unknown run status {_shown(view, 'status')}")
    counts: dict[str, int] = {}
    for name in ("trials_done", "trials_total"):
        value = _as_count(view.get(name), 0, MAX_TRIALS_PER_RUN)
        if value is None:
            raise CliError(f"{where} answered a malformed {name} {_shown(view, name)}")
        counts[name] = value
    if counts["trials_done"] > counts["trials_total"]:
        raise CliError(
            f"{where} answered trials_done {counts['trials_done']} above "
            f"trials_total {counts['trials_total']}"
        )
    return _Progress(status, counts["trials_done"], counts["trials_total"])


def _poll_view(
    client: httpx.Client, run_id: str, wall_s: float
) -> tuple[dict[str, Any], _Progress]:
    path = f"/runs/{run_id}"
    try:
        answer = _fetch(client, "GET", path, limit=_MAX_VIEW_BYTES, wall_s=wall_s)
    except httpx.HTTPError as exc:
        raise _PollFailed(type(exc).__name__) from None
    except _ResponseTooSlow:
        raise _PollFailed("no complete answer in the time left") from None
    if answer.status_code == 429 or answer.status_code >= 500:
        raise _PollFailed(f"HTTP {answer.status_code}")
    if answer.status_code != 200:
        raise CliError(f"GET {path} answered {answer.status_code}: {_server_detail(answer)}")
    view = _json_object(answer)
    return view, _progress_fields(view, run_id, f"GET {path}")


def _progress(progress: _Progress, last: _Progress | None) -> _Progress:
    """Print status and trial count on stderr when they changed since ``last``."""
    if progress != last:
        print(
            f"{progress.status}: {progress.trials_done}/{progress.trials_total} trials",
            file=sys.stderr,
        )
    return progress


_TERMINAL_VALUES = frozenset(item.value for item in TERMINAL_STATUSES)


@dataclasses.dataclass
class _Watch:
    """Whether a valid answer has shown the run in a final state."""

    final: bool = False


# The check a final view must pass before the run counts as final. Raises CliError.
_FinalCheck = Callable[[dict[str, Any]], None]


def _wait_for_run(
    client: httpx.Client,
    run_id: str,
    poll_s: float,
    wait_timeout_s: float,
    *,
    check_final: _FinalCheck | None = None,
) -> dict[str, Any]:
    """Poll until the run is terminal, at most ``wait_timeout_s`` seconds of wall-clock time.

    A failed poll (no connection, 429, 5xx) is retried with a doubling pause
    (poll_s x 2, x 4, ... at most 10 s). The deadline caps every pause and
    every request (see _fetch); an answer that arrives after it is not
    accepted, even a terminal one.

    An answer in a final status shows the run final only when it carries
    the run's own id and passes ``check_final`` (the terminal view check of
    _check_terminal_view). One that does not is a fatal polling error: the
    run may still be running and calling its target.

    Every way out without a final view (the deadline, MAX_POLL_FAILURES
    failed polls in a row, a refused, oversized, compressed or malformed
    answer, a final status that is not accepted, Ctrl-C, SIGTERM, any other
    error) sends exactly one cancel, bounded by _CANCEL_TIMEOUT_S, and then
    raises the original error, its message saying whether the server took
    the cancel. Ctrl-C and SIGTERM become _Interrupted. No cancel is sent
    once a valid answer showed the run in a final state.
    """
    watch = _Watch()
    try:
        return _poll_until_final(client, run_id, poll_s, wait_timeout_s, watch, check_final)
    except CliError as exc:
        if watch.final:
            raise
        confirmed = _send_cancel(client, run_id)
        raise CliError(f"{exc}; {_cancel_note(confirmed)}") from None
    except KeyboardInterrupt:
        if watch.final:
            raise
        raise _Interrupted(_send_cancel(client, run_id)) from None
    except BaseException:
        if not watch.final:
            _send_cancel(client, run_id)
        raise


def _final_refusal(
    view: dict[str, Any], run_id: str, check_final: _FinalCheck | None
) -> CliError | None:
    """Why a view in a final status does not show the run final, or None when it does."""
    if view.get("id") != run_id:
        # Another id is refused with the progress fields; this is a missing one.
        return CliError(f"GET /runs/{run_id} answered a final status without the run id")
    if check_final is not None:
        try:
            check_final(view)
        except CliError as exc:
            return exc
    return None


def _poll_until_final(
    client: httpx.Client,
    run_id: str,
    poll_s: float,
    wait_timeout_s: float,
    watch: _Watch,
    check_final: _FinalCheck | None,
) -> dict[str, Any]:
    deadline = time.monotonic() + wait_timeout_s
    last: _Progress | None = None
    failures = 0

    def expired() -> CliError:
        return CliError(f"run {run_id} did not finish within {wait_timeout_s:g} s")

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise expired()
        try:
            view, progress = _poll_view(client, run_id, remaining)
        except _PollFailed as exc:
            failures += 1
            if failures >= MAX_POLL_FAILURES:
                raise CliError(
                    f"run {run_id}: {failures} polls in a row failed (last: {exc})"
                ) from None
            pause = min(poll_s * 2**failures, _MAX_POLL_PAUSE_S, deadline - time.monotonic())
            if pause <= 0:
                raise expired() from None
            print(
                f"reliability-runner: poll failed ({exc}); retrying in {pause:g} s",
                file=sys.stderr,
            )
            time.sleep(pause)
            continue
        refusal = _final_refusal(view, run_id, check_final) if progress.final else None
        # Only an accepted final view spares the cancel, also after the deadline.
        watch.final = progress.final and refusal is None
        if time.monotonic() > deadline:
            raise expired()
        if refusal is not None:
            raise refusal
        failures = 0
        last = _progress(progress, last)
        if progress.final:
            return view
        pause = min(poll_s, deadline - time.monotonic())
        if pause > 0:
            time.sleep(pause)


# --- the final view against the submitted spec -------------------------------------

# Tolerance when a reported metric is compared with the value this client
# computes from the reported counts: only float rounding, nothing more. What
# the server copies from the spec (k, error policy, case ids, n, the gate's
# scope, each check's metric, k, case and minimum) is compared exactly.
_REL_TOL = 1e-9
_ABS_TOL = 1e-12
# Problems named in one message.
_MAX_PROBLEMS = 3


@dataclasses.dataclass(frozen=True)
class _Submitted:
    """The parts of the submitted spec that the final view has to reflect."""

    case_ids: tuple[str, ...]
    n: int
    k: tuple[int, ...]
    error_policy: ErrorPolicy
    gate: Gate | None


def _submitted(spec: RunSpec) -> _Submitted:
    """What was submitted, from the spec as validated before submission."""
    case_ids = tuple(case.id for case in spec.cases)
    return _Submitted(case_ids, spec.n, tuple(spec.k), spec.error_policy, spec.gate)


def _validated_spec(spec_data: Mapping[str, Any]) -> RunSpec:
    """The run spec as the server's own model reads it. Raises CliError.

    Local mode runs this form. The --server path sends the spec as written
    (_spec_body), which the server reads with the same model, and keeps this
    form only to check the final view against: a spec in a lenient form
    ("n": 2.0, "k": [1.0], "n": "2") is read back the same way in both
    modes, and a spec the server would refuse is refused before any target
    is called.
    """
    try:
        return RunSpec.model_validate(spec_data)
    except ValidationError as exc:
        raise CliError(f"invalid run spec: {_validation_message(exc)}") from None


def _matches(got: Any, want: Any) -> bool:
    """Equal JSON-like values, floats within rounding."""
    if isinstance(got, dict) and isinstance(want, dict):
        return got.keys() == want.keys() and all(_matches(got[key], want[key]) for key in got)
    if isinstance(got, list) and isinstance(want, list):
        return len(got) == len(want) and all(_matches(a, b) for a, b in zip(got, want, strict=True))
    if isinstance(got, float) and isinstance(want, float):
        return math.isclose(got, want, rel_tol=_REL_TOL, abs_tol=_ABS_TOL)
    return bool(got == want)


def _exact(value: float) -> str:
    """``value`` short, or in full when the short form would read as another number."""
    short = f"{value:g}"
    return short if float(short) == value else repr(value)


def _describe(check: ThresholdResult) -> str:
    scope = "mean" if check.case_id is None else check.case_id[:64]
    metric = check.metric if check.k is None else f"{check.metric}[k={check.k}]"
    if check.metric == EXCLUDED_METRIC:
        return f"{scope}: {metric}, max {_exact(check.min)}"
    return f"{scope}: {metric}, min {_exact(check.min)}"


def _verdict(ok: bool) -> str:
    return "ok" if ok else "FAIL"


def _holds(check: ThresholdResult) -> bool:
    """Whether a check's own value meets its own threshold."""
    if check.metric == EXCLUDED_METRIC:
        # For this check ``min`` holds the allowed maximum.
        return check.value is not None and check.value <= check.min
    return threshold_ok(check.value, check.min)


def _copied(check: ThresholdResult) -> tuple[str, int | None, str | None, float]:
    """What a gate check copies from the submitted gate and the spec's case ids."""
    return check.metric, check.k, check.case_id, check.min


def _gate_problems(
    got: GateResult | None, want: GateResult | None, applied: GateResult | None
) -> list[str]:
    """Differences between the reported gate result and the ones the submitted gate gives.

    ``want`` is the submitted gate applied to the recomputed metrics and
    ``applied`` the submitted gate applied to the reported metrics, both by
    the gate's own code (evaluate_gate). What a check copies from the spec
    (its metric, k, case and minimum) and the scope must equal the submitted
    values exactly: they are configuration, not arithmetic, so no rounding
    tolerance applies to them. Only a check's value, a metric, may differ
    from the recomputed one by rounding. A check's ok must be what the gate
    gives for the reported metric against the submitted minimum, and what
    it gives for the recomputed metric.
    """
    if want is None or applied is None:
        return [] if got is None else ["a gate result for a run submitted without a gate"]
    if got is None:
        return ["no gate result in the score"]
    problems: list[str] = []
    for number, check in enumerate(got.checks, start=1):
        if check.ok and not _holds(check):
            problems.append(
                f"gate check {number} ({_describe(check)}) is ok with value {_fmt(check.value)}"
            )
    if got.scope != want.scope:
        problems.append(f"gate scope {got.scope}, the spec has {want.scope}")
    if len(got.checks) != len(want.checks):
        problems.append(
            f"gate checks: the score has {len(got.checks)}, "
            f"the submitted gate gives {len(want.checks)}"
        )
    else:
        # ``want`` and ``applied`` come from the same gate over the same case
        # ids and outcome counts (checked before), so they hold the same checks.
        rows = zip(got.checks, want.checks, applied.checks, strict=True)
        for number, (have, need, gate) in enumerate(rows, start=1):
            if _copied(have) != _copied(need):
                problems.append(
                    f"gate check {number} is {_describe(have)}; "
                    f"the submitted gate gives {_describe(need)}"
                )
            elif not _matches(have.value, need.value):
                problems.append(
                    f"gate check {number} ({_describe(have)}) has value {_fmt(have.value)}, "
                    f"the metrics give {_fmt(need.value)}"
                )
            elif have.ok != gate.ok:
                value = "-" if have.value is None else _exact(have.value)
                problems.append(
                    f"gate check {number} ({_describe(have)}) is {_verdict(have.ok)} with value "
                    f"{value}; the gate gives {_verdict(gate.ok)} for the reported metric"
                )
            elif have.ok != need.ok:
                problems.append(
                    f"gate check {number} ({_describe(have)}) is "
                    f"{_verdict(have.ok)}, the submitted gate gives {_verdict(need.ok)}"
                )
    implied = "pass" if all(check.ok for check in got.checks) else "fail"
    if got.result != implied:
        problems.append(f"the gate result {got.result} contradicts its checks")
    elif got.result != want.result:
        problems.append(f"the gate result {got.result}, the submitted gate gives {want.result}")
    return problems


def _reported_value(score: ScoreResult, check: ThresholdResult) -> tuple[bool, float | None]:
    """The value ``score`` reports for the metric that ``check`` names: (named, value).

    The metric is read where the gate reads it: the overall metrics for a
    check without a case, the case's metrics otherwise; for the excluded
    trials check, the case's errored plus timed out count. A k that was not
    scored, and pass_rate_lower without a case, report None, as their checks
    do. ``named`` is False for a case or a metric the score does not have.
    """
    case: CaseMetrics | None = None
    if check.case_id is not None:
        case = next((item for item in score.cases if item.case_id == check.case_id), None)
        if case is None:
            return False, None
    if check.metric == EXCLUDED_METRIC:
        if case is None:
            return False, None
        return True, float(case.counts.errored + case.counts.timed_out)
    if check.metric == "pass_rate_lower":
        return True, None if case is None or case.ci95 is None else case.ci95.low
    metrics = score.overall if case is None else case
    if check.metric == "pass_rate":
        return True, metrics.pass_rate
    if check.metric in ("pass_at_k", "pass_hat_k"):
        values = metrics.pass_at_k if check.metric == "pass_at_k" else metrics.pass_hat_k
        return True, values.get(str(check.k))
    return False, None


def _check_value_problems(score: ScoreResult) -> list[str]:
    """Gate checks whose value is not exactly the reported metric they name.

    The server takes each check's value from the metrics it reports, in the
    same computation, so the two are equal to the last bit. The comparison
    with the recomputed score allows for rounding; this one does not, so a
    metric that misses the minimum by less than that tolerance cannot stand
    next to a check that meets it.
    """
    if score.gate is None:
        return []
    problems: list[str] = []
    for number, check in enumerate(score.gate.checks, start=1):
        named, value = _reported_value(score, check)
        if not named:
            problems.append(f"gate check {number} ({_describe(check)}) names no reported metric")
        elif check.value != value:
            problems.append(
                f"gate check {number} ({_describe(check)}) has value {check.value!r}, "
                f"the reported metric is {value!r}"
            )
    return problems


_OUTCOME_COUNTS = (
    (Outcome.PASSED, "passed"),
    (Outcome.FAILED, "failed"),
    (Outcome.ERRORED, "errored"),
    (Outcome.TIMED_OUT, "timed_out"),
)


def _score_problems(score: ScoreResult, sub: _Submitted) -> tuple[list[str], GateResult | None]:
    """Problems of a completed run's score, and the gate result the submitted gate gives.

    The score is recomputed from the reported trial counts per case with the
    submitted k, error policy and gate, the same scoring the server runs, and
    compared with what the server reported: every metric (within rounding),
    then every gate check one by one, then the gate result. What the score
    copies from the spec must equal the submitted values exactly. Each
    check's value must also be exactly the reported metric it names, and its
    ok what the gate's own code gives for that metric against the submitted
    minimum. A check reported ok whose own value misses its own minimum is
    named even when the rest agrees.
    """
    if score.error_policy is not sub.error_policy:
        return [
            f"error policy {score.error_policy.value}, the spec has {sub.error_policy.value}"
        ], None
    if tuple(score.k) != sub.k:
        return [f"k {list(score.k)}, the spec has {list(sub.k)}"], None
    if tuple(case.case_id for case in score.cases) != sub.case_ids:
        return ["the score covers other cases than the spec"], None
    outcomes: dict[str, list[Outcome]] = {}
    for case in score.cases:
        counts = case.counts
        parts = [getattr(counts, name) for _, name in _OUTCOME_COUNTS]
        if counts.trials != sub.n:
            return [f"case {case.case_id}: {counts.trials} trials, the spec has n={sub.n}"], None
        if min(parts) < 0 or sum(parts) != counts.trials:
            return [f"case {case.case_id}: the outcome counts do not add up"], None
        outcomes[case.case_id] = [
            outcome for outcome, name in _OUTCOME_COUNTS for _ in range(getattr(counts, name))
        ]
    expected = score_outcomes(outcomes, sub.k, sub.error_policy, sub.gate)
    applied = (
        None
        if sub.gate is None
        else evaluate_gate(sub.gate, score.cases, score.overall, sub.error_policy)
    )
    problems = [
        f"case {got.case_id}: the metrics do not match its counts"
        for got, want in zip(score.cases, expected.cases, strict=True)
        if not _matches(got.model_dump(mode="json"), want.model_dump(mode="json"))
    ]
    if not _matches(
        score.overall.model_dump(mode="json"), expected.overall.model_dump(mode="json")
    ):
        problems.append("the overall metrics do not match the case counts")
    problems += _check_value_problems(score)
    problems += _gate_problems(score.gate, expected.gate, applied)
    return problems, expected.gate


def _check_terminal_view(view: dict[str, Any], run_id: str, spec: RunSpec) -> None:
    """Refuse a final run view that does not fit the submitted ``spec``. Raises CliError.

    The exit code is taken from this view, so it is only accepted when it is
    consistent: the view reads as a RunView with strict JSON types; a
    completed run has every trial of the spec, a score, and at least one
    trial that produced an answer (passed or failed: the runner fails a run
    without one); that score, recomputed from its own counts with the
    submitted k, error policy and gate, matches every reported metric within
    rounding and every gate check; what the view copies from the spec (k,
    error policy, case ids, n, each check's metric, k, case and minimum)
    equals the submitted values exactly; each check's value is exactly the
    reported metric it names, and its ok is what the gate gives for that
    metric against the submitted minimum; each check reported ok meets its
    own minimum; the gate result follows from the checks; and the verdict
    matches it. A verdict for a run
    submitted without a gate, or for a run that did not complete, is refused
    too. Anything else gives exit 2 with the first problems named.
    """
    try:
        parsed = RunView.model_validate_json(json.dumps(view), strict=True)
    except ValidationError:
        raise CliError(
            f"run {run_id}: the server answered with a run view this client cannot read"
        ) from None
    sub = _submitted(spec)
    problems: list[str] = []
    if parsed.id != run_id:
        problems.append(f"the view is for run {parsed.id[:64]}")
    if parsed.status not in TERMINAL_STATUSES:
        problems.append(f"status {parsed.status.value} is not final")
    score_gate = None if parsed.score is None else parsed.score.gate
    if parsed.status is RunStatus.COMPLETED:
        expected_total = sub.n * len(sub.case_ids)
        if parsed.trials_total != expected_total:
            problems.append(f"{parsed.trials_total} trials in total, the spec has {expected_total}")
        if parsed.trials_done != parsed.trials_total:
            problems.append(f"{parsed.trials_done} of {parsed.trials_total} trials done")
        want: GateResult | None = None
        if parsed.score is None:
            problems.append("a completed run without a score")
        else:
            cases = parsed.score.cases
            if not any(case.counts.passed + case.counts.failed > 0 for case in cases):
                problems.append(f"status completed, but {NO_ANSWER_ERROR}")
            found, want = _score_problems(parsed.score, sub)
            problems += found
        if sub.gate is not None:
            if parsed.gate is None:
                problems.append("no gate verdict for a run submitted with a gate")
            elif want is not None and parsed.gate != want.result:
                problems.append(f"verdict {parsed.gate} contradicts the gate result {want.result}")
        elif parsed.gate is not None:
            problems.append("a gate verdict for a run submitted without a gate")
    elif parsed.gate is not None or score_gate is not None:
        problems.append(f"a gate verdict for a run that ended {parsed.status.value}")
    if problems:
        shown = problems[:_MAX_PROBLEMS]
        if len(problems) > _MAX_PROBLEMS:
            shown.append(f"and {len(problems) - _MAX_PROBLEMS} more")
        raise CliError(
            f"run {run_id}: the final view does not match the submitted spec: " + "; ".join(shown)
        )


@contextlib.contextmanager
def _sigterm_as_interrupt() -> Iterator[None]:
    """While active, SIGTERM raises KeyboardInterrupt like Ctrl-C (main thread only)."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def interrupt(signum: int, frame: object) -> None:
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def failure_details(
    trials: Sequence[Mapping[str, Any]], per_case: int = DETAILS_PER_CASE
) -> list[str]:
    """Lines naming up to ``per_case`` distinct failure details per case.

    A detail is the outcome with its stored detail text; each line gives how
    many trials had it and the first trial numbers. Cases are in the order of
    ``trials`` (case order of the spec).
    """
    grouped: dict[str, dict[tuple[str, str], list[int]]] = {}
    for trial in trials:
        outcome = str(trial.get("outcome"))
        if outcome == "passed":
            continue
        case_id = str(trial.get("case_id"))
        detail = trial.get("detail")
        key = (outcome, str(detail) if detail else "")
        grouped.setdefault(case_id, {}).setdefault(key, []).append(int(trial.get("trial", 0)))
    lines: list[str] = []
    for case_id, details in grouped.items():
        for (outcome, detail), numbers in list(details.items())[:per_case]:
            shown = ", ".join(str(number) for number in numbers[:5])
            if len(numbers) > 5:
                shown += ", ..."
            what = f"{outcome}: {detail}" if detail else outcome
            noun = "trial" if len(numbers) == 1 else "trials"
            lines.append(f"  {case_id}: {what} ({len(numbers)} {noun}: {shown})")
        hidden = len(details) - per_case
        if hidden > 0:
            lines.append(f"  {case_id}: and {hidden} more distinct details")
    return lines


def _print_view(view: dict[str, Any]) -> None:
    print(
        f"run {view.get('id')} ({view.get('name')}): {view.get('status')}, "
        f"{view.get('trials_done')}/{view.get('trials_total')} trials"
    )
    score = view.get("score")
    if score is not None:
        try:
            parsed = ScoreResult.model_validate(score)
        except ValidationError:
            raise CliError("the server answered with a score this client cannot read") from None
        print()
        print(format_table(parsed))


def _run_exit_code(view: dict[str, Any]) -> int:
    status = view.get("status")
    if status == RunStatus.COMPLETED.value:
        return EXIT_GATE_FAILED if view.get("gate") == "fail" else EXIT_OK
    error = view.get("error")
    reason = f": {error}" if error else ""
    print(f"reliability-runner: run {view.get('id')} {status}{reason}", file=sys.stderr)
    return EXIT_ERROR


def _read_gate(path: str) -> Any:
    """The gate of a gate file as written, once it validates. Raises CliError.

    The file holds a bare Gate object, or an object with a "gate" key such
    as {"gate": {...}} or another run spec (its gate is taken).
    """
    data = _read_json(path, "gate file")
    if isinstance(data, dict) and "gate" in data and "thresholds" not in data:
        data = data["gate"]
    try:
        Gate.model_validate(data)
    except ValidationError as exc:
        raise CliError(f"invalid gate: {_validation_message(exc)}") from exc
    return data


def _load_spec(args: argparse.Namespace) -> dict[str, Any]:
    """The run spec file as written, with the --gate, --n and --target-url overrides applied."""
    spec = _read_json(args.spec, "run spec")
    if not isinstance(spec, dict):
        raise CliError("the run spec must be a JSON object")
    if args.gate is not None:
        spec["gate"] = _read_gate(args.gate)
    if args.n is not None:
        spec["n"] = args.n
    if args.target_url is not None:
        target = spec.get("target")
        if not isinstance(target, dict) or target.get("type") != "http":
            raise CliError("--target-url works with HTTP targets only")
        target["url"] = args.target_url
    return spec


def _report(
    view: dict[str, Any], trials: Sequence[Mapping[str, Any]] | None, args: argparse.Namespace
) -> int:
    if args.json:
        print(json.dumps(view, indent=2))
    else:
        _print_view(view)
        lines = failure_details(trials or [])
        if lines:
            print()
            print(f"failure details (up to {DETAILS_PER_CASE} distinct per case):")
            print("\n".join(lines))
    return _run_exit_code(view)


# b64token of RFC 6750 section 2.1, the token68 of RFC 9110 section 11.2:
# 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"="
_B64TOKEN = re.compile(r"[A-Za-z0-9\-._~+/]+=*")


def _is_token_syntax(token: str) -> bool:
    """Whether ``token`` is a b64token, the syntax of a bearer token credential."""
    return _B64TOKEN.fullmatch(token) is not None


def _bearer_token(env_name: str | None) -> str | None:
    """The API token from ``env_name``, or None when unset or empty. Raises CliError.

    A value outside the b64token grammar of RFC 6750 (whitespace such as a
    trailing newline from a file, control or non-ASCII characters, a comma,
    semicolon, quote or backslash, an "=" before the end) is refused before
    any client exists, and the message names the variable only, never the
    value.
    """
    token = os.environ.get(env_name) if env_name else None
    if not token:
        return None
    if not _is_token_syntax(token):
        raise CliError(
            f"the value of {env_name} is not a valid bearer token: use letters, digits "
            "and - . _ ~ + / only, optionally followed by = padding (RFC 6750)"
        )
    return token


def _spec_body(spec: Mapping[str, Any]) -> bytes:
    """The run spec as the request body: as written, compact, UTF-8. Raises CliError.

    The same encoding as an httpx JSON body. The spec is not normalised on
    the way out, so no default is added and every value goes out as the
    user wrote it. JSON has no NaN or infinity, and json.loads reads NaN,
    Infinity and a number beyond the float range, such as 1e400 (as
    infinity); the normalised form once sent such a value as null, and the
    runner cannot store it. Both modes call this before anything is sent or
    started, so both refuse such a spec the same way.
    """
    try:
        text = json.dumps(spec, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        return text.encode("utf-8")
    except UnicodeEncodeError:
        raise CliError(
            "invalid run spec: it holds an unpaired surrogate escape (such as \\ud800), "
            "which is not text"
        ) from None
    except ValueError:
        raise CliError(
            "invalid run spec: it holds NaN, an infinity or a number beyond the float range "
            "(such as 1e400), which JSON cannot carry"
        ) from None
    except RecursionError:
        raise CliError("invalid run spec: nested too deeply") from None


def _run_on_server(args: argparse.Namespace, spec: dict[str, Any], body: bytes) -> int:
    headers = {"Accept": "application/json"}
    token = _bearer_token(args.token_env)
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    base = args.server.rstrip("/")
    if not base.startswith(("http://", "https://")):
        raise CliError("--server must start with http:// or https://")
    # Sent as written (body); the final view is checked against the validated form.
    submitted = _validated_spec(spec)
    trials: list[Any] | None = None
    with httpx.Client(base_url=base, headers=headers, timeout=_REQUEST_TIMEOUT_S) as client:
        created = _json_object(_call(client, "POST", "/runs", 202, body))
        run_id = created.get("id")
        if not isinstance(run_id, str) or _RUN_ID.fullmatch(run_id) is None:
            # Nothing to cancel by: the id is what every later path is built from.
            raise CliError(f"POST /runs answered an unusable run id {_shown(created, 'id')}")
        print(f"run {run_id} submitted to {base}", file=sys.stderr)
        accepted_id: str = run_id

        def check_final(view: dict[str, Any]) -> None:
            _check_terminal_view(view, accepted_id, submitted)

        try:
            with _sigterm_as_interrupt():
                # Sends the cancel itself on every way out without a final view,
                # including a final status whose view fails check_final.
                view = _wait_for_run(
                    client, run_id, args.poll, args.wait_timeout, check_final=check_final
                )
        except _Interrupted as exc:
            print(_interrupted_message(run_id, exc.confirmed), file=sys.stderr)
            return EXIT_ERROR
        except KeyboardInterrupt:
            print(_interrupted_message(run_id, None), file=sys.stderr)
            return EXIT_ERROR
        if args.junit is not None:
            path = f"/runs/{run_id}/junit.xml?layout={args.junit_layout}"
            report = _call(
                client, "GET", path, 200, limit=_MAX_JUNIT_BYTES, wall_s=_REPORT_TIMEOUT_S
            )
            _write_bytes(args.junit, report.content)
        if not args.json:
            try:
                answer = _call(
                    client,
                    "GET",
                    f"/runs/{run_id}/trials",
                    200,
                    limit=_MAX_TRIALS_BYTES,
                    wall_s=_REPORT_TIMEOUT_S,
                ).json()
                trials = answer if isinstance(answer, list) else None
            except (CliError, ValueError) as exc:
                print(f"reliability-runner: no failure details: {exc}", file=sys.stderr)
    return _report(view, trials, args)


def _local_settings() -> Settings:
    """Server settings from the environment, for a run in this process.

    The API token plays no part in local mode, so it is not read; the
    database is in memory.
    """
    env = dict(os.environ)
    env.pop("RUNNER_API_TOKEN", None)
    try:
        settings = Settings.from_env(env)
    except ConfigError as exc:
        raise CliError(str(exc)) from None
    return dataclasses.replace(settings, db_path=":memory:")


# Bounds of the local-mode cleanup after the run: the manager's shutdown is
# given up after this long, and so is the wait for the threads of the event
# loop's default executor at the end, so a call that blocks in a thread (a
# store call, a system name lookup, a run view being built) cannot hold the
# return. Tasks still pending at the end get _LEFTOVER_TASKS_S after their
# cancel, in parallel with that wait.
_LOCAL_CLEANUP_S = 1.0
_LEFTOVER_TASKS_S = 0.25


def _run_locally(args: argparse.Namespace, spec_data: dict[str, Any]) -> int:
    settings = _local_settings()
    spec = _validated_spec(spec_data)
    try:
        return _run_bounded(_local_run(args, spec, settings))
    except KeyboardInterrupt:
        # Ctrl-C outside the wait: before the run started or once it was
        # final. The cleanup has run; nothing is left running.
        print("reliability-runner: interrupted", file=sys.stderr)
        return EXIT_ERROR


def _run_bounded[T](main: Coroutine[Any, Any, T]) -> T:
    """``main`` run on a new event loop as asyncio.run runs it, but with a bounded end.

    As with asyncio.run, Ctrl-C cancels ``main`` and then raises
    KeyboardInterrupt (a second Ctrl-C raises it at once), and at the end
    the tasks still pending are cancelled, the asynchronous generators
    closed and the default executor shut down. asyncio.run waits without
    limit for the cancelled tasks and up to 300 s for the default
    executor's threads; here the tasks get _LEFTOVER_TASKS_S and the threads
    _LOCAL_CLEANUP_S (_end_of_loop). A thread stuck in a call that cannot be
    cancelled, such as a system name lookup or a blocked store call, is left
    behind instead of holding the return; run_and_exit() then ends the
    process without waiting for it.
    """
    loop = asyncio.new_event_loop()
    try:
        task = loop.create_task(main)
        interrupts = 0

        def on_sigint(signum: int, frame: object) -> None:
            nonlocal interrupts
            interrupts += 1
            if interrupts > 1 or task.done():
                raise KeyboardInterrupt
            task.cancel()
            # Wakes the loop when it waits in select() with a long timeout.
            loop.call_soon_threadsafe(lambda: None)

        installed = False
        if (
            threading.current_thread() is threading.main_thread()
            and signal.getsignal(signal.SIGINT) is signal.default_int_handler
        ):
            with contextlib.suppress(ValueError):
                signal.signal(signal.SIGINT, on_sigint)
                installed = True
        try:
            return loop.run_until_complete(task)
        except asyncio.CancelledError:
            if interrupts:
                raise KeyboardInterrupt from None
            raise
        finally:
            if installed and signal.getsignal(signal.SIGINT) is on_sigint:
                signal.signal(signal.SIGINT, signal.default_int_handler)
    finally:
        try:
            loop.run_until_complete(_end_of_loop())
        finally:
            loop.close()


async def _end_of_loop() -> None:
    """Cancel the tasks still pending and shut the default executor down, both bounded.

    Unhandled exceptions of the cancelled tasks go to the loop's exception
    handler, as at the end of asyncio.run. A task that does not finish in
    _LEFTOVER_TASKS_S is left to the closed loop; a thread of the default
    executor that does not end in _LOCAL_CLEANUP_S is left running.
    """
    loop = asyncio.get_running_loop()
    # Started first, so the executor's threads have the whole time.
    executor = asyncio.ensure_future(_shut_down_default_executor(loop))
    current = asyncio.current_task()
    leftovers = [task for task in asyncio.all_tasks() if task not in (current, executor)]
    for task in leftovers:
        task.cancel()
    generators = asyncio.ensure_future(loop.shutdown_asyncgens())
    await asyncio.wait([*leftovers, generators], timeout=_LEFTOVER_TASKS_S)
    for task in leftovers:
        if task.done() and not task.cancelled() and task.exception() is not None:
            loop.call_exception_handler(
                {
                    "message": "unhandled exception at the end of a local run",
                    "exception": task.exception(),
                    "task": task,
                }
            )
    await asyncio.wait([executor])


async def _shut_down_default_executor(loop: asyncio.AbstractEventLoop) -> None:
    """loop.shutdown_default_executor, given up after _LOCAL_CLEANUP_S; never raises.

    Given up, the executor is shut down without waiting and its warning
    about threads that did not end is not shown: the threads left are those
    inside a call that cannot be cancelled.
    """
    with warnings.catch_warnings(), contextlib.suppress(Exception):
        warnings.simplefilter("ignore", RuntimeWarning)
        if isinstance(loop, asyncio.BaseEventLoop):
            await loop.shutdown_default_executor(_LOCAL_CLEANUP_S)
        else:
            # Another loop implementation: bounded from outside.
            await asyncio.wait_for(loop.shutdown_default_executor(), _LOCAL_CLEANUP_S)


async def _local_run(args: argparse.Namespace, spec: RunSpec, settings: Settings) -> int:
    """Run ``spec`` with an in-process RunManager, the same pool and the same checks.

    The cleanup is bounded: the manager's shutdown is given up after
    _LOCAL_CLEANUP_S, and the store is closed in the background
    (_close_store). The evaluation pool is always closed, which stops and
    reaps its worker processes.
    """
    store = Store(settings.db_path)
    store.open()
    try:
        async with EvalPool.from_settings(settings) as pool:
            client = make_client(settings)
            manager = RunManager(settings, store, client, pool)
            try:
                return await _drive_local(args, spec, settings, manager, pool)
            finally:
                # Tasks still waiting on a blocked store call are cancelled
                # again at the end of the loop (_end_of_loop).
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(manager.shutdown(), _LOCAL_CLEANUP_S)
                await client.aclose()
    except EvalError as exc:
        raise CliError(f"the evaluation workers did not start: {exc}") from None
    finally:
        _close_store(store)


def _close_store(store: Store) -> None:
    """Store.close in a daemon thread, not waited for.

    Store.close waits for the store's thread, which a blocked call holds
    until that call returns; the in-memory database goes with the process.
    A store thread still inside such a call keeps the interpreter from
    exiting, so run_and_exit() then ends the process without waiting.
    """

    def close() -> None:
        with contextlib.suppress(Exception):
            store.close()

    threading.Thread(target=close, name="reliability-runner-store-close", daemon=True).start()


async def _drive_local(
    args: argparse.Namespace,
    spec: RunSpec,
    settings: Settings,
    manager: RunManager,
    pool: EvalPool,
) -> int:
    try:
        await validate_for_submit(spec, settings, pool)
        run_id = (await manager.submit(spec)).id
    except ValueError as exc:
        raise CliError(f"invalid run spec: {exc}") from None
    print(f"run {run_id} started in this process (local mode)", file=sys.stderr)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[tuple[signal.Signals, Any]] = []
    for signum in (signal.SIGINT, signal.SIGTERM):
        previous = signal.getsignal(signum)
        with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
            loop.add_signal_handler(signum, stop.set)
            installed.append((signum, previous))
    try:
        view = await _wait_local(manager, run_id, args, stop)
    except _Interrupted as exc:
        print(_interrupted_message(run_id, exc.confirmed, local=True), file=sys.stderr)
        return EXIT_ERROR
    finally:
        for signum, previous in installed:
            loop.remove_signal_handler(signum)
            # That leaves the default action; the handler from before comes
            # back (for Ctrl-C the one of _run_bounded, which cancels the run
            # so that its cleanup runs).
            with contextlib.suppress(TypeError, ValueError):
                signal.signal(signum, previous)
    # The reports have the --server path's time limit.
    if args.junit is not None:
        try:
            report = await asyncio.wait_for(
                manager.junit(run_id, args.junit_layout), _REPORT_TIMEOUT_S
            )
        except TimeoutError:
            raise CliError(
                f"the JUnit report of run {run_id} took longer than {_REPORT_TIMEOUT_S:g} s"
            ) from None
        if report is not None:
            _write_bytes(args.junit, report)
    try:
        trials = await asyncio.wait_for(manager.trials(run_id), _REPORT_TIMEOUT_S) or []
    except TimeoutError:
        print("reliability-runner: no failure details: the trials took too long", file=sys.stderr)
        trials = []
    rows = [trial.model_dump(mode="json") for trial in trials]
    final = view.model_dump(mode="json")
    # The same consistency check as for a server's answer.
    _check_terminal_view(final, run_id, spec)
    return _report(final, rows, args)


class _Stopped(Exception):
    """Ctrl-C or SIGTERM during a local run."""


async def _within[T](awaitable: Awaitable[T], seconds: float, stop: asyncio.Event) -> T:
    """The result of ``awaitable``, given up when ``seconds`` pass or ``stop`` is set first.

    Given up, it is cancelled and TimeoutError or _Stopped raised.
    """
    task = asyncio.ensure_future(awaitable)
    stopper = asyncio.ensure_future(stop.wait())
    try:
        await asyncio.wait(
            {task, stopper}, timeout=max(seconds, 0.0), return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        stopper.cancel()
        if not task.done():
            task.cancel()
    if task.done() and not task.cancelled():
        return task.result()
    if stop.is_set():
        raise _Stopped
    raise TimeoutError


async def _cancel_local(manager: RunManager, run_id: str) -> bool:
    """One best-effort cancel of a local run, given up after _CANCEL_TIMEOUT_S; never raises.

    True when the manager took it, or the run had finished in the meantime
    (TerminalError). False when it did not answer in time, for example behind
    a blocked store call, or failed; what still runs stops at the manager's
    shutdown, and with the process.
    """
    try:
        await asyncio.wait_for(manager.cancel(run_id), _CANCEL_TIMEOUT_S)
    except TerminalError:
        return True
    except Exception:
        return False
    return True


async def _wait_local(
    manager: RunManager, run_id: str, args: argparse.Namespace, stop: asyncio.Event
) -> RunView:
    """The terminal view. Raises CliError, or _Interrupted on Ctrl-C or SIGTERM.

    ``args.wait_timeout`` is a wall-clock deadline, as on the --server path:
    no status call and no pause between polls runs past it, and a terminal
    view first seen after it is not accepted; CliError is raised. Every way
    out without a final view (the deadline, Ctrl-C or SIGTERM, an error)
    sends one cancel, bounded by _CANCEL_TIMEOUT_S, and the message says
    whether it was confirmed; none is sent once the run was seen in a final
    state.
    """
    deadline = time.monotonic() + args.wait_timeout
    last: _Progress | None = None
    final = False

    def expired() -> CliError:
        return CliError(f"run {run_id} did not finish within {args.wait_timeout:g} s")

    try:
        while True:
            if stop.is_set():
                raise _Stopped
            try:
                view = await _within(manager.view(run_id), deadline - time.monotonic(), stop)
            except TimeoutError:
                raise expired() from None
            if view is None:
                raise CliError(f"run {run_id} disappeared")
            progress = _progress_fields(view.model_dump(mode="json"), run_id, "the local run")
            final = progress.final
            if time.monotonic() >= deadline:
                raise expired()
            last = _progress(progress, last)
            if final:
                return view
            pause = min(args.poll, deadline - time.monotonic())
            if pause > 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), pause)
    except _Stopped:
        raise _Interrupted(await _cancel_local(manager, run_id)) from None
    except CliError as exc:
        if final:
            raise
        confirmed = await _cancel_local(manager, run_id)
        raise CliError(f"{exc}; {_cancel_note(confirmed, local=True)}") from None
    except Exception:
        if not final:
            await _cancel_local(manager, run_id)
        raise


def _cmd_run(args: argparse.Namespace) -> int:
    spec = _load_spec(args)
    # In both modes, before anything starts: refuses what the body cannot carry.
    body = _spec_body(spec)
    if args.server is None:
        return _run_locally(args, spec)
    return _run_on_server(args, spec, body)


# Longest duration a flag of the run command takes (--wait-timeout, --poll):
# seven days, and never more than threading.TIMEOUT_MAX, the longest wait a
# thread primitive accepts. Every wait of the CLI (a request, a pause, the
# whole run) is derived from these flags, so it stays within that limit too.
MAX_DURATION_S = min(7 * 24 * 3600.0, threading.TIMEOUT_MAX)


def _duration(text: str) -> float:
    """A duration flag in seconds, above 0 and at most MAX_DURATION_S. Raises ArgumentTypeError.

    NaN, an infinity, a negative value and one above the cap are refused
    while the arguments are parsed, so before a spec is submitted or a local
    run starts: a wait of 1e20 s would raise OverflowError in Event.wait
    while a poll is outstanding.
    """
    try:
        value = float(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid number {text!r}") from exc
    if not 0 < value <= MAX_DURATION_S:
        raise argparse.ArgumentTypeError(
            f"must be above 0 and at most {MAX_DURATION_S:g} s "
            f"({MAX_DURATION_S / 86400:g} days), got {text}"
        )
    return value


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid integer {text!r}") from exc
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {value}")
    return value


def _port(text: str) -> int:
    try:
        value = int(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid port {text!r}") from exc
    if not 0 <= value <= 65535:
        raise argparse.ArgumentTypeError(f"port must be between 0 and 65535, got {value}")
    return value


def _add_run_command(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    parser = subparsers.add_parser(
        "run",
        help="run a spec, on a runner server or in this process, and wait for the result",
        description=(
            "Run SPEC.json and wait until it finishes, print the table and the failure "
            "details, and exit 0 when the gate passes or there is no gate, 1 when the gate "
            "fails, and 2 when the run failed or was cancelled or on any error. With --server "
            "the spec is submitted to that server; without it the run executes in this process "
            "(local mode) with the same checks, an in-memory database and settings from the "
            "RUNNER_* environment variables. Ctrl-C and SIGTERM cancel the run."
        ),
    )
    parser.add_argument("spec", metavar="SPEC.json", help="run spec file")
    parser.add_argument(
        "--server",
        default=None,
        help="base URL, for example http://127.0.0.1:8080 (default: run in this process)",
    )
    parser.add_argument(
        "--gate", metavar="GATE.json", default=None, help="gate file that replaces the spec's gate"
    )
    parser.add_argument(
        "--n", type=_positive_int, default=None, help="trials per case, replaces the spec's n"
    )
    parser.add_argument(
        "--target-url",
        metavar="URL",
        default=None,
        help="URL that replaces the spec's target URL (HTTP targets only)",
    )
    parser.add_argument(
        "--token-env",
        default="RUNNER_API_TOKEN",
        metavar="NAME",
        help="environment variable holding the API token (default: RUNNER_API_TOKEN)",
    )
    parser.add_argument(
        "--poll",
        type=_duration,
        default=1.0,
        help=f"seconds between polls (default: 1, at most {MAX_DURATION_S:g})",
    )
    parser.add_argument(
        "--wait-timeout",
        type=_duration,
        default=3600.0,
        help=(
            f"seconds to wait before cancelling the run (default: 3600, at most {MAX_DURATION_S:g})"
        ),
    )
    parser.add_argument("--junit", metavar="OUT.xml", default=None, help="write the JUnit report")
    parser.add_argument(
        "--junit-layout",
        choices=["cases", "trials"],
        default="cases",
        help=(
            "cases: one test per case, failing only on a failed gate check for that case; "
            "trials: one test per trial with its duration (default: cases)"
        ),
    )
    parser.add_argument("--json", action="store_true", help="print the final run view as JSON")
    parser.set_defaults(handler=_cmd_run)


# --- serve and stub-agent ------------------------------------------------------------


def is_loopback(host: str) -> bool:
    """Whether a bind address only accepts connections from this machine."""
    if host.strip().lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip().strip("[]")).is_loopback
    except ValueError:
        return False


def serve_settings(host: str, env: Mapping[str, str] | None = None) -> Settings:
    """Settings for ``serve --host host``. Raises CliError.

    Without RUNNER_API_TOKEN, a loopback bind address allows anonymous access
    on its own (said on stderr); any other address needs
    RUNNER_ALLOW_ANONYMOUS=true.
    """
    try:
        settings = Settings.from_env(env)
    except ConfigError as exc:
        raise CliError(str(exc)) from None
    if settings.api_token is None and not settings.allow_anonymous:
        if not is_loopback(host):
            raise CliError(
                f"RUNNER_API_TOKEN is not set and --host {host} is not a loopback address: "
                "set RUNNER_API_TOKEN, or RUNNER_ALLOW_ANONYMOUS=true to serve without a token"
            )
        print(
            f"reliability-runner: RUNNER_API_TOKEN is not set; serving without a token "
            f"because {host} is a loopback address",
            file=sys.stderr,
        )
        settings = dataclasses.replace(settings, allow_anonymous=True)
    return settings


@contextlib.contextmanager
def _exit_as_error(command: str, host: str, port: int) -> Iterator[None]:
    """At the boundary of ``serve`` and ``stub-agent``: a SystemExit from below is a CliError.

    Uvicorn ends a failed startup (a port in use, an address it cannot bind,
    an application whose startup failed) with sys.exit(3) once it has
    logged the reason. main() never ends the process, so that SystemExit,
    and any other SystemExit raised below the command, becomes exit 2 with
    a short message that gives the exit status.
    """
    try:
        yield
    except SystemExit as exc:
        status = exc.code if isinstance(exc.code, int) else "unknown"
        where = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
        raise CliError(
            f"{command} could not serve on {where} (server exit status {status}; "
            "the server log above gives the reason)"
        ) from None


def _cmd_serve(args: argparse.Namespace) -> int:
    with _exit_as_error("serve", args.host, args.port):
        import uvicorn

        from reliability_runner.app import create_app

        settings = serve_settings(args.host)
        logging.basicConfig(
            level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
        )
        try:
            app = create_app(settings)
        except ConfigError as exc:
            raise CliError(str(exc)) from None
        uvicorn.run(app, host=args.host, port=args.port, server_header=False)
    return EXIT_OK


def _cmd_stub_agent(args: argparse.Namespace) -> int:
    with _exit_as_error("stub-agent", args.host, args.port):
        import uvicorn

        from reliability_runner.stub_agent import create_stub_app, stub_options_from_env

        try:
            options = stub_options_from_env()
        except ValueError as exc:
            raise CliError(str(exc)) from None
        if args.seed is not None:
            options["seed"] = args.seed
        app = create_stub_app(**options)
        uvicorn.run(app, host=args.host, port=args.port, server_header=False)
    return EXIT_OK


def _add_serve_commands(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    serve = subparsers.add_parser(
        "serve",
        help="run the runner API server",
        description=(
            "Run the API server. Settings come from RUNNER_* environment variables. Without "
            "RUNNER_API_TOKEN the server runs without a token only on a loopback --host, or "
            "with RUNNER_ALLOW_ANONYMOUS=true."
        ),
    )
    serve.add_argument("--host", default="127.0.0.1", help="bind address (default: 127.0.0.1)")
    serve.add_argument("--port", type=_port, default=8080, help="port (default: 8080)")
    serve.set_defaults(handler=_cmd_serve)

    stub = subparsers.add_parser(
        "stub-agent",
        help="run the seeded stub agent used by the quickstart",
        description=(
            "Run the stub agent. STUB_SEED, STUB_ERROR_RATE, STUB_SLOW_RATE and STUB_SLOW_S "
            "configure it; --seed overrides STUB_SEED."
        ),
    )
    stub.add_argument("--host", default="127.0.0.1", help="bind address (default: 127.0.0.1)")
    stub.add_argument("--port", type=_port, default=8081, help="port (default: 8081)")
    stub.add_argument("--seed", type=int, default=None, help="seed (default: STUB_SEED or 2026)")
    stub.set_defaults(handler=_cmd_stub_agent)


# --- parser ----------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="reliability-runner",
        description="Run an agent task n times and report pass@k and pass^k.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="command", metavar="COMMAND")
    _add_score_command(subparsers)
    _add_run_command(subparsers)
    _add_serve_commands(subparsers)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run one command and return its exit code (see the module docstring).

    Every failure other than a failed gate gives exit 2: a CliError with its
    message, any other exception with its class name only, since exception
    text can quote request headers or file contents. main() never ends the
    process, so an application can call it: argparse's exits become their
    code, and a SystemExit from Uvicorn below serve or stub-agent becomes
    exit 2 (_exit_as_error). The reliability-runner command runs it through
    run_and_exit().
    """
    parser = build_parser()
    try:
        args = parser.parse_args(None if argv is None else list(argv))
    except SystemExit as exc:
        # argparse exits on --help, --version and usage errors.
        return exc.code if isinstance(exc.code, int) else EXIT_ERROR
    handler: Handler | None = getattr(args, "handler", None)
    if handler is None:
        parser.print_usage(sys.stderr)
        print("reliability-runner: error: choose a command", file=sys.stderr)
        return EXIT_ERROR
    try:
        code = handler(args)
    except CliError as exc:
        print(f"reliability-runner: error: {exc}", file=sys.stderr)
        code = EXIT_ERROR
    except Exception as exc:
        # CI reads exit 1 as a failed gate, so no other failure may end that way.
        print(
            f"reliability-runner: error: unexpected error ({type(exc).__name__})", file=sys.stderr
        )
        code = EXIT_ERROR
    return code


# How long the command's exit waits for non-daemon threads that are about to
# end, such as the store's thread while the store closes.
_EXIT_GRACE_S = 0.25


def _threads_left(grace_s: float) -> list[threading.Thread]:
    """Non-daemon threads, other than this one and the main thread, alive after ``grace_s``."""
    deadline = time.monotonic() + grace_s
    skip = {threading.current_thread(), threading.main_thread()}
    left: list[threading.Thread] = []
    for thread in threading.enumerate():
        if thread in skip or thread.daemon:
            continue
        thread.join(max(deadline - time.monotonic(), 0.0))
        if thread.is_alive():
            left.append(thread)
    return left


def _end_process(code: int) -> NoReturn:
    """Flush the output and end the process at once, without joining any thread."""
    for stream in (sys.stdout, sys.stderr):
        with contextlib.suppress(Exception):
            stream.flush()
    logging.shutdown()
    os._exit(code)


def run_and_exit(argv: Sequence[str] | None = None) -> NoReturn:
    """The reliability-runner command: main(), then the end of the process with its code.

    main() returns once its bounded cleanup is done, also when a thread is
    still inside a call that cannot be interrupted (in local mode a blocked
    store call, a system name lookup of the target, a run view being
    built). A normal interpreter exit joins such a thread, since executor
    threads are not daemons, and would wait until that call returns. So
    when a non-daemon thread is still alive _EXIT_GRACE_S after main()
    returned, the output is flushed and the process ends at once
    (os._exit); otherwise it exits normally. Only this console entry point
    ends the process this way, never main().
    """
    code = main(argv)
    if _threads_left(_EXIT_GRACE_S):
        _end_process(code)
    sys.exit(code)
