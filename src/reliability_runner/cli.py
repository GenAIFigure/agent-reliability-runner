"""Command line interface.

Exit codes: 0 when the gate passes or there is no gate, 1 when the gate fails,
2 on a usage or input error, a failed or cancelled run, an interrupt, a run
that passed --wait-timeout, or a final run view that does not match the
submitted spec (the message goes to stderr).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import ipaddress
import json
import logging
import os
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx
from pydantic import ValidationError

from reliability_runner import __version__
from reliability_runner.config import ConfigError, Settings
from reliability_runner.evalpool import EvalError, EvalPool
from reliability_runner.gate import EXCLUDED_METRIC
from reliability_runner.junit import to_junit_xml
from reliability_runner.matrix import matrix_trials, parse_matrix, score_request
from reliability_runner.models import (
    TERMINAL_STATUSES,
    ErrorPolicy,
    Gate,
    GateResult,
    RunSpec,
    RunStatus,
    RunView,
    ScoreRequest,
    ScoreResult,
)
from reliability_runner.netguard import make_client
from reliability_runner.runner import RunManager, TerminalError, validate_for_submit
from reliability_runner.store import Store

__all__ = [
    "DETAILS_PER_CASE",
    "EXIT_ERROR",
    "EXIT_GATE_FAILED",
    "EXIT_OK",
    "MAX_POLL_FAILURES",
    "CliError",
    "build_parser",
    "failure_details",
    "format_gate",
    "format_table",
    "is_loopback",
    "main",
    "parse_k",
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
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise CliError(f"{what} {path} is not valid JSON: {exc}") from exc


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
_CANCEL_TIMEOUT_S = 5.0
# Largest answer read from each kind of endpoint. Bounded by the server's own
# limits with room to spare: a run view holds at most 500 case scores, the
# trials list and the JUnit report at most 10,000 trials with 200-character
# details. A larger answer is refused, not buffered.
_MAX_SMALL_BYTES = 1024 * 1024
_MAX_VIEW_BYTES = 8 * 1024 * 1024
_MAX_TRIALS_BYTES = 32 * 1024 * 1024
_MAX_JUNIT_BYTES = 32 * 1024 * 1024

_KNOWN_STATUSES = frozenset(item.value for item in RunStatus)


@dataclasses.dataclass(frozen=True)
class _Answer:
    """A server answer read within a byte and a time limit."""

    status_code: int
    content: bytes
    reason_phrase: str

    def json(self) -> Any:
        """The body as JSON. Raises ValueError."""
        return json.loads(self.content)


class _ResponseTooLarge(CliError):
    def __init__(self, limit: int) -> None:
        super().__init__(f"the server answered with more than {limit} bytes; nothing was read")


class _ResponseTooSlow(Exception):
    """The answer did not arrive completely within its wall-clock limit."""


class _ResponseEncoded(CliError):
    def __init__(self) -> None:
        super().__init__("the server answered with a compressed body; nothing was read")


def _fetch(
    client: httpx.Client,
    method: str,
    path: str,
    *,
    limit: int,
    wall_s: float,
    body: Any = None,
) -> _Answer:
    """One request, its answer streamed and cut off past ``limit`` bytes or ``wall_s`` seconds.

    Raises httpx.HTTPError, _ResponseTooLarge, _ResponseEncoded and
    _ResponseTooSlow. Each network operation also has ``wall_s`` (at most
    _REQUEST_TIMEOUT_S) as its timeout, so a stalled server cannot hold a
    read past the limit either. The request asks for an uncompressed answer
    and the bytes are counted as received: a compressed answer is refused
    before anything is decoded, since one small compressed chunk can expand
    to far more than ``limit`` in memory.
    """
    started = time.monotonic()
    timeout = httpx.Timeout(max(min(wall_s, _REQUEST_TIMEOUT_S), 0.001))
    extra: dict[str, Any] = {} if body is None else {"json": body}
    identity = {"Accept-Encoding": "identity"}
    with client.stream(method, path, timeout=timeout, headers=identity, **extra) as response:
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
            if time.monotonic() - started > wall_s:
                raise _ResponseTooSlow
            chunks.append(chunk)
        if time.monotonic() - started > wall_s:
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
    body: Any = None,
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


def _send_cancel(client: httpx.Client, run_id: str) -> None:
    try:
        _fetch(
            client,
            "POST",
            f"/runs/{run_id}/cancel",
            limit=_MAX_VIEW_BYTES,
            wall_s=_CANCEL_TIMEOUT_S,
        )
    except (httpx.HTTPError, _ResponseTooLarge, _ResponseEncoded, _ResponseTooSlow):
        print(f"reliability-runner: could not send cancel for run {run_id}", file=sys.stderr)


class _PollFailed(Exception):
    """A poll that may succeed when repeated: no connection, 429 or a 5xx answer."""


def _poll_view(client: httpx.Client, run_id: str, wall_s: float) -> dict[str, Any]:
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
    status = view.get("status")
    if status not in _KNOWN_STATUSES:
        shown = json.dumps(status)[:40]
        raise CliError(f"GET {path} answered an unknown run status {shown}")
    return view


def _progress(view: Mapping[str, Any], last: tuple[str, int] | None) -> tuple[str, int]:
    """Print status and trial count on stderr when they changed since ``last``."""
    progress = (str(view.get("status")), int(view.get("trials_done", 0)))
    if progress != last:
        print(
            f"{progress[0]}: {progress[1]}/{view.get('trials_total', '?')} trials", file=sys.stderr
        )
    return progress


_TERMINAL_VALUES = frozenset(item.value for item in TERMINAL_STATUSES)


def _wait_for_run(
    client: httpx.Client, run_id: str, poll_s: float, wait_timeout_s: float
) -> dict[str, Any]:
    """Poll until the run is terminal, at most ``wait_timeout_s`` seconds of wall-clock time.

    A failed poll (no connection, 429, 5xx) is retried with a doubling pause
    (poll_s x 2, x 4, ... at most 10 s). After MAX_POLL_FAILURES failures in
    a row a cancel is sent and CliError raised. The deadline caps every
    pause, every request and every read; an answer that arrives after it is
    not accepted, even a terminal one: a cancel is sent and CliError raised.
    """
    deadline = time.monotonic() + wait_timeout_s
    last: tuple[str, int] | None = None
    failures = 0

    def expired() -> CliError:
        _send_cancel(client, run_id)
        return CliError(f"run {run_id} did not finish within {wait_timeout_s:g} s; cancel was sent")

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise expired()
        try:
            view = _poll_view(client, run_id, remaining)
        except _PollFailed as exc:
            failures += 1
            if failures >= MAX_POLL_FAILURES:
                _send_cancel(client, run_id)
                raise CliError(
                    f"run {run_id}: {failures} polls in a row failed (last: {exc}); cancel was sent"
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
        if time.monotonic() > deadline:
            raise expired()
        failures = 0
        last = _progress(view, last)
        if last[0] in _TERMINAL_VALUES:
            return view
        pause = min(poll_s, deadline - time.monotonic())
        if pause > 0:
            time.sleep(pause)


def _expected_trials(spec: Mapping[str, Any]) -> int | None:
    """cases x n of a submitted spec, or None when the file does not say it plainly."""
    cases = spec.get("cases")
    n = spec.get("n")
    if isinstance(cases, list) and isinstance(n, int) and not isinstance(n, bool):
        return len(cases) * n
    return None


def _check_terminal_view(view: dict[str, Any], run_id: str, spec: Mapping[str, Any]) -> None:
    """Refuse a final run view that does not fit the submitted spec. Raises CliError.

    The exit code is taken from this view, so a view that cannot be read as a
    RunView, a completed run without its score, a gated run without an
    explicit "pass" or "fail" verdict, a verdict that contradicts the gate
    result in the score, or a verdict for a run submitted without a gate
    gives exit 2 instead of a pass.
    """
    try:
        parsed = RunView.model_validate(view)
    except ValidationError:
        raise CliError(
            f"run {run_id}: the server answered with a run view this client cannot read"
        ) from None
    problems: list[str] = []
    if parsed.id != run_id:
        problems.append(f"the view is for run {parsed.id[:64]}")
    if parsed.status not in TERMINAL_STATUSES:
        problems.append(f"status {parsed.status.value} is not final")
    gated = spec.get("gate") is not None
    score_gate = None if parsed.score is None else parsed.score.gate
    if parsed.status is RunStatus.COMPLETED:
        expected = _expected_trials(spec)
        if expected is not None and parsed.trials_total != expected:
            problems.append(f"{parsed.trials_total} trials in total, the spec has {expected}")
        if parsed.trials_done != parsed.trials_total:
            problems.append(f"{parsed.trials_done} of {parsed.trials_total} trials done")
        if parsed.score is None:
            problems.append("a completed run without a score")
        if gated:
            if parsed.gate is None:
                problems.append("no gate verdict for a run submitted with a gate")
            elif score_gate is None:
                problems.append("no gate result in the score")
            elif score_gate.result != parsed.gate:
                problems.append(
                    f"verdict {parsed.gate} contradicts the gate result {score_gate.result}"
                )
        elif parsed.gate is not None or score_gate is not None:
            problems.append("a gate verdict for a run submitted without a gate")
    elif parsed.gate is not None or score_gate is not None:
        problems.append(f"a gate verdict for a run that ended {parsed.status.value}")
    if problems:
        raise CliError(
            f"run {run_id}: the final view does not match the submitted spec: "
            + "; ".join(problems)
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


def _read_gate(path: str) -> dict[str, Any]:
    """A gate file, validated: a bare Gate object, or an object with a "gate" key
    such as {"gate": {...}} or another run spec (its gate is taken)."""
    data = _read_json(path, "gate file")
    if isinstance(data, dict) and "gate" in data and "thresholds" not in data:
        data = data["gate"]
    try:
        gate: dict[str, Any] = Gate.model_validate(data).model_dump(mode="json")
    except ValidationError as exc:
        raise CliError(f"invalid gate: {_validation_message(exc)}") from exc
    return gate


def _load_spec(args: argparse.Namespace) -> dict[str, Any]:
    """The run spec file with the --gate, --n and --target-url overrides applied."""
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


def _is_token_syntax(token: str) -> bool:
    """Printable ASCII without spaces: the characters a bearer token may hold."""
    return all("!" <= char <= "~" for char in token)


def _bearer_token(env_name: str | None) -> str | None:
    """The API token from ``env_name``, or None when unset or empty. Raises CliError.

    A value with whitespace (a trailing newline from a file, say), control
    characters or non-ASCII characters is refused before any client exists,
    and the message names the variable only, never the value.
    """
    token = os.environ.get(env_name) if env_name else None
    if not token:
        return None
    if not _is_token_syntax(token):
        raise CliError(
            f"the value of {env_name} is not a valid bearer token: use printable ASCII "
            "characters without spaces, line breaks or other control characters"
        )
    return token


def _run_on_server(args: argparse.Namespace, spec: dict[str, Any]) -> int:
    headers = {"Accept": "application/json"}
    token = _bearer_token(args.token_env)
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    base = args.server.rstrip("/")
    if not base.startswith(("http://", "https://")):
        raise CliError("--server must start with http:// or https://")
    trials: list[Any] | None = None
    with httpx.Client(base_url=base, headers=headers, timeout=_REQUEST_TIMEOUT_S) as client:
        created = _json_object(_call(client, "POST", "/runs", 202, spec))
        run_id = str(created.get("id"))
        print(f"run {run_id} submitted to {base}", file=sys.stderr)
        try:
            with _sigterm_as_interrupt():
                view = _wait_for_run(client, run_id, args.poll, args.wait_timeout)
        except KeyboardInterrupt:
            _send_cancel(client, run_id)
            print(f"reliability-runner: interrupted, cancel sent for run {run_id}", file=sys.stderr)
            return EXIT_ERROR
        _check_terminal_view(view, run_id, spec)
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


def _run_locally(args: argparse.Namespace, spec_data: dict[str, Any]) -> int:
    settings = _local_settings()
    try:
        spec = RunSpec.model_validate(spec_data)
    except ValidationError as exc:
        raise CliError(f"invalid run spec: {_validation_message(exc)}") from None
    try:
        return asyncio.run(_local_run(args, spec, settings))
    except KeyboardInterrupt:
        # Ctrl-C before the run started; nothing is left running.
        print("reliability-runner: interrupted", file=sys.stderr)
        return EXIT_ERROR


async def _local_run(args: argparse.Namespace, spec: RunSpec, settings: Settings) -> int:
    """Run ``spec`` with an in-process RunManager, the same pool and the same checks."""
    store = Store(settings.db_path)
    store.open()
    try:
        async with EvalPool.from_settings(settings) as pool:
            client = make_client(settings)
            manager = RunManager(settings, store, client, pool)
            try:
                return await _drive_local(args, spec, settings, manager, pool)
            finally:
                await manager.shutdown()
                await client.aclose()
    except EvalError as exc:
        raise CliError(f"the evaluation workers did not start: {exc}") from None
    finally:
        store.close()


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
    installed = []
    for signum in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
            loop.add_signal_handler(signum, stop.set)
            installed.append(signum)
    try:
        view = await _wait_local(manager, run_id, args, stop)
    finally:
        for signum in installed:
            loop.remove_signal_handler(signum)
    if view is None:
        print(f"reliability-runner: interrupted, run {run_id} cancelled", file=sys.stderr)
        return EXIT_ERROR
    if args.junit is not None:
        report = await manager.junit(run_id, args.junit_layout)
        if report is not None:
            _write_bytes(args.junit, report)
    trials = await manager.trials(run_id) or []
    rows = [trial.model_dump(mode="json") for trial in trials]
    final = view.model_dump(mode="json")
    # The same consistency check as for a server's answer.
    _check_terminal_view(final, run_id, spec.model_dump(mode="json"))
    return _report(final, rows, args)


async def _wait_local(
    manager: RunManager, run_id: str, args: argparse.Namespace, stop: asyncio.Event
) -> RunView | None:
    """The terminal view, or None when interrupted (the run is then cancelled).

    ``args.wait_timeout`` is a wall-clock deadline, as on the --server path:
    a pause between polls never runs past it, and a terminal view first seen
    after it is not accepted; the run is cancelled and CliError raised.
    """
    deadline = time.monotonic() + args.wait_timeout
    last: tuple[str, int] | None = None
    while True:
        view = await manager.view(run_id)
        if view is None:
            raise CliError(f"run {run_id} disappeared")
        expired = time.monotonic() >= deadline
        last = _progress(view.model_dump(), last)
        if view.status in TERMINAL_STATUSES and not expired:
            return view
        if stop.is_set() or expired:
            with contextlib.suppress(TerminalError):
                await manager.cancel(run_id)
            while (current := await manager.view(run_id)) is not None and (
                current.status not in TERMINAL_STATUSES
            ):
                await asyncio.sleep(0.05)
            if stop.is_set():
                return None
            raise CliError(
                f"run {run_id} did not finish within {args.wait_timeout:g} s; it was cancelled"
            )
        pause = min(args.poll, deadline - time.monotonic())
        if pause > 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), pause)


def _cmd_run(args: argparse.Namespace) -> int:
    spec = _load_spec(args)
    if args.server is None:
        return _run_locally(args, spec)
    return _run_on_server(args, spec)


def _positive_float(text: str) -> float:
    try:
        value = float(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid number {text!r}") from exc
    if not value > 0:
        raise argparse.ArgumentTypeError(f"must be positive, got {text}")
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
        "--poll", type=_positive_float, default=1.0, help="seconds between polls (default: 1)"
    )
    parser.add_argument(
        "--wait-timeout",
        type=_positive_float,
        default=3600.0,
        help="seconds to wait before cancelling the run (default: 3600)",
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


def _cmd_serve(args: argparse.Namespace) -> int:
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
    import uvicorn

    from reliability_runner.stub_agent import create_stub_app, stub_options_from_env

    try:
        options = stub_options_from_env()
    except ValueError as exc:
        raise CliError(str(exc)) from None
    if args.seed is not None:
        options["seed"] = args.seed
    uvicorn.run(create_stub_app(**options), host=args.host, port=args.port, server_header=False)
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
        return handler(args)
    except CliError as exc:
        print(f"reliability-runner: error: {exc}", file=sys.stderr)
        return EXIT_ERROR
