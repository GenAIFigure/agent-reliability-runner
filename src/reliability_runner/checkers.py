"""Checkers: decide whether one trial's answer passes.

``check`` returns (passed, detail). A failure detail is short and never
echoes the answer, the case input or the expected value. CheckerError means
the checker itself could not decide; the runner records that trial as
ERRORED.

An HTTP checker receives the trial's output. When the target used secrets,
the checker origin must be allowed for every one of them (the same origin
rule as sending the secret itself), and an output that contains any
configured secret value is never sent. The request body is encoded off the
event loop within a byte budget (see ``_encode_body``).

Regex, JSON Schema and JSONPath work runs in the evaluation pool
(evalpool.py), which bounds its wall-clock time: an evaluation past the
limit is a CheckerError. That limit also bounds JSON Schema work that grows
with the instance or the schema, such as ``uniqueItems`` on a large array
and ``$ref`` fan-out. JSON Schema supports Draft 7 and 2020-12 (the default)
and never fetches remote references.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx

from reliability_runner.config import Settings
from reliability_runner.evalpool import EvalBusy, EvalError, EvalPool, EvalTimeout
from reliability_runner.jsonpath import TooManyMatches, is_root
from reliability_runner.models import (
    MAX_DETAIL_CHARS,
    Case,
    Checker,
    EqualsChecker,
    HttpChecker,
    JsonSchemaChecker,
    RegexChecker,
    Target,
)
from reliability_runner.netguard import (
    EncodedJSON,
    GuardError,
    OutboundError,
    PayloadTooLarge,
    SecretError,
    check_forwarding,
    check_header_names,
    check_secrets_for_submit,
    check_url_shape,
    describe_failure,
    encode_json_limited,
    post_json_limited,
    secret_headers,
    url_endpoint,
)
from reliability_runner.targets import secret_names

# Fixed detail of a trial whose output is not sent to the HTTP checker.
OUTPUT_NOT_SENT_DETAIL = "checker request not sent: the output contains a configured secret value"


class CheckerError(Exception):
    """The checker could not decide. ``detail`` holds no answer, input or expected value.

    It is not cut here: the runner redacts it, then cuts it to
    MAX_DETAIL_CHARS (runner.stored_detail), so a secret value at the cut is
    masked whole.
    """

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


# --- JSON equality ----------------------------------------------------------------


def json_equal(left: Any, right: Any) -> bool:
    """Equality with JSON types: true is not 1, but 1 equals 1.0."""
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if isinstance(left, int | float) and isinstance(right, int | float):
        return left == right
    if isinstance(left, str) or isinstance(right, str):
        return isinstance(left, str) and isinstance(right, str) and left == right
    if left is None or right is None:
        return left is None and right is None
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(
            json_equal(a, b) for a, b in zip(left, right, strict=True)
        )
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(json_equal(left[k], right[k]) for k in left)
    return False


# --- HTTP checker -----------------------------------------------------------------------


class _SecretInOutput(Exception):
    pass


class _OutputTooLarge(Exception):
    def __init__(self, max_bytes: int) -> None:
        super().__init__(max_bytes)
        self.max_bytes = max_bytes


class _InputTooLarge(_OutputTooLarge):
    pass


def holds_secret(encoded: str, settings: Settings) -> bool:
    """True when the JSON text ``encoded`` carries any configured secret value.

    A value is looked for as it is (numbers, text across tokens) and in its
    JSON string escaping (a value with a quote, backslash or control
    character appears escaped inside a string, and the receiver decodes it).
    """
    for value in settings.secret_values():
        if value in encoded or json.dumps(value, ensure_ascii=False)[1:-1] in encoded:
            return True
    return False


def _encode_body(case: Case, trial: int, output: Any, settings: Settings) -> bytes:
    """The checker request body, encoded within a byte budget. Blocks; runs in a thread.

    The output is encoded incrementally and stops past
    ``settings.max_response_bytes``: a JSONPath answer can select overlapping
    or repeated subtrees, so its encoding can be much larger than the
    response it came from. The case input is bounded the same way by
    ``settings.max_request_bytes``. Raises _OutputTooLarge, _InputTooLarge,
    _SecretInOutput, or ValueError for a value that is not JSON serialisable.
    """
    try:
        output_text = encode_json_limited(output, settings.max_response_bytes)
    except PayloadTooLarge as exc:
        raise _OutputTooLarge(exc.max_bytes) from None
    if holds_secret(output_text, settings):
        raise _SecretInOutput
    try:
        input_text = encode_json_limited(case.input, settings.max_request_bytes)
    except PayloadTooLarge as exc:
        raise _InputTooLarge(exc.max_bytes) from None
    case_id = json.dumps(case.id, ensure_ascii=False)
    text = (
        f'{{"case_id":{case_id},"trial":{int(trial)},"input":{input_text},"output":{output_text}}}'
    )
    return text.encode("utf-8")


async def _check_http(
    checker: HttpChecker,
    case: Case,
    trial: int,
    output: Any,
    settings: Settings,
    client: httpx.AsyncClient,
    target: Target | None,
) -> tuple[bool, str | None]:
    timeout_s = float(settings.checker_timeout_s)
    try:
        origin = url_endpoint(checker.url)
        if target is not None:
            check_forwarding(secret_names(target), settings, origin)
        headers = secret_headers(
            checker.headers_from_env, checker.bearer_token_env, settings, origin
        )
    except (SecretError, GuardError) as exc:
        raise CheckerError(describe_failure(exc)) from None
    headers["X-Reliability-Case"] = case.id
    headers["X-Reliability-Trial"] = str(trial)
    try:
        # Off the event loop: encoding up to the budget can take a while.
        body = await asyncio.to_thread(_encode_body, case, trial, output, settings)
    except _SecretInOutput:
        raise CheckerError(OUTPUT_NOT_SENT_DETAIL) from None
    except _InputTooLarge as exc:
        raise CheckerError(
            f"checker request not sent: the case input is larger than {exc.max_bytes} bytes"
        ) from None
    except _OutputTooLarge as exc:
        raise CheckerError(
            f"checker request not sent: the output is larger than {exc.max_bytes} bytes"
        ) from None
    except ValueError:
        raise CheckerError("checker request is not JSON serialisable") from None
    try:
        answer = await post_json_limited(
            client,
            checker.url,
            EncodedJSON(body),
            headers,
            timeout_s,
            settings.max_response_bytes,
            allow_private=settings.allow_private_networks,
        )
    except (TimeoutError, httpx.TimeoutException):
        raise CheckerError(f"checker timed out after {timeout_s:g} s") from None
    except (GuardError, OutboundError, httpx.HTTPError) as exc:
        raise CheckerError(f"checker: {describe_failure(exc)}") from None
    except ValueError:
        raise CheckerError("checker request is not JSON serialisable") from None
    if not isinstance(answer, dict) or not isinstance(answer.get("pass"), bool):
        raise CheckerError('checker answer must be an object with a boolean "pass"')
    reason = answer.get("reason")
    if reason is not None and not isinstance(reason, str):
        raise CheckerError('checker "reason" must be a string')
    passed: bool = answer["pass"]
    if reason:
        # The judge's own words; secrets are masked in case it quotes one,
        # before the cut. Only the first characters of the reason can reach
        # the detail, so the work is bounded however long the reason is. It
        # runs once, in a thread, so matching never holds the event loop.
        return passed, await _redact_off_loop(settings, reason)
    return passed, None if passed else "checker returned pass=false"


async def _redact_off_loop(settings: Settings, text: str) -> str:
    """``settings.redact(text, MAX_DETAIL_CHARS)`` in a worker thread."""
    return await asyncio.to_thread(settings.redact, text, MAX_DETAIL_CHARS)


# --- evaluation in the pool ---------------------------------------------------------------


async def _evaluate(pool: EvalPool, task: str, payload: dict[str, Any], what: str) -> Any:
    """Run one pool task for a trial; every failure to decide is a CheckerError.

    The wait for a free worker is not bounded here (only at submit time): the
    run time limit and cancellation bound a trial, so load from other runs
    delays it instead of failing it.
    """
    try:
        return await pool.run(task, payload, bounded=False)
    except TooManyMatches:
        raise
    except EvalTimeout:
        raise CheckerError(f"{what} evaluation timed out after {pool.timeout_s:g} s") from None
    except EvalError as exc:
        raise CheckerError(f"{what}: {exc}") from None
    except ValueError as exc:
        raise CheckerError(f"{what}: {exc}") from None


async def _lookup(path: str, output: Any, pool: EvalPool) -> tuple[bool, Any]:
    if is_root(path):
        return True, output
    found, value = await _evaluate(
        pool, "jsonpath_extract", {"path": path, "document": output}, "path"
    )
    return bool(found), value


# --- public API -------------------------------------------------------------------------


async def check(
    checker: Checker,
    case: Case,
    trial: int,
    output: Any,
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    pool: EvalPool,
    target: Target | None = None,
) -> tuple[bool, str | None]:
    """Apply ``checker`` to one trial's ``output``. Returns (passed, detail).

    ``target`` is the target that produced ``output``. An HTTP checker
    receives the output only when its origin is allowed for every secret the
    target used (netguard.check_forwarding); without ``target`` that rule is
    not applied. An output that contains a configured secret value is never
    sent. Regex, JSON Schema and path work runs in ``pool``. Raises
    CheckerError when the checker cannot decide or the output is not sent.
    """
    if isinstance(checker, HttpChecker):
        return await _check_http(checker, case, trial, output, settings, client, target)

    try:
        found, value = await _lookup(checker.path, output, pool)
    except TooManyMatches:
        return False, "path matched too many values"
    if not found:
        return False, "path matched nothing"

    if isinstance(checker, EqualsChecker):
        if json_equal(value, checker.value):
            return True, None
        return False, "value differs"

    if isinstance(checker, RegexChecker):
        if not isinstance(value, str):
            return False, "value is not a string"
        payload = {
            "pattern": checker.pattern,
            "ignore_case": checker.ignore_case,
            "fullmatch": checker.fullmatch,
            "text": value,
        }
        if await _evaluate(pool, "regex_match", payload, "regex"):
            return True, None
        return False, "pattern did not match"

    reason = await _evaluate(
        pool,
        "schema_validate",
        {"schema": checker.json_schema, "instance": value},
        "JSON Schema",
    )
    if reason is None:
        return True, None
    # The schema path in the reason can name a schema key.
    return False, await _redact_off_loop(settings, str(reason))


async def _submit_task(pool: EvalPool, task: str, payload: dict[str, Any], what: str) -> None:
    """Run one pool task at submit time; a rejection or a timeout is a ValueError (422)."""
    try:
        await pool.run(task, payload)
    except EvalBusy:
        raise ValueError(f"{what} could not be checked: no evaluation worker was free") from None
    except EvalTimeout:
        raise ValueError(f"{what} check timed out after {pool.timeout_s:g} s") from None
    except EvalError as exc:
        raise ValueError(f"{what} could not be checked: {exc}") from None


async def validate_checker_for_submit(
    checker: Checker, settings: Settings, *, pool: EvalPool, target: Target | None = None
) -> None:
    """Reject a checker this server cannot run. Raises ValueError.

    HTTP checkers: URL shape, header names, every referenced RUNNER_SECRET_*
    set, non-empty and bound to the URL origin, and, with ``target``, the
    checker origin allowed for every secret the target uses (the target's
    output is forwarded to the checker). Other checkers:
    the path, and the regex or schema compiled and checked in ``pool``, so a
    pattern that takes too long to compile is refused instead of stalling
    the server.
    """
    if isinstance(checker, HttpChecker):
        check_url_shape(checker.url, settings.allow_private_networks)
        check_header_names(checker.headers_from_env, checker.bearer_token_env is not None)
        origin = url_endpoint(checker.url)
        names = list(checker.headers_from_env.values())
        if checker.bearer_token_env is not None:
            names.append(checker.bearer_token_env)
        check_secrets_for_submit(names, settings, origin)
        if target is not None:
            check_forwarding(secret_names(target), settings, origin)
        return
    await _submit_task(pool, "jsonpath_validate", {"path": checker.path}, "path")
    if isinstance(checker, RegexChecker):
        await _submit_task(
            pool,
            "regex_compile",
            {"pattern": checker.pattern, "ignore_case": checker.ignore_case},
            "regex",
        )
    elif isinstance(checker, JsonSchemaChecker):
        await _submit_task(pool, "schema_check", {"schema": checker.json_schema}, "JSON Schema")
