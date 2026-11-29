"""Checkers: decide whether one trial's answer passes.

``check`` returns (passed, detail). A failure detail is short and never
echoes the answer, the case input or the expected value. CheckerError means
the checker itself could not decide; the runner records that trial as
ERRORED.

Regex, JSON Schema and JSONPath work runs in the evaluation pool
(evalpool.py), which bounds its wall-clock time: an evaluation past the
limit is a CheckerError. That limit also bounds JSON Schema work that grows
with the instance or the schema, such as ``uniqueItems`` on a large array
and ``$ref`` fan-out. JSON Schema supports Draft 7 and 2020-12 (the default)
and never fetches remote references.
"""

from __future__ import annotations

from typing import Any

import httpx

from reliability_runner.config import Settings
from reliability_runner.evalpool import EvalError, EvalPool, EvalTimeout
from reliability_runner.jsonpath import TooManyMatches, is_root
from reliability_runner.models import (
    MAX_DETAIL_CHARS,
    Case,
    Checker,
    EqualsChecker,
    HttpChecker,
    JsonSchemaChecker,
    RegexChecker,
)
from reliability_runner.netguard import (
    GuardError,
    OutboundError,
    SecretError,
    check_header_names,
    check_secrets_for_submit,
    check_url_shape,
    describe_failure,
    post_json_limited,
    secret_headers,
    url_host,
)


class CheckerError(Exception):
    """The checker could not decide. ``detail`` is short and safe to store."""

    def __init__(self, detail: str) -> None:
        detail = detail[:MAX_DETAIL_CHARS]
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


async def _check_http(
    checker: HttpChecker,
    case: Case,
    trial: int,
    output: Any,
    settings: Settings,
    client: httpx.AsyncClient,
) -> tuple[bool, str | None]:
    timeout_s = float(settings.checker_timeout_s)
    try:
        headers = secret_headers(
            checker.headers_from_env, checker.bearer_token_env, settings, url_host(checker.url)
        )
    except (SecretError, GuardError) as exc:
        raise CheckerError(describe_failure(exc)) from None
    headers["X-Reliability-Case"] = case.id
    headers["X-Reliability-Trial"] = str(trial)
    body = {"case_id": case.id, "trial": trial, "input": case.input, "output": output}
    try:
        answer = await post_json_limited(
            client,
            checker.url,
            body,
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
        # The judge's own words; secrets are masked in case it quotes one.
        return passed, settings.redact(reason)[:MAX_DETAIL_CHARS]
    return passed, None if passed else "checker returned pass=false"


# --- evaluation in the pool ---------------------------------------------------------------


async def _evaluate(pool: EvalPool, task: str, payload: dict[str, Any], what: str) -> Any:
    """Run one pool task for a trial; every failure to decide is a CheckerError."""
    try:
        return await pool.run(task, payload)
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
) -> tuple[bool, str | None]:
    """Apply ``checker`` to one trial's ``output``. Returns (passed, detail).

    Regex, JSON Schema and path work runs in ``pool``. Raises CheckerError
    when the checker cannot decide.
    """
    if isinstance(checker, HttpChecker):
        return await _check_http(checker, case, trial, output, settings, client)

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
    return False, str(reason)[:MAX_DETAIL_CHARS]


async def _submit_task(pool: EvalPool, task: str, payload: dict[str, Any], what: str) -> None:
    """Run one pool task at submit time; a rejection or a timeout is a ValueError (422)."""
    try:
        await pool.run(task, payload)
    except EvalTimeout:
        raise ValueError(f"{what} check timed out after {pool.timeout_s:g} s") from None
    except EvalError as exc:
        raise ValueError(f"{what} could not be checked: {exc}") from None


async def validate_checker_for_submit(
    checker: Checker, settings: Settings, *, pool: EvalPool
) -> None:
    """Reject a checker this server cannot run. Raises ValueError.

    HTTP checkers: URL shape, header names, and every referenced
    RUNNER_SECRET_* set, non-empty and bound to the URL host. Other checkers:
    the path, and the regex or schema compiled and checked in ``pool``, so a
    pattern that takes too long to compile is refused instead of stalling
    the server.
    """
    if isinstance(checker, HttpChecker):
        check_url_shape(checker.url, settings.allow_private_networks)
        check_header_names(checker.headers_from_env, checker.bearer_token_env is not None)
        names = list(checker.headers_from_env.values())
        if checker.bearer_token_env is not None:
            names.append(checker.bearer_token_env)
        check_secrets_for_submit(names, settings, url_host(checker.url))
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
