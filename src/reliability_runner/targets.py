"""Calling a target for one trial: an HTTP endpoint or a local program.

A call either returns the answer (the value at ``answer_path``) or raises
TrialFailure with outcome ERRORED or TIMED_OUT and a short detail. Details
never contain secret values, response bodies, program output or case input.

HTTP targets retry an HTTP 429 or 503 answer up to ``retries`` times within
the trial timeout. The answer_path lookup runs in the evaluation pool.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from reliability_runner.config import Settings
from reliability_runner.evalpool import EvalError, EvalPool, EvalTimeout
from reliability_runner.jsonpath import TooManyMatches, is_root
from reliability_runner.models import (
    Case,
    CommandTarget,
    HttpTarget,
    Outcome,
    Target,
)
from reliability_runner.netguard import (
    GuardError,
    OutboundError,
    SecretError,
    TargetHTTPError,
    check_header_names,
    check_plain_headers,
    check_secrets_for_submit,
    check_url_shape,
    describe_failure,
    dump_json,
    parse_json,
    post_json_limited,
    secret_headers,
    secret_value,
    url_endpoint,
)

_READ_CHUNK = 65_536
# How long to wait for a killed program to be reaped.
_REAP_TIMEOUT_S = 5.0
# HTTP statuses that are retried when the target sets ``retries``.
RETRY_STATUSES = frozenset({429, 503})
# First backoff without a usable Retry-After; doubles per retry.
_BACKOFF_S = 0.5
_RETRY_AFTER_MAX_CHARS = 64


class TrialFailure(Exception):
    """The trial could not produce an answer.

    ``outcome`` is ERRORED or TIMED_OUT. ``detail`` holds no secret value,
    body, program output or case input; the runner redacts it anyway and
    cuts it to its stored length.
    """

    def __init__(self, outcome: Outcome, detail: str) -> None:
        if outcome not in (Outcome.ERRORED, Outcome.TIMED_OUT):
            raise ValueError("TrialFailure outcome must be errored or timed_out")
        super().__init__(detail)
        self.outcome = outcome
        self.detail = detail


class _OutputTooLarge(Exception):
    pass


def _errored(detail: str) -> TrialFailure:
    # Not cut here: the runner redacts the detail, then cuts it
    # (runner.stored_detail), so a secret value at the cut is masked whole.
    return TrialFailure(Outcome.ERRORED, detail)


# --- submit-time validation -------------------------------------------------------


async def validate_target_for_submit(target: Target, settings: Settings, *, pool: EvalPool) -> None:
    """Reject a target this server will not run. Raises ValueError.

    HTTP targets: URL shape, header names and values, and every referenced
    RUNNER_SECRET_* must be set, non-empty and bound to the URL origin
    (RUNNER_SECRET_<NAME>_HOSTS lists its host and port, and the scheme is
    https unless RUNNER_ALLOW_HTTP_SECRETS). Command targets: enabled,
    allowlisted, and every env_from variable set. The answer_path is checked
    in ``pool``.
    """
    if isinstance(target, HttpTarget):
        check_url_shape(target.url, settings.allow_private_networks)
        has_bearer = target.bearer_token_env is not None
        check_header_names(target.headers_from_env, has_bearer)
        check_plain_headers(target.headers, target.headers_from_env, has_bearer)
        check_secrets_for_submit(secret_names(target), settings, url_endpoint(target.url))
    else:
        _check_command_allowed(target, settings)
        check_secrets_for_submit(target.env_from, settings, None)
    try:
        await pool.run("jsonpath_validate", {"path": target.answer_path})
    except EvalError as exc:
        raise ValueError(f"answer_path could not be checked: {exc}") from None
    except ValueError as exc:
        raise ValueError(f"answer_path: {exc}") from None


def secret_names(target: Target) -> list[str]:
    """RUNNER_SECRET_* variables ``target`` uses: HTTP headers or a program's env_from."""
    if isinstance(target, HttpTarget):
        names = list(target.headers_from_env.values())
        if target.bearer_token_env is not None:
            names.append(target.bearer_token_env)
        return list(dict.fromkeys(names))
    return list(dict.fromkeys(target.env_from))


def _check_command_allowed(target: CommandTarget, settings: Settings) -> None:
    if not settings.allow_command_targets:
        raise ValueError("command targets are disabled on this server")
    allowlist = settings.command_allowlist
    if allowlist is not None and target.argv[0] not in allowlist:
        raise ValueError("the program (argv[0]) is not in RUNNER_COMMAND_ALLOWLIST")


# --- calling ----------------------------------------------------------------------


async def call_target(
    target: Target,
    case: Case,
    trial: int,
    settings: Settings,
    client: httpx.AsyncClient,
    timeout_s: float,
    *,
    pool: EvalPool,
) -> Any:
    """Run one trial of ``case`` against ``target`` and return the answer.

    ``trial`` is 0-based. The whole call, including starting a program,
    reading its output and HTTP retries, is bounded by ``timeout_s``. The
    answer_path lookup afterwards runs in ``pool`` and is bounded by the pool
    time limit. Raises TrialFailure.
    """
    try:
        async with asyncio.timeout(timeout_s):
            if isinstance(target, HttpTarget):
                document = await _call_http(target, case, trial, settings, client, timeout_s)
            else:
                document = await _call_command(target, case, trial, settings)
    except TimeoutError:
        raise TrialFailure(Outcome.TIMED_OUT, f"timed out after {timeout_s:g} s") from None
    if is_root(target.answer_path):
        return document
    try:
        # Unbounded wait for a free worker: the run time limit and
        # cancellation bound a trial (see EvalPool.run).
        found, answer = await pool.run(
            "jsonpath_extract",
            {"path": target.answer_path, "document": document},
            bounded=False,
        )
    except TooManyMatches:
        raise _errored("answer_path matched too many values") from None
    except EvalTimeout:
        raise _errored(f"answer_path evaluation timed out after {pool.timeout_s:g} s") from None
    except (EvalError, ValueError) as exc:
        raise _errored(f"answer_path: {exc}") from None
    if not found:
        raise _errored("answer_path matched nothing")
    return answer


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Seconds asked for by a Retry-After header (delay seconds or HTTP date), or None."""
    if value is None:
        return None
    value = value.strip()
    if not value or len(value) > _RETRY_AFTER_MAX_CHARS:
        return None
    if value.isdigit():
        return float(int(value))
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError, IndexError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    current = now or datetime.now(UTC)
    return max(0.0, (when - current).total_seconds())


def retry_delay(retry_after: str | None, retry: int, remaining_s: float) -> float | None:
    """Wait before retry number ``retry`` (0-based), or None when no wait fits.

    Retry-After is honoured when it fits in ``remaining_s``; otherwise the
    backoff is 0.5 s, 1 s, 2 s and so on, if that fits.
    """
    asked = parse_retry_after(retry_after)
    if asked is not None and asked < remaining_s:
        return asked
    backoff = _BACKOFF_S * 2**retry
    return backoff if backoff < remaining_s else None


async def _call_http(
    target: HttpTarget,
    case: Case,
    trial: int,
    settings: Settings,
    client: httpx.AsyncClient,
    timeout_s: float,
) -> Any:
    try:
        has_bearer = target.bearer_token_env is not None
        check_plain_headers(target.headers, target.headers_from_env, has_bearer)
        headers = dict(target.headers)
        headers.update(
            secret_headers(
                target.headers_from_env,
                target.bearer_token_env,
                settings,
                url_endpoint(target.url),
            )
        )
    except (SecretError, GuardError) as exc:
        raise _errored(describe_failure(exc)) from None
    headers["X-Reliability-Case"] = case.id
    headers["X-Reliability-Trial"] = str(trial)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    retry = 0
    while True:
        try:
            return await post_json_limited(
                client,
                target.url,
                case.input,
                headers,
                max(0.0, deadline - loop.time()),
                settings.max_response_bytes,
                allow_private=settings.allow_private_networks,
            )
        except TargetHTTPError as exc:
            if exc.status in RETRY_STATUSES and retry < target.retries:
                delay = retry_delay(exc.retry_after, retry, deadline - loop.time())
                if delay is not None:
                    retry += 1
                    await asyncio.sleep(delay)
                    continue
            suffix = f" after {retry} retries" if retry else ""
            raise _errored(f"{describe_failure(exc)}{suffix}") from None
        except httpx.TimeoutException:
            raise TrialFailure(Outcome.TIMED_OUT, f"timed out after {timeout_s:g} s") from None
        except (GuardError, OutboundError, httpx.HTTPError) as exc:
            raise _errored(describe_failure(exc)) from None
        except ValueError:
            # dump_json: the case input is not JSON serialisable.
            raise _errored("case input is not JSON serialisable") from None


def _command_env(
    target: CommandTarget, case: Case, trial: int, settings: Settings
) -> dict[str, str]:
    """Clean environment: PATH, the named secrets and the trial identifiers only."""
    env = {"PATH": settings.environ.get("PATH") or os.defpath}
    for name in target.env_from:
        try:
            env[name] = secret_value(settings, name, None)
        except SecretError as exc:
            raise _errored(str(exc)) from None
    env["RELIABILITY_CASE"] = case.id
    env["RELIABILITY_TRIAL"] = str(trial)
    return env


def _kill_group(process: asyncio.subprocess.Process) -> None:
    # start_new_session=True makes the program a process group leader, so the
    # group id equals its pid and the kill reaches every descendant that is
    # still in that group. It does not reach a descendant that left the group
    # (setsid, setpgid, a daemonizing double fork): that one can outlive the
    # trial. Only an OS containment boundary (cgroup, container, job object)
    # would close that gap; the runner does not set one up.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, signal.SIGKILL)
    with contextlib.suppress(ProcessLookupError):
        process.kill()


async def _discard(stdout: asyncio.StreamReader) -> None:
    while await stdout.read(_READ_CHUNK):
        pass


async def _reap(process: asyncio.subprocess.Process) -> None:
    # Python 3.12 reports the exit only once stdout is closed; after an early
    # stop (output too large) the pipe is paused with unread data, so read it
    # to EOF while waiting, or wait() would sit out the whole reap timeout.
    stdout = process.stdout
    drain = None if stdout is None or stdout.at_eof() else asyncio.create_task(_discard(stdout))
    try:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(process.wait(), _REAP_TIMEOUT_S)
    finally:
        if drain is not None:
            drain.cancel()
            await asyncio.wait([drain])


async def _feed_stdin(process: asyncio.subprocess.Process, data: bytes) -> None:
    stdin = process.stdin
    if stdin is None:
        return
    try:
        stdin.write(data)
        await stdin.drain()
    except OSError:
        # The program exited or closed stdin without reading all of it.
        pass
    finally:
        with contextlib.suppress(OSError):
            stdin.close()


async def _read_limited(process: asyncio.subprocess.Process, data: bytes, limit: int) -> bytes:
    stdout = process.stdout
    if stdout is None:
        raise RuntimeError("stdout is not a pipe")
    # Feed stdin and read stdout at the same time, so a program that writes
    # before it has read all input cannot deadlock on a full pipe.
    feeder = asyncio.create_task(_feed_stdin(process, data))
    try:
        received = bytearray()
        while chunk := await stdout.read(_READ_CHUNK):
            received += chunk
            if len(received) > limit:
                raise _OutputTooLarge
        return bytes(received)
    finally:
        if not feeder.done():
            feeder.cancel()
        await asyncio.wait([feeder])


async def _call_command(target: CommandTarget, case: Case, trial: int, settings: Settings) -> Any:
    try:
        _check_command_allowed(target, settings)
    except ValueError as exc:
        raise _errored(str(exc)) from None
    env = _command_env(target, case, trial, settings)
    try:
        data = dump_json(case.input)
    except ValueError:
        raise _errored("case input is not JSON serialisable") from None
    limit = settings.max_response_bytes
    try:
        process = await asyncio.create_subprocess_exec(
            *target.argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            env=env,
            start_new_session=True,
        )
    except OSError as exc:
        reason = exc.strerror or type(exc).__name__
        raise _errored(f"cannot start the program: {reason}") from None

    try:
        try:
            # Reads to EOF: a background child that keeps the inherited stdout
            # open keeps the read going after the program itself exited, so
            # such a trial ends as timed out, not with the program's answer.
            output = await _read_limited(process, data, limit)
        except _OutputTooLarge:
            raise _errored(f"output larger than {limit} bytes") from None
        returncode = await process.wait()
    finally:
        # Always kill the whole process group, also after a normal exit, so a
        # background child of the program that stayed in the group does not
        # outlive the trial (see _kill_group for what this does not reach).
        # After a normal exit the group id stays reserved while any member
        # lives, so the signal cannot reach an unrelated process.
        _kill_group(process)
        if process.returncode is None:
            await _reap(process)

    if returncode < 0:
        raise _errored(f"terminated by signal {-returncode}")
    if returncode != 0:
        raise _errored(f"exit code {returncode}")
    try:
        text = output.decode("utf-8")
    except UnicodeDecodeError:
        raise _errored("output is not valid UTF-8") from None
    try:
        return parse_json(text)
    except ValueError:
        return text.strip()
