from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import socket
import sys
import textwrap
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pydantic
import pytest
import pytest_asyncio

from reliability_runner import targets as targets_module
from reliability_runner.config import Settings
from reliability_runner.evalpool import EvalPool
from reliability_runner.models import (
    MAX_DETAIL_CHARS,
    Case,
    CommandTarget,
    HttpTarget,
    Outcome,
    Target,
)
from reliability_runner.netguard import make_client
from reliability_runner.runner import stored_detail
from reliability_runner.targets import (
    TrialFailure,
    call_target,
    parse_retry_after,
    retry_delay,
    validate_target_for_submit,
)

# The shared evaluation pool (conftest.eval_pool) lives in the session loop.
pytestmark = pytest.mark.asyncio(loop_scope="session")

SECRET = "s3cr3t-value-0123456789"
TOKEN = "tok3n-value-9876543210"
CASE = Case(id="cancel_order", input={"task": "cancel order 42"})
POOL: EvalPool


def local_settings(server: Any = None, **kw: Any) -> Settings:
    """Settings for the local test server. With ``server`` both secrets are bound
    to its origin (127.0.0.1 on its port) and may go over its cleartext http."""
    hosts = f"127.0.0.1:{server.port}" if server is not None else "127.0.0.1"
    environ = {
        "RUNNER_SECRET_KEY": SECRET,
        "RUNNER_SECRET_KEY_HOSTS": hosts,
        "RUNNER_SECRET_TOKEN": TOKEN,
        "RUNNER_SECRET_TOKEN_HOSTS": hosts,
        "PATH": os.defpath,
    }
    environ.update(kw.pop("environ", {}))
    if server is not None:
        kw.setdefault("allow_http_secrets", True)
    return Settings(allow_private_networks=True, environ=environ, **kw)


@pytest.fixture(autouse=True)
def _pool(eval_pool: EvalPool) -> None:
    global POOL
    POOL = eval_pool


@pytest_asyncio.fixture(loop_scope="session")
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with make_client(local_settings()) as c:
        yield c


async def call(
    target: Target,
    case: Case,
    trial: int,
    settings: Settings,
    client: httpx.AsyncClient,
    timeout_s: float,
) -> Any:
    return await call_target(target, case, trial, settings, client, timeout_s, pool=POOL)


async def validate(target: Target, settings: Settings) -> None:
    await validate_target_for_submit(target, settings, pool=POOL)


async def fail(
    target: Any, settings: Settings, client: httpx.AsyncClient, **kw: Any
) -> TrialFailure:
    with pytest.raises(TrialFailure) as info:
        await call(
            target, kw.get("case", CASE), kw.get("trial", 0), settings, client, kw.get("timeout", 5)
        )
    return info.value


# --- HTTP targets --------------------------------------------------------------------------


async def test_http_target_returns_answer_and_sends_headers(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(
        url=f"{http_server.base}/echo",
        answer_path="$.received.task",
        headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"},
        bearer_token_env="RUNNER_SECRET_TOKEN",
    )
    answer = await call(target, CASE, 3, local_settings(http_server), client, 5)
    assert answer == "cancel order 42"
    seen = http_server.requests[0]
    assert seen.body == {"task": "cancel order 42"}
    assert seen.headers["x-reliability-case"] == "cancel_order"
    assert seen.headers["x-reliability-trial"] == "3"
    assert seen.headers["x-api-key"] == SECRET
    assert seen.headers["authorization"] == f"Bearer {TOKEN}"


async def test_answer_path_default_is_whole_document(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(url=f"{http_server.base}/echo")
    answer = await call(target, CASE, 0, local_settings(), client, 5)
    assert answer["received"] == CASE.input


async def test_answer_path_without_match_errors(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(url=f"{http_server.base}/echo", answer_path="$.nothing.here")
    failure = await fail(target, local_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail == "answer_path matched nothing"


async def test_missing_secret_errors_with_name_only(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(
        url=f"{http_server.base}/echo", headers_from_env={"X-Api-Key": "RUNNER_SECRET_X"}
    )
    failure = await fail(target, local_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail == "environment variable RUNNER_SECRET_X is not set"
    assert http_server.requests == []


async def test_non_runner_secret_names_rejected_by_the_model() -> None:
    with pytest.raises(pydantic.ValidationError):
        HttpTarget(url="https://agent.example.com/", headers_from_env={"X-Key": "HOME"})
    with pytest.raises(pydantic.ValidationError):
        HttpTarget(url="https://agent.example.com/", bearer_token_env="RUNNER_API_TOKEN")
    with pytest.raises(pydantic.ValidationError):
        CommandTarget(argv=["prog"], env_from=["AWS_SECRET_ACCESS_KEY"])
    assert local_settings(environ={"HOME": "/root"}).secret("HOME") is None


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/redirect", "HTTP status 302"),
        ("/status/500", "HTTP status 500"),
        ("/status/404", "HTTP status 404"),
        ("/notjson", "response is not valid JSON"),
        ("/big?n=5000", "response larger than 2048 bytes"),
        ("/big-stream?n=100000", "response larger than 2048 bytes"),
    ],
)
async def test_http_failures_are_errored_without_secrets(
    http_server: Any, client: httpx.AsyncClient, path: str, expected: str
) -> None:
    target = HttpTarget(
        url=f"{http_server.base}{path}",
        headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"},
        bearer_token_env="RUNNER_SECRET_TOKEN",
    )
    failure = await fail(target, local_settings(http_server, max_response_bytes=2048), client)
    assert failure.outcome is Outcome.ERRORED
    assert expected in failure.detail
    for text in (failure.detail, str(failure), repr(failure)):
        assert SECRET not in text
        assert TOKEN not in text
    assert failure.__cause__ is None


async def test_redirect_is_not_followed(http_server: Any, client: httpx.AsyncClient) -> None:
    await fail(HttpTarget(url=f"{http_server.base}/redirect"), local_settings(), client)
    assert [r.path for r in http_server.requests] == ["/redirect"]


async def test_timeout_is_timed_out(http_server: Any, client: httpx.AsyncClient) -> None:
    target = HttpTarget(url=f"{http_server.base}/slow?s=3")
    started = time.monotonic()
    failure = await fail(target, local_settings(), client, timeout=0.3)
    assert failure.outcome is Outcome.TIMED_OUT
    assert time.monotonic() - started < 2


async def test_dripping_body_is_timed_out(http_server: Any, client: httpx.AsyncClient) -> None:
    failure = await fail(
        HttpTarget(url=f"{http_server.base}/drip?n=40"), local_settings(), client, timeout=0.5
    )
    assert failure.outcome is Outcome.TIMED_OUT


async def test_connection_refused_is_errored(client: httpx.AsyncClient) -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    failure = await fail(HttpTarget(url=f"http://127.0.0.1:{port}/"), local_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail.startswith("connection failed")


async def test_loopback_blocked_without_allow_private(http_server: Any) -> None:
    settings = Settings(environ={"RUNNER_SECRET_KEY": SECRET})
    async with make_client(settings) as strict:
        failure = await fail(HttpTarget(url=f"{http_server.base}/echo"), settings, strict)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail.startswith("blocked")
    assert http_server.requests == []


async def test_header_value_with_newline_is_refused(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    settings = local_settings(environ={"RUNNER_SECRET_KEY": SECRET + "\r\nX-Evil: 1"})
    target = HttpTarget(
        url=f"{http_server.base}/echo", headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"}
    )
    failure = await fail(target, settings, client)
    assert SECRET not in failure.detail
    assert http_server.requests == []


async def test_trial_failure_rejects_other_outcomes() -> None:
    with pytest.raises(ValueError):
        TrialFailure(Outcome.PASSED, "x")


# --- submit-time validation -------------------------------------------------------------------


async def test_validate_http_target() -> None:
    settings = Settings(environ={})
    await validate(HttpTarget(url="https://agent.example.com/run"), settings)
    with pytest.raises(ValueError):
        await validate(HttpTarget(url="http://127.0.0.1:8081/"), settings)
    with pytest.raises(ValueError):
        await validate(HttpTarget(url="ftp://agent.example.com/"), settings)
    with pytest.raises(ValueError):
        await validate(HttpTarget(url="https://agent.example.com/", answer_path="$["), settings)
    with pytest.raises(ValueError):
        await validate(
            HttpTarget(
                url="https://agent.example.com/", headers_from_env={"Host": "RUNNER_SECRET_H"}
            ),
            settings,
        )
    await validate(
        HttpTarget(url="http://127.0.0.1:8081/"), Settings(allow_private_networks=True, environ={})
    )


async def test_validate_command_target() -> None:
    target = CommandTarget(argv=[sys.executable, "-c", "print(1)"])
    with pytest.raises(ValueError, match="disabled"):
        await validate(target, Settings(environ={}))
    await validate(target, Settings(allow_command_targets=True, environ={}))
    allow = Settings(allow_command_targets=True, command_allowlist=("/usr/bin/agent",), environ={})
    with pytest.raises(ValueError, match="ALLOWLIST"):
        await validate(target, allow)


# --- command targets ---------------------------------------------------------------------------


def program(source: str, **kw: Any) -> CommandTarget:
    return CommandTarget(argv=[sys.executable, "-c", textwrap.dedent(source)], **kw)


def command_settings(**kw: Any) -> Settings:
    return local_settings(allow_command_targets=True, **kw)


async def test_command_disabled_is_refused(client: httpx.AsyncClient) -> None:
    failure = await fail(program("print(1)"), local_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert "disabled" in failure.detail


async def test_command_not_in_allowlist_is_refused(client: httpx.AsyncClient) -> None:
    settings = command_settings(command_allowlist=("/opt/agent",))
    failure = await fail(program("print(1)"), settings, client)
    assert "ALLOWLIST" in failure.detail


async def test_command_reads_stdin_and_answers_json(client: httpx.AsyncClient) -> None:
    target = program(
        """
        import json, os, sys
        data = json.load(sys.stdin)
        print(json.dumps({"echo": data, "case": os.environ["RELIABILITY_CASE"],
                          "trial": os.environ["RELIABILITY_TRIAL"]}))
        """,
        answer_path="$",
    )
    answer = await call(target, CASE, 7, command_settings(), client, 10)
    assert answer == {"echo": CASE.input, "case": "cancel_order", "trial": "7"}


async def test_command_text_output_is_the_stripped_answer(client: httpx.AsyncClient) -> None:
    answer = await call(program("print('  shipped  ')"), CASE, 0, command_settings(), client, 10)
    assert answer == "shipped"


async def test_command_answer_path(client: httpx.AsyncClient) -> None:
    target = program('print(\'{"result": {"status": "ok"}}\')', answer_path="$.result.status")
    assert await call(target, CASE, 0, command_settings(), client, 10) == "ok"


async def test_command_exit_code_is_errored(client: httpx.AsyncClient) -> None:
    failure = await fail(program("import sys; print('x'); sys.exit(3)"), command_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail == "exit code 3"


async def test_command_killed_by_signal(client: httpx.AsyncClient) -> None:
    failure = await fail(
        program("import os, signal; os.kill(os.getpid(), signal.SIGTERM)"),
        command_settings(),
        client,
    )
    assert failure.detail == "terminated by signal 15"


async def test_command_missing_program_is_errored(client: httpx.AsyncClient) -> None:
    target = CommandTarget(argv=["/nonexistent/agent-binary"])
    failure = await fail(target, command_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail.startswith("cannot start the program")


async def test_command_output_too_large_is_errored(client: httpx.AsyncClient) -> None:
    target = program("import sys\nwhile True: sys.stdout.write('x' * 65536)")
    started = time.monotonic()
    failure = await fail(target, command_settings(max_response_bytes=4096), client, timeout=10)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail == "output larger than 4096 bytes"
    assert time.monotonic() - started < 5


def _wait_gone(pid: int, seconds: float = 5.0) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.05)
    return False


async def test_command_timeout_kills_the_process_group(
    client: httpx.AsyncClient, tmp_path: Path
) -> None:
    pid_file = tmp_path / "pids.json"
    target = program(
        f"""
        import json, os, subprocess, sys, time
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        with open({str(pid_file)!r}, "w") as f:
            json.dump([os.getpid(), child.pid], f)
        time.sleep(60)
        """
    )
    started = time.monotonic()
    failure = await fail(target, command_settings(), client, timeout=1.5)
    assert failure.outcome is Outcome.TIMED_OUT
    assert time.monotonic() - started < 8
    leader, grandchild = json.loads(pid_file.read_text())
    assert _wait_gone(leader)
    assert _wait_gone(grandchild)


async def test_command_environment_is_clean(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FOO", "server-only")
    monkeypatch.setenv("RUNNER_API_TOKEN", "server-token-0123456789")
    settings = Settings(
        allow_command_targets=True,
        environ={**os.environ, "RUNNER_SECRET_KEY": SECRET, "RUNNER_SECRET_OTHER": "other"},
    )
    target = program(
        "import json, os; print(json.dumps(dict(os.environ)))", env_from=["RUNNER_SECRET_KEY"]
    )
    env = await call(target, CASE, 0, settings, client, 10)
    assert "FOO" not in env
    assert "RUNNER_API_TOKEN" not in env
    assert "RUNNER_SECRET_OTHER" not in env
    assert env["RUNNER_SECRET_KEY"] == SECRET
    assert env["PATH"] == os.environ["PATH"]
    # The interpreter itself may add locale or platform variables at startup.
    interpreter_added = {"LC_CTYPE", "__CF_USER_TEXT_ENCODING"}
    assert set(env) - interpreter_added == {
        "PATH",
        "RUNNER_SECRET_KEY",
        "RELIABILITY_CASE",
        "RELIABILITY_TRIAL",
    }


async def test_command_missing_secret_is_errored(client: httpx.AsyncClient) -> None:
    target = program("print(1)", env_from=["RUNNER_SECRET_ABSENT"])
    failure = await fail(target, command_settings(), client)
    assert failure.detail == "environment variable RUNNER_SECRET_ABSENT is not set"


async def test_command_does_not_run_through_a_shell(
    client: httpx.AsyncClient, tmp_path: Path
) -> None:
    marker = tmp_path / "marker"
    target = CommandTarget(argv=[sys.executable, "-c", "print(1)", f"; touch {marker}"])
    assert await call(target, CASE, 0, command_settings(), client, 10) == 1
    assert not marker.exists()


async def test_command_that_ignores_stdin_still_works(client: httpx.AsyncClient) -> None:
    big = Case(id="big", input={"blob": "x" * 2_000_000})
    target = program("print('done')")
    answer = await call(target, big, 0, command_settings(), client, 10)
    assert answer == "done"


# --- secrets bound to hosts ------------------------------------------------------------------


async def test_secret_not_bound_to_the_host_is_never_sent(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    settings = local_settings(environ={"RUNNER_SECRET_KEY_HOSTS": "agent.example.com"})
    target = HttpTarget(
        url=f"{http_server.base}/echo", headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"}
    )
    failure = await fail(target, settings, client)
    assert failure.outcome is Outcome.ERRORED
    assert "RUNNER_SECRET_KEY is not bound to this host" in failure.detail
    assert SECRET not in failure.detail
    assert http_server.requests == []
    with pytest.raises(ValueError, match="RUNNER_SECRET_KEY is not bound") as info:
        await validate(target, settings)
    assert SECRET not in str(info.value)


async def test_secret_bound_to_the_host_is_sent(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(
        url=f"{http_server.base}/echo",
        answer_path="$.headers.authorization",
        bearer_token_env="RUNNER_SECRET_TOKEN",
    )
    await validate(target, local_settings(http_server))
    assert await call(target, CASE, 0, local_settings(http_server), client, 5) == f"Bearer {TOKEN}"
    # Bound to the origin, but cleartext http needs RUNNER_ALLOW_HTTP_SECRETS.
    strict = local_settings(http_server, allow_http_secrets=False)
    with pytest.raises(ValueError, match="RUNNER_SECRET_TOKEN is only sent over https"):
        await validate(target, strict)
    failure = await fail(target, strict, client)
    assert "RUNNER_SECRET_TOKEN is only sent over https" in failure.detail
    assert len(http_server.requests) == 1


@pytest.mark.parametrize(
    ("environ", "message"),
    [
        ({}, "RUNNER_SECRET_NEW is not set"),
        ({"RUNNER_SECRET_NEW": "", "RUNNER_SECRET_NEW_HOSTS": "agent.example.com"}, "is empty"),
        ({"RUNNER_SECRET_NEW": "value-1234"}, "is not bound to this host"),
        (
            {"RUNNER_SECRET_NEW": "value-1234", "RUNNER_SECRET_NEW_HOSTS": "other.example.com"},
            "is not bound to this host",
        ),
    ],
)
async def test_submit_refuses_unusable_secrets(environ: dict[str, str], message: str) -> None:
    settings = Settings(environ=environ)
    for target in (
        HttpTarget(url="https://agent.example.com/", bearer_token_env="RUNNER_SECRET_NEW"),
        HttpTarget(url="https://agent.example.com/", headers_from_env={"X-K": "RUNNER_SECRET_NEW"}),
    ):
        with pytest.raises(ValueError, match=message) as info:
            await validate(target, settings)
        assert "value-1234" not in str(info.value)


async def test_submit_accepts_bound_secret_case_insensitive_host() -> None:
    settings = Settings(
        environ={"RUNNER_SECRET_NEW": "value-1234", "RUNNER_SECRET_NEW_HOSTS": "Agent.Example.com."}
    )
    await validate(
        HttpTarget(url="https://AGENT.example.com/run", bearer_token_env="RUNNER_SECRET_NEW"),
        settings,
    )


async def test_command_secrets_need_the_variable_at_submit() -> None:
    target = program("print(1)", env_from=["RUNNER_SECRET_LOCAL"])
    with pytest.raises(ValueError, match="RUNNER_SECRET_LOCAL is not set"):
        await validate(target, command_settings())
    # Command targets run locally: no host binding is needed.
    await validate(target, command_settings(environ={"RUNNER_SECRET_LOCAL": "x"}))


# --- plain headers -----------------------------------------------------------------------------


async def test_plain_headers_are_sent_as_given(http_server: Any, client: httpx.AsyncClient) -> None:
    target = HttpTarget(
        url=f"{http_server.base}/echo",
        answer_path="$.headers",
        headers={"X-Tenant": "acme", "Accept-Language": "nl-BE"},
        headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"},
    )
    await validate(target, local_settings(http_server))
    headers = await call(target, CASE, 0, local_settings(http_server), client, 5)
    assert headers["x-tenant"] == "acme"
    assert headers["accept-language"] == "nl-BE"
    assert headers["x-api-key"] == SECRET


@pytest.mark.parametrize(
    ("kw", "message"),
    [
        ({"headers": {"Host": "evil"}}, "may not be set"),
        ({"headers": {"Content-Type": "text/plain"}}, "may not be set"),
        ({"headers": {"Proxy-Anything": "1"}}, "may not be set"),
        ({"headers": {"X-Reliability-Case": "x"}}, "may not be set"),
        ({"headers": {"X-Bad": "a\r\nX-Evil: 1"}}, "not allowed"),
        (
            {
                "headers": {"x-api-key": "plain"},
                "headers_from_env": {"X-Api-Key": "RUNNER_SECRET_KEY"},
            },
            "both",
        ),
        (
            {"headers": {"Authorization": "Basic x"}, "bearer_token_env": "RUNNER_SECRET_KEY"},
            "both",
        ),
    ],
)
async def test_plain_header_rules(
    http_server: Any, client: httpx.AsyncClient, kw: dict[str, Any], message: str
) -> None:
    settings = local_settings(environ={"RUNNER_SECRET_KEY_HOSTS": "127.0.0.1,agent.example.com"})
    with pytest.raises(ValueError, match=message):
        await validate(HttpTarget(url="https://agent.example.com/", **kw), settings)
    failure = await fail(HttpTarget(url=f"{http_server.base}/echo", **kw), settings, client)
    assert failure.outcome is Outcome.ERRORED
    assert http_server.requests == []


# --- retries -----------------------------------------------------------------------------------


def flaky(base: str, key: str, **query: Any) -> str:
    params = "&".join(f"{name}={value}" for name, value in query.items())
    return f"{base}/flaky?key={key}&{params}"


async def test_retry_on_429_honours_retry_after_seconds(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(
        url=flaky(http_server.base, "a", fail=1, after=1), answer_path="$.attempt", retries=2
    )
    started = time.monotonic()
    assert await call(target, CASE, 0, local_settings(), client, 5) == 2
    elapsed = time.monotonic() - started
    assert 0.9 <= elapsed < 3


async def test_retry_after_http_date(http_server: Any, client: httpx.AsyncClient) -> None:
    target = HttpTarget(
        url=flaky(http_server.base, "b", fail=1, after_date=2), answer_path="$.attempt", retries=1
    )
    started = time.monotonic()
    assert await call(target, CASE, 0, local_settings(), client, 5) == 2
    # HTTP dates have one-second resolution: the wait is between 1 and 2 s.
    assert 0.5 <= time.monotonic() - started < 3.5


async def test_retry_on_503_with_backoff(http_server: Any, client: httpx.AsyncClient) -> None:
    target = HttpTarget(
        url=flaky(http_server.base, "c", fail=2, status=503), answer_path="$.attempt", retries=2
    )
    started = time.monotonic()
    assert await call(target, CASE, 0, local_settings(), client, 5) == 3
    # No Retry-After: 0.5 s, then 1 s.
    assert 1.4 <= time.monotonic() - started < 4


async def test_retry_after_longer_than_the_time_left_uses_the_backoff(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(
        url=flaky(http_server.base, "d", fail=1, after=120), answer_path="$.attempt", retries=1
    )
    started = time.monotonic()
    assert await call(target, CASE, 0, local_settings(), client, 3) == 2
    assert time.monotonic() - started < 2


async def test_retries_exhausted_reports_the_final_answer(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(url=flaky(http_server.base, "e", fail=10, after=0), retries=2)
    failure = await fail(target, local_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail == "HTTP status 429 after 2 retries"
    assert len(http_server.requests) == 3


@pytest.mark.parametrize("status", [500, 502, 404, 408])
async def test_other_statuses_are_not_retried(
    http_server: Any, client: httpx.AsyncClient, status: int
) -> None:
    target = HttpTarget(url=flaky(http_server.base, f"s{status}", fail=1, status=status), retries=3)
    failure = await fail(target, local_settings(), client)
    assert failure.detail == f"HTTP status {status}"
    assert len(http_server.requests) == 1


async def test_no_retry_without_retries(http_server: Any, client: httpx.AsyncClient) -> None:
    failure = await fail(
        HttpTarget(url=flaky(http_server.base, "f", fail=1)), local_settings(), client
    )
    assert failure.detail == "HTTP status 429"
    assert len(http_server.requests) == 1


async def test_retries_stay_inside_the_trial_timeout(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    target = HttpTarget(url=flaky(http_server.base, "g", fail=10, status=503), retries=5)
    started = time.monotonic()
    failure = await fail(target, local_settings(), client, timeout=1.2)
    # 0.5 s, then 1 s does not fit in what is left: the last answer decides.
    assert failure.detail == "HTTP status 503 after 1 retries"
    assert time.monotonic() - started < 1.5


async def test_parse_retry_after() -> None:
    now = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    assert parse_retry_after("5", now) == 5.0
    assert parse_retry_after(" 0 ", now) == 0.0
    assert parse_retry_after("Sun, 29 Nov 2026 12:00:03 GMT", now) == 3.0
    assert parse_retry_after("Sun, 29 Nov 2026 11:00:00 GMT", now) == 0.0
    for bad in (None, "", "soon", "-1", "1.5", "9" * 100):
        assert parse_retry_after(bad, now) is None


async def test_retry_delay() -> None:
    assert retry_delay(None, 0, 10) == 0.5
    assert retry_delay(None, 1, 10) == 1.0
    assert retry_delay(None, 2, 10) == 2.0
    assert retry_delay(None, 3, 1) is None
    assert retry_delay("3", 0, 10) == 3.0
    assert retry_delay("30", 0, 10) == 0.5
    assert retry_delay("30", 0, 0.2) is None


# --- response encoding, answer_path bounds, process groups ---------------------------------------


async def test_compressed_response_is_refused(http_server: Any, client: httpx.AsyncClient) -> None:
    failure = await fail(HttpTarget(url=f"{http_server.base}/gzip"), local_settings(), client)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail == "compressed responses are not accepted"


async def test_answer_path_with_too_many_matches_is_errored(client: httpx.AsyncClient) -> None:
    target = program("import json; print(json.dumps(list(range(10_001))))", answer_path="$[*]")
    failure = await fail(target, command_settings(), client, timeout=10)
    assert failure.outcome is Outcome.ERRORED
    assert failure.detail == "answer_path matched too many values"
    exactly = program("import json; print(json.dumps(list(range(10_000))))", answer_path="$[*]")
    assert len(await call(exactly, CASE, 0, command_settings(), client, 10)) == 10_000


async def test_answer_path_with_two_descendant_segments_is_refused() -> None:
    target = HttpTarget(url="https://agent.example.com/", answer_path="$..a..b")
    with pytest.raises(ValueError, match="at most 1 descendant"):
        await validate(target, Settings(environ={}))


async def test_details_do_not_echo_the_answer(client: httpx.AsyncClient) -> None:
    target = program("print('{\"secret-answer\": 1}')", answer_path="$.missing")
    failure = await fail(target, command_settings(), client)
    assert "secret-answer" not in failure.detail
    allow = command_settings(command_allowlist=("/opt/agent",))
    failure = await fail(program("print(1)"), allow, client)
    assert sys.executable not in failure.detail


async def test_background_child_is_gone_after_a_normal_exit(client: httpx.AsyncClient) -> None:
    target = program(
        """
        import subprocess, sys
        child = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        print(child.pid)
        """
    )
    pid = await call(target, CASE, 0, command_settings(), client, 10)
    assert isinstance(pid, int)
    assert _wait_gone(pid)


# --- secrets bound to origins -------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "https://agent.example.com:8443/run",  # another service port on the bound host
        "http://agent.example.com/run",  # cleartext
        "http://agent.example.com:443/run",  # cleartext on the bound port
    ],
)
async def test_submit_refuses_a_secret_outside_its_bound_origin(url: str) -> None:
    settings = Settings(
        environ={"RUNNER_SECRET_NEW": "value-1234", "RUNNER_SECRET_NEW_HOSTS": "agent.example.com"}
    )
    with pytest.raises(ValueError, match="RUNNER_SECRET_NEW") as info:
        await validate(HttpTarget(url=url, bearer_token_env="RUNNER_SECRET_NEW"), settings)
    assert "value-1234" not in str(info.value)


async def test_secret_bound_to_the_host_only_is_not_sent_to_another_port_or_over_http(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    # "127.0.0.1" alone means https on 443, not this cleartext test server.
    settings = local_settings(environ={"RUNNER_SECRET_TOKEN_HOSTS": "127.0.0.1"})
    target = HttpTarget(url=f"{http_server.base}/echo", bearer_token_env="RUNNER_SECRET_TOKEN")
    failure = await fail(target, settings, client)
    assert failure.outcome is Outcome.ERRORED
    assert "RUNNER_SECRET_TOKEN is not bound" in failure.detail
    assert http_server.requests == []


# --- the answer_path lookup of a trial waits for a free worker -----------------------------


async def test_answer_path_waits_for_a_busy_pool(client: httpx.AsyncClient) -> None:
    burn = {"pattern": r"^(a|aa)+$", "text": "a" * 60 + "b"}
    target = program("print('{\"answer\": 7}')", answer_path="$.answer")
    async with EvalPool(1, 1.0, wait_timeout_s=0.2) as pool:
        busy = asyncio.create_task(pool.run("regex_match", burn))
        await asyncio.sleep(0.2)
        answer = await call_target(target, CASE, 0, command_settings(), client, 10, pool=pool)
        await asyncio.gather(busy, return_exceptions=True)
    assert answer == 7


# --- settings: positional order of the 0.1.0 fields --------------------------------------------

# Settings fields in their 0.1.0 order. A caller that passes them by position
# must get the same values as with 0.1.0.
FIELDS_0_1_0 = (
    "db_path",
    "api_token",
    "allow_private_networks",
    "allow_command_targets",
    "command_allowlist",
    "max_response_bytes",
    "max_request_bytes",
    "checker_timeout_s",
    "max_concurrency",
    "max_active_runs",
    "max_queued_runs",
    "max_run_seconds",
    "allow_anonymous",
    "allowed_hosts",
    "eval_workers",
    "eval_timeout_s",
    "environ",
)


async def test_settings_by_position_keep_the_0_1_0_meaning() -> None:
    values: tuple[Any, ...] = (
        "runs.db",
        "t" * 16,
        True,
        True,
        ("/usr/bin/agent",),
        2048,
        4096,
        5,
        8,
        2,
        10,
        600,
        False,
        ("localhost",),
        1,
        3,
        {"PATH": os.defpath},
    )
    settings = Settings(*values)
    for name, value in zip(FIELDS_0_1_0, values, strict=True):
        assert getattr(settings, name) == value, name
    assert settings.allow_http_secrets is False
    # The allowlist given by position restricts the program.
    with pytest.raises(ValueError, match="ALLOWLIST"):
        await validate(CommandTarget(argv=[sys.executable, "-c", "print(1)"]), settings)
    # A field added after 0.1.0 is keyword-only.
    with pytest.raises(TypeError):
        Settings(*values, True)
    assert Settings(*values, allow_http_secrets=True).allow_http_secrets is True
    positional = [item.name for item in dataclasses.fields(Settings) if not item.kw_only]
    assert tuple(positional) == FIELDS_0_1_0


# --- details: redacted once, then cut ----------------------------------------------------------

STRADDLING = "QZQZ-7777-QZQZ-7777"


async def test_trial_failure_details_keep_a_straddling_secret_redactable() -> None:
    settings = Settings(environ={"RUNNER_SECRET_S": STRADDLING})
    for filler in range(MAX_DETAIL_CHARS - 30, MAX_DETAIL_CHARS + 2):
        failure = targets_module._errored("y" * filler + STRADDLING)
        stored = stored_detail(settings, failure.detail)
        assert stored is not None
        assert "Q" not in stored
        assert "7" not in stored


# --- cleartext needs an origin with an explicit port ----------------------------------------


async def test_http_on_port_443_needs_an_explicit_port_entry_with_http_secrets_allowed() -> None:
    target = HttpTarget(
        url="http://agent.example.com:443/run", bearer_token_env="RUNNER_SECRET_NEW"
    )
    bare = Settings(
        allow_http_secrets=True,
        environ={"RUNNER_SECRET_NEW": "value-1234", "RUNNER_SECRET_NEW_HOSTS": "agent.example.com"},
    )
    with pytest.raises(ValueError, match="RUNNER_SECRET_NEW") as info:
        await validate(target, bare)
    assert "value-1234" not in str(info.value)
    await validate(
        HttpTarget(url="https://agent.example.com/run", bearer_token_env="RUNNER_SECRET_NEW"), bare
    )
    explicit = Settings(
        allow_http_secrets=True,
        environ={
            "RUNNER_SECRET_NEW": "value-1234",
            "RUNNER_SECRET_NEW_HOSTS": "agent.example.com:443",
        },
    )
    await validate(target, explicit)
