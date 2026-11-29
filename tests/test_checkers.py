from __future__ import annotations

import asyncio
import contextlib
import json
import threading
import time
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import pytest_asyncio

from reliability_runner.checkers import (
    OUTPUT_NOT_SENT_DETAIL,
    CheckerError,
    check,
    json_equal,
    validate_checker_for_submit,
)
from reliability_runner.config import Settings
from reliability_runner.evalpool import EvalPool
from reliability_runner.models import (
    MAX_DETAIL_CHARS,
    Case,
    Checker,
    CommandTarget,
    EqualsChecker,
    HttpChecker,
    HttpTarget,
    JsonSchemaChecker,
    RegexChecker,
)
from reliability_runner.netguard import make_client
from reliability_runner.runner import stored_detail

# The shared evaluation pool (conftest.eval_pool) lives in the session loop.
pytestmark = pytest.mark.asyncio(loop_scope="session")

SECRET = "s3cr3t-value-0123456789"
CASE = Case(id="change_address", input={"task": "move to Ghent"})
POOL: EvalPool


def settings(server: Any = None, **kw: Any) -> Settings:
    """Settings for the local test server. With ``server`` the secret is bound to
    its origin (127.0.0.1 on its port) and may go over its cleartext http."""
    hosts = f"127.0.0.1:{server.port}" if server is not None else "127.0.0.1"
    environ = {"RUNNER_SECRET_KEY": SECRET, "RUNNER_SECRET_KEY_HOSTS": hosts}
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
    async with make_client(settings()) as c:
        yield c


async def run(checker: Any, output: Any, client: httpx.AsyncClient, **kw: Any) -> Any:
    return await check(
        checker, CASE, kw.get("trial", 0), output, kw.get("s", settings()), client, pool=POOL
    )


async def validate(checker: Checker, s: Settings) -> None:
    await validate_checker_for_submit(checker, s, pool=POOL)


# --- equals ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("left", "right", "equal"),
    [
        (True, 1, False),
        (False, 0, False),
        (True, True, True),
        (1, 1.0, True),
        (0, -0.0, True),
        (None, None, True),
        (None, False, False),
        ("1", 1, False),
        ([1, True], [1.0, True], True),
        ([1, True], [1, 1], False),
        ({"a": [1, {"b": None}]}, {"a": [1.0, {"b": None}]}, True),
        ({"a": 1}, {"a": 1, "b": 2}, False),
        ({"a": True}, {"a": 1}, False),
        ([1, 2], [2, 1], False),
    ],
)
async def test_json_equal(left: Any, right: Any, equal: bool) -> None:
    assert json_equal(left, right) is equal
    assert json_equal(right, left) is equal


async def test_equals_checker(client: httpx.AsyncClient) -> None:
    checker = EqualsChecker(path="$.status", value="cancelled")
    assert await run(checker, {"status": "cancelled"}, client) == (True, None)
    passed, detail = await run(checker, {"status": "secret agent text " * 50}, client)
    assert passed is False
    assert detail == "value differs"
    assert await run(checker, {"other": 1}, client) == (False, "path matched nothing")


async def test_equals_true_is_not_one(client: httpx.AsyncClient) -> None:
    checker = EqualsChecker(path="$.ok", value=True)
    assert (await run(checker, {"ok": 1}, client))[0] is False
    assert (await run(checker, {"ok": True}, client))[0] is True
    assert (await run(EqualsChecker(value=1), 1.0, client))[0] is True


# --- regex ----------------------------------------------------------------------------------


async def test_regex_search_and_fullmatch(client: httpx.AsyncClient) -> None:
    assert await run(RegexChecker(pattern=r"order \d+"), "your order 42 is gone", client) == (
        True,
        None,
    )
    full = RegexChecker(pattern=r"order \d+", fullmatch=True)
    assert await run(full, "your order 42 is gone", client) == (False, "pattern did not match")
    assert (await run(full, "order 42", client))[0] is True


async def test_regex_ignore_case(client: httpx.AsyncClient) -> None:
    assert (await run(RegexChecker(pattern="CANCELLED"), "cancelled", client))[0] is False
    checker = RegexChecker(pattern="CANCELLED", ignore_case=True)
    assert (await run(checker, "cancelled", client))[0] is True


async def test_regex_on_non_string_fails(client: httpx.AsyncClient) -> None:
    checker = RegexChecker(path="$.n", pattern=r"\d")
    assert await run(checker, {"n": 5}, client) == (False, "value is not a string")


async def test_regex_catastrophic_backtracking_hits_timeout(client: httpx.AsyncClient) -> None:
    checker = RegexChecker(pattern=r"^(a|aa)+$")
    started = time.monotonic()
    with pytest.raises(CheckerError, match="timed out"):
        await run(checker, "a" * 60 + "b", client)
    assert time.monotonic() - started < 3


async def test_regex_nested_quantifier_is_bounded(client: httpx.AsyncClient) -> None:
    # (a+)+$ is the textbook ReDoS pattern for backtracking engines. The regex
    # package answers it quickly; either way the call is bounded by the timeout.
    started = time.monotonic()
    try:
        passed, _ = await run(RegexChecker(pattern=r"(a+)+$"), "a" * 5000 + "!", client)
        assert passed is False
    except CheckerError:
        pass
    assert time.monotonic() - started < 3


async def test_regex_does_not_block_the_event_loop(client: httpx.AsyncClient) -> None:
    import asyncio

    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.05)
            ticks += 1

    task = asyncio.create_task(ticker())
    with pytest.raises(CheckerError):
        await run(RegexChecker(pattern=r"^(a|aa)+$"), "a" * 60 + "b", client)
    task.cancel()
    assert ticks >= 5


# --- JSON Schema ---------------------------------------------------------------------------------

ORDER_SCHEMA = {
    "type": "object",
    "required": ["status"],
    "properties": {"status": {"enum": ["cancelled", "shipped"]}, "id": {"type": "integer"}},
    "additionalProperties": False,
}


async def test_json_schema_valid_and_invalid(client: httpx.AsyncClient) -> None:
    checker = JsonSchemaChecker(json_schema=ORDER_SCHEMA)
    assert await run(checker, {"status": "cancelled", "id": 4}, client) == (True, None)
    passed, detail = await run(checker, {"status": "lost-in-transit-secret"}, client)
    assert passed is False
    assert detail == "schema validation failed: /properties/status/enum"
    assert "lost-in-transit-secret" not in detail
    passed, detail = await run(checker, {"status": "shipped", "extra-secret-key": 1}, client)
    assert passed is False
    assert detail == "schema validation failed: /additionalProperties"
    assert "extra-secret-key" not in detail


async def test_json_schema_dialects(client: httpx.AsyncClient) -> None:
    draft7 = {"$schema": "http://json-schema.org/draft-07/schema#", "type": "integer"}
    assert (await run(JsonSchemaChecker(json_schema=draft7), 3, client))[0] is True
    assert (await run(JsonSchemaChecker(json_schema=draft7), "3", client))[0] is False
    with pytest.raises(ValueError, match="unsupported"):
        await validate(
            JsonSchemaChecker(json_schema={"$schema": "https://evil.example.com/meta"}), settings()
        )


async def test_json_schema_local_ref_works(client: httpx.AsyncClient) -> None:
    schema = {"$defs": {"id": {"type": "integer"}}, "properties": {"id": {"$ref": "#/$defs/id"}}}
    checker = JsonSchemaChecker(json_schema=schema)
    assert (await run(checker, {"id": 1}, client))[0] is True
    assert (await run(checker, {"id": "1"}, client))[0] is False


@pytest.mark.parametrize(
    "ref",
    [
        "{base}/order.json",
        "https://schemas.example.com/order.json",
        "file:///etc/passwd",
    ],
)
async def test_json_schema_never_fetches_remote_refs(
    http_server: Any, client: httpx.AsyncClient, ref: str
) -> None:
    # The validation runs in a worker process, so the proof is on the wire:
    # the local server records every GET it receives.
    url = ref.format(base=http_server.base)
    for schema in ({"$ref": url}, {"properties": {"a": {"$ref": url}}}):
        await validate(JsonSchemaChecker(json_schema=schema), settings())
        with pytest.raises(CheckerError, match="cannot be resolved") as info:
            await run(JsonSchemaChecker(json_schema=schema), {"a": 1}, client)
        assert url not in info.value.detail
    assert http_server.requests == []


async def test_json_schema_pattern_redos_is_bounded(client: httpx.AsyncClient) -> None:
    checker = JsonSchemaChecker(json_schema={"type": "string", "pattern": "^(a|aa)+$"})
    started = time.monotonic()
    with pytest.raises(CheckerError, match="timed out"):
        await run(checker, "a" * 60 + "b", client)
    assert time.monotonic() - started < 4
    assert (await run(checker, "aaaa", client))[0] is True


async def test_json_schema_pattern_properties_redos_is_bounded(
    client: httpx.AsyncClient,
) -> None:
    schema = {"type": "object", "patternProperties": {"^(a|aa)+$": {"type": "integer"}}}
    checker = JsonSchemaChecker(json_schema=schema)
    with pytest.raises(CheckerError, match="timed out"):
        await run(checker, {"a" * 60 + "b": 1}, client)
    with_additional = JsonSchemaChecker(json_schema={**schema, "additionalProperties": False})
    with pytest.raises(CheckerError, match="timed out"):
        await run(with_additional, {"a" * 60 + "b": 1}, client)


async def test_json_schema_pattern_properties_semantics(client: httpx.AsyncClient) -> None:
    schema = {
        "type": "object",
        "properties": {"id": {"type": "integer"}},
        "patternProperties": {"^x-": {"type": "string"}},
        "additionalProperties": False,
    }
    checker = JsonSchemaChecker(json_schema=schema)
    assert (await run(checker, {"id": 1, "x-note": "ok"}, client))[0] is True
    assert (await run(checker, {"id": 1, "x-note": 5}, client))[0] is False
    assert (await run(checker, {"id": 1, "other": "no"}, client))[0] is False


async def test_json_schema_submit_validation() -> None:
    s = settings()
    await validate(JsonSchemaChecker(json_schema=ORDER_SCHEMA), s)
    with pytest.raises(ValueError, match="invalid JSON Schema"):
        await validate(JsonSchemaChecker(json_schema={"type": "banana"}), s)
    with pytest.raises(ValueError, match="unevaluatedProperties"):
        await validate(
            JsonSchemaChecker(
                json_schema={"patternProperties": {"^a": {}}, "unevaluatedProperties": False}
            ),
            s,
        )


# --- HTTP checker ---------------------------------------------------------------------------------


def http_checker(base: str, **kw: Any) -> HttpChecker:
    return HttpChecker(url=f"{base}/checker", **kw)


async def test_http_checker_pass_and_payload(http_server: Any, client: httpx.AsyncClient) -> None:
    checker = http_checker(http_server.base, headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"})
    assert await run(checker, "good", client, trial=2, s=settings(http_server)) == (True, None)
    seen = http_server.requests[0]
    assert seen.body == {
        "case_id": "change_address",
        "trial": 2,
        "input": {"task": "move to Ghent"},
        "output": "good",
    }
    assert seen.headers["x-api-key"] == SECRET
    assert seen.headers["x-reliability-trial"] == "2"


async def test_http_checker_fail_with_reason(http_server: Any, client: httpx.AsyncClient) -> None:
    passed, detail = await run(http_checker(http_server.base), "bad", client)
    assert passed is False
    assert detail is not None
    assert detail.startswith("wrong answer")
    assert len(detail) == 200
    assert await run(http_checker(http_server.base), "quiet-bad", client) == (
        False,
        "checker returned pass=false",
    )


@pytest.mark.parametrize("output", ["weird", "list", "reason-not-string"])
async def test_http_checker_bad_answer_is_checker_error(
    http_server: Any, client: httpx.AsyncClient, output: str
) -> None:
    with pytest.raises(CheckerError):
        await run(http_checker(http_server.base), output, client)


async def test_http_checker_http_errors(http_server: Any, client: httpx.AsyncClient) -> None:
    for path in ("/status/500", "/redirect", "/notjson"):
        checker = HttpChecker(
            url=f"{http_server.base}{path}", headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"}
        )
        with pytest.raises(CheckerError) as info:
            await run(checker, "good", client)
        assert SECRET not in info.value.detail
        assert info.value.__cause__ is None


async def test_http_checker_size_limit(http_server: Any, client: httpx.AsyncClient) -> None:
    checker = HttpChecker(url=f"{http_server.base}/big-stream?n=100000")
    with pytest.raises(CheckerError, match="larger than"):
        await run(checker, "good", client, s=settings(max_response_bytes=2048))


async def test_http_checker_timeout(http_server: Any, client: httpx.AsyncClient) -> None:
    checker = HttpChecker(url=f"{http_server.base}/slow?s=5")
    started = time.monotonic()
    with pytest.raises(CheckerError, match="timed out"):
        await run(checker, "good", client, s=settings(checker_timeout_s=1))
    assert time.monotonic() - started < 3


async def test_http_checker_missing_secret(http_server: Any, client: httpx.AsyncClient) -> None:
    checker = http_checker(http_server.base, bearer_token_env="RUNNER_SECRET_NOPE")
    with pytest.raises(CheckerError, match="RUNNER_SECRET_NOPE is not set"):
        await run(checker, "good", client)
    assert http_server.requests == []


async def test_http_checker_blocked_without_allow_private(http_server: Any) -> None:
    strict = Settings(environ={})
    async with make_client(strict) as strict_client:
        with pytest.raises(CheckerError, match="blocked"):
            await run(http_checker(http_server.base), "good", strict_client, s=strict)
    assert http_server.requests == []


# --- submit-time validation ---------------------------------------------------------------------


async def test_validate_checker_for_submit() -> None:
    s = Settings(environ={})
    await validate(EqualsChecker(value=1), s)
    await validate(RegexChecker(pattern=r"\d+"), s)
    await validate(HttpChecker(url="https://judge.example.com/check"), s)
    with pytest.raises(ValueError, match="invalid regex"):
        await validate(RegexChecker(pattern="(unclosed"), s)
    with pytest.raises(ValueError):
        await validate(EqualsChecker(path="$[", value=1), s)
    with pytest.raises(ValueError):
        await validate(HttpChecker(url="http://169.254.169.254/"), s)
    with pytest.raises(ValueError):
        await validate(HttpChecker(url="http://127.0.0.1:9000/"), s)
    with pytest.raises(ValueError):
        await validate(
            HttpChecker(
                url="https://judge.example.com/", headers_from_env={"Host": "RUNNER_SECRET_H"}
            ),
            s,
        )
    await validate(
        HttpChecker(url="http://127.0.0.1:9000/"), Settings(allow_private_networks=True, environ={})
    )


# --- bounded evaluation: hostile patterns and schemas -----------------------------------------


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


async def test_regex_that_never_finishes_compiling_is_refused_at_submit() -> None:
    checker = RegexChecker(pattern="((((a{100}){100}){100}){100})")
    started = time.monotonic()
    with Ticker() as ticker:
        with pytest.raises(ValueError, match="regex check timed out") as info:
            await validate(checker, Settings(environ={}))
        elapsed = time.monotonic() - started
    assert POOL.timeout_s <= elapsed < POOL.timeout_s + 1.5
    assert ticker.ticks >= int(elapsed / ticker.interval) // 2
    assert ticker.max_gap < 0.2
    assert "a{100}" not in str(info.value)
    # The pool replaced the worker and keeps working.
    await validate(RegexChecker(pattern=r"\d+"), Settings(environ={}))


async def test_slow_regex_in_a_schema_is_refused_at_submit() -> None:
    schema = {"type": "string", "pattern": "((((a{100}){100}){100}){100})"}
    with pytest.raises(ValueError, match="JSON Schema check timed out"):
        await validate(JsonSchemaChecker(json_schema=schema), Settings(environ={}))
    keys = {"type": "object", "patternProperties": {"((((a{100}){100}){100}){100})": {}}}
    with pytest.raises(ValueError, match="JSON Schema check timed out"):
        await validate(JsonSchemaChecker(json_schema=keys), Settings(environ={}))


async def test_invalid_regex_in_a_schema_is_refused_at_submit() -> None:
    for schema in (
        {"type": "string", "pattern": "(unclosed"},
        {"patternProperties": {"(unclosed": {}}},
    ):
        # check_schema reports "pattern" (format regex); patternProperties keys
        # are compiled by the runner itself.
        with pytest.raises(ValueError, match=r"invalid (JSON Schema at /pattern|regex)") as info:
            await validate(JsonSchemaChecker(json_schema=schema), Settings(environ={}))
        assert "unclosed" not in str(info.value)


async def test_ref_fan_out_is_bounded(client: httpx.AsyncClient) -> None:
    depth = 30
    defs: dict[str, Any] = {
        f"d{i}": {"allOf": [{"$ref": f"#/$defs/d{i + 1}"}, {"$ref": f"#/$defs/d{i + 1}"}]}
        for i in range(depth)
    }
    defs[f"d{depth}"] = {"type": "integer"}
    checker = JsonSchemaChecker(json_schema={"$defs": defs, "$ref": "#/$defs/d0"})
    await validate(checker, settings())
    started = time.monotonic()
    with Ticker() as ticker, pytest.raises(CheckerError, match="timed out"):
        await run(checker, 1, client)
    assert time.monotonic() - started < POOL.timeout_s + 1.5
    assert ticker.max_gap < 0.2


async def test_unique_items_on_many_objects_is_bounded(client: httpx.AsyncClient) -> None:
    checker = JsonSchemaChecker(json_schema={"type": "array", "uniqueItems": True})
    value = [{"id": i} for i in range(100_000)]
    started = time.monotonic()
    with pytest.raises(CheckerError, match="timed out"):
        await run(checker, value, client)
    assert time.monotonic() - started < POOL.timeout_s + 2
    assert await run(checker, [{"id": 1}, {"id": 2}], client) == (True, None)


async def test_path_with_several_descendant_segments_is_refused(
    client: httpx.AsyncClient,
) -> None:
    for path in ("$..*..*..*", "$..a..b", "$..a | $..b"):
        with pytest.raises(ValueError, match="at most 1 descendant"):
            await validate(EqualsChecker(path=path, value=1), Settings(environ={}))
        with pytest.raises(CheckerError, match="at most 1 descendant"):
            await run(EqualsChecker(path=path, value=1), {"a": {"b": 1}}, client)
    await validate(EqualsChecker(path="$..b", value=1), Settings(environ={}))


async def test_deep_descendant_lookup_is_bounded(client: httpx.AsyncClient) -> None:
    document: Any = "leaf"
    for _ in range(300):
        document = {"x": document}
    started = time.monotonic()
    try:
        passed, _ = await run(EqualsChecker(path="$..*", value=1), document, client)
        assert passed is False
    except CheckerError as exc:
        assert "leaf" not in exc.detail
    assert time.monotonic() - started < POOL.timeout_s + 1.5


async def test_path_with_too_many_matches_fails_the_check(client: httpx.AsyncClient) -> None:
    checker = EqualsChecker(path="$[*]", value=1)
    assert await run(checker, list(range(10_001)), client) == (
        False,
        "path matched too many values",
    )
    assert (await run(EqualsChecker(path="$[0]", value=0), list(range(10_001)), client))[0]


async def test_only_draft_7_and_2020_12_are_supported(client: httpx.AsyncClient) -> None:
    s = Settings(environ={})
    for declared in (
        "http://json-schema.org/draft-07/schema#",
        "http://json-schema.org/draft-07/schema",
        "https://json-schema.org/draft/2020-12/schema",
    ):
        await validate(JsonSchemaChecker(json_schema={"$schema": declared}), s)
    for declared in (
        "https://json-schema.org/draft/2019-09/schema",
        "http://json-schema.org/draft-06/schema#",
        "http://json-schema.org/draft-04/schema#",
    ):
        with pytest.raises(ValueError, match="unsupported") as info:
            await validate(JsonSchemaChecker(json_schema={"$schema": declared}), s)
        assert declared not in str(info.value)


async def test_schema_details_never_quote_the_instance(client: httpx.AsyncClient) -> None:
    schema = {
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "patternProperties": {"^x-": {"type": "integer"}},
    }
    checker = JsonSchemaChecker(json_schema=schema)
    assert await run(checker, {"name": 5}, client) == (
        False,
        "schema validation failed: /properties/name/type",
    )
    passed, detail = await run(checker, {"x-secret-key": "secret-value"}, client)
    assert passed is False
    assert detail == "schema validation failed: /patternProperties/^x-/type"
    with pytest.raises(ValueError, match="invalid JSON Schema at /type") as info:
        await validate(JsonSchemaChecker(json_schema={"type": "banana"}), Settings(environ={}))
    assert "banana" not in str(info.value)


async def test_regex_error_does_not_quote_the_pattern() -> None:
    with pytest.raises(ValueError, match="invalid regex: missing \\) at position") as info:
        await validate(RegexChecker(pattern="(secret-pattern"), Settings(environ={}))
    assert "secret-pattern" not in str(info.value)


async def test_http_checker_secret_not_bound_to_the_host(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    s = settings(environ={"RUNNER_SECRET_KEY_HOSTS": "judge.example.com"})
    checker = http_checker(http_server.base, headers_from_env={"X-Api-Key": "RUNNER_SECRET_KEY"})
    with pytest.raises(CheckerError, match="RUNNER_SECRET_KEY is not bound to this host"):
        await run(checker, "good", client, s=s)
    assert http_server.requests == []
    with pytest.raises(ValueError, match="not bound to this host") as info:
        await validate(checker, s)
    assert SECRET not in str(info.value)
    await validate(checker, settings(http_server))
    with pytest.raises(ValueError, match="RUNNER_SECRET_MISSING is not set"):
        await validate(
            http_checker(http_server.base, bearer_token_env="RUNNER_SECRET_MISSING"), settings()
        )


async def test_http_checker_reason_masks_secrets(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    # The local judge quotes "wrong answer zzz..."; a secret with that value is masked.
    s = settings(environ={"RUNNER_SECRET_ZZ": "wrong answer"})
    passed, detail = await run(http_checker(http_server.base), "bad", client, s=s)
    assert passed is False
    assert detail is not None
    assert detail.startswith("[redacted]")


# --- credential forwarding, payload budget, redaction, schema data --------------------------


async def test_output_holding_a_secret_is_never_forwarded(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    # An approved target echoed its credential; the judge must not receive it.
    for output in (f"the key is {SECRET}", {"headers": {"x-api-key": SECRET}}, [1, SECRET]):
        with pytest.raises(CheckerError) as info:
            await run(http_checker(http_server.base), output, client)
        assert SECRET not in info.value.detail
    assert http_server.requests == []


async def test_checker_payload_over_the_budget_is_refused_before_sending(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    # Ten references to one 1000-character string: small in memory, 10 kB encoded.
    output = ["x" * 1000] * 10
    with pytest.raises(CheckerError, match="larger than 4096 bytes"):
        await run(
            http_checker(http_server.base), output, client, s=settings(max_response_bytes=4096)
        )
    assert http_server.requests == []


async def test_http_checker_reason_masks_short_secrets(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    s = settings(environ={"RUNNER_SECRET_ZZ": "zzz"})
    passed, detail = await run(http_checker(http_server.base), "bad", client, s=s)
    assert passed is False
    assert detail is not None
    assert "zzz" not in detail
    assert detail == "wrong answer [redacted]"


@pytest.mark.parametrize("keyword", ["const", "enum", "examples", "default"])
async def test_schema_data_values_are_not_schemas(keyword: str, client: httpx.AsyncClient) -> None:
    literal: Any = {"pattern": "[", "patternProperties": {"(": {}}}
    value = [literal] if keyword in ("enum", "examples") else literal
    checker = JsonSchemaChecker(json_schema={keyword: value})
    await validate(checker, Settings(environ={}))
    assert (await run(checker, literal, client))[0] is True


async def test_schema_data_values_are_not_schemas_in_draft_7(client: httpx.AsyncClient) -> None:
    checker = JsonSchemaChecker(
        json_schema={
            "$schema": "http://json-schema.org/draft-07/schema#",
            "properties": {"a": {"const": {"pattern": "["}}},
            "definitions": {
                "d": {"enum": [{"unevaluatedProperties": False, "patternProperties": {}}]}
            },
        }
    )
    await validate(checker, Settings(environ={}))
    assert (await run(checker, {"a": {"pattern": "["}}, client))[0] is True


AGENT_URL = "https://agent.example.com/run"
JUDGE_URL = "https://judge.example.com/check"


def forwarding_settings(**kw: Any) -> Settings:
    environ = {
        "RUNNER_SECRET_AGENT": "agent-key-123",
        "RUNNER_SECRET_AGENT_HOSTS": "agent.example.com",
        "RUNNER_SECRET_SHARED": "shared-key-456",
        "RUNNER_SECRET_SHARED_HOSTS": "agent.example.com, judge.example.com",
        "RUNNER_SECRET_LOCAL": "local-key-789",
    }
    environ.update(kw.pop("environ", {}))
    return Settings(environ=environ, **kw)


@pytest.mark.parametrize(
    ("target", "refused"),
    [
        (HttpTarget(url=AGENT_URL), None),
        (HttpTarget(url=AGENT_URL, bearer_token_env="RUNNER_SECRET_SHARED"), None),
        (HttpTarget(url=AGENT_URL, bearer_token_env="RUNNER_SECRET_AGENT"), "RUNNER_SECRET_AGENT"),
        (
            HttpTarget(
                url=AGENT_URL,
                headers_from_env={"X-A": "RUNNER_SECRET_SHARED", "X-B": "RUNNER_SECRET_AGENT"},
            ),
            "RUNNER_SECRET_AGENT",
        ),
        (CommandTarget(argv=["agent"]), None),
        (CommandTarget(argv=["agent"], env_from=["RUNNER_SECRET_SHARED"]), None),
        (CommandTarget(argv=["agent"], env_from=["RUNNER_SECRET_LOCAL"]), "RUNNER_SECRET_LOCAL"),
    ],
)
async def test_checker_must_be_allowed_for_every_secret_the_target_uses(
    target: Any, refused: str | None
) -> None:
    s = forwarding_settings()
    checker = HttpChecker(url=JUDGE_URL)
    if refused is None:
        await validate_checker_for_submit(checker, s, pool=POOL, target=target)
        return
    with pytest.raises(ValueError) as info:
        await validate_checker_for_submit(checker, s, pool=POOL, target=target)
    # The whole message: it names the variable and the checker origin, no value.
    assert str(info.value) == (
        f"the target uses {refused}, which is not bound to the checker origin "
        f"judge.example.com:443, so its output is not forwarded (list the origin "
        f"in {refused}_HOSTS)"
    )
    # Without the target the rule cannot apply (callers that do not pass it yet).
    await validate_checker_for_submit(checker, s, pool=POOL)


async def test_forwarding_over_http_needs_allow_http_secrets() -> None:
    environ = {"RUNNER_SECRET_SHARED_HOSTS": "agent.example.com, judge.example.com:80"}
    target = HttpTarget(url=AGENT_URL, bearer_token_env="RUNNER_SECRET_SHARED")
    checker = HttpChecker(url="http://judge.example.com/check")
    with pytest.raises(ValueError, match="only sent over https"):
        await validate_checker_for_submit(
            checker, forwarding_settings(environ=environ), pool=POOL, target=target
        )
    await validate_checker_for_submit(
        checker,
        forwarding_settings(environ=environ, allow_http_secrets=True),
        pool=POOL,
        target=target,
    )


async def test_forwarding_refused_at_run_time(http_server: Any, client: httpx.AsyncClient) -> None:
    # The target is the local server on 127.0.0.1; the judge is the same server
    # reached as "localhost", another origin the secret is not bound to.
    s = settings(http_server)
    target = HttpTarget(url=f"{http_server.base}/echo", bearer_token_env="RUNNER_SECRET_KEY")
    judge = HttpChecker(url=f"http://localhost:{http_server.port}/checker")
    with pytest.raises(CheckerError, match="the target uses RUNNER_SECRET_KEY, which is not bound"):
        await check(judge, CASE, 0, "good", s, client, pool=POOL, target=target)
    assert http_server.requests == []
    # A judge on the bound origin receives the output.
    same = HttpChecker(url=f"{http_server.base}/checker")
    assert await check(same, CASE, 0, "good", s, client, pool=POOL, target=target) == (True, None)
    assert len(http_server.requests) == 1


@pytest.mark.parametrize(
    ("value", "output"),
    [
        ('quote"and\\slash', {"answer": 'see quote"and\\slash here'}),  # escaped in JSON
        ("line\nbreak", ["line\nbreak"]),
        ("424242", {"n": 424242}),  # a number, not a string
        ("k3y", {"k3y": 1}),  # an object key
        ("ünï-cödé", "ünï-cödé"),
    ],
)
async def test_secret_in_any_part_of_the_output_is_not_forwarded(
    http_server: Any, client: httpx.AsyncClient, value: str, output: Any
) -> None:
    s = settings(environ={"RUNNER_SECRET_OTHER": value})
    with pytest.raises(CheckerError) as info:
        await run(http_checker(http_server.base), output, client, s=s)
    assert info.value.detail == OUTPUT_NOT_SENT_DETAIL
    assert http_server.requests == []


async def test_expanded_output_stops_encoding_at_the_budget(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    # 2**40 copies of one string if encoded in full; the encoder stops at the budget.
    output: Any = "x" * 64
    for _ in range(40):
        output = [output, output]
    started = time.monotonic()
    with pytest.raises(CheckerError, match="the output is larger than 1048576 bytes"):
        await run(http_checker(http_server.base), output, client)
    assert time.monotonic() - started < 10
    assert http_server.requests == []


async def test_checker_payload_is_encoded_off_the_event_loop(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    # Two million small tokens before the 4 MB budget stops the encoder: long
    # enough to show up as a gap if the encoding ran on the event loop.
    output = [1] * 3_000_000
    budget = settings(max_response_bytes=4 * 1_048_576)
    with Ticker() as ticker, pytest.raises(CheckerError, match="the output is larger than"):
        await run(http_checker(http_server.base), output, client, s=budget)
    assert ticker.ticks > 5
    assert ticker.max_gap < 0.25


async def test_payload_within_the_budget_is_sent_unchanged(
    http_server: Any, client: httpx.AsyncClient
) -> None:
    output = {"text": "ünï", "list": [1, 2.5, True, None]}
    # The local judge does not know this output and answers without "pass".
    with pytest.raises(CheckerError, match='boolean "pass"'):
        await run(http_checker(http_server.base), output, client)
    assert http_server.requests[0].body == {
        "case_id": CASE.id,
        "trial": 0,
        "input": CASE.input,
        "output": output,
    }


# Compiles for longer than the pool time limit (see test_slow_regex_in_a_schema...).
SLOW = "((((a{100}){100}){100}){100})"


@pytest.mark.parametrize(
    "schema",
    [
        {"$defs": {"a": {"pattern": SLOW}}},
        {"prefixItems": [{"pattern": SLOW}]},
        {"dependentSchemas": {"a": {"properties": {"b": {"pattern": SLOW}}}}},
        {"if": {"patternProperties": {SLOW: {}}}},
        {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "dependencies": {"a": {"pattern": SLOW}},
        },
        {"$schema": "http://json-schema.org/draft-07/schema#", "items": [{"pattern": SLOW}]},
    ],
)
async def test_patterns_in_schema_positions_are_still_checked(schema: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="JSON Schema check timed out"):
        await validate(JsonSchemaChecker(json_schema=schema), Settings(environ={}))


# --- the wait for a free worker is bounded only at submit time -----------------------------

BURN = {"pattern": r"^(a|aa)+$", "text": "a" * 60 + "b"}


async def test_trials_wait_for_a_worker_under_heavy_load(client: httpx.AsyncClient) -> None:
    # One run keeps every worker busy with backtracking regexes; the trials of
    # four other runs must wait for a worker instead of ending as errors.
    async with EvalPool(2, 0.5, wait_timeout_s=0.3) as pool:
        stop = asyncio.Event()

        async def burn() -> None:
            while not stop.is_set():
                # Timeouts and busy answers are part of the load.
                with contextlib.suppress(Exception):
                    await pool.run("regex_match", BURN)

        burners = [asyncio.create_task(burn()) for _ in range(10)]
        await asyncio.sleep(0.3)
        checker = RegexChecker(pattern=r"\d+")
        trials = [
            check(checker, CASE, trial, "order 42", settings(), client, pool=pool)
            for _run in range(4)
            for trial in range(8)
        ]
        results = await asyncio.gather(*trials, return_exceptions=True)
        stop.set()
        await asyncio.gather(*burners)
    kinds: dict[str, int] = {}
    for result in results:
        name = type(result).__name__ if isinstance(result, BaseException) else "passed"
        kinds[name] = kinds.get(name, 0) + 1
    assert kinds == {"passed": 32}, [str(r) for r in results if isinstance(r, BaseException)][:2]


# --- a local $ref into a non-schema location is still checked -----------------------------


@pytest.mark.parametrize(
    ("schema", "message"),
    [
        (
            {
                "x": {"patternProperties": {"^(a+)+$": {}}},
                "allOf": [{"$ref": "#/x"}],
                "unevaluatedProperties": False,
            },
            "unevaluatedProperties",
        ),
        ({"x": {"pattern": "["}, "$ref": "#/x"}, "invalid JSON Schema"),
        ({"x": {"y": {"pattern": "["}}, "$dynamicRef": "#/x/y"}, "invalid JSON Schema"),
        ({"x": [{"a/b": {"pattern": "["}}], "$ref": "#/x/0/a~1b"}, "invalid JSON Schema"),
        ({"x%25": {"pattern": "["}, "$ref": "#/x%2525"}, "invalid JSON Schema"),
        # Followed through a chain and a cycle of references.
        ({"x": {"$ref": "#/y"}, "y": {"$ref": "#/x", "pattern": "["}, "$ref": "#/x"}, "invalid"),
        (
            {
                "$id": "https://schemas.example.com/root",
                "$defs": {"d": {"$id": "inner", "x": {"pattern": "["}}},
                "$ref": "inner#/x",
            },
            "invalid JSON Schema",
        ),
        (
            {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "properties": {"a": {"$ref": "#/x"}},
                "x": {"pattern": "["},
            },
            "invalid JSON Schema",
        ),
    ],
)
async def test_schema_reached_through_a_local_ref_is_checked(
    schema: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        await validate(JsonSchemaChecker(json_schema=schema), Settings(environ={}))


async def test_slow_pattern_reached_through_a_local_ref_is_checked() -> None:
    schema = {"x": {"pattern": SLOW}, "$ref": "#/x"}
    with pytest.raises(ValueError, match="JSON Schema check timed out"):
        await validate(JsonSchemaChecker(json_schema=schema), Settings(environ={}))


async def test_data_value_without_a_ref_to_it_is_still_accepted(client: httpx.AsyncClient) -> None:
    checker = JsonSchemaChecker(json_schema={"const": {"pattern": "["}})
    await validate(checker, Settings(environ={}))
    ref_to_schema = JsonSchemaChecker(
        json_schema={"$defs": {"s": {"type": "string"}}, "x": {"const": 1}, "$ref": "#/$defs/s"}
    )
    await validate(ref_to_schema, Settings(environ={}))
    assert (await run(ref_to_schema, "text", client))[0] is True


# --- checker details: redacted once, then cut ---------------------------------------------------

STRADDLING = "QZQZ-7777-QZQZ-7777"


def judge_client(reason: str) -> httpx.AsyncClient:
    """A client whose every request is answered by a judge giving ``reason``."""
    body = json.dumps({"pass": False, "reason": reason}).encode()

    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, stream=httpx.ByteStream(body), headers={"Content-Type": "application/json"}
        )

    return httpx.AsyncClient(transport=httpx.MockTransport(answer))


async def test_checker_error_details_keep_a_straddling_secret_redactable() -> None:
    s = settings(environ={"RUNNER_SECRET_S": STRADDLING})
    for filler in range(MAX_DETAIL_CHARS - 30, MAX_DETAIL_CHARS + 2):
        error = CheckerError("y" * filler + STRADDLING)
        stored = stored_detail(s, error.detail)
        assert stored is not None
        assert "Q" not in stored
        assert "7" not in stored


async def test_checker_reason_never_shows_a_secret_equal_to_the_marker_word() -> None:
    s = settings(environ={"RUNNER_SECRET_WORD": "redacted"})
    async with judge_client("the answer was redacted by the agent") as mock:
        passed, detail = await run(http_checker("http://127.0.0.1:9"), "x", mock, s=s)
    assert passed is False
    assert detail is not None
    assert "redacted" not in detail
    stored = stored_detail(s, detail)
    assert stored is not None
    assert "redacted" not in stored


async def test_a_large_checker_reason_is_redacted_within_a_bound() -> None:
    # Five million overlapping matches of three secrets in one reason.
    s = settings(
        max_response_bytes=8 * 1_048_576,
        environ={
            "RUNNER_SECRET_A": "aaaaaaaa",
            "RUNNER_SECRET_B": "aaaabbbb",
            "RUNNER_SECRET_C": "abababab",
        },
    )
    async with judge_client("a" * 5_000_000) as mock:
        started = time.perf_counter()
        passed, detail = await run(http_checker("http://127.0.0.1:9"), "x", mock, s=s)
        elapsed = time.perf_counter() - started
    assert passed is False
    assert detail == "[redacted]"
    # Parsing the answer is part of this; the redaction itself scans a few
    # hundred characters, not five million.
    assert elapsed < 0.5


def record_redaction_threads(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Make Settings.redact record the thread of every call; returns that list."""
    threads: list[int] = []
    original = Settings.redact

    def recording(self: Settings, *args: Any, **kwargs: Any) -> str:
        threads.append(threading.get_ident())
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Settings, "redact", recording)
    return threads


async def test_checker_reason_is_redacted_once_off_the_event_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = settings(environ={"RUNNER_SECRET_S": STRADDLING})
    threads = record_redaction_threads(monkeypatch)
    async with judge_client("the judge quoted " + STRADDLING) as mock:
        passed, detail = await run(http_checker("http://127.0.0.1:9"), "x", mock, s=s)
    assert len(threads) == 1
    assert threads[0] != threading.get_ident()
    assert passed is False
    assert detail == "the judge quoted [redacted]"


async def test_json_schema_reason_is_redacted_once_off_the_event_loop(
    monkeypatch: pytest.MonkeyPatch, client: httpx.AsyncClient
) -> None:
    s = settings(environ={"RUNNER_SECRET_S": STRADDLING})
    threads = record_redaction_threads(monkeypatch)
    schema = {"properties": {STRADDLING: {"type": "integer"}}}
    passed, detail = await run(
        JsonSchemaChecker(json_schema=schema), {STRADDLING: "x"}, client, s=s
    )
    assert len(threads) == 1
    assert threads[0] != threading.get_ident()
    assert passed is False
    assert detail == "schema validation failed: /properties/[redacted]/type"


# --- forwarding over cleartext needs an origin with an explicit port ----------------------------


async def test_forwarding_over_http_to_a_bare_host_entry_is_refused() -> None:
    target = HttpTarget(url=AGENT_URL, bearer_token_env="RUNNER_SECRET_SHARED")
    bare = forwarding_settings(allow_http_secrets=True)
    # "judge.example.com" means https on 443: cleartext on 443 is not allowed by it.
    with pytest.raises(ValueError, match="RUNNER_SECRET_SHARED") as info:
        await validate_checker_for_submit(
            HttpChecker(url="http://judge.example.com:443/check"), bare, pool=POOL, target=target
        )
    assert "shared-key-456" not in str(info.value)
    await validate_checker_for_submit(
        HttpChecker(url="https://judge.example.com/check"), bare, pool=POOL, target=target
    )
    explicit = forwarding_settings(
        allow_http_secrets=True,
        environ={"RUNNER_SECRET_SHARED_HOSTS": "agent.example.com, judge.example.com:443"},
    )
    await validate_checker_for_submit(
        HttpChecker(url="http://judge.example.com:443/check"), explicit, pool=POOL, target=target
    )
