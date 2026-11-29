"""API: host check, auth, body limit, validation, JUnit, gate, score, secrets at rest."""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
import xml.etree.ElementTree as ET
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from pydantic import ValidationError
from servers import make_settings, runner, serve, spec_for, stub, wait_status

from reliability_runner import app as app_module
from reliability_runner import runner as runner_module
from reliability_runner.app import create_app, host_of
from reliability_runner.config import ConfigError, Settings
from reliability_runner.models import MAX_DETAIL_CHARS, Outcome, RunSpec, RunStatus
from reliability_runner.runner import NO_ANSWER_ERROR
from reliability_runner.store import Store, utc_now

TERMINAL = {"completed", "cancelled", "failed"}
TOKEN = "t0ken-for-tests-0123456789"
EXAMPLES = Path(__file__).resolve().parent.parent / "examples"

PASS_GATE = {
    "scope": "mean",
    "thresholds": [
        {"metric": "pass_rate", "min": 0.5},
        {"metric": "pass_at_k", "k": 3, "min": 0.7},
    ],
}
FAIL_GATE = {"scope": "every_case", "thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.9}]}


# --- health and auth ------------------------------------------------------------------


async def test_health_needs_no_token_and_others_do(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path, api_token=TOKEN)) as client:
        health = await client.get("/health")
        assert health.status_code == 200
        assert health.json() == {"status": "ok"}
        assert "server" not in health.headers
        # The OpenAPI schema holds no run data and stays open.
        assert (await client.get("/openapi.json")).status_code == 200

        for method, path, body in [
            ("GET", "/runs", None),
            ("GET", "/runs/abc", None),
            ("GET", "/runs/abc/trials", None),
            ("POST", "/runs", {}),
            ("POST", "/runs/abc/cancel", None),
            ("GET", "/runs/abc/junit.xml", None),
            ("POST", "/score", {"matrix": {"a": "P"}, "k": [1]}),
        ]:
            missing = await client.request(method, path, json=body)
            assert missing.status_code == 401, path
            assert missing.headers["www-authenticate"] == "Bearer"
            wrong = await client.request(
                method, path, json=body, headers={"Authorization": "Bearer wrong-token-xxxxxxxx"}
            )
            assert wrong.status_code == 401, path
            basic = await client.request(
                method, path, json=body, headers={"Authorization": f"Basic {TOKEN}"}
            )
            assert basic.status_code == 401, path

        # Auth runs before the body is parsed: a broken body without a token is a 401.
        broken = await client.post(
            "/runs", content=b"{nope", headers={"Content-Type": "application/json"}
        )
        assert broken.status_code == 401
        assert broken.json() == {"detail": "missing or invalid bearer token"}

        good = {"Authorization": f"Bearer {TOKEN}"}
        assert (await client.get("/runs/abc", headers=good)).status_code == 404
        assert (await client.get("/runs/abc/trials", headers=good)).status_code == 404
        assert (await client.get("/runs", headers=good)).json() == []
        scored = await client.post("/score", json={"matrix": {"a": "PF"}, "k": [1]}, headers=good)
        assert scored.status_code == 200
        with_token_bad_body = await client.post(
            "/runs", content=b"{nope", headers={**good, "Content-Type": "application/json"}
        )
        assert with_token_bad_body.status_code == 422


async def test_anonymous_server_is_open(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path)) as client:
        assert (await client.get("/runs/abc")).status_code == 404
        assert (await client.post("/runs/abc/cancel")).status_code == 404
        assert (await client.get("/runs/abc/junit.xml")).status_code == 404


def test_no_token_and_no_anonymous_refuses_to_start(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="RUNNER_ALLOW_ANONYMOUS"):
        create_app(make_settings(tmp_path, allow_anonymous=False))
    # A token is enough on its own.
    create_app(make_settings(tmp_path, allow_anonymous=False, api_token=TOKEN))


async def test_anonymous_start_logs_a_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level("WARNING", logger="reliability_runner"):
        async with runner(make_settings(tmp_path)):
            pass
    assert any("RUNNER_API_TOKEN is not set" in r.getMessage() for r in caplog.records)


# --- host check -----------------------------------------------------------------------


def test_host_of_parses_names_ports_and_ipv6() -> None:
    assert host_of("LocalHost:8080") == "localhost"
    assert host_of("127.0.0.1") == "127.0.0.1"
    assert host_of("[::1]:8080") == "::1"
    assert host_of("[::1]") == "::1"
    assert host_of("example.com.") == "example.com"
    for bad in (None, "", "a b", "[::1", "[::1]x", "host:port", "a:1:2", "évil"):
        assert host_of(bad) is None, bad


async def test_host_header_must_be_allowed(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path, allowed_hosts=("localhost", "::1"))) as client:
        refused = await client.get("/health")  # Host: runner
        assert refused.status_code == 400
        assert "RUNNER_ALLOWED_HOSTS" in refused.json()["detail"]
        rebind = await client.get("/health", headers={"Host": "attacker.example:8080"})
        assert rebind.status_code == 400
        assert (await client.get("/health", headers={"Host": "localhost:8080"})).status_code == 200
        assert (await client.get("/health", headers={"Host": "[::1]:8080"})).status_code == 200
    async with runner(make_settings(tmp_path / "any", allowed_hosts=("*",))) as client:
        anything = await client.get("/health", headers={"Host": "attacker.example"})
        assert anything.status_code == 200


# --- errors ---------------------------------------------------------------------------


async def test_unexpected_error_is_a_json_500(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(self: Any, limit: int) -> Any:
        raise RuntimeError("secret internals")

    monkeypatch.setattr(runner_module.RunManager, "list_runs", broken)
    app = create_app(make_settings(tmp_path))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://runner") as client:
            response = await client.get("/runs")
    assert response.status_code == 500
    assert response.json() == {"detail": "internal error"}
    assert "secret internals" not in response.text


# --- body limit -----------------------------------------------------------------------


async def test_body_limit_with_and_without_content_length(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, max_request_bytes=1024)
    big = json.dumps({"matrix": {"a": "P" * 2000}, "k": [1]}).encode()
    small = json.dumps({"matrix": {"a": "PPF"}, "k": [1]}).encode()

    async def chunks(data: bytes) -> AsyncIterator[bytes]:
        for start in range(0, len(data), 100):
            yield data[start : start + 100]

    async with runner(settings) as client:
        declared = await client.post(
            "/score", content=big, headers={"Content-Type": "application/json"}
        )
        assert declared.status_code == 413
        assert "larger than 1024 bytes" in declared.json()["detail"]

        streamed = await client.post(
            "/score", content=chunks(big), headers={"Content-Type": "application/json"}
        )
        assert streamed.status_code == 413

        ok = await client.post(
            "/score", content=chunks(small), headers={"Content-Type": "application/json"}
        )
        assert ok.status_code == 200
        assert ok.json()["cases"][0]["counts"]["passed"] == 2

        runs = await client.post(
            "/runs", content=chunks(big), headers={"Content-Type": "application/json"}
        )
        assert runs.status_code == 413

        bogus = await client.post(
            "/score",
            content=small,
            headers={"Content-Type": "application/json", "Content-Length": "x"},
        )
        assert bogus.status_code == 400


# --- validation -------------------------------------------------------------------------


async def test_submit_validation_errors_are_422(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path)) as client:
        command = spec_for("x")
        command["target"] = {"type": "command", "argv": ["/bin/echo", "{}"]}
        response = await client.post("/runs", json=command)
        assert response.status_code == 422
        assert response.json() == {"detail": "target: command targets are disabled on this server"}

        bad_regex = spec_for("http://127.0.0.1:9/agent")
        bad_regex["cases"][2]["checker"] = {"type": "regex", "path": "$.status", "pattern": "(["}
        response = await client.post("/runs", json=bad_regex)
        assert response.status_code == 422
        detail = response.json()["detail"]
        assert detail.startswith("case change_address: checker:")
        assert "Traceback" not in response.text

        bad_run_checker = spec_for("http://127.0.0.1:9/agent")
        bad_run_checker["checker"] = {"type": "equals", "path": "$[", "value": 1}
        response = await client.post("/runs", json=bad_run_checker)
        assert response.status_code == 422
        assert response.json()["detail"].startswith("checker:")

        typo = spec_for("http://127.0.0.1:9/agent")
        typo["paralelism"] = 2
        response = await client.post("/runs", json=typo)
        assert response.status_code == 422
        assert "paralelism" in response.json()["detail"]

        k_too_big = spec_for("http://127.0.0.1:9/agent", n=2, k=[1, 3])
        response = await client.post("/runs", json=k_too_big)
        assert response.status_code == 422
        assert "at most n" in response.json()["detail"]

        not_json = await client.post(
            "/runs", content=b"{nope", headers={"Content-Type": "application/json"}
        )
        assert not_json.status_code == 422


async def test_spec_that_cannot_be_stored_is_422(tmp_path: Path) -> None:
    # Python's JSON reader accepts NaN and Infinity; stored as JSON they would
    # turn into null and change the spec.
    spec = json.dumps(spec_for("http://127.0.0.1:9/agent", n=1, k=[1]))
    spec = spec.replace('"order_id": "A-0"', '"order_id": NaN')
    async with runner(make_settings(tmp_path)) as client:
        response = await client.post(
            "/runs", content=spec, headers={"Content-Type": "application/json"}
        )
        listed = (await client.get("/runs")).json()
    assert response.status_code == 422
    assert "cannot be stored as JSON" in response.json()["detail"]
    assert listed == []


async def test_full_queue_answers_429(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    one_case = [spec_for("x")["cases"][0]]
    with stub(seed=2026, slow_rate=1.0, slow_s=0.3) as url:
        async with runner(settings) as client:
            spec = spec_for(url, cases=one_case, n=1, k=[1], parallelism=1)
            first = await client.post("/runs", json=spec)
            second = await client.post("/runs", json=spec)
            third = await client.post("/runs", json=spec)
            assert [r.status_code for r in (first, second, third)] == [202, 202, 429]
            assert "RUNNER_MAX_QUEUED_RUNS" in third.json()["detail"]
            await wait_status(client, second.json()["id"], TERMINAL)
            # Room again once the queue drained.
            fourth = await client.post("/runs", json=spec)
            assert fourth.status_code == 202
            await wait_status(client, fourth.json()["id"], TERMINAL)


async def test_secret_like_input_is_not_echoed_in_422(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path)) as client:
        spec = spec_for("http://127.0.0.1:9/agent")
        spec["n"] = "do-not-echo-this-value"
        response = await client.post("/runs", json=spec)
    assert response.status_code == 422
    assert "do-not-echo-this-value" not in response.text


async def test_private_target_refused_without_allow_private(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, allow_private_networks=False)
    async with runner(settings) as client:
        for url in ("http://127.0.0.1:8081/agent", "http://169.254.169.254/latest"):
            response = await client.post("/runs", json=spec_for(url))
            assert response.status_code == 422, url
            assert response.json()["detail"].startswith("target:")


async def test_metadata_stays_blocked_with_allow_private(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path)) as client:
        response = await client.post("/runs", json=spec_for("http://169.254.169.254/latest"))
    assert response.status_code == 422
    assert "metadata" in response.json()["detail"]


async def test_reserved_header_refused(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path)) as client:
        spec = spec_for("http://127.0.0.1:9/agent")
        spec["target"]["headers_from_env"] = {"Host": "RUNNER_SECRET_HOST"}
        response = await client.post("/runs", json=spec)
    assert response.status_code == 422


# --- runs, gate, junit -------------------------------------------------------------------


async def test_gate_pass_and_fail_through_the_api(tmp_path: Path) -> None:
    with stub(seed=2026) as url:
        async with runner(make_settings(tmp_path)) as client:
            ids = {}
            for name, gate in (("pass", PASS_GATE), ("fail", FAIL_GATE)):
                response = await client.post("/runs", json=spec_for(url, gate=gate))
                ids[name] = response.json()["id"]
            assert ids["pass"] != ids["fail"]
            views = {
                name: await wait_status(client, run_id, TERMINAL) for name, run_id in ids.items()
            }
    passing = views["pass"]
    assert passing["status"] == "completed"
    assert passing["gate"] == "pass"
    assert passing["score"]["gate"]["result"] == "pass"
    failing = views["fail"]
    assert failing["gate"] == "fail"
    checks = failing["score"]["gate"]["checks"]
    assert [(c["case_id"], c["ok"]) for c in checks] == [
        ("check_order_status", True),
        ("cancel_order", False),
        ("change_address", False),
        ("refund_damaged_item", False),
    ]


async def test_live_partial_score_and_junit_409_until_terminal(tmp_path: Path) -> None:
    with stub(seed=2026, slow_rate=1.0, slow_s=0.2) as url:
        async with runner(make_settings(tmp_path)) as client:
            spec = spec_for(url, n=4, k=[1, 3], parallelism=2, gate=PASS_GATE)
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            early = await client.get(f"/runs/{run_id}/junit.xml")
            assert early.status_code == 409
            while True:
                view = (await client.get(f"/runs/{run_id}")).json()
                if view["trials_done"] > 0 and view["status"] == "running":
                    break
                assert view["status"] not in TERMINAL
                await asyncio.sleep(0.02)
            assert view["score"] is not None
            assert view["gate"] is None
            assert view["score"]["gate"] is None
            assert view["score"]["overall"]["counts"]["trials"] == view["trials_done"]
            final = await wait_status(client, run_id, TERMINAL)
            junit = await client.get(f"/runs/{run_id}/junit.xml")
            by_trial = await client.get(f"/runs/{run_id}/junit.xml?layout=trials")
            bad_layout = await client.get(f"/runs/{run_id}/junit.xml?layout=steps")
            trials = (await client.get(f"/runs/{run_id}/trials")).json()
    assert final["gate"] in {"pass", "fail"}
    assert junit.status_code == 200
    assert junit.headers["content-type"].startswith("application/xml")
    names = [
        "check_order_status",
        "cancel_order",
        "change_address",
        "refund_damaged_item",
    ]

    # Default layout: one metrics testcase per case, then the gate suite.
    root = ET.fromstring(junit.content)  # noqa: S314 (output of our own serializer)
    assert root.tag == "testsuites"
    assert root.get("name") == "test"
    suites = root.findall("testsuite")
    assert [s.get("name") for s in suites] == [*names, "(gate)"]
    for suite in suites[:4]:
        assert [t.get("name") for t in suite.findall("testcase")] == ["metrics"]
    assert root.get("tests") == str(4 + 2)

    # Trials layout: one testcase per trial, named by the real trial number.
    root = ET.fromstring(by_trial.content)  # noqa: S314 (output of our own serializer)
    suites = root.findall("testsuite")
    assert [s.get("name") for s in suites] == [*names, "(gate)"]
    for suite in suites[:4]:
        assert [t.get("name") for t in suite.findall("testcase")] == [
            "trial-0",
            "trial-1",
            "trial-2",
            "trial-3",
        ]
        assert all(t.get("time") is not None for t in suite.findall("testcase"))
    failures = sum(len(s.findall("testcase/failure")) for s in suites[:4])
    passed = sum(c["counts"]["passed"] for c in final["score"]["cases"])
    assert failures == 16 - passed
    assert root.get("tests") == str(16 + 2)
    assert bad_layout.status_code == 422

    # GET /runs/{id}/trials: case order of the spec, then trial order.
    assert [(t["case_id"], t["trial"]) for t in trials] == [
        (name, trial) for name in names for trial in range(4)
    ]
    assert {t["outcome"] for t in trials} <= {"passed", "failed"}
    assert all(isinstance(t["duration_ms"], int) for t in trials)


async def test_run_list_newest_first_with_limit(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path)) as client:
        ids = []
        for name in ("first", "second", "third"):
            spec = spec_for("http://127.0.0.1:9/agent", name=name, n=1, k=[1])
            ids.append((await client.post("/runs", json=spec)).json()["id"])
        for run_id in ids:
            await wait_status(client, run_id, TERMINAL)
        listed = (await client.get("/runs")).json()
        limited = (await client.get("/runs?limit=2")).json()
        too_many = await client.get("/runs?limit=0")
    assert [item["id"] for item in listed] == ids[::-1]
    assert [item["name"] for item in listed] == ["third", "second", "first"]
    assert set(listed[0]) == {"id", "name", "status", "created_at", "gate"}
    assert all(item["status"] == "failed" and item["gate"] is None for item in listed)
    assert [item["id"] for item in limited] == ids[:0:-1]
    assert too_many.status_code == 422


async def test_run_ids_are_random(tmp_path: Path) -> None:
    async with runner(make_settings(tmp_path)) as client:
        spec = spec_for("http://127.0.0.1:9/agent", n=1, k=[1])
        ids = [(await client.post("/runs", json=spec)).json()["id"] for _ in range(5)]
        for run_id in ids:
            await wait_status(client, run_id, TERMINAL)
    assert len(set(ids)) == 5
    for run_id in ids:
        assert len(run_id) == 32
        int(run_id, 16)
    # Not sequential: no common prefix across all ids beyond chance.
    assert len({run_id[:6] for run_id in ids}) == 5


async def test_run_without_any_answer_fails_without_gate(tmp_path: Path) -> None:
    gate = {"scope": "mean", "thresholds": [{"metric": "pass_rate", "min": 0.0}]}
    async with runner(make_settings(tmp_path)) as client:
        spec = spec_for("http://127.0.0.1:9/agent", n=1, k=[1], gate=gate)
        run_id = (await client.post("/runs", json=spec)).json()["id"]
        view = await wait_status(client, run_id, TERMINAL)
        junit = await client.get(f"/runs/{run_id}/junit.xml")
    assert view["status"] == "failed"
    assert view["error"] == NO_ANSWER_ERROR == "no trial produced an answer"
    assert view["gate"] is None
    assert view["score"]["gate"] is None
    assert view["score"]["overall"]["counts"]["errored"] == 4
    assert junit.status_code == 200
    assert b"(gate)" not in junit.content


async def test_run_past_max_run_seconds_fails(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, max_run_seconds=1)
    one_case = [spec_for("x")["cases"][0]]
    with stub(seed=2026, slow_rate=1.0, slow_s=0.4) as url:
        async with runner(settings) as client:
            spec = spec_for(url, cases=one_case, n=20, k=[1], parallelism=1)
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            view = await wait_status(client, run_id, TERMINAL)
            await asyncio.sleep(0.5)
            later = (await client.get(f"/runs/{run_id}")).json()
    assert view["status"] == "failed"
    assert view["error"] == "run exceeded RUNNER_MAX_RUN_SECONDS"
    assert view["gate"] is None
    assert 1 <= view["trials_done"] < 20
    assert later["trials_done"] == view["trials_done"]


async def test_details_are_redacted_and_cut_before_storing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "do-not-store-this-secret"

    async def leaky(*args: Any, **kwargs: Any) -> tuple[bool, str | None]:
        return False, f"saw {secret} in the answer " + "x" * 500

    monkeypatch.setattr(runner_module, "check", leaky)
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_OTHER": secret})
    with stub(seed=2026) as url:
        async with runner(settings) as client:
            spec = spec_for(url, cases=spec_for("x")["cases"][:1], n=1, k=[1])
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            await wait_status(client, run_id, TERMINAL)
            trials = (await client.get(f"/runs/{run_id}/trials")).json()
    detail = trials[0]["detail"]
    assert detail.startswith("saw [redacted] in the answer ")
    assert len(detail) == MAX_DETAIL_CHARS
    stored = b"".join(path.read_bytes() for path in tmp_path.glob("runner.db*"))
    assert secret.encode() not in stored


async def test_secret_values_never_stored(tmp_path: Path) -> None:
    secret = "s3cr3t-value-never-on-disk"
    with stub(seed=2026) as url:
        # Secrets are bound to an origin (host:port) and need opting in to http.
        environ = {
            "RUNNER_SECRET_AGENT_TOKEN": secret,
            "RUNNER_SECRET_AGENT_TOKEN_HOSTS": f"127.0.0.1:{urlsplit(url).port}",
        }
        settings = make_settings(tmp_path, environ=environ, allow_http_secrets=True)
        async with runner(settings) as client:
            spec = spec_for(url, n=2, k=[1])
            spec["target"]["bearer_token_env"] = "RUNNER_SECRET_AGENT_TOKEN"
            created = await client.post("/runs", json=spec)
            assert created.status_code == 202, created.text
            run_id = created.json()["id"]
            view = await wait_status(client, run_id, TERMINAL)
            assert view["status"] == "completed"
            assert secret not in (await client.get(f"/runs/{run_id}")).text
            assert secret not in (await client.get(f"/runs/{run_id}/trials")).text
            assert secret not in (await client.get(f"/runs/{run_id}/junit.xml")).text
    stored = b"".join(path.read_bytes() for path in tmp_path.glob("runner.db*"))
    assert b"RUNNER_SECRET_AGENT_TOKEN" in stored
    assert secret.encode() not in stored


async def test_missing_or_unbound_secret_is_422_with_name_only(tmp_path: Path) -> None:
    secret = "bound-elsewhere-secret-value"
    environ = {
        "RUNNER_SECRET_ELSEWHERE": secret,
        "RUNNER_SECRET_ELSEWHERE_HOSTS": "agent.example.com",
    }
    async with runner(make_settings(tmp_path, environ=environ)) as client:
        missing = spec_for("http://127.0.0.1:9/agent", n=1, k=[1])
        missing["target"]["bearer_token_env"] = "RUNNER_SECRET_MISSING"
        response = await client.post("/runs", json=missing)
        assert response.status_code == 422
        assert response.json() == {
            "detail": "target: environment variable RUNNER_SECRET_MISSING is not set"
        }

        unbound = spec_for("http://127.0.0.1:9/agent", n=1, k=[1])
        unbound["target"]["bearer_token_env"] = "RUNNER_SECRET_ELSEWHERE"
        response = await client.post("/runs", json=unbound)
        assert response.status_code == 422
        assert "RUNNER_SECRET_ELSEWHERE_HOSTS" in response.json()["detail"]
        assert secret not in response.text
        assert (await client.get("/runs")).json() == []


# --- score --------------------------------------------------------------------------------


async def test_score_endpoint_with_the_article_matrix(tmp_path: Path) -> None:
    request: dict[str, Any] = json.loads((EXAMPLES / "matrix.json").read_text())
    request["k"] = [1, 3]
    async with runner(make_settings(tmp_path)) as client:
        response = await client.post("/score", json=request)
        assert response.status_code == 200
        overall = response.json()["overall"]
        bad = await client.post("/score", json={"matrix": {"a": "PXF"}, "k": [1]})
        gate_k = await client.post(
            "/score",
            json={
                "matrix": {"a": "PF"},
                "k": [1],
                "gate": {"thresholds": [{"metric": "pass_at_k", "k": 3, "min": 0.5}]},
            },
        )
    assert round(overall["pass_at_k"]["1"], 3) == 0.550
    assert round(overall["pass_at_k"]["3"], 3) == 0.725
    assert round(overall["pass_hat_k"]["3"], 3) == 0.350
    assert bad.status_code == 422
    assert bad.json()["detail"].startswith("case a: invalid letter 'X'")
    assert gate_k.status_code == 422


async def test_score_endpoint_refuses_numeric_outcomes(tmp_path: Path) -> None:
    # [1] was once read as [true] and passed a gate of pass_rate >= 1.
    request = {
        "matrix": {"a": [1]},
        "k": [1],
        "gate": {"thresholds": [{"metric": "pass_rate", "min": 1}]},
    }
    async with runner(make_settings(tmp_path)) as client:
        response = await client.post("/score", json=request)
    assert response.status_code == 422, response.text


async def test_pass_rate_lower_min_1_is_422(tmp_path: Path) -> None:
    # The spec validator once divided by 1 - min and answered 500.
    gate = {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": 1}]}
    spec = spec_for("http://127.0.0.1:9/agent", gate=gate)
    async with runner(make_settings(tmp_path)) as client:
        response = await client.post("/runs", json=spec)
    assert response.status_code == 422, response.text
    assert "pass_rate_lower >= 1 can never pass" in response.json()["detail"]


# --- queue admission before expensive validation --------------------------------------------


class _CountingValidation:
    """Stands in for runner.validate_for_submit; can hold a submission inside validation."""

    def __init__(self) -> None:
        self.calls = 0
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self.real = runner_module.validate_for_submit

    async def __call__(self, spec: Any, settings: Any, pool: Any) -> None:
        self.calls += 1
        self.entered.set()
        await self.release.wait()
        await self.real(spec, settings, pool)


@pytest.fixture
def validation(monkeypatch: pytest.MonkeyPatch) -> _CountingValidation:
    counting = _CountingValidation()
    monkeypatch.setattr(app_module, "validate_for_submit", counting)
    return counting


def _regex_spec(url: str) -> dict[str, Any]:
    one_case = [spec_for("x")["cases"][0]]
    one_case[0]["checker"] = {"type": "regex", "path": "$.status", "pattern": "^ship"}
    return spec_for(url, cases=one_case, n=1, k=[1], parallelism=1)


async def test_full_queue_answers_429_without_validating(
    tmp_path: Path, validation: _CountingValidation
) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    with stub(seed=2026, slow_rate=1.0, slow_s=0.5) as url:
        async with runner(settings) as client:
            spec = _regex_spec(url)
            assert (await client.post("/runs", json=spec)).status_code == 202
            second = await client.post("/runs", json=spec)
            assert second.status_code == 202
            before = validation.calls
            third = await client.post("/runs", json=spec)
            assert third.status_code == 429
            # Refused before any pattern was compiled.
            assert validation.calls == before
            await wait_status(client, second.json()["id"], TERMINAL)


async def test_submission_in_validation_holds_its_queue_slot(
    tmp_path: Path, validation: _CountingValidation
) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=0)
    with stub(seed=2026) as url:
        async with runner(settings) as client:
            spec = _regex_spec(url)
            validation.release.clear()
            first = asyncio.create_task(client.post("/runs", json=spec))
            await asyncio.wait_for(validation.entered.wait(), 5)
            # The only slot is reserved by the submission being validated.
            second = await asyncio.wait_for(client.post("/runs", json=spec), 5)
            assert second.status_code == 429
            assert validation.calls == 1
            validation.release.set()
            created = await first
            assert created.status_code == 202
            await wait_status(client, created.json()["id"], TERMINAL)


async def test_rejected_or_cancelled_submission_releases_its_slot(
    tmp_path: Path, validation: _CountingValidation
) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=0)
    with stub(seed=2026) as url:
        async with runner(settings) as client:
            bad = _regex_spec(url)
            bad["cases"][0]["checker"]["pattern"] = "(["
            for _ in range(3):
                assert (await client.post("/runs", json=bad)).status_code == 422
            # A submission cancelled during validation gives its slot back too.
            validation.release.clear()
            validation.entered.clear()
            pending = asyncio.create_task(client.post("/runs", json=_regex_spec(url)))
            await asyncio.wait_for(validation.entered.wait(), 5)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            validation.release.set()
            good = await client.post("/runs", json=_regex_spec(url))
            assert good.status_code == 202, good.text
            await wait_status(client, good.json()["id"], TERMINAL)


class _HeldValidation:
    """Stands in for runner.validate_for_submit inside a real server thread.

    Holds the first submission in validation until ``release`` is set and
    records whether that validation was cancelled. Uses threading events:
    the server runs its own event loop in another thread.
    """

    def __init__(self) -> None:
        self.calls = 0
        self.entered = threading.Event()
        self.release = threading.Event()
        self.cancelled = threading.Event()
        self.real = runner_module.validate_for_submit

    async def __call__(self, spec: Any, settings: Any, pool: Any) -> None:
        self.calls += 1
        if self.calls == 1:
            self.entered.set()
            try:
                while not self.release.is_set():
                    await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                self.cancelled.set()
                raise
        await self.real(spec, settings, pool)


def _raw_post(path: str, body: bytes) -> bytes:
    head = (
        f"POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n\r\n"
    )
    return head.encode() + body


async def test_client_that_closes_during_validation_frees_its_slot_and_creates_no_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, http_server: Any
) -> None:
    held = _HeldValidation()
    monkeypatch.setattr(app_module, "validate_for_submit", held)
    # One slot in all: a second submission is admitted only once the first gave it back.
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=0)
    spec = _regex_spec(f"{http_server.base}/echo")
    with serve(create_app(settings)) as served:
        port = urlsplit(served.base).port
        assert port is not None
        # Uvicorn, not the in-process client: the whole request is sent, then
        # the connection is closed while the spec is still being validated.
        with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
            sock.sendall(_raw_post("/runs", json.dumps(spec).encode()))
            assert await asyncio.to_thread(held.entered.wait, 10)
        async with httpx.AsyncClient(base_url=served.base, timeout=10) as client:
            deadline = time.monotonic() + 10
            while True:
                again = await client.post("/runs", json=spec)
                if again.status_code != 429 or time.monotonic() > deadline:
                    break
                await asyncio.sleep(0.05)
            # A submission still held in validation may go on now; a run it
            # creates would show up in the list below.
            held.release.set()
            assert again.status_code == 202, again.text
            run_id = again.json()["id"]
            await wait_status(client, run_id, TERMINAL)
            listed = (await client.get("/runs")).json()
    assert held.cancelled.is_set()
    assert [run["id"] for run in listed] == [run_id]
    # The one trial of the admitted run; the abandoned submission called no target.
    assert len(http_server.requests) == 1
    assert held.calls == 2


async def test_client_gone_after_validation_creates_no_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    validated = asyncio.Event()
    real = runner_module.validate_for_submit

    async def validate(spec: Any, settings: Any, pool: Any) -> None:
        await real(spec, settings, pool)
        validated.set()

    monkeypatch.setattr(app_module, "validate_for_submit", validate)
    app = create_app(make_settings(tmp_path, max_active_runs=1, max_queued_runs=0))

    async def leaves_after_validation(scope: Any, receive: Any, send: Any) -> None:
        # The server reports the disconnect only once validation is done: a
        # receive() waiting during validation never returns, a later one
        # answers "http.disconnect" at once.
        body_read = False

        async def gone_receive() -> dict[str, Any]:
            nonlocal body_read
            if not body_read:
                message: dict[str, Any] = await receive()
                body_read = not message.get("more_body", False)
                return message
            if not validated.is_set():
                await asyncio.Event().wait()
            return {"type": "http.disconnect"}

        await app(scope, gone_receive, send)

    with stub(seed=2026) as url:
        spec = _regex_spec(url)
        async with app.router.lifespan_context(app):
            leaving_transport = httpx.ASGITransport(app=leaves_after_validation)
            async with (
                httpx.AsyncClient(transport=leaving_transport, base_url="http://runner") as leaving,
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://runner"
                ) as client,
            ):
                dropped = await leaving.post("/runs", json=spec)
                assert validated.is_set()
                assert dropped.status_code == 499, dropped.text
                assert (await client.get("/runs")).json() == []
                # The slot is free again.
                admitted = await client.post("/runs", json=spec)
                assert admitted.status_code == 202, admitted.text
                await wait_status(client, admitted.json()["id"], TERMINAL)


async def test_checker_outside_the_secret_origins_is_422(tmp_path: Path) -> None:
    # The runner passes the target to the checker validation (forwarding policy):
    # an HTTP checker on an origin the target's secret is not bound to is refused.
    secret = "forwarding-secret-value-01"
    with stub(seed=2026) as url, stub(seed=1) as other:
        environ = {
            "RUNNER_SECRET_AGENT_TOKEN": secret,
            "RUNNER_SECRET_AGENT_TOKEN_HOSTS": f"127.0.0.1:{urlsplit(url).port}",
        }
        settings = make_settings(tmp_path, environ=environ, allow_http_secrets=True)
        spec = spec_for(url, n=1, k=[1])
        spec["target"]["bearer_token_env"] = "RUNNER_SECRET_AGENT_TOKEN"
        for case in spec["cases"]:
            case["checker"] = {"type": "http", "url": other}
        async with runner(settings) as client:
            response = await client.post("/runs", json=spec)
            listed = (await client.get("/runs")).json()
    assert response.status_code == 422, response.text
    assert response.json()["detail"].startswith("case check_order_status: checker:")
    assert secret not in response.text
    assert listed == []


# --- runs stored by an earlier release ------------------------------------------------------

# Accepted by 0.1.1 with n=1 (its closed-form bound met the tolerance); an all-pass
# run with n=1 scores a lower bound below it, so admission now refuses it.
EARLIER_RELEASE_MIN = 0.20654931437823754
# The best bound at n=1 is the same on every platform (Z95 is a literal).
UNREACHABLE_AT_N1 = "cannot pass with n=1 (best 0.20654931437723745); it needs n >= 2"


def _one_case_spec(url: str, **overrides: Any) -> dict[str, Any]:
    return spec_for(url, cases=spec_for("x")["cases"][:1], **overrides)


def _stored_spec_json(spec: dict[str, Any], minimum: float | None = None) -> str:
    """The spec JSON as 0.1.1 stored it: its validated model dumped, without today's rules.

    With ``minimum``, the first gate threshold gets that minimum after validation.
    """
    data = RunSpec.model_validate(spec).model_dump(mode="json")
    if minimum is not None:
        data["gate"]["thresholds"][0]["min"] = minimum
    return json.dumps(data, separators=(",", ":"))


def _store_run(
    settings: Settings,
    spec_json: str,
    trials: list[tuple[str, int, Outcome, str | None]],
    status: RunStatus = RunStatus.COMPLETED,
    gate: Any = None,
    error: str | None = None,
) -> str:
    """Write a run and its trials straight into the database, as an earlier release did."""
    run_id = "e" * 32
    store = Store(settings.db_path)
    store.open()
    try:
        store.create_run_sync(run_id, "earlier", spec_json, len(trials), utc_now())
        for case_id, trial, outcome, detail in trials:
            store.add_trial_sync(run_id, case_id, trial, outcome, detail, 5)
        store.set_status_sync(run_id, status, error, gate)
    finally:
        store.close()
    return run_id


async def test_a_run_stored_with_a_spec_admission_now_refuses_stays_readable(
    tmp_path: Path,
) -> None:
    gate = {
        "scope": "every_case",
        "thresholds": [{"metric": "pass_rate_lower", "min": 0.2}],
    }
    spec = _one_case_spec("http://127.0.0.1:9/agent", n=1, k=[1], gate=gate)
    settings = make_settings(tmp_path)
    case_id = spec["cases"][0]["id"]
    run_id = _store_run(
        settings,
        _stored_spec_json(spec, EARLIER_RELEASE_MIN),
        [(case_id, 0, Outcome.PASSED, None)],
        gate="fail",
    )
    async with runner(settings) as client:
        view = await client.get(f"/runs/{run_id}")
        trials = await client.get(f"/runs/{run_id}/trials")
        junit_cases = await client.get(f"/runs/{run_id}/junit.xml")
        junit_trials = await client.get(f"/runs/{run_id}/junit.xml?layout=trials")
        listed = (await client.get("/runs")).json()
        # The same spec submitted now is refused by the admission rule.
        spec["gate"]["thresholds"][0]["min"] = EARLIER_RELEASE_MIN
        submitted = await client.post("/runs", json=spec)
        after = (await client.get("/runs")).json()
    assert view.status_code == 200, view.text
    body = view.json()
    assert body["status"] == "completed"
    assert body["gate"] == "fail"
    assert listed[0]["gate"] == "fail"
    checks = body["score"]["gate"]["checks"]
    assert [check["ok"] for check in checks] == [False]
    assert checks[0]["min"] == EARLIER_RELEASE_MIN
    assert trials.status_code == 200, trials.text
    assert [row["outcome"] for row in trials.json()] == ["passed"]
    for junit in (junit_cases, junit_trials):
        assert junit.status_code == 200, junit.text
        root = ET.fromstring(junit.content)  # noqa: S314 (own serializer)
        assert root.find("./testsuite[@name='(gate)']/testcase/failure") is not None
    assert submitted.status_code == 422, submitted.text
    assert UNREACHABLE_AT_N1 in submitted.json()["detail"]
    with pytest.raises(ValidationError) as refused:
        RunSpec.model_validate(spec)
    assert submitted.json()["detail"] == refused.value.errors()[0]["msg"]
    assert after == listed


async def test_details_stored_by_an_earlier_release_are_masked_when_read(
    tmp_path: Path,
) -> None:
    # 0.1.1 replaced the configured value "redacted" with the marker
    # "[redacted]", which still shows it.
    secret = "redacted"
    stored = "x [redacted] y"
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    spec = _one_case_spec("http://127.0.0.1:9/agent", n=2, k=[1])
    case_id = spec["cases"][0]["id"]
    run_id = _store_run(
        settings,
        _stored_spec_json(spec),
        [(case_id, 0, Outcome.FAILED, stored), (case_id, 1, Outcome.ERRORED, stored)],
    )
    async with runner(settings) as client:
        trials = await client.get(f"/runs/{run_id}/trials")
        view = await client.get(f"/runs/{run_id}")
        junit = await client.get(f"/runs/{run_id}/junit.xml?layout=trials")
    assert trials.status_code == 200, trials.text
    details = [row["detail"] for row in trials.json()]
    shown = details[0]
    assert shown != stored
    assert secret not in shown
    assert details == [shown, shown]
    assert len(shown) <= MAX_DETAIL_CHARS
    assert view.status_code == 200, view.text
    assert junit.status_code == 200, junit.text
    root = ET.fromstring(junit.content)  # noqa: S314 (own serializer)
    messages = [
        element.attrib["message"]
        for element in root.iter()
        if element.tag in ("failure", "error") and "message" in element.attrib
    ]
    assert messages == [shown, shown]
    for response in (trials, view, junit):
        assert secret not in response.text


async def test_a_stored_run_error_is_masked_when_read(tmp_path: Path) -> None:
    # A configured value that also occurs in a stored run error never leaves
    # the service with it.
    secret = "server restart"
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    spec = _one_case_spec("http://127.0.0.1:9/agent", n=1, k=[1])
    case_id = spec["cases"][0]["id"]
    run_id = _store_run(
        settings,
        _stored_spec_json(spec),
        [(case_id, 0, Outcome.PASSED, None)],
        status=RunStatus.FAILED,
        error="interrupted by a server restart",
    )
    async with runner(settings) as client:
        view = await client.get(f"/runs/{run_id}")
        junit = await client.get(f"/runs/{run_id}/junit.xml")
    assert view.status_code == 200, view.text
    assert view.json()["error"] == "interrupted by a [redacted]"
    assert junit.status_code == 200, junit.text
    root = ET.fromstring(junit.content)  # noqa: S314 (own serializer)
    run_error = root.find("./testsuite[@name='(run)']/testcase/error")
    assert run_error is not None
    assert run_error.attrib["message"] == "run failed: interrupted by a [redacted]"
    for response in (view, junit):
        assert secret not in response.text


async def test_junit_masks_a_value_that_xml_cleaning_would_complete(tmp_path: Path) -> None:
    # XML 1.0 does not allow U+000B, so the report writes "?" in its place;
    # the masking sees the text as written.
    secret = "key?part"
    stored = "saw key\x0bpart in the answer"
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    spec = _one_case_spec("http://127.0.0.1:9/agent", n=1, k=[1])
    case_id = spec["cases"][0]["id"]
    run_id = _store_run(settings, _stored_spec_json(spec), [(case_id, 0, Outcome.FAILED, stored)])
    async with runner(settings) as client:
        junit = await client.get(f"/runs/{run_id}/junit.xml?layout=trials")
    assert junit.status_code == 200, junit.text
    root = ET.fromstring(junit.content)  # noqa: S314 (own serializer)
    failure = root.find(f"./testsuite[@name='{case_id}']/testcase/failure")
    assert failure is not None
    assert failure.attrib["message"] == "saw [redacted] in the answer"
    assert secret not in junit.text


# The same stored text, with a configured value that holds the character XML
# does not allow (U+000B, written as "?") or with one that the written "?"
# completes. Neither may leave a part of the value in the report.
SPLIT_STORED = "orchid\x0bmaple"
SPLIT_SECRETS = {"in the stored text": "orchid\x0bmaple", "in the written text": "orchid?maple"}


def _report_messages(content: bytes) -> dict[str, str]:
    root = ET.fromstring(content)  # noqa: S314 (own serializer)
    messages: dict[str, str] = {}
    for suite in root.iter("testsuite"):
        for testcase in suite.iter("testcase"):
            for element in testcase:
                if element.tag in ("failure", "error"):
                    key = f"{suite.attrib['name']}/{testcase.attrib['name']}"
                    messages[key] = element.attrib["message"]
    return messages


@pytest.mark.parametrize("layout", ["cases", "trials"])
@pytest.mark.parametrize("secret", SPLIT_SECRETS.values(), ids=SPLIT_SECRETS.keys())
async def test_junit_masks_a_value_on_either_side_of_xml_cleaning(
    tmp_path: Path, layout: str, secret: str
) -> None:
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    spec = _one_case_spec("http://127.0.0.1:9/agent", n=2, k=[1])
    case_id = spec["cases"][0]["id"]
    run_id = _store_run(
        settings,
        _stored_spec_json(spec),
        [
            (case_id, 0, Outcome.FAILED, f"saw {SPLIT_STORED} here"),
            (case_id, 1, Outcome.ERRORED, f"{SPLIT_STORED}"),
        ],
        status=RunStatus.FAILED,
        error=f"stopped at {SPLIT_STORED}",
    )
    async with runner(settings) as client:
        view = await client.get(f"/runs/{run_id}")
        junit = await client.get(f"/runs/{run_id}/junit.xml?layout={layout}")
    assert view.status_code == 200, view.text
    assert secret not in view.json()["error"]
    assert junit.status_code == 200, junit.text
    expected = {"(run)/status": "run failed: stopped at [redacted]"}
    if layout == "trials":
        expected[f"{case_id}/trial-0"] = "saw [redacted] here"
        expected[f"{case_id}/trial-1"] = "[redacted]"
    assert _report_messages(junit.content) == expected
    for part in ("orchid", "maple"):
        assert part not in junit.text


@pytest.mark.parametrize("secret", SPLIT_SECRETS.values(), ids=SPLIT_SECRETS.keys())
async def test_junit_masks_a_split_value_before_the_run_error_is_cut(
    tmp_path: Path, secret: str
) -> None:
    # The value straddles the cut at MAX_DETAIL_CHARS: it is masked whole first.
    lead = "x" * (MAX_DETAIL_CHARS - len("run failed: ") - 8)
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    spec = _one_case_spec("http://127.0.0.1:9/agent", n=1, k=[1])
    case_id = spec["cases"][0]["id"]
    run_id = _store_run(
        settings,
        _stored_spec_json(spec),
        [(case_id, 0, Outcome.PASSED, None)],
        status=RunStatus.FAILED,
        error=f"{lead} {SPLIT_STORED} and more",
    )
    async with runner(settings) as client:
        junit = await client.get(f"/runs/{run_id}/junit.xml")
    assert junit.status_code == 200, junit.text
    message = _report_messages(junit.content)["(run)/status"]
    assert message == f"run failed: {lead} [redacted] and more"[:MAX_DETAIL_CHARS]
    for part in ("orchid", "maple"):
        assert part not in junit.text


async def test_junit_masks_values_that_overlap_across_xml_cleaning(tmp_path: Path) -> None:
    # "maple\x0bfern" occurs only in the stored text, "oak?maple" only in the
    # written one; together they cover the whole stored value.
    environ = {"RUNNER_SECRET_A": "maple\x0bfern", "RUNNER_SECRET_B": "oak?maple"}
    stored = "oak\x0bmaple\x0bfern"
    settings = make_settings(tmp_path, environ=environ)
    spec = _one_case_spec("http://127.0.0.1:9/agent", n=1, k=[1])
    case_id = spec["cases"][0]["id"]
    run_id = _store_run(
        settings,
        _stored_spec_json(spec),
        [(case_id, 0, Outcome.FAILED, f"saw {stored} here")],
        status=RunStatus.FAILED,
        error=f"stopped at {stored}",
    )
    async with runner(settings) as client:
        cases = await client.get(f"/runs/{run_id}/junit.xml")
        trials = await client.get(f"/runs/{run_id}/junit.xml?layout=trials")
    assert cases.status_code == 200, cases.text
    assert trials.status_code == 200, trials.text
    assert _report_messages(cases.content) == {"(run)/status": "run failed: stopped at [redacted]"}
    assert _report_messages(trials.content) == {
        f"{case_id}/trial-0": "saw [redacted] here",
        "(run)/status": "run failed: stopped at [redacted]",
    }
    for report in (cases, trials):
        for part in ("oak", "maple", "fern"):
            assert part not in report.text
