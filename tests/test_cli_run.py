"""CLI run against a real runner server, or in local mode, and a real stub agent on OS-picked
ports; poll retries, signals, overrides and the serve anonymous rule."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import gzip
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import tomllib
import tracemalloc
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from fastapi import FastAPI, Response
from servers import make_settings, serve, spec_for, stub

from reliability_runner import cli, runner, store
from reliability_runner.app import create_app
from reliability_runner.cli import main
from reliability_runner.matrix import score_request
from reliability_runner.models import RunSpec, ScoreRequest

TOKEN = "cli-token-0123456789abcdef"
EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


@pytest.fixture
def stub_url() -> Iterator[str]:
    with stub(seed=2026) as url:
        yield url


@pytest.fixture
def server(tmp_path: Path) -> Iterator[str]:
    with serve(create_app(make_settings(tmp_path))) as served:
        yield served.base


def _example(name: str, url: str, tmp_path: Path) -> str:
    spec: dict[str, Any] = json.loads((EXAMPLES / name).read_text())
    spec["target"]["url"] = url
    path = tmp_path / name
    path.write_text(json.dumps(spec))
    return str(path)


def test_passing_gate_exits_0_and_writes_junit(
    stub_url: str, server: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    spec = _example("local.json", stub_url, tmp_path)
    out = tmp_path / "report.xml"
    code = main(["run", spec, "--server", server, "--poll", "0.05", "--junit", str(out)])
    captured = capsys.readouterr()
    assert code == 0, captured.err
    assert "completed, 40/40 trials" in captured.out
    assert "gate (mean): pass" in captured.out
    assert "cancel_order" in captured.out
    # Default layout: one test per case plus the two gate checks, no failures.
    root = ET.parse(out).getroot()  # noqa: S314 (output of our own serializer)
    assert root.get("tests") == "6"
    assert root.get("failures") == "0"
    # Failure details after the table, from GET /runs/{id}/trials.
    assert "failure details (up to 3 distinct per case):" in captured.out
    assert "  cancel_order: failed: value differs (2 trials: 0, 7)" in captured.out
    assert "check_order_status:" not in captured.out.split("failure details")[1]

    by_trial = tmp_path / "trials.xml"
    layout = ["--junit-layout", "trials"]
    code = main(
        ["run", spec, "--server", server, "--poll", "0.05", "--junit", str(by_trial), *layout]
    )
    assert code == 0
    root = ET.parse(by_trial).getroot()  # noqa: S314 (output of our own serializer)
    assert root.get("tests") == "42"
    assert root.get("failures") == "18"


def test_failing_gate_exits_1(
    stub_url: str, server: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    spec = _example("local-strict.json", stub_url, tmp_path)
    code = main(["run", spec, "--server", server, "--poll", "0.05"])
    captured = capsys.readouterr()
    assert code == 1, captured.err
    assert "FAIL  cancel_order: pass_hat_k[k=3] = 0.467 (min 0.9)" in captured.out
    assert "gate (every_case): fail" in captured.out


def test_json_output(
    stub_url: str, server: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    spec = _example("local.json", stub_url, tmp_path)
    code = main(["run", spec, "--server", server, "--poll", "0.05", "--json"])
    view = json.loads(capsys.readouterr().out)
    assert code == 0
    assert view["status"] == "completed"
    assert view["gate"] == "pass"


def test_no_gate_exits_0(
    stub_url: str, server: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for(stub_url, n=2, k=[1])))
    assert main(["run", str(path), "--server", server, "--poll", "0.05"]) == 0


def test_invalid_spec_exits_2_with_server_message(
    server: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    spec = spec_for("http://127.0.0.1:9/agent")
    spec["target"] = {"type": "command", "argv": ["/bin/echo"]}
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec))
    code = main(["run", str(path), "--server", server])
    err = capsys.readouterr().err
    assert code == 2
    assert "422" in err
    assert "command targets are disabled on this server" in err


def test_wait_timeout_cancels_and_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with (
        stub(seed=2026, slow_rate=1.0, slow_s=0.5) as url,
        serve(create_app(make_settings(tmp_path))) as served,
    ):
        path = tmp_path / "spec.json"
        path.write_text(json.dumps(spec_for(url, n=4, k=[1], parallelism=1)))
        code = main(
            ["run", str(path), "--server", served.base, "--poll", "0.05", "--wait-timeout", "0.3"]
        )
        err = capsys.readouterr().err
        run_id = err.split("run ", 1)[1].split(" ", 1)[0]
        status = _wait_terminal(served.base, run_id)
    assert code == 2
    assert "did not finish within 0.3 s; cancel was sent" in err
    assert status == "cancelled"


def test_ctrl_c_cancels_and_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupt(seconds: float) -> None:
        raise KeyboardInterrupt

    with (
        stub(seed=2026, slow_rate=1.0, slow_s=0.5) as url,
        serve(create_app(make_settings(tmp_path))) as served,
    ):
        path = tmp_path / "spec.json"
        path.write_text(json.dumps(spec_for(url, n=4, k=[1], parallelism=1)))
        monkeypatch.setattr(cli.time, "sleep", interrupt)
        code = main(["run", str(path), "--server", served.base])
        monkeypatch.undo()
        err = capsys.readouterr().err
        run_id = err.split("run ", 1)[1].split(" ", 1)[0]
        status = _wait_terminal(served.base, run_id)
    assert code == 2
    assert "interrupted, cancel sent" in err
    assert status == "cancelled"


def test_cancelled_run_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    view = {"id": "abc", "status": "cancelled", "error": None, "gate": None}
    assert cli._run_exit_code(view) == 2
    failed = {"id": "abc", "status": "failed", "error": "interrupted by a server restart"}
    assert cli._run_exit_code(failed) == 2
    assert "interrupted by a server restart" in capsys.readouterr().err


def test_token_from_env(
    stub_url: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _example("local.json", stub_url, tmp_path)
    with serve(create_app(make_settings(tmp_path, api_token=TOKEN))) as served:
        monkeypatch.delenv("RUNNER_API_TOKEN", raising=False)
        code = main(["run", spec, "--server", served.base, "--poll", "0.05"])
        err = capsys.readouterr().err
        assert code == 2
        assert "401" in err

        monkeypatch.setenv("MY_RUNNER_TOKEN", "wrong-token-but-long-enough")
        code = main(["run", spec, "--server", served.base, "--token-env", "MY_RUNNER_TOKEN"])
        err = capsys.readouterr().err
        assert code == 2
        assert "wrong-token-but-long-enough" not in err

        monkeypatch.setenv("RUNNER_API_TOKEN", TOKEN)
        code = main(["run", spec, "--server", served.base, "--poll", "0.05"])
        captured = capsys.readouterr()
        assert code == 0
        assert TOKEN not in captured.out + captured.err


def test_unreachable_server_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for("http://127.0.0.1:9/agent")))
    code = main(["run", str(path), "--server", "http://127.0.0.1:9"])
    assert code == 2
    assert "cannot reach the server" in capsys.readouterr().err


def test_bad_arguments_exit_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run", str(tmp_path / "missing.json"), "--server", "http://127.0.0.1:9"]) == 2
    assert "cannot read run spec" in capsys.readouterr().err
    path = tmp_path / "spec.json"
    path.write_text("{}")
    assert main(["run", str(path), "--server", "ftp://x"]) == 2
    assert main(["run", str(path), "--server", "http://x", "--poll", "0"]) == 2
    assert main(["serve", "--port", "70000"]) == 2


def test_serve_refuses_bad_settings(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RUNNER_API_TOKEN", "short")
    assert main(["serve"]) == 2
    assert "RUNNER_API_TOKEN must be at least 16 characters" in capsys.readouterr().err


# --- SIGTERM and poll retries -------------------------------------------------------------


def test_sigterm_cancels_and_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def terminate(seconds: float) -> None:
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.5)  # the handler raises before this returns

    before = signal.getsignal(signal.SIGTERM)
    with (
        stub(seed=2026, slow_rate=1.0, slow_s=0.5) as url,
        serve(create_app(make_settings(tmp_path))) as served,
    ):
        path = tmp_path / "spec.json"
        path.write_text(json.dumps(spec_for(url, n=4, k=[1], parallelism=1)))
        monkeypatch.setattr(cli.time, "sleep", terminate)
        code = main(["run", str(path), "--server", served.base])
        monkeypatch.undo()
        err = capsys.readouterr().err
        run_id = err.split("run ", 1)[1].split(" ", 1)[0]
        status = _wait_terminal(served.base, run_id)
    assert code == 2
    assert "interrupted, cancel sent" in err
    assert status == "cancelled"
    # The previous SIGTERM handler is back.
    assert signal.getsignal(signal.SIGTERM) == before


def _mock_client(answers: list[httpx.Response], seen: list[str]) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(f"{request.method} {request.url.path}")
        if request.method == "POST":
            return httpx.Response(202, json={"status": "cancelling"})
        answer = answers.pop(0) if answers else httpx.Response(503)
        if answer.status_code == 599:
            raise httpx.ConnectError("refused", request=request)
        return answer

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://runner")


def test_poll_retries_with_backoff_then_succeeds(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    pauses: list[float] = []
    monkeypatch.setattr(cli.time, "sleep", pauses.append)
    done = {"id": "abc", "status": "completed", "trials_done": 1, "trials_total": 1}
    answers = [httpx.Response(503), httpx.Response(599), httpx.Response(429)]
    answers.append(httpx.Response(200, json=done))
    seen: list[str] = []
    with _mock_client(answers, seen) as client:
        view = cli._wait_for_run(client, "abc", 0.5, 60)
    assert view["status"] == "completed"
    assert pauses == [1.0, 2.0, 4.0]
    assert "POST /runs/abc/cancel" not in seen
    assert capsys.readouterr().err.count("poll failed") == 3


def test_five_failed_polls_cancel_and_exit_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    pauses: list[float] = []
    monkeypatch.setattr(cli.time, "sleep", pauses.append)
    seen: list[str] = []
    with _mock_client([], seen) as client, pytest.raises(cli.CliError) as raised:
        cli._wait_for_run(client, "abc", 1.0, 60)
    assert "5 polls in a row failed (last: HTTP 503); cancel was sent" in str(raised.value)
    assert seen == ["GET /runs/abc"] * 5 + ["POST /runs/abc/cancel"]
    assert pauses == [2.0, 4.0, 8.0, 10.0]


def test_permanent_poll_error_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: None)
    seen: list[str] = []
    answers = [httpx.Response(404, json={"detail": "run not found"})]
    with _mock_client(answers, seen) as client, pytest.raises(cli.CliError, match="404"):
        cli._wait_for_run(client, "abc", 1.0, 60)
    # Not retried; the run's state is unknown, so one cancel follows.
    assert seen == ["GET /runs/abc", "POST /runs/abc/cancel"]


def test_failure_details_lines() -> None:
    trials = [
        {"case_id": "a", "trial": 0, "outcome": "passed", "detail": None},
        {"case_id": "a", "trial": 1, "outcome": "failed", "detail": "value differs"},
        {"case_id": "a", "trial": 2, "outcome": "errored", "detail": "HTTP 500"},
        {"case_id": "a", "trial": 3, "outcome": "failed", "detail": "value differs"},
        {"case_id": "a", "trial": 4, "outcome": "timed_out", "detail": "timed out after 1 s"},
        {"case_id": "a", "trial": 5, "outcome": "errored", "detail": "HTTP 502"},
        {"case_id": "b", "trial": 0, "outcome": "errored", "detail": None},
    ]
    assert cli.failure_details(trials) == [
        "  a: failed: value differs (2 trials: 1, 3)",
        "  a: errored: HTTP 500 (1 trial: 2)",
        "  a: timed_out: timed out after 1 s (1 trial: 4)",
        "  a: and 1 more distinct details",
        "  b: errored (1 trial: 0)",
    ]
    assert cli.failure_details(trials[:1]) == []


# --- overrides ------------------------------------------------------------------------


def test_overrides_gate_n_and_target_url(
    stub_url: str, server: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    strict = tmp_path / "gate.json"
    strict.write_text(
        json.dumps({"gate": json.loads((EXAMPLES / "local-strict.json").read_text())["gate"]})
    )
    spec = str(EXAMPLES / "local.json")
    common = ["--server", server, "--poll", "0.05", "--target-url", stub_url]
    code = main(["run", spec, *common, "--n", "5", "--gate", str(strict)])
    captured = capsys.readouterr()
    assert code == 1, captured.err
    assert "completed, 20/20 trials" in captured.out
    assert "gate (every_case): fail" in captured.out

    bare = tmp_path / "bare.json"
    bare.write_text(json.dumps({"thresholds": [{"metric": "pass_rate", "min": 0.1}]}))
    assert main(["run", spec, *common, "--n", "5", "--gate", str(bare)]) == 0
    capsys.readouterr()

    # The gate of another spec file.
    other = str(EXAMPLES / "local-strict.json")
    assert main(["run", spec, *common, "--n", "5", "--gate", other]) == 1
    assert "gate (every_case): fail" in capsys.readouterr().out

    bad = tmp_path / "bad-gate.json"
    bad.write_text(json.dumps({"thresholds": []}))
    assert main(["run", spec, *common, "--gate", str(bad)]) == 2
    assert "invalid gate" in capsys.readouterr().err

    command = tmp_path / "command.json"
    command.write_text(
        json.dumps(spec_for("x") | {"target": {"type": "command", "argv": ["/bin/echo"]}})
    )
    assert main(["run", str(command), *common]) == 2
    assert "--target-url works with HTTP targets only" in capsys.readouterr().err
    assert main(["run", spec, *common, "--n", "0"]) == 2


# --- local mode -----------------------------------------------------------------------


@pytest.fixture
def local_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("RUNNER_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RUNNER_ALLOW_PRIVATE_NETWORKS", "true")
    monkeypatch.setenv("RUNNER_EVAL_WORKERS", "1")


@pytest.mark.usefixtures("local_env")
def test_local_mode_passing_and_failing_gate(
    stub_url: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "local.xml"
    spec = str(EXAMPLES / "local.json")
    args = ["--target-url", stub_url, "--poll", "0.05"]
    code = main(["run", spec, *args, "--junit", str(out), "--junit-layout", "trials"])
    captured = capsys.readouterr()
    assert code == 0, captured.err
    assert "started in this process (local mode)" in captured.err
    assert "completed, 40/40 trials" in captured.out
    assert "gate (mean): pass" in captured.out
    assert "  cancel_order: failed: value differs (2 trials: 0, 7)" in captured.out
    root = ET.parse(out).getroot()  # noqa: S314 (output of our own serializer)
    assert root.get("tests") == "42"
    assert root.get("failures") == "18"
    assert not list(tmp_path.glob("*.db*"))

    code = main(["run", str(EXAMPLES / "local-strict.json"), *args])
    captured = capsys.readouterr()
    assert code == 1, captured.err
    assert "FAIL  cancel_order: pass_hat_k[k=3] = 0.467 (min 0.9)" in captured.out


@pytest.mark.usefixtures("local_env")
def test_local_mode_uses_server_checks_and_settings(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    spec = str(EXAMPLES / "local.json")
    # A short token would stop the server; local mode does not read it.
    monkeypatch.setenv("RUNNER_API_TOKEN", "short")
    monkeypatch.setenv("RUNNER_ALLOW_PRIVATE_NETWORKS", "false")
    assert main(["run", spec]) == 2
    err = capsys.readouterr().err
    assert "invalid run spec: target:" in err
    assert "RUNNER_API_TOKEN" not in err

    command = tmp_path / "command.json"
    command.write_text(
        json.dumps(
            spec_for("x", n=1, k=[1]) | {"target": {"type": "command", "argv": ["/bin/echo"]}}
        )
    )
    assert main(["run", str(command)]) == 2
    assert "command targets are disabled on this server" in capsys.readouterr().err

    monkeypatch.setenv("RUNNER_EVAL_WORKERS", "0")
    assert main(["run", spec]) == 2
    assert "RUNNER_EVAL_WORKERS must be between" in capsys.readouterr().err


@pytest.mark.usefixtures("local_env")
def test_local_mode_without_answers_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    spec = str(EXAMPLES / "local.json")
    code = main(["run", spec, "--target-url", "http://127.0.0.1:9/agent", "--n", "5"])
    captured = capsys.readouterr()
    assert code == 2
    assert "failed: no trial produced an answer" in captured.err
    assert "errored: " in captured.out


@pytest.mark.usefixtures("local_env")
def test_local_mode_sigterm_cancels_and_exits_2(tmp_path: Path) -> None:
    program = Path(sys.executable).parent / "reliability-runner"
    with stub(seed=2026, slow_rate=1.0, slow_s=0.5) as url:
        path = tmp_path / "spec.json"
        path.write_text(json.dumps(spec_for(url, n=20, k=[1], parallelism=1)))
        process = subprocess.Popen(
            [str(program), "run", str(path), "--poll", "0.05"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert process.stderr is not None
            for line in process.stderr:
                if line.startswith("running: 1/"):
                    break
            process.send_signal(signal.SIGTERM)
            _, rest = process.communicate(timeout=20)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    assert process.returncode == 2
    assert "interrupted, cancel sent for run" in rest


# --- serve ----------------------------------------------------------------------------


def test_serve_anonymous_rule(capsys: pytest.CaptureFixture[str]) -> None:
    for host in ("127.0.0.1", "::1", "localhost", "127.0.0.2"):
        settings = cli.serve_settings(host, {})
        assert settings.allow_anonymous is True
        assert "serving without a token" in capsys.readouterr().err
    for host in ("0.0.0.0", "192.168.1.10", "example.com"):  # noqa: S104 (a test value)
        with pytest.raises(cli.CliError, match="not a loopback address"):
            cli.serve_settings(host, {})
    allowed = cli.serve_settings("0.0.0.0", {"RUNNER_ALLOW_ANONYMOUS": "true"})  # noqa: S104
    assert allowed.allow_anonymous is True
    with_token = cli.serve_settings("0.0.0.0", {"RUNNER_API_TOKEN": TOKEN})  # noqa: S104
    assert with_token.allow_anonymous is False
    assert capsys.readouterr().err == ""


def _wait_terminal(base: str, run_id: str) -> str:
    import time

    deadline = time.monotonic() + 10
    while True:
        status = str(httpx.get(f"{base}/runs/{run_id}").json()["status"])
        if status in {"completed", "cancelled", "failed"} or time.monotonic() > deadline:
            return status
        time.sleep(0.05)


@pytest.mark.usefixtures("local_env")
def test_local_mode_pass_rate_lower_min_1_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # A pass_rate_lower minimum of 1 once raised ZeroDivisionError out of main().
    gate = {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": 1}]}
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for("http://127.0.0.1:9/agent", gate=gate)))
    assert main(["run", str(path)]) == 2
    assert "pass_rate_lower >= 1 can never pass" in capsys.readouterr().err


# --- a malformed API token never reaches stderr ---------------------------------------------

SYNTHETIC_SECRET = "synthetic-secret-value-4711"


@pytest.mark.parametrize(
    "token",
    [
        f"{SYNTHETIC_SECRET}\n",
        f"{SYNTHETIC_SECRET}\r\nX-Injected: 1",
        f"{SYNTHETIC_SECRET} trailing",
        f"\t{SYNTHETIC_SECRET}",
        f"{SYNTHETIC_SECRET}\x7f",
        f"{SYNTHETIC_SECRET}\x1b[2J",
        f"{SYNTHETIC_SECRET}é",
    ],
)
def test_malformed_token_is_refused_without_echo(
    token: str,
    server: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for("http://127.0.0.1:9/agent", n=1, k=[1])))
    monkeypatch.setenv("RUNNER_API_TOKEN", token)
    code = main(["run", str(path), "--server", server])
    captured = capsys.readouterr()
    assert code == 2
    assert SYNTHETIC_SECRET not in captured.err + captured.out
    assert "RUNNER_API_TOKEN" in captured.err


def test_transport_error_text_is_not_printed(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # A transport exception may quote request headers; only its class name is shown.
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.LocalProtocolError(f"Illegal header value b'Bearer {SYNTHETIC_SECRET}'")

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://runner")
    with client, pytest.raises(cli.CliError) as raised:
        cli._call(client, "POST", "/runs", 202, b"{}")
    assert SYNTHETIC_SECRET not in str(raised.value)
    assert "LocalProtocolError" in str(raised.value)


# --- the terminal view must match the submitted spec ----------------------------------------


def _fake_runner(view: dict[str, Any]) -> FastAPI:
    """A server that accepts any run and answers ``view`` for it, with no trials."""
    app = FastAPI()

    @app.post("/runs", status_code=202)
    async def submit() -> dict[str, Any]:
        return {"id": view["id"], "status": "queued"}

    @app.get("/runs/{run_id}")
    async def get_run(run_id: str) -> dict[str, Any]:
        return view

    @app.get("/runs/{run_id}/trials")
    async def get_trials(run_id: str) -> list[Any]:
        return []

    return app


# Short poll and deadline: a view that never turns terminal must not stall the test.
_FAKE_ARGS = ["--poll", "0.05", "--wait-timeout", "5", "--server"]


def _gated_view(**changes: Any) -> dict[str, Any]:
    gate = {"thresholds": [{"metric": "pass_rate", "min": 0.9}]}
    request = ScoreRequest.model_validate({"matrix": {"a": "PF"}, "k": [1], "gate": gate})
    score = score_request(request).model_dump(mode="json")
    view: dict[str, Any] = {
        "id": "f" * 32,
        "name": "test",
        "status": "completed",
        "created_at": "2026-11-29T00:00:00Z",
        "updated_at": "2026-11-29T00:00:01Z",
        "error": None,
        "trials_total": 2,
        "trials_done": 2,
        "score": score,
        "gate": "fail",
    }
    view.update(changes)
    return view


def _one_case_spec(tmp_path: Path, gated: bool) -> str:
    spec = spec_for("http://127.0.0.1:9/agent", n=2, k=[1])
    spec["cases"] = [{"id": "a", "input": {}, "checker": {"type": "equals", "value": 1}}]
    if gated:
        spec["gate"] = {"thresholds": [{"metric": "pass_rate", "min": 0.9}]}
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec))
    return str(path)


@pytest.mark.parametrize(
    "changes",
    [
        {"gate": None},
        {"gate": "maybe"},
        {"gate": "pass"},
        {"score": None},
        {"trials_done": 1},
        {"status": "finished"},
    ],
    ids=["null", "unknown", "contradicts-score", "no-score", "trials-missing", "status"],
)
def test_inconsistent_gated_view_exits_2(
    changes: dict[str, Any], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = _gated_view(**changes)
    with serve(_fake_runner(view)) as served:
        code = main(["run", _one_case_spec(tmp_path, True), *_FAKE_ARGS, served.base])
    assert code == 2, capsys.readouterr()


def test_missing_verdict_on_gated_view_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = _gated_view()
    del view["gate"]
    with serve(_fake_runner(view)) as served:
        code = main(["run", _one_case_spec(tmp_path, True), *_FAKE_ARGS, served.base])
    assert code == 2, capsys.readouterr()


def test_verdict_without_submitted_gate_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with serve(_fake_runner(_gated_view())) as served:
        code = main(["run", _one_case_spec(tmp_path, False), *_FAKE_ARGS, served.base])
    assert code == 2, capsys.readouterr()


def test_consistent_gated_view_exits_1(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with serve(_fake_runner(_gated_view())) as served:
        code = main(["run", _one_case_spec(tmp_path, True), *_FAKE_ARGS, served.base])
    assert code == 1, capsys.readouterr()


# --- --wait-timeout is a wall-clock deadline -------------------------------------------------


class _FakeClock:
    """Replaces time.monotonic and time.sleep in the CLI: sleeping advances the clock."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.pauses: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.pauses.append(seconds)
        self.now += max(seconds, 0.0)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _FakeClock:
    fake = _FakeClock()
    monkeypatch.setattr(cli.time, "monotonic", fake.monotonic)
    monkeypatch.setattr(cli.time, "sleep", fake.sleep)
    return fake


RUNNING = {"status": "running", "trials_done": 0, "trials_total": 1}
DONE = {"id": "abc", "status": "completed", "trials_done": 1, "trials_total": 1}


def test_long_poll_interval_does_not_outlive_the_deadline(clock: _FakeClock) -> None:
    # A 1 s timeout, a 60 s poll interval and completion at 60 s.
    seen: list[str] = []
    answers = [httpx.Response(200, json=RUNNING), httpx.Response(200, json=DONE)]
    with _mock_client(answers, seen) as client, pytest.raises(cli.CliError) as raised:
        cli._wait_for_run(client, "abc", 60.0, 1.0)
    assert "did not finish within 1 s; cancel was sent" in str(raised.value)
    assert clock.pauses == [1.0]
    assert seen == ["GET /runs/abc", "POST /runs/abc/cancel"]


def test_poll_retries_stop_at_the_deadline(clock: _FakeClock) -> None:
    seen: list[str] = []
    with _mock_client([], seen) as client, pytest.raises(cli.CliError) as raised:
        cli._wait_for_run(client, "abc", 1.0, 3.0)
    assert "did not finish within 3 s; cancel was sent" in str(raised.value)
    assert sum(clock.pauses) <= 3.0
    assert seen[-1] == "POST /runs/abc/cancel"


def test_result_that_arrives_after_the_deadline_is_refused(clock: _FakeClock) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(f"{request.method} {request.url.path}")
        if request.method == "POST":
            return httpx.Response(409, json={"detail": "the run has already finished"})
        clock.now += 5.0  # the answer takes five seconds
        return httpx.Response(200, json=DONE)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://runner")
    with client, pytest.raises(cli.CliError, match="did not finish within 2 s"):
        cli._wait_for_run(client, "abc", 1.0, 2.0)


def test_oversized_status_answer_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(cli, "_MAX_VIEW_BYTES", 1000, raising=False)
    padded = {**DONE, "pad": "x" * 5000}
    seen: list[str] = []
    answers = [httpx.Response(200, json=padded)]
    with _mock_client(answers, seen) as client, pytest.raises(cli.CliError, match="1000 bytes"):
        cli._wait_for_run(client, "abc", 1.0, 60.0)


def _report_runner(trials_pad: int, junit_pad: int) -> FastAPI:
    app = _fake_runner(_gated_view())
    app.router.routes = [
        r for r in app.router.routes if getattr(r, "path", "") != "/runs/{run_id}/trials"
    ]

    @app.get("/runs/{run_id}/trials")
    async def get_trials(run_id: str) -> list[Any]:
        detail = "d" * trials_pad
        return [
            {"case_id": "a", "trial": 0, "outcome": "failed", "detail": detail, "duration_ms": 1}
        ]

    @app.get("/runs/{run_id}/junit.xml")
    async def get_junit(run_id: str) -> Response:
        return Response(content=b"<testsuites>" + b" " * junit_pad + b"</testsuites>")

    return app


def test_oversized_report_answers_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "_MAX_TRIALS_BYTES", 2000, raising=False)
    monkeypatch.setattr(cli, "_MAX_JUNIT_BYTES", 2000, raising=False)
    spec = _one_case_spec(tmp_path, True)
    out = tmp_path / "report.xml"
    with serve(_report_runner(trials_pad=5000, junit_pad=10)) as served:
        code = main(["run", spec, *_FAKE_ARGS, served.base])
    captured = capsys.readouterr()
    # The trials only feed the failure details: the run result still counts.
    assert code == 1, captured.err
    assert "no failure details" in captured.err
    assert "2000 bytes" in captured.err
    with serve(_report_runner(trials_pad=1, junit_pad=5000)) as served:
        code = main(["run", spec, *_FAKE_ARGS, served.base, "--junit", str(out)])
    captured = capsys.readouterr()
    assert code == 2
    assert "2000 bytes" in captured.err
    assert not out.exists()


# --- local mode: --wait-timeout is a wall-clock deadline too --------------------------------


class _SlowManager:
    """A RunManager stand-in: running, then completed ``finish_after`` seconds after start."""

    def __init__(self, finish_after: float) -> None:
        self.started = time.monotonic()
        self.finish_after = finish_after
        self.cancelled = False

    async def view(self, run_id: str) -> Any:
        if self.cancelled:
            status = cli.RunStatus.CANCELLED
        elif time.monotonic() - self.started >= self.finish_after:
            status = cli.RunStatus.COMPLETED
        else:
            status = cli.RunStatus.RUNNING
        data = {"status": status.value, "trials_done": 0, "trials_total": 1}

        class _View:
            def __init__(self) -> None:
                self.status = status

            def model_dump(self, **_: Any) -> dict[str, Any]:
                return data

        return _View()

    async def cancel(self, run_id: str) -> None:
        self.cancelled = True


def test_local_wait_stops_at_the_deadline() -> None:
    manager = _SlowManager(finish_after=1.0)
    args = argparse.Namespace(wait_timeout=0.2, poll=3.0)
    started = time.monotonic()

    async def wait() -> Any:
        return await cli._wait_local(manager, "abc", args, asyncio.Event())  # type: ignore[arg-type]

    with pytest.raises(cli.CliError, match=r"did not finish within 0\.2 s"):
        asyncio.run(wait())
    elapsed = time.monotonic() - started
    assert manager.cancelled
    assert elapsed < 0.9, elapsed


def test_local_result_seen_after_the_deadline_is_refused() -> None:
    class _LateManager(_SlowManager):
        async def view(self, run_id: str) -> Any:
            await asyncio.sleep(0.3)  # the view takes longer than the whole wait
            return await super().view(run_id)

    manager = _LateManager(finish_after=0.0)
    args = argparse.Namespace(wait_timeout=0.2, poll=1.0)
    with pytest.raises(cli.CliError, match=r"did not finish within 0\.2 s"):
        asyncio.run(cli._wait_local(manager, "abc", args, asyncio.Event()))  # type: ignore[arg-type]


# --- answers are counted as received, never decompressed ------------------------------------


def test_compressed_answer_is_refused_without_decompressing() -> None:
    bomb = gzip.compress(b"\0" * (64 * 1024 * 1024), mtime=0)  # about 64 KiB on the wire
    seen: list[str | None] = []

    class _Wire(httpx.SyncByteStream):
        # A stream as from the network: httpx does not read it in advance.
        def __iter__(self) -> Iterator[bytes]:
            yield bomb

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("accept-encoding"))
        return httpx.Response(200, stream=_Wire(), headers={"content-encoding": "gzip"})

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://runner")
    tracemalloc.start()
    try:
        with client, pytest.raises(cli.CliError, match="compressed"):
            cli._fetch(client, "GET", "/runs/abc", limit=1_000_000, wall_s=10.0)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert seen == ["identity"]
    assert peak < 8 * 1024 * 1024, peak


def test_plain_answer_is_counted_as_received() -> None:
    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("accept-encoding"))
        return httpx.Response(200, content=b"x" * 2000)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://runner")
    with client:
        answer = cli._fetch(client, "GET", "/runs/abc", limit=2000, wall_s=10.0)
        assert answer.content == b"x" * 2000
        with pytest.raises(cli.CliError, match="more than 1999 bytes"):
            cli._fetch(client, "GET", "/runs/abc", limit=1999, wall_s=10.0)
    assert seen == ["identity", "identity"]


# --- a scripted runner API on a real socket ---------------------------------------------------

RUN_ID = "f" * 32
CANCEL = f"POST /runs/{RUN_ID}/cancel"

Script = Callable[["_ScriptHandler"], None]


class _ScriptedRunner(ThreadingHTTPServer):
    """A runner API stand-in on 127.0.0.1 with an OS-picked port.

    POST /runs answers RUN_ID, GET /runs/{id} runs ``poll``, GET /runs/{id}/trials
    answers [] and POST /runs/{id}/cancel runs ``cancel``. Every request is
    recorded, with its Authorization header, before it is answered.
    """

    daemon_threads = True
    block_on_close = False

    def __init__(
        self, poll: Script, cancel: Script, handler: type[BaseHTTPRequestHandler] | None = None
    ) -> None:
        super().__init__(("127.0.0.1", 0), handler or _ScriptHandler)
        self.poll = poll
        self.cancel = cancel
        self.seen: list[str] = []
        self.authorizations: list[str | None] = []
        # Body and Content-Type of every POST /runs.
        self.submitted: list[tuple[bytes, str | None]] = []
        self.stopping = threading.Event()

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}"

    def handle_error(self, request: Any, client_address: Any) -> None:
        # The client gives up on stalled answers on purpose.
        return None


class _ScriptHandler(BaseHTTPRequestHandler):
    # HTTP/1.0: one request per connection.
    protocol_version = "HTTP/1.0"
    server: _ScriptedRunner

    def log_message(self, format: str, *args: Any) -> None:
        return None

    def _record(self) -> str:
        path = urlsplit(self.path).path
        self.server.seen.append(f"{self.command} {path}")
        self.server.authorizations.append(self.headers.get("Authorization"))
        return path

    def do_GET(self) -> None:
        path = self._record()
        if path.endswith("/trials"):
            _send(self, 200, [])
        else:
            self.server.poll(self)

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        path = self._record()
        if path == "/runs":
            self.server.submitted.append((body, self.headers.get("Content-Type")))
            _send(self, 202, {"id": RUN_ID, "status": "queued"})
        elif path.endswith("/cancel"):
            self.server.cancel(self)
        else:
            _send(self, 404, {"detail": "not found"})


def _send(handler: BaseHTTPRequestHandler, status: int, data: Any, **headers: str) -> None:
    body = data if isinstance(data, bytes) else json.dumps(data).encode()
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    for name, value in headers.items():
        handler.send_header(name, value)
    handler.end_headers()
    handler.wfile.write(body)


def _answer(status: int, data: Any, **headers: str) -> Script:
    return lambda handler: _send(handler, status, data, **headers)


def _headers_then_stall(after: float) -> Script:
    """Status line and headers after ``after`` seconds, one body byte, then nothing."""

    def script(handler: _ScriptHandler) -> None:
        if handler.server.stopping.wait(after):
            return
        handler.send_response(200)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", "1000")
        handler.end_headers()
        handler.wfile.write(b"{")
        handler.server.stopping.wait(30)

    return script


def _trickled_body(every: float, count: int) -> Script:
    """Headers at once, then one body byte every ``every`` seconds."""

    def script(handler: _ScriptHandler) -> None:
        handler.send_response(200)
        handler.send_header("Content-Length", str(count))
        handler.end_headers()
        for _ in range(count):
            if handler.server.stopping.wait(every):
                return
            handler.wfile.write(b" ")

    return script


def _trickled_headers(every: float, count: int) -> Script:
    """The status line at once, then one header byte every ``every`` seconds."""

    def script(handler: _ScriptHandler) -> None:
        handler.wfile.write(b"HTTP/1.0 200 OK\r\nX-Pad: ")
        for _ in range(count):
            if handler.server.stopping.wait(every):
                return
            handler.wfile.write(b"x")
        handler.wfile.write(b"\r\nContent-Length: 2\r\n\r\n{}")

    return script


def _stall(handler: _ScriptHandler) -> None:
    handler.server.stopping.wait(30)


class _KeepAliveHandler(_ScriptHandler):
    # HTTP/1.1: the connection stays open for the next request unless the
    # client asks to close it.
    protocol_version = "HTTP/1.1"


@contextlib.contextmanager
def _scripted(
    poll: Script, cancel: Script | None = None, *, keep_alive: bool = False
) -> Iterator[_ScriptedRunner]:
    handler = _KeepAliveHandler if keep_alive else None
    server = _ScriptedRunner(poll, cancel or _answer(202, {"status": "cancelling"}), handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
    thread.daemon = True
    thread.start()
    try:
        yield server
    finally:
        server.stopping.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _running(**changes: Any) -> dict[str, Any]:
    view: dict[str, Any] = {"id": RUN_ID, "status": "running", "trials_done": 0, "trials_total": 2}
    view.update(changes)
    return view


def _final_view(
    rows: dict[str, str], thresholds: list[dict[str, Any]] | None = None, **request: Any
) -> dict[str, Any]:
    """A completed run view whose score is computed from ``rows``, as a server would."""
    data: dict[str, Any] = {"matrix": rows, "k": [1], **request}
    if thresholds is not None:
        data["gate"] = {"thresholds": thresholds}
    score = score_request(ScoreRequest.model_validate(data)).model_dump(mode="json")
    total = sum(len(row) for row in rows.values())
    return {
        "id": RUN_ID,
        "name": "test",
        "status": "completed",
        "created_at": "2026-11-29T00:00:00Z",
        "updated_at": "2026-11-29T00:00:01Z",
        "error": None,
        "trials_total": total,
        "trials_done": total,
        "score": score,
        "gate": None if score["gate"] is None else score["gate"]["result"],
    }


def _spec_with_gate(tmp_path: Path, thresholds: list[dict[str, Any]] | None) -> str:
    spec = json.loads(Path(_one_case_spec(tmp_path, False)).read_text())
    if thresholds is not None:
        spec["gate"] = {"thresholds": thresholds}
    path = tmp_path / "gated-spec.json"
    path.write_text(json.dumps(spec))
    return str(path)


def _timed_run(spec: str, base: str, *options: str) -> tuple[int, float]:
    started = time.monotonic()
    code = main(["run", spec, "--poll", "0.05", *options, "--server", base])
    return code, time.monotonic() - started


# --- bearer token syntax (RFC 6750 section 2.1) -----------------------------------------------


@pytest.mark.parametrize(
    "token",
    [
        f"{SYNTHETIC_SECRET},x",
        f"{SYNTHETIC_SECRET};x",
        f'{SYNTHETIC_SECRET}"x',
        f"{SYNTHETIC_SECRET}'x",
        f"{SYNTHETIC_SECRET}\\x",
        f"{SYNTHETIC_SECRET}=x",
        f"={SYNTHETIC_SECRET}",
        f"{SYNTHETIC_SECRET}@x",
    ],
    ids=[
        "comma",
        "semicolon",
        "double-quote",
        "single-quote",
        "backslash",
        "inner-equals",
        "leading-equals",
        "at-sign",
    ],
)
def test_bearer_token_outside_the_b64token_grammar_is_refused_before_sending(
    token: str, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RUNNER_API_TOKEN", token)
    with _scripted(_answer(200, _running())) as served:
        code, _ = _timed_run(_one_case_spec(tmp_path, False), served.base, "--wait-timeout", "0.3")
    captured = capsys.readouterr()
    assert code == 2
    # Refused before any client exists: nothing reached the server.
    assert served.seen == []
    assert "RUNNER_API_TOKEN is not a valid bearer token" in captured.err
    assert SYNTHETIC_SECRET not in captured.out + captured.err


@pytest.mark.parametrize(
    "token",
    [
        "abcdefghijklmnopqrstuvwxyz0123456789",
        "AZaz09-._~+/AZaz09-._~+/",
        "dG9rZW4tdmFsdWUtMDEyMzQ1Ng==",
        "dG9rZW4tdmFsdWUtMDEyMzQ1=",
    ],
    ids=["alphanumeric", "every-symbol", "two-padding", "one-padding"],
)
def test_bearer_token_in_b64token_form_is_sent(
    token: str, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RUNNER_API_TOKEN", token)
    with _scripted(_answer(200, _final_view({"a": "PP"}))) as served:
        code, _ = _timed_run(_one_case_spec(tmp_path, False), served.base)
    captured = capsys.readouterr()
    assert code == 0, captured.err
    assert served.authorizations
    assert set(served.authorizations) == {f"Bearer {token}"}
    assert token not in captured.out + captured.err


# --- the verdict must follow from the submitted gate and the returned numbers -----------------

PASS_RATE_09 = [{"metric": "pass_rate", "min": 0.9}]


def _final_code(view: dict[str, Any], spec: str) -> int:
    with serve(_fake_runner(view)) as served:
        return main(["run", spec, *_FAKE_ARGS, served.base])


def test_two_agreeing_pass_verdicts_with_a_failed_check_exit_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Rate 0.5 against minimum 0.9, with both verdict strings "pass".
    view = _gated_view(gate="pass")
    view["score"]["gate"]["result"] = "pass"
    code = _final_code(view, _one_case_spec(tmp_path, True))
    err = capsys.readouterr().err
    assert code == 2, err
    assert "the gate result pass contradicts its checks" in err


def test_check_reported_ok_against_its_own_numbers_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = _gated_view(gate="pass")
    gate = view["score"]["gate"]
    gate["result"] = "pass"
    gate["checks"][0].update(ok=True, reason=None)
    code = _final_code(view, _one_case_spec(tmp_path, True))
    err = capsys.readouterr().err
    assert code == 2, err
    assert "gate check 1 (mean: pass_rate, min 0.9) is ok with value 0.500" in err


def test_check_missing_from_the_score_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    submitted = [{"metric": "pass_rate", "min": 0.4}, {"metric": "pass_hat_k", "k": 1, "min": 0.9}]
    # Scored with the first threshold only: a consistent-looking pass.
    view = _final_view({"a": "PF"}, submitted[:1])
    code = _final_code(view, _spec_with_gate(tmp_path, submitted))
    err = capsys.readouterr().err
    assert code == 2, err
    assert "gate checks: the score has 1, the submitted gate gives 2" in err


def test_check_against_another_minimum_than_submitted_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = _final_view({"a": "PF"}, [{"metric": "pass_rate", "min": 0.4}])
    code = _final_code(view, _one_case_spec(tmp_path, True))
    err = capsys.readouterr().err
    assert code == 2, err
    reason = "gate check 1 is mean: pass_rate, min 0.4; the submitted gate gives mean: pass_rate"
    assert f"{reason}, min 0.9" in err


def test_metrics_that_do_not_match_their_counts_exit_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = _final_view({"a": "PP"}, PASS_RATE_09)
    # One trial moved from passed to failed; rates, checks and verdicts left at "all passed".
    for counts in (view["score"]["cases"][0]["counts"], view["score"]["overall"]["counts"]):
        counts.update(passed=1, failed=1)
    code = _final_code(view, _one_case_spec(tmp_path, True))
    err = capsys.readouterr().err
    assert code == 2, err
    assert "case a: the metrics do not match its counts" in err


@pytest.mark.parametrize(
    ("rows", "request_changes", "reason"),
    [
        ({"a": "PF"}, {"error_policy": "exclude"}, "error policy exclude, the spec has fail"),
        ({"a": "PF"}, {"k": [1, 2]}, "k [1, 2], the spec has [1]"),
        ({"b": "PF"}, {}, "the score covers other cases than the spec"),
        ({"a": "PFP"}, {}, "case a: 3 trials, the spec has n=2"),
    ],
    ids=["error-policy", "k", "case-ids", "trials-per-case"],
)
def test_score_of_another_spec_exits_2(
    rows: dict[str, str],
    request_changes: dict[str, Any],
    reason: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    view = _final_view(rows, PASS_RATE_09, **request_changes)
    view.update(trials_total=2, trials_done=2)
    code = _final_code(view, _one_case_spec(tmp_path, True))
    err = capsys.readouterr().err
    assert code == 2, err
    assert reason in err


def test_consistent_passing_gated_view_exits_0(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = _final_view({"a": "PP"}, PASS_RATE_09)
    code = _final_code(view, _one_case_spec(tmp_path, True))
    assert code == 0, capsys.readouterr().err


def test_consistent_failing_gated_view_still_exits_1(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    submitted = [{"metric": "pass_rate", "min": 0.4}, {"metric": "pass_hat_k", "k": 1, "min": 0.9}]
    view = _final_view({"a": "PF"}, submitted)
    code = _final_code(view, _spec_with_gate(tmp_path, submitted))
    assert code == 1, capsys.readouterr().err


# --- no read, connect or local status call outlives --wait-timeout ----------------------------

# The deadline of these tests and the time allowed on top of it. The old
# behaviour overshoots by 0.8 s or more, so the slack still separates them.
_DEADLINE_S = 1.0
_SLACK_S = 0.5


def test_status_read_that_stalls_after_its_headers_ends_at_the_deadline(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Headers after 0.8 of the 1 s, then the body stalls: a read timeout set
    # at request start would let this read run until 1.8 s.
    with _scripted(_headers_then_stall(0.8)) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, False), served.base, "--wait-timeout", str(_DEADLINE_S)
        )
    err = capsys.readouterr().err
    assert code == 2, err
    assert "did not finish within 1 s" in err
    assert elapsed < _DEADLINE_S + _SLACK_S, elapsed
    assert served.seen.count(CANCEL) == 1


@pytest.mark.parametrize(
    "script",
    [_trickled_body(0.9, 30), _trickled_headers(0.3, 30)],
    ids=["body", "headers"],
)
def test_status_read_that_trickles_is_cut_at_the_deadline(
    script: Script, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Every byte arrives within its own read timeout; the answer as a whole never does.
    with _scripted(script) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, False), served.base, "--wait-timeout", str(_DEADLINE_S)
        )
    err = capsys.readouterr().err
    assert code == 2, err
    assert "did not finish within 1 s" in err
    assert elapsed < _DEADLINE_S + _SLACK_S, elapsed
    assert served.seen.count(CANCEL) == 1


class _BlockingManager(_SlowManager):
    """A RunManager stand-in whose status call blocks for ``block_s`` seconds."""

    def __init__(self, block_s: float) -> None:
        super().__init__(finish_after=0.0)
        self.block_s = block_s
        self.cancels = 0

    async def view(self, run_id: str) -> Any:
        await asyncio.sleep(self.block_s)
        return await super().view(run_id)

    async def cancel(self, run_id: str) -> None:
        self.cancels += 1
        await super().cancel(run_id)


def test_local_status_call_that_blocks_ends_at_the_deadline() -> None:
    manager = _BlockingManager(block_s=3.0)
    args = argparse.Namespace(wait_timeout=0.3, poll=0.05)
    started = time.monotonic()
    with pytest.raises(cli.CliError, match=r"did not finish within 0\.3 s"):
        asyncio.run(cli._wait_local(manager, "abc", args, asyncio.Event()))  # type: ignore[arg-type]
    elapsed = time.monotonic() - started
    assert elapsed < 0.3 + _SLACK_S, elapsed
    assert manager.cancels == 1


@pytest.mark.usefixtures("local_env")
def test_local_mode_status_call_that_blocks_exits_2_at_the_deadline(
    stub_url: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_view = runner.RunManager.view

    async def blocking_view(self: runner.RunManager, run_id: str) -> Any:
        await asyncio.sleep(15.0)
        return await real_view(self, run_id)

    monkeypatch.setattr(runner.RunManager, "view", blocking_view)
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for(stub_url, n=2, k=[1])))
    started = time.monotonic()
    code = main(["run", str(path), "--poll", "0.05", "--wait-timeout", "0.5"])
    elapsed = time.monotonic() - started
    err = capsys.readouterr().err
    assert code == 2, err
    assert "did not finish within 0.5 s" in err
    # Start-up and shutdown of the in-process pool come on top (about 1 s
    # alone, more under load); one blocked status call alone takes 15 s.
    assert elapsed < 10.0, elapsed


# --- malformed poll answers exit 2, never 1 ----------------------------------------------------

_MALFORMED = [None, True, 1.5, -1, "1", [], {}]
_MALFORMED_IDS = ["null", "bool", "float", "negative", "string", "list", "dict"]


@pytest.mark.parametrize(
    ("field", "value"),
    [("status", value) for value in [*_MALFORMED[:4], "finished", [], {}]]
    + [(name, value) for name in ("trials_done", "trials_total") for value in _MALFORMED]
    + [("trials_done", 3), ("trials_total", 10_001), ("id", "e" * 32), ("id", 5)],
    ids=[f"status-{name}" for name in [*_MALFORMED_IDS[:4], "unknown", "list", "dict"]]
    + [f"{name}-{label}" for name in ("trials_done", "trials_total") for label in _MALFORMED_IDS]
    + ["done-above-total", "total-above-limit", "other-run", "id-number"],
)
def test_malformed_poll_field_exits_2_with_one_cancel(
    field: str, value: Any, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with _scripted(_answer(200, _running(**{field: value}))) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, False), served.base, "--wait-timeout", "5"
        )
    err = capsys.readouterr().err
    assert code == 2, err
    assert field in err
    # Refused at the first answer, not at the deadline.
    assert elapsed < 2.5, elapsed
    assert served.seen.count(CANCEL) == 1


@pytest.mark.parametrize("field", ["status", "trials_done", "trials_total"])
def test_missing_poll_field_exits_2(
    field: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    view = _running()
    del view[field]
    with _scripted(_answer(200, view)) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, False), served.base, "--wait-timeout", "5"
        )
    err = capsys.readouterr().err
    assert code == 2, err
    assert field in err
    assert elapsed < 2.5, elapsed
    assert served.seen.count(CANCEL) == 1


# --- fatal polling errors send one bounded cancel ----------------------------------------------


@pytest.mark.parametrize(
    ("script", "wait_timeout"),
    [
        (_answer(200, {**_running(), "pad": "x" * 5000}), "5"),
        (
            _answer(
                200, gzip.compress(json.dumps(_running()).encode()), **{"Content-Encoding": "gzip"}
            ),
            "5",
        ),
        (_answer(200, _running(status="finished")), "5"),
        (_answer(200, b"hello"), "5"),
        (_answer(200, [1]), "5"),
        (_answer(404, {"detail": "run not found"}), "5"),
        (_answer(401, {"detail": "invalid token"}), "5"),
        (_answer(503, {"detail": "busy"}), "5"),
        (_answer(200, _running(trials_done=None)), "5"),
        (_answer(200, _running()), "0.3"),
    ],
    ids=[
        "oversized",
        "compressed",
        "unknown-status",
        "not-json",
        "not-an-object",
        "not-found",
        "unauthorized",
        "server-errors",
        "malformed-count",
        "deadline",
    ],
)
def test_fatal_polling_error_sends_one_cancel(
    script: Script,
    wait_timeout: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cli, "_MAX_VIEW_BYTES", 1000, raising=False)
    monkeypatch.setenv("RUNNER_API_TOKEN", TOKEN)
    with _scripted(script) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, False), served.base, "--wait-timeout", wait_timeout
        )
    captured = capsys.readouterr()
    assert code == 2, captured.err
    assert served.seen.count(CANCEL) == 1, served.seen
    cancel_auth = served.authorizations[served.seen.index(CANCEL)]
    assert cancel_auth == f"Bearer {TOKEN}"
    assert TOKEN not in captured.out + captured.err
    assert elapsed < float(wait_timeout) + 2.5, elapsed


def _without_id(view: dict[str, Any]) -> dict[str, Any]:
    return {name: value for name, value in view.items() if name != "id"}


@pytest.mark.parametrize(
    ("answer", "gated"),
    [
        ({"status": "completed", "trials_done": 2, "trials_total": 2}, False),
        (_without_id(_final_view({"a": "PP"})), False),
        ({**_final_view({"a": "PP"}), "id": "e" * 32}, False),
        (_gated_view(gate="pass"), True),
    ],
    ids=["status-and-counts-only", "full-view-without-id", "other-id", "fails-the-final-check"],
)
def test_final_answer_that_is_not_accepted_sends_one_cancel(
    answer: dict[str, Any], gated: bool, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # A final status alone does not end the run: without the run's own id
    # and a view that passes the final check, the run may still be running.
    with _scripted(_answer(200, answer)) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, gated), served.base, "--wait-timeout", "5"
        )
    err = capsys.readouterr().err
    assert code == 2, err
    assert served.seen.count(CANCEL) == 1, served.seen
    assert "cancel was sent" in err
    assert elapsed < 2.5, elapsed


@pytest.mark.parametrize(
    ("answer", "gated", "expected"),
    [(_final_view({"a": "PP"}), False, 0), (_gated_view(), True, 1)],
    ids=["passed", "failed-gate"],
)
def test_no_cancel_once_the_run_is_known_to_be_final(
    answer: dict[str, Any],
    gated: bool,
    expected: int,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _scripted(_answer(200, answer)) as served:
        code, _ = _timed_run(_one_case_spec(tmp_path, gated), served.base, "--wait-timeout", "5")
    assert code == expected, capsys.readouterr().err
    assert CANCEL not in served.seen


def test_cancel_that_hangs_does_not_hold_the_exit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with _scripted(_answer(200, _running()), cancel=_stall) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, False), served.base, "--wait-timeout", "0.3"
        )
    err = capsys.readouterr().err
    assert code == 2, err
    assert "did not finish within 0.3 s" in err
    assert "could not send cancel" in err
    assert served.seen.count(CANCEL) == 1
    # The cancel waits about 2 s at most; the old 5 s wait would end near 5.3 s.
    assert elapsed < 3.5, elapsed


def test_local_wait_cancels_once_when_a_status_call_fails() -> None:
    class _FailingManager(_BlockingManager):
        calls = 0

        async def view(self, run_id: str) -> Any:
            self.calls += 1
            if self.calls > 1:
                raise RuntimeError("the store went away")
            return await _SlowManager.view(self, run_id)

    manager = _FailingManager(block_s=0.0)
    manager.finish_after = 60.0
    args = argparse.Namespace(wait_timeout=5.0, poll=0.05)
    with pytest.raises(RuntimeError):
        asyncio.run(cli._wait_local(manager, "abc", args, asyncio.Event()))  # type: ignore[arg-type]
    assert manager.cancels == 1


def test_local_cancel_that_hangs_does_not_hold_the_exit() -> None:
    class _HangingCancel(_SlowManager):
        async def cancel(self, run_id: str) -> None:
            await asyncio.sleep(30)

    manager = _HangingCancel(finish_after=60.0)
    args = argparse.Namespace(wait_timeout=0.2, poll=0.05)
    started = time.monotonic()
    with pytest.raises(cli.CliError, match=r"did not finish within 0\.2 s") as raised:
        asyncio.run(cli._wait_local(manager, "abc", args, asyncio.Event()))  # type: ignore[arg-type]
    assert time.monotonic() - started < 3.5
    # The cancel did not answer: the message must not claim it.
    assert "the cancel was not confirmed" in str(raised.value)


def test_unexpected_error_during_a_run_exits_2_not_1(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # CI reads exit 1 as a failed gate; an unforeseen exception must not end that way.
    def broken(*args: Any) -> None:
        raise TypeError(f"broken with {SYNTHETIC_SECRET}")

    monkeypatch.setattr(cli, "_check_terminal_view", broken)
    with _scripted(_answer(200, _final_view({"a": "PP"}))) as served:
        code, _ = _timed_run(_one_case_spec(tmp_path, False), served.base)
    err = capsys.readouterr().err
    assert code == 2
    assert "unexpected error (TypeError)" in err
    assert SYNTHETIC_SECRET not in err


# --- local mode: the process ends at the deadline whatever call blocks -----------------------

# Run by the tests below in a fresh interpreter, through the console entry
# point that pyproject.toml names (ENTRY_POINT), as the installed command
# runs it. BLOCKED_CALL picks the call that blocks for 20 s in a thread:
# "store" the second and later status reads in the store's own thread,
# "view-building" the second and later run views built in asyncio's default
# executor, "name-lookup" every system name lookup of blocked-name.test (the
# target), also in the default executor. The pids of the evaluation workers
# are printed once the pool has started.
_BLOCKING_CALL_SCRIPT = """
import importlib
import os
import socket
import sys
import time

from reliability_runner import runner, store
from reliability_runner.evalpool import EvalPool

BLOCK_S = 20


def from_second_call(real):
    calls = []

    def blocking(*args, **kwargs):
        calls.append(1)
        if len(calls) >= 2:
            time.sleep(BLOCK_S)
        return real(*args, **kwargs)

    return blocking


real_getaddrinfo = socket.getaddrinfo


def blocking_getaddrinfo(host, *args, **kwargs):
    if host == "blocked-name.test":
        time.sleep(BLOCK_S)
    return real_getaddrinfo(host, *args, **kwargs)


real_start = EvalPool.start


async def recording_start(self):
    await real_start(self)
    pids = ",".join(str(pid) for pid in self.worker_pids())
    print(f"eval-pids: {pids}", file=sys.stderr, flush=True)


# Evaluation workers are spawned and import this file again: patch and run
# in the parent only.
if __name__ == "__main__":
    blocked = os.environ["BLOCKED_CALL"]
    if blocked == "store":
        store.Store.load_sync = from_second_call(store.Store.load_sync)
    elif blocked == "view-building":
        runner.build_view = from_second_call(runner.build_view)
    elif blocked == "name-lookup":
        socket.getaddrinfo = blocking_getaddrinfo
    EvalPool.start = recording_start
    module, _, name = os.environ["ENTRY_POINT"].partition(":")
    loaded = importlib.import_module(module)
    entry = getattr(loaded, name, None)
    if entry is None:
        # Reported, and the run still goes through main(), so that the
        # timing is checked either way.
        print(f"entry point {name} not found", file=sys.stderr, flush=True)
        entry = loaded.main
    sys.exit(entry())
"""

PYPROJECT = Path(__file__).resolve().parent.parent / "pyproject.toml"


def _console_entry_point() -> str:
    """The "module:function" of the reliability-runner command in pyproject.toml."""
    project = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]
    return str(project["scripts"]["reliability-runner"])


def _process_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:  # the pid now belongs to another user's process
        return True
    return False


@pytest.mark.usefixtures("local_env")
@pytest.mark.parametrize(
    ("blocked", "cancel_note"),
    [
        # The cancel waits behind the blocked call: the message must not claim it.
        ("store", "the cancel was not confirmed"),
        ("view-building", "the cancel was not confirmed"),
        # The trials wait on the lookup; the cancel itself goes through.
        ("name-lookup", "cancel was sent"),
    ],
)
def test_local_mode_process_exits_at_the_deadline_when_a_call_blocks_in_a_thread(
    blocked: str, cancel_note: str, tmp_path: Path
) -> None:
    script = tmp_path / "blocking_call.py"
    script.write_text(_BLOCKING_CALL_SCRIPT)
    env = {**os.environ, "BLOCKED_CALL": blocked, "ENTRY_POINT": _console_entry_point()}
    # A slow target keeps the run running past the first status read.
    with stub(seed=2026, slow_rate=1.0, slow_s=10.0) as url:
        target = "http://blocked-name.test:9/agent" if blocked == "name-lookup" else url
        path = tmp_path / "spec.json"
        path.write_text(json.dumps(spec_for(target, n=2, k=[1])))
        argv = [sys.executable, str(script), "run", str(path), "--poll", "0.05"]
        process = subprocess.Popen(
            [*argv, "--wait-timeout", "1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        lines: list[str] = []
        started: float | None = None
        try:
            assert process.stderr is not None
            for line in process.stderr:
                lines.append(line)
                if "started in this process" in line:
                    started = time.monotonic()
                    break
            _, rest = process.communicate(timeout=60)
            ended = time.monotonic()
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    err = "".join(lines) + rest
    assert started is not None, err
    assert process.returncode == 2, err
    # From the start of the run to the end of the whole process, interpreter
    # exit included: the 1 s deadline plus the bounded cancel and cleanup
    # (about 5 s at most). The blocked call alone takes 20 s.
    assert ended - started < 1.0 + 6.0, ended - started
    assert "did not finish within 1 s" in err
    assert cancel_note in err
    if cancel_note != "cancel was sent":
        assert "cancel was sent" not in err
    pids = [line.split(":", 1)[1].strip() for line in lines if line.startswith("eval-pids:")]
    assert pids, err
    for pid in pids[0].split(","):
        assert _process_gone(int(pid)), f"evaluation worker {pid} still runs"
    assert "entry point" not in err


@pytest.mark.usefixtures("local_env")
def test_main_returns_its_code_in_process_when_a_store_call_blocks(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # An application that calls main() keeps its process: the call returns
    # its exit code within the deadline plus the bounded cleanup, and the
    # store thread is left to finish its blocked call on its own.
    release = threading.Event()
    real_load = store.Store.load_sync
    calls: list[str] = []

    def blocking_load(self: store.Store, run_id: str) -> Any:
        calls.append(run_id)
        if len(calls) >= 2:
            release.wait(30)
        return real_load(self, run_id)

    monkeypatch.setattr(store.Store, "load_sync", blocking_load)
    before = set(threading.enumerate())
    try:
        with stub(seed=2026, slow_rate=1.0, slow_s=10.0) as url:
            path = tmp_path / "spec.json"
            path.write_text(json.dumps(spec_for(url, n=2, k=[1])))
            started = time.monotonic()
            code = main(["run", str(path), "--poll", "0.05", "--wait-timeout", "1"])
            elapsed = time.monotonic() - started
    finally:
        release.set()
        for thread in set(threading.enumerate()) - before:
            thread.join(10)
    err = capsys.readouterr().err
    assert code == 2, err
    assert "did not finish within 1 s" in err
    assert len(calls) >= 2, calls
    # Pool start-up (about 1 s) plus the 1 s deadline and the bounded cancel
    # and cleanup (about 5 s); the blocked read alone takes 30 s.
    assert elapsed < 3.0 + 1.0 + 6.0, elapsed


# --- the spec is read as the server reads it ---------------------------------------------------


@pytest.mark.parametrize(
    "lenient",
    [{"n": 2.0}, {"k": [1.0]}, {"n": "2"}],
    ids=["n-float", "k-float", "n-string"],
)
@pytest.mark.parametrize(("minimum", "expected"), [(0.0, 0), (1.0, 1)], ids=["pass", "fail"])
def test_spec_in_a_form_the_server_accepts_exits_by_the_gate(
    lenient: dict[str, Any],
    minimum: float,
    expected: int,
    stub_url: str,
    server: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    gate = {"thresholds": [{"metric": "pass_rate", "min": minimum}]}
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for(stub_url, n=2, k=[1], gate=gate) | lenient))
    code = main(["run", str(path), "--server", server, "--poll", "0.05"])
    captured = capsys.readouterr()
    assert code == expected, captured.err
    assert "cannot be read back" not in captured.err


# --- JSON the parser cannot take exits 2, never 1 ----------------------------------------------

_DEEP_JSON = "[" * 100_000
_LONG_NUMBER_JSON = '{"n": ' + "1" * 5000 + "}"


@pytest.mark.parametrize("content", [_DEEP_JSON, _LONG_NUMBER_JSON], ids=["deep", "long-number"])
@pytest.mark.parametrize("which", ["spec", "gate"])
def test_unreadable_json_file_exits_2_on_run(
    content: str, which: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bad = tmp_path / "bad.json"
    bad.write_text(content)
    if which == "spec":
        argv = ["run", str(bad), "--server", "http://127.0.0.1:9"]
    else:
        argv = ["run", _one_case_spec(tmp_path, False), "--gate", str(bad)]
        argv += ["--server", "http://127.0.0.1:9"]
    code = main(argv)
    err = capsys.readouterr().err
    assert code == 2, err
    assert str(bad) in err
    assert "Traceback" not in err
    assert len(err) < 400, err


def test_deeply_nested_poll_answer_exits_2_with_one_cancel(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with _scripted(_answer(200, _DEEP_JSON.encode())) as served:
        code, _ = _timed_run(_one_case_spec(tmp_path, False), served.base, "--wait-timeout", "5")
    err = capsys.readouterr().err
    assert code == 2, err
    assert "not JSON" in err
    assert served.seen.count(CANCEL) == 1


# --- the spec is sent as written, and only what JSON can carry ---------------------------------

# Part of the message for a spec value that JSON cannot carry.
_NOT_JSON_NUMBER = "which JSON cannot carry"


def _compact(data: Any) -> bytes:
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


@pytest.mark.usefixtures("local_env")
@pytest.mark.parametrize("mode", ["server", "local"])
@pytest.mark.parametrize("where", ["input", "expected"])
@pytest.mark.parametrize("number", ["1e400", "-1e400", "NaN"])
def test_number_json_cannot_carry_is_refused_before_anything_starts(
    number: str, where: str, mode: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # json.loads reads 1e400 as infinity; the normalised spec once sent it as null.
    spec = json.loads(Path(_one_case_spec(tmp_path, False)).read_text())
    if where == "input":
        spec["cases"][0]["input"] = {"amount": "@number@"}
    else:
        spec["cases"][0]["checker"]["value"] = "@number@"
    path = tmp_path / "number.json"
    path.write_text(json.dumps(spec).replace('"@number@"', number))
    with _scripted(_answer(200, _final_view({"a": "PP"}))) as served:
        server = ["--server", served.base] if mode == "server" else []
        code = main(["run", str(path), "--poll", "0.05", "--wait-timeout", "5", *server])
    err = capsys.readouterr().err
    assert code == 2, err
    assert _NOT_JSON_NUMBER in err
    assert "started in this process" not in err
    assert served.seen == []
    assert len(err) < 300, err


def test_submitted_body_is_the_spec_as_written_with_its_overrides(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Lenient forms, omitted defaults and non-ASCII text go out as written;
    # only --gate and --n change the spec. No default is added.
    spec: dict[str, Any] = {
        "target": {"type": "http", "url": "http://127.0.0.1:9/agent"},
        "cases": [{"id": "a", "input": {"note": "café " * 140}, "checker": {"type": "equals"}}],
        "n": 5.0,
        "k": [1.0],
    }
    spec["cases"][0]["checker"]["value"] = 1
    gate = {"thresholds": [{"metric": "pass_rate", "min": 0}]}
    spec_path = tmp_path / "spec.json"
    spec_path.write_text(json.dumps(spec, ensure_ascii=False))
    gate_path = tmp_path / "gate.json"
    gate_path.write_text(json.dumps({"gate": gate}))
    view = _final_view({"a": "PP"}, gate["thresholds"])
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(str(spec_path), served.base, "--gate", str(gate_path), "--n", "2")
    assert code == 0, capsys.readouterr().err
    expected = dict(spec)
    expected["gate"] = gate
    expected["n"] = 2
    assert served.submitted == [(_compact(expected), "application/json")]


def test_spec_that_fits_the_body_limit_as_written_is_accepted(
    stub_url: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    limit = 1024
    spec: dict[str, Any] = {
        "target": {"type": "http", "url": stub_url},
        "cases": [
            {
                "id": "a",
                "input": {"task": "check_order_status", "note": ""},
                "checker": {"type": "equals", "path": "$.answer.status", "value": "shipped"},
            }
        ],
        "n": 1,
        "k": [1],
    }
    # A long input brings the spec as written close to the limit.
    spec["cases"][0]["input"]["note"] = "x" * (limit - 40 - len(_compact(spec)))
    normalised = RunSpec.model_validate(spec).model_dump(mode="json")
    assert len(_compact(spec)) <= limit < len(_compact(normalised))
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec))
    with serve(create_app(make_settings(tmp_path, max_request_bytes=limit))) as served:
        code, _ = _timed_run(str(path), served.base)
    err = capsys.readouterr().err
    assert code == 0, err
    assert "413" not in err


@pytest.mark.usefixtures("local_env")
@pytest.mark.parametrize(
    "lenient",
    [{"n": 2.0}, {"k": [1.0]}, {"n": "2"}],
    ids=["n-float", "k-float", "n-string"],
)
@pytest.mark.parametrize(("minimum", "expected"), [(0.0, 0), (1.0, 1)], ids=["pass", "fail"])
def test_spec_in_a_lenient_form_exits_by_the_gate_in_local_mode(
    lenient: dict[str, Any],
    minimum: float,
    expected: int,
    stub_url: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    gate = {"thresholds": [{"metric": "pass_rate", "min": minimum}]}
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for(stub_url, n=2, k=[1], gate=gate) | lenient))
    code = main(["run", str(path), "--poll", "0.05"])
    assert code == expected, capsys.readouterr().err


# --- a check must carry the value of the metric it names ---------------------------------------


def _gated_case_view(
    rows: str, gate: dict[str, Any], tmp_path: Path, **request: Any
) -> tuple[dict[str, Any], str]:
    """A consistent completed view of case "a" with ``rows``, and the spec it answers."""
    data: dict[str, Any] = {"matrix": {"a": rows}, "k": [1], "gate": gate, **request}
    score = score_request(ScoreRequest.model_validate(data)).model_dump(mode="json")
    view = _final_view({"a": rows})
    view.update(score=score, gate=score["gate"]["result"])
    spec = json.loads(Path(_one_case_spec(tmp_path, False)).read_text())
    spec.update(n=len(rows), gate=gate, **request)
    path = tmp_path / "case-spec.json"
    path.write_text(json.dumps(spec))
    return view, str(path)


def _nudged_down(value: float) -> float:
    """``value`` a rounding step lower: within the recomputation tolerance."""
    return value - value * 2e-10


@pytest.mark.parametrize(
    ("gate", "field"),
    [
        ({"thresholds": [{"metric": "pass_rate", "min": 0.5}]}, ("overall", "pass_rate")),
        (
            {"thresholds": [{"metric": "pass_hat_k", "k": 1, "min": 0.5}]},
            ("overall", "pass_hat_k", "1"),
        ),
        (
            {"scope": "every_case", "thresholds": [{"metric": "pass_rate", "min": 0.5}]},
            ("cases", 0, "pass_rate"),
        ),
        (
            {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": 0.05}]},
            ("cases", 0, "ci95", "low"),
        ),
    ],
    ids=["mean-pass-rate", "mean-pass-hat-k", "case-pass-rate", "case-lower-bound"],
)
def test_check_value_other_than_its_reported_metric_exits_2(
    gate: dict[str, Any],
    field: tuple[Any, ...],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    view, spec = _gated_case_view("PF", gate, tmp_path)
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    assert code == 0, capsys.readouterr().err
    # Only the reported metric moves, by less than the recomputation
    # tolerance: the check still says 0.5 against min 0.5 (ok), while the
    # metric it names says the gate is missed.
    holder: Any = view["score"]
    for key in field[:-1]:
        holder = holder[key]
    reported = _nudged_down(holder[field[-1]])
    holder[field[-1]] = reported
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    err = capsys.readouterr().err
    assert code == 2, err
    assert f"the reported metric is {reported!r}" in err


def test_check_at_its_minimum_with_a_reported_rate_below_it_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # One pass and one fail, minimum 0.5: the check reports 0.5 and ok, the
    # overall rate it names reports 0.4999999999.
    view, spec = _gated_case_view(
        "PF", {"thresholds": [{"metric": "pass_rate", "min": 0.5}]}, tmp_path
    )
    view["score"]["overall"]["pass_rate"] = 0.4999999999
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    err = capsys.readouterr().err
    assert code == 2, err
    reason = "gate check 1 (mean: pass_rate, min 0.5) has value 0.5"
    assert f"{reason}, the reported metric is 0.4999999999" in err


# --- what the gate copies from the spec is the submitted value, to the last bit ----------------

# A rounding step below 0.5: within the tolerance of the recomputed metric.
_JUST_BELOW_HALF = 0.4999999999
_HALF_GATE = {"thresholds": [{"metric": "pass_rate", "min": 0.5}]}


def _put(data: Any, path: tuple[Any, ...], value: Any) -> None:
    for key in path[:-1]:
        data = data[key]
    data[path[-1]] = value


_CHECK_VALUE = ("score", "gate", "checks", 0, "value")
_CHECK_MIN = ("score", "gate", "checks", 0, "min")


@pytest.mark.parametrize(
    ("gate", "moved"),
    [
        (_HALF_GATE, [("score", "overall", "pass_rate"), _CHECK_VALUE, _CHECK_MIN]),
        (_HALF_GATE, [_CHECK_MIN]),
        (
            {"scope": "every_case", "thresholds": [{"metric": "pass_rate", "min": 0.5}]},
            [("score", "cases", 0, "pass_rate"), _CHECK_VALUE, _CHECK_MIN],
        ),
        (
            {"thresholds": [{"metric": "pass_hat_k", "k": 1, "min": 0.5}]},
            [("score", "overall", "pass_hat_k", "1"), _CHECK_VALUE, _CHECK_MIN],
        ),
    ],
    ids=["rate-value-and-minimum", "minimum-only", "case-rate", "mean-pass-hat-k"],
)
def test_gate_minimum_a_rounding_step_from_the_submitted_one_exits_2(
    gate: dict[str, Any],
    moved: list[tuple[Any, ...]],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # One pass and one fail against minimum 0.5: the view as a server answers it passes.
    view, spec = _gated_case_view("PF", gate, tmp_path)
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    assert code == 0, capsys.readouterr().err
    # The minimum, and with it the metric and the check value, a rounding
    # step lower: each check still reads ok against its own minimum.
    for path in moved:
        _put(view, path, _JUST_BELOW_HALF)
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    err = capsys.readouterr().err
    assert code == 2, err
    assert f"min {_JUST_BELOW_HALF!r}; the submitted gate gives" in err


def test_excluded_trials_maximum_other_than_submitted_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    gate = {**_HALF_GATE, "max_excluded_per_case": 0}
    view, spec = _gated_case_view("PE", gate, tmp_path, error_policy="exclude")
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    assert code == 1, capsys.readouterr().err
    # The allowed maximum 0 reported as 1e-13: within the absolute rounding tolerance.
    checks = view["score"]["gate"]["checks"]
    assert checks[1]["metric"] == "excluded_trials"
    checks[1]["min"] = 1e-13
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    err = capsys.readouterr().err
    assert code == 2, err
    assert "gate check 2 is a: excluded_trials, max 1e-13; the submitted gate gives" in err


def test_check_that_fails_a_value_meeting_the_submitted_minimum_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    minimum = 0.5000000001
    gate = {"thresholds": [{"metric": "pass_rate", "min": minimum}]}
    # One pass and one fail: 0.5 misses the minimum, a consistent failed gate.
    view, spec = _gated_case_view("PF", gate, tmp_path)
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    assert code == 1, capsys.readouterr().err
    # The rate and the check value moved up to the minimum, within the
    # rounding tolerance of the recomputed 0.5; the check still says FAIL,
    # which the gate's comparison does not give for that value.
    view["score"]["overall"]["pass_rate"] = minimum
    view["score"]["gate"]["checks"][0]["value"] = minimum
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    err = capsys.readouterr().err
    assert code == 2, err
    assert f"gate check 1 (mean: pass_rate, min {minimum!r}) is FAIL with value {minimum!r}" in err


# --- a completed run has at least one answered trial -------------------------------------------


@pytest.mark.parametrize(
    ("rows", "gate", "request_changes"),
    [
        ("ET", {"thresholds": [{"metric": "pass_rate", "min": 0.0}]}, {}),
        ("TT", None, {}),
        ("EE", {"thresholds": [{"metric": "pass_rate", "min": 0.0}]}, {"error_policy": "exclude"}),
    ],
    ids=["zero-minimum", "no-gate", "excluded"],
)
def test_completed_run_in_which_no_trial_answered_exits_2(
    rows: str,
    gate: dict[str, Any] | None,
    request_changes: dict[str, Any],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The runner fails such a run ("no trial produced an answer"); a view
    # that says completed for it is refused, whatever its gate says.
    if gate is None:
        view = _final_view({"a": rows})
        spec = _spec_with_gate(tmp_path, None)
    else:
        view, spec = _gated_case_view(rows, gate, tmp_path, **request_changes)
    with _scripted(_answer(200, view)) as served:
        code, _ = _timed_run(spec, served.base)
    err = capsys.readouterr().err
    assert code == 2, err
    assert "no trial produced an answer" in err


# --- a request given up at its deadline ends its thread ----------------------------------------

_REQUEST_THREAD = "reliability-runner-request"


def _request_threads_alive(before: set[threading.Thread], within: float) -> list[threading.Thread]:
    """Request threads started since ``before`` that still run ``within`` seconds from now."""
    deadline = time.monotonic() + within
    started = [
        thread
        for thread in threading.enumerate()
        if thread not in before and thread.name == _REQUEST_THREAD
    ]
    for thread in started:
        thread.join(max(deadline - time.monotonic(), 0.0))
    return [thread for thread in started if thread.is_alive()]


def test_request_thread_ends_soon_after_the_deadline_when_the_answer_stalls() -> None:
    # Header bytes trickle in, each within its read timeout: the read in the
    # request thread never times out on its own.
    before = set(threading.enumerate())
    with (
        _scripted(_trickled_headers(0.1, 300)) as served,
        httpx.Client(base_url=served.base) as client,
    ):
        started = time.monotonic()
        with pytest.raises(cli._ResponseTooSlow):
            cli._fetch(client, "GET", f"/runs/{RUN_ID}", limit=1_000_000, wall_s=0.3)
        assert time.monotonic() - started < 0.3 + _SLACK_S
        alive = _request_threads_alive(before, within=1.0)
    assert alive == []


def test_status_read_on_a_kept_alive_connection_ends_its_thread_at_the_deadline(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # The server keeps connections open, so the status read could go out on
    # the connection of the submission. A header byte every 2.5 s keeps each
    # read within its timeout (the 3 s left); the read in progress at the
    # deadline would wait for the byte at 5 s.
    before = set(threading.enumerate())
    with _scripted(_trickled_headers(2.5, 30), keep_alive=True) as served:
        code, elapsed = _timed_run(
            _one_case_spec(tmp_path, False), served.base, "--wait-timeout", "3"
        )
        alive = _request_threads_alive(before, within=1.0)
    err = capsys.readouterr().err
    assert code == 2, err
    assert "did not finish within 3 s" in err
    assert elapsed < 3.0 + _SLACK_S, elapsed
    assert served.seen.count(CANCEL) == 1
    assert alive == []


# --- serve and stub-agent return their exit code, never end the caller ------------------------


@contextlib.contextmanager
def _occupied_port() -> Iterator[int]:
    """A port on 127.0.0.1 that this test holds with a listening socket of its own."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        yield sock.getsockname()[1]


def _main_without_system_exit(argv: list[str]) -> int:
    try:
        return main(argv)
    except SystemExit as exc:
        pytest.fail(f"main raised SystemExit({exc.code!r}) instead of returning")


def test_stub_agent_on_a_port_in_use_returns_2(capsys: pytest.CaptureFixture[str]) -> None:
    with _occupied_port() as port:
        code = _main_without_system_exit(["stub-agent", "--port", str(port)])
    err = capsys.readouterr().err
    assert code == 2, err
    assert f"stub-agent could not serve on 127.0.0.1:{port}" in err


def test_serve_on_a_port_in_use_returns_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in list(os.environ):
        if name.startswith("RUNNER_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RUNNER_DB_PATH", str(tmp_path / "runner.db"))
    monkeypatch.setenv("RUNNER_EVAL_WORKERS", "1")
    with _occupied_port() as port:
        code = _main_without_system_exit(["serve", "--port", str(port)])
    err = capsys.readouterr().err
    assert code == 2, err
    assert f"serve could not serve on 127.0.0.1:{port}" in err


# --- every duration flag has a supported range, checked before anything is sent -------------

_DURATION_FLAGS = ["--wait-timeout", "--poll"]
# Seven days: the largest duration the run command takes.
_SEVEN_DAYS = "604800"


@pytest.mark.parametrize("value", ["1e20", "inf", "nan", "-1", "-inf", "0", "604801"])
@pytest.mark.parametrize("flag", _DURATION_FLAGS)
def test_duration_out_of_range_exits_2_before_anything_is_submitted(
    flag: str, value: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # A poll answer that ends any wait at once, should the run be submitted.
    with _scripted(_answer(404, {"detail": "run not found"})) as served:
        code = main(
            ["run", _one_case_spec(tmp_path, False), f"{flag}={value}", "--server", served.base]
        )
    err = capsys.readouterr().err
    assert code == 2, err
    assert served.seen == []
    assert f"argument {flag}:" in err
    assert "usage:" in err


def test_durations_up_to_seven_days_are_accepted() -> None:
    args = cli.build_parser().parse_args(
        ["run", "spec.json", "--wait-timeout", _SEVEN_DAYS, "--poll", _SEVEN_DAYS]
    )
    assert args.wait_timeout == float(_SEVEN_DAYS)
    assert args.poll == float(_SEVEN_DAYS)
    assert float(_SEVEN_DAYS) <= threading.TIMEOUT_MAX


@pytest.mark.parametrize(("code", "shown"), [(1, "1"), ("stopped", "unknown"), (None, "unknown")])
def test_any_system_exit_below_a_server_command_returns_2(
    code: int | str | None,
    shown: str,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import uvicorn

    def exits(*args: Any, **kwargs: Any) -> None:
        raise SystemExit(code)

    monkeypatch.setattr(uvicorn, "run", exits)
    result = _main_without_system_exit(["stub-agent", "--port", "0"])
    err = capsys.readouterr().err
    assert result == 2, err
    assert f"stub-agent could not serve on 127.0.0.1:0 (server exit status {shown};" in err
