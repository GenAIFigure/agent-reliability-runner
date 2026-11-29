"""CLI run against a real runner server, or in local mode, and a real stub agent on OS-picked
ports; poll retries, signals, overrides and the serve anonymous rule."""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import os
import signal
import subprocess
import sys
import time
import tracemalloc
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Response
from servers import make_settings, serve, spec_for, stub

from reliability_runner import cli
from reliability_runner.app import create_app
from reliability_runner.cli import main
from reliability_runner.matrix import score_request
from reliability_runner.models import ScoreRequest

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
    done = {"status": "completed", "trials_done": 1, "trials_total": 1}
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
    assert seen == ["GET /runs/abc"]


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
    assert "interrupted, run" in rest
    assert "cancelled" in rest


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
    # Review finding 14: the local run raised ZeroDivisionError out of main().
    gate = {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": 1}]}
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec_for("http://127.0.0.1:9/agent", gate=gate)))
    assert main(["run", str(path)]) == 2
    assert "pass_rate_lower >= 1 can never pass" in capsys.readouterr().err


# --- review finding 4: a malformed API token never reaches stderr ---------------------------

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
        cli._call(client, "POST", "/runs", 202, {})
    assert SYNTHETIC_SECRET not in str(raised.value)
    assert "LocalProtocolError" in str(raised.value)


# --- review finding 11: the terminal view must match the submitted spec ---------------------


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


# --- review finding 16: --wait-timeout is a wall-clock deadline ------------------------------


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
DONE = {"status": "completed", "trials_done": 1, "trials_total": 1}


def test_long_poll_interval_does_not_outlive_the_deadline(clock: _FakeClock) -> None:
    # The review's case: 1 s timeout, 60 s poll interval, completion at 60 s.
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


# --- review finding 16, local mode: --wait-timeout is a wall-clock deadline too -------------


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


# --- review finding N7: answers are counted as received, never decompressed -----------------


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
