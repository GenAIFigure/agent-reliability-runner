"""Run execution end to end: state machine, queueing, cancel, limits, error handling."""

from __future__ import annotations

import asyncio
import threading
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest
from servers import make_settings, runner, spec_for, stub, wait_status

from reliability_runner import runner as runner_module
from reliability_runner.models import Case, Outcome, RunSpec, RunStatus, TrialView
from reliability_runner.runner import NO_ANSWER_ERROR, build_junit, stored_detail
from reliability_runner.store import INTERRUPTED_ERROR, RunRow, Store, utc_now
from reliability_runner.stub_agent import is_error, succeeds

TERMINAL = {"completed", "cancelled", "failed"}


def _counts(view: dict[str, Any]) -> dict[str, tuple[int, int, int, int, int]]:
    result = {}
    for case in view["score"]["cases"]:
        c = case["counts"]
        result[case["case_id"]] = (
            c["passed"],
            c["failed"],
            c["errored"],
            c["timed_out"],
            c["counted"],
        )
    return result


async def test_completed_run_reproduces_the_stub_rates(tmp_path: Path) -> None:
    with stub(seed=2026) as url:
        async with runner(make_settings(tmp_path)) as client:
            created = await client.post("/runs", json=spec_for(url))
            assert created.status_code == 202
            body = created.json()
            assert body["status"] == "queued"
            assert len(body["id"]) == 32
            int(body["id"], 16)
            view = await wait_status(client, body["id"], TERMINAL)
    assert view["status"] == "completed"
    assert view["error"] is None
    assert view["trials_total"] == view["trials_done"] == 40
    assert _counts(view) == {
        "check_order_status": (10, 0, 0, 0, 10),
        "cancel_order": (8, 2, 0, 0, 10),
        "change_address": (4, 6, 0, 0, 10),
        "refund_damaged_item": (0, 10, 0, 0, 10),
    }
    overall = view["score"]["overall"]
    assert overall["pass_rate"] == pytest.approx(0.55)
    assert overall["pass_at_k"]["3"] == pytest.approx((1 + 1 + 100 / 120 + 0) / 4)
    assert overall["pass_hat_k"]["3"] == pytest.approx((1 + 56 / 120 + 4 / 120 + 0) / 4)
    # No gate in the spec.
    assert view["gate"] is None
    assert view["score"]["gate"] is None


async def test_max_active_runs_queues_fifo_and_cancel_while_queued(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, max_active_runs=1)
    one_case = [spec_for("x")["cases"][0]]
    with stub(seed=2026, slow_rate=1.0, slow_s=0.3) as url:
        async with runner(settings) as client:
            spec = spec_for(url, cases=one_case, n=2, k=[1], parallelism=1)
            ids = []
            for _ in range(3):
                response = await client.post("/runs", json=spec)
                assert response.status_code == 202
                ids.append(response.json()["id"])
            first, second, third = ids
            await wait_status(client, first, {"running"})
            assert (await client.get(f"/runs/{second}")).json()["status"] == "queued"
            assert (await client.get(f"/runs/{third}")).json()["status"] == "queued"

            cancelled = await client.post(f"/runs/{third}/cancel")
            assert cancelled.status_code == 202
            assert cancelled.json()["status"] == "cancelled"
            assert cancelled.json()["trials_done"] == 0
            assert cancelled.json()["score"] is None

            # The second run starts only after the first one finished.
            while True:
                a = (await client.get(f"/runs/{first}")).json()["status"]
                b = (await client.get(f"/runs/{second}")).json()["status"]
                if a != "completed":
                    assert b == "queued"
                else:
                    break
                await asyncio.sleep(0.02)
            done = await wait_status(client, second, TERMINAL)
            assert done["status"] == "completed"
            assert (await client.get(f"/runs/{third}")).json()["status"] == "cancelled"
            assert (await client.post(f"/runs/{third}/cancel")).status_code == 409


async def test_cancel_while_running(tmp_path: Path) -> None:
    one_case = [spec_for("x")["cases"][1]]
    gate = {"scope": "mean", "thresholds": [{"metric": "pass_rate", "min": 0.0}]}
    with stub(seed=2026, slow_rate=1.0, slow_s=0.4) as url:
        async with runner(make_settings(tmp_path)) as client:
            spec = spec_for(url, cases=one_case, n=20, k=[1], parallelism=2, gate=gate)
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            while (await client.get(f"/runs/{run_id}")).json()["trials_done"] < 2:
                await asyncio.sleep(0.02)
            response = await client.post(f"/runs/{run_id}/cancel")
            assert response.status_code == 202
            assert response.json()["status"] in {"cancelling", "cancelled"}
            view = await wait_status(client, run_id, TERMINAL)
            await asyncio.sleep(0.6)
            later = (await client.get(f"/runs/{run_id}")).json()
            assert (await client.post(f"/runs/{run_id}/cancel")).status_code == 409
    assert view["status"] == "cancelled"
    assert 2 <= view["trials_done"] < 20
    # In-flight trials were dropped, nothing was recorded after the end.
    assert later["trials_done"] == view["trials_done"]
    assert view["score"]["overall"]["counts"]["trials"] == view["trials_done"]
    # A cancelled run never gets a gate verdict.
    assert view["gate"] is None
    assert view["score"]["gate"] is None


async def test_timeouts_are_recorded_as_timed_out(tmp_path: Path) -> None:
    one_case = [spec_for("x")["cases"][0]]
    with stub(seed=2026, slow_rate=1.0, slow_s=1.5) as url:
        async with runner(make_settings(tmp_path)) as client:
            spec = spec_for(url, cases=one_case, n=3, k=[1], timeout_s=0.2)
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            view = await wait_status(client, run_id, TERMINAL)
            junit = await client.get(f"/runs/{run_id}/junit.xml?layout=trials")
    # No trial produced an answer, so the run failed.
    assert view["status"] == "failed"
    assert view["error"] == NO_ANSWER_ERROR
    assert _counts(view) == {"check_order_status": (0, 0, 0, 3, 3)}
    assert b'type="timed_out"' in junit.content
    assert b"timed out after 0.2 s" in junit.content


def _expected(seed: int, task: str, n: int, error_rate: float) -> tuple[int, int, int]:
    passed = failed = errored = 0
    for trial in range(n):
        if is_error(seed, task, trial, error_rate):
            errored += 1
        elif succeeds(seed, task, trial):
            passed += 1
        else:
            failed += 1
    return passed, failed, errored


@pytest.mark.parametrize("policy", ["fail", "exclude"])
async def test_error_policy_with_stub_errors(tmp_path: Path, policy: str) -> None:
    cases = spec_for("x")["cases"][:3]
    with stub(seed=2026, error_rate=0.3) as url:
        async with runner(make_settings(tmp_path)) as client:
            spec = spec_for(url, cases=cases, n=10, k=[1, 3], error_policy=policy)
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            view = await wait_status(client, run_id, TERMINAL)
    counts = _counts(view)
    total_errored = 0
    for case in cases:
        passed, failed, errored = _expected(2026, case["id"], 10, 0.3)
        counted = 10 if policy == "fail" else passed + failed
        assert counts[case["id"]] == (passed, failed, errored, 0, counted)
        total_errored += errored
    # The seed gives errors in every case, so the two policies differ.
    assert total_errored == 4 + 2 + 2
    assert view["score"]["error_policy"] == policy


async def test_unexpected_exception_records_class_name_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*args: Any, **kwargs: Any) -> tuple[bool, str | None]:
        raise RuntimeError("do not show this text")

    monkeypatch.setattr(runner_module, "check", broken)
    with stub(seed=2026) as url:
        async with runner(make_settings(tmp_path)) as client:
            spec = spec_for(url, cases=spec_for("x")["cases"][:1], n=2, k=[1])
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            view = await wait_status(client, run_id, TERMINAL)
            junit = await client.get(f"/runs/{run_id}/junit.xml?layout=trials")
    assert view["status"] == "failed"
    assert view["error"] == NO_ANSWER_ERROR
    assert _counts(view)["check_order_status"] == (0, 0, 2, 0, 2)
    assert b'message="RuntimeError"' in junit.content
    assert b"do not show" not in junit.content


async def test_concurrency_limits_and_interleaved_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    in_flight = 0
    peak = 0
    calls: list[tuple[str, int]] = []

    async def fake_call(target: Any, case: Case, trial: int, *args: Any, **kwargs: Any) -> Any:
        nonlocal in_flight, peak
        calls.append((case.id, trial))
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0.02)
        in_flight -= 1
        return {"status": "shipped"}

    monkeypatch.setattr(runner_module, "call_target", fake_call)
    url = "http://127.0.0.1:9/agent"

    # One run with parallelism 1: strictly interleaved order.
    async with runner(make_settings(tmp_path / "a")) as client:
        spec = spec_for(url, cases=spec_for(url)["cases"][:2], n=3, k=[1], parallelism=1)
        run_id = (await client.post("/runs", json=spec)).json()["id"]
        await wait_status(client, run_id, TERMINAL)
    assert calls == [
        ("check_order_status", 0),
        ("cancel_order", 0),
        ("check_order_status", 1),
        ("cancel_order", 1),
        ("check_order_status", 2),
        ("cancel_order", 2),
    ]
    assert peak == 1

    # Two runs of parallelism 5 under a global limit of 3.
    peak = 0
    settings = make_settings(tmp_path / "b", max_concurrency=3, max_active_runs=2)
    async with runner(settings) as client:
        spec = spec_for(url, n=10, k=[1], parallelism=5)
        ids = [(await client.post("/runs", json=spec)).json()["id"] for _ in range(2)]
        for run_id in ids:
            await wait_status(client, run_id, TERMINAL)
    assert peak == 3

    # Per-run parallelism below the global limit.
    peak = 0
    async with runner(make_settings(tmp_path / "c")) as client:
        spec = spec_for(url, n=10, k=[1], parallelism=2)
        run_id = (await client.post("/runs", json=spec)).json()["id"]
        await wait_status(client, run_id, TERMINAL)
    assert peak == 2


async def test_restart_recovery(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    spec = RunSpec.model_validate(spec_for("http://127.0.0.1:9/agent"))
    store = Store(settings.db_path)
    store.open()
    store.create_run_sync("a" * 32, spec.name, spec.model_dump_json(), 40, utc_now())
    store.set_status_sync("a" * 32, RunStatus.RUNNING)
    store.create_run_sync("b" * 32, spec.name, spec.model_dump_json(), 40, utc_now())
    store.close()

    async with runner(settings) as client:
        for run_id in ("a" * 32, "b" * 32):
            view = (await client.get(f"/runs/{run_id}")).json()
            assert view["status"] == "failed"
            assert view["error"] == INTERRUPTED_ERROR
            assert view["gate"] is None
            assert (await client.post(f"/runs/{run_id}/cancel")).status_code == 409
            junit = await client.get(f"/runs/{run_id}/junit.xml")
            assert junit.status_code == 200


def test_stored_detail_redacts_before_cutting(tmp_path: Path) -> None:
    secret = "abcdefgh-secret"
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    assert stored_detail(settings, None) is None
    # The secret straddles the cut: redacting first leaves no part of it.
    detail = "y" * 195 + secret
    assert stored_detail(settings, detail) == "y" * 195 + "[reda"
    assert stored_detail(settings, "z" * 300) == "z" * 200


async def test_stored_gate_matches_the_view(tmp_path: Path) -> None:
    gate = {"scope": "every_case", "thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.9}]}
    with stub(seed=2026) as url:
        async with runner(make_settings(tmp_path)) as client:
            run_id = (await client.post("/runs", json=spec_for(url, gate=gate))).json()["id"]
            view = await wait_status(client, run_id, TERMINAL)
            listed = (await client.get("/runs")).json()
    assert view["status"] == "completed"
    assert view["gate"] == "fail"
    assert listed == [
        {
            "id": run_id,
            "name": "test",
            "status": "completed",
            "created_at": view["created_at"],
            "gate": "fail",
        }
    ]


async def test_shutdown_leaves_running_run_for_recovery(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    with stub(seed=2026, slow_rate=1.0, slow_s=0.5) as url:
        async with runner(settings) as client:
            spec = spec_for(url, n=4, k=[1], parallelism=1)
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            await wait_status(client, run_id, {"running"})
        async with runner(settings) as client:
            view = (await client.get(f"/runs/{run_id}")).json()
    assert view["status"] == "failed"
    assert view["error"] == INTERRUPTED_ERROR


# --- review finding 12: JUnit of a failed or cancelled run ------------------------------


def _row_with(status: RunStatus, error: str | None) -> tuple[RunRow, list[TrialView]]:
    spec = RunSpec.model_validate(
        spec_for("http://127.0.0.1:9/agent", n=1, k=[1], gate=None)
        | {"gate": {"thresholds": [{"metric": "pass_rate", "min": 0.5}]}}
    )
    now = utc_now()
    row = RunRow(
        id="r1",
        name="nightly",
        spec_json=spec.model_dump_json(),
        status=status,
        created_at=now,
        updated_at=now,
        error=error,
        trials_total=len(spec.cases),
    )
    trials = [
        TrialView(case_id=case.id, trial=0, outcome=Outcome.PASSED, detail=None, duration_ms=5)
        for case in spec.cases
    ]
    return row, trials


@pytest.mark.parametrize("layout", ["cases", "trials"])
@pytest.mark.parametrize(
    ("status", "error", "kind"),
    [
        (RunStatus.FAILED, runner_module.RUN_TIME_ERROR, "failed"),
        (RunStatus.FAILED, NO_ANSWER_ERROR, "failed"),
        (RunStatus.FAILED, INTERRUPTED_ERROR, "failed"),
        (RunStatus.CANCELLED, None, "cancelled"),
    ],
)
def test_junit_of_failed_or_cancelled_run_is_not_green(
    status: RunStatus, error: str | None, kind: str, layout: runner_module.JunitLayout
) -> None:
    row, trials = _row_with(status, error)
    root = ET.fromstring(build_junit(row, trials, layout))  # noqa: S314 (own serializer)
    assert int(root.attrib["errors"]) >= 1, ET.tostring(root).decode()
    run_errors = root.findall("./testsuite[@name='(run)']/testcase/error")
    assert len(run_errors) == 1
    assert run_errors[0].attrib["type"] == kind
    message = run_errors[0].attrib["message"]
    assert message.startswith(f"run {kind}")
    if error is not None:
        assert error in message


def test_junit_of_completed_run_has_no_run_error() -> None:
    row, trials = _row_with(RunStatus.COMPLETED, None)
    root = ET.fromstring(build_junit(row, trials))  # noqa: S314 (own serializer)
    assert root.attrib["errors"] == "0"
    assert root.find("./testsuite[@name='(run)']") is None


# --- review finding 15: a cancel accepted during finalisation -----------------------------


async def test_cancel_during_final_scoring_ends_cancelled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    real_gate_of = runner_module._gate_of

    def paused_gate_of(spec: RunSpec, trials: Any) -> Any:
        # Runs in a worker thread (asyncio.to_thread): hold the final scoring.
        entered.set()
        release.wait(10)
        return real_gate_of(spec, trials)

    monkeypatch.setattr(runner_module, "_gate_of", paused_gate_of)
    gate = {"scope": "mean", "thresholds": [{"metric": "pass_rate", "min": 0.0}]}
    with stub(seed=2026) as url:
        async with runner(make_settings(tmp_path)) as client:
            spec = spec_for(url, n=1, k=[1], gate=gate)
            run_id = (await client.post("/runs", json=spec)).json()["id"]
            assert await asyncio.to_thread(entered.wait, 10)
            response = await client.post(f"/runs/{run_id}/cancel")
            accepted = response.status_code
            cancelling = response.json()["status"]
            release.set()
            view = await wait_status(client, run_id, TERMINAL)
            again = await client.post(f"/runs/{run_id}/cancel")
    assert accepted == 202
    assert cancelling == "cancelling"
    # The accepted cancel wins: no completed status and no gate verdict.
    assert view["status"] == "cancelled", view["status"]
    assert view["gate"] is None
    assert again.status_code == 409


async def test_cancel_after_completion_is_409(tmp_path: Path) -> None:
    with stub(seed=2026) as url:
        async with runner(make_settings(tmp_path)) as client:
            run_id = (await client.post("/runs", json=spec_for(url, n=1, k=[1]))).json()["id"]
            view = await wait_status(client, run_id, TERMINAL)
            response = await client.post(f"/runs/{run_id}/cancel")
    assert view["status"] == "completed"
    assert response.status_code == 409
