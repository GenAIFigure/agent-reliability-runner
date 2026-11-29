"""Run execution end to end: state machine, queueing, cancel, limits, error handling."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import threading
import time
import xml.etree.ElementTree as ET
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any, cast

import pytest
from servers import make_settings, runner, spec_for, stub, wait_status

from reliability_runner import runner as runner_module
from reliability_runner.app import create_app
from reliability_runner.config import Settings
from reliability_runner.models import Case, Outcome, RunCreated, RunSpec, RunStatus, TrialView
from reliability_runner.runner import (
    NO_ANSWER_ERROR,
    QueueFullError,
    Reservation,
    RunManager,
    build_junit,
    stored_detail,
)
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


# --- JUnit of a failed or cancelled run -------------------------------------------------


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


# --- a cancel accepted during finalisation ------------------------------------------------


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


# --- queue reservations ----------------------------------------------------------------


@contextlib.asynccontextmanager
async def _manager(settings: Settings) -> AsyncIterator[RunManager]:
    """The RunManager of an app with its lifespan running (store, pool and client open)."""
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        manager: RunManager = app.state.manager
        yield manager


def _one_trial_spec(url: str) -> RunSpec:
    one_case = [spec_for("x")["cases"][0]]
    return RunSpec.model_validate(spec_for(url, cases=one_case, n=1, k=[1], parallelism=1))


async def test_two_concurrent_submits_cannot_share_one_reservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_create_run = Store.create_run

    async def yielding_create_run(self: Store, *args: Any) -> None:
        # The store write yields to the event loop for a while, as a busy disk does.
        await asyncio.sleep(0.05)
        await real_create_run(self, *args)

    monkeypatch.setattr(Store, "create_run", yielding_create_run)
    # At most one run active and one waiting.
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    with stub(seed=2026, slow_rate=1.0, slow_s=1.0) as url:
        spec = _one_trial_spec(url)
        async with _manager(settings) as manager:
            reservation = manager.reserve()
            results = await asyncio.gather(
                manager.submit(spec, reservation),
                manager.submit(spec, reservation),
                return_exceptions=True,
            )
            created = [item for item in results if isinstance(item, RunCreated)]
            refused = [item for item in results if isinstance(item, RuntimeError)]
            assert len(created) == 1, results
            assert len(refused) == 1, results
            assert "already used or released" in str(refused[0])
            assert [run.id for run in await manager.list_runs(10)] == [created[0].id]
            # The run is active (slow target) and took the one reserved slot: one
            # waiting slot is left, and only one.
            spare = manager.reserve()
            with pytest.raises(QueueFullError):
                manager.reserve()
            spare.release()


async def test_a_reservation_backs_one_submission_and_is_given_back_once(
    tmp_path: Path,
) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    with stub(seed=2026, slow_rate=1.0, slow_s=1.0) as url:
        spec = _one_trial_spec(url)
        async with _manager(settings) as manager:
            used = manager.reserve()
            await manager.submit(spec, used)
            with pytest.raises(RuntimeError, match="already used or released"):
                await manager.submit(spec, used)
            released = manager.reserve()
            released.release()
            with pytest.raises(RuntimeError, match="already used or released"):
                await manager.submit(spec, released)
            # Releasing again gives no slot back a second time.
            used.release()
            released.release()
            assert not used.held
            assert not released.held
            assert len(await manager.list_runs(10)) == 1
            # The active run (slow target) has the run slot: one waiting slot is
            # left, and only one.
            spare = manager.reserve()
            with pytest.raises(QueueFullError):
                manager.reserve()
            spare.release()


async def test_a_reservation_from_another_manager_is_refused(tmp_path: Path) -> None:
    (tmp_path / "owner").mkdir()
    (tmp_path / "other").mkdir()
    with stub(seed=2026) as url:
        spec = _one_trial_spec(url)
        async with (
            _manager(make_settings(tmp_path / "owner")) as owner,
            _manager(make_settings(tmp_path / "other")) as other,
        ):
            reservation = owner.reserve()
            with pytest.raises(RuntimeError, match="another RunManager"):
                await other.submit(spec, reservation)
            # Refused without being used: its own manager still holds the slot.
            assert reservation.held
            created = await owner.submit(spec, reservation)
            assert [run.id for run in await owner.list_runs(10)] == [created.id]
            assert await other.list_runs(10) == []


def _assert_free_slots(manager: RunManager, count: int) -> None:
    """Exactly ``count`` reservations can be taken now; they are given back afterwards."""
    taken = [manager.reserve() for _ in range(count)]
    try:
        with pytest.raises(QueueFullError):
            manager.reserve()
    finally:
        for reservation in taken:
            reservation.release()


@pytest.mark.parametrize("duplicate", [copy.copy, copy.deepcopy], ids=["copy", "deepcopy"])
async def test_a_copied_reservation_can_neither_release_nor_use_the_slot(
    tmp_path: Path, duplicate: Callable[[Reservation], Reservation]
) -> None:
    # One run slot and one waiting slot: two reservations at most.
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    spec = _one_trial_spec("http://127.0.0.1:9/agent")
    async with _manager(settings) as manager:
        original = manager.reserve()
        twin = duplicate(original)
        assert not twin.held
        with pytest.raises(RuntimeError, match="already used or released"):
            await manager.submit(spec, twin)
        # Releasing the copy gives nothing back: the original still holds its slot.
        twin.release()
        assert original.held
        _assert_free_slots(manager, 1)
        # Releasing both handles gives the one slot back once, not twice.
        original.release()
        twin.release()
        assert not original.held
        _assert_free_slots(manager, 2)
        assert await manager.list_runs(10) == []


async def test_a_copy_cannot_back_a_second_run_after_the_original_was_used(
    tmp_path: Path,
) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    with stub(seed=2026, slow_rate=1.0, slow_s=1.0) as url:
        spec = _one_trial_spec(url)
        async with _manager(settings) as manager:
            original = manager.reserve()
            twin = copy.copy(original)
            created = await manager.submit(spec, original)
            with pytest.raises(RuntimeError, match="already used or released"):
                await manager.submit(spec, twin)
            twin.release()
            original.release()
            assert [run.id for run in await manager.list_runs(10)] == [created.id]
            # The run is active (slow target) and has the run slot: one waiting
            # slot is left, and only one.
            _assert_free_slots(manager, 1)


class _LookAlike:
    """Has the surface of a Reservation, but no manager issued it."""

    held = True

    def release(self) -> None:
        pass

    def _consume(self, manager: object) -> None:
        pass


async def test_a_reservation_the_manager_did_not_issue_holds_no_slot(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    spec = _one_trial_spec("http://127.0.0.1:9/agent")
    async with _manager(settings) as manager:
        forged = Reservation(manager)
        assert not forged.held
        for fake in (forged, cast(Reservation, _LookAlike())):
            with pytest.raises(RuntimeError, match="already used or released"):
                await manager.submit(spec, fake)
            fake.release()
        _assert_free_slots(manager, 2)
        assert await manager.list_runs(10) == []


# --- admission rules apply to submissions, not to stored specs --------------------------

# Accepted by 0.1.1 with n=1 (its closed-form bound met the tolerance); an all-pass
# run with n=1 scores a lower bound below it, so admission now refuses it.
EARLIER_RELEASE_MIN = 0.20654931437823754


def _spec_past_admission(url: str) -> RunSpec:
    """A RunSpec that the admission rule refuses, built without validation."""
    gate = {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": 0.2}]}
    one_case = [spec_for("x")["cases"][0]]
    valid = RunSpec.model_validate(spec_for(url, cases=one_case, n=1, k=[1], gate=gate))
    assert valid.gate is not None
    threshold = valid.gate.thresholds[0].model_copy(update={"min": EARLIER_RELEASE_MIN})
    return valid.model_copy(
        update={"gate": valid.gate.model_copy(update={"thresholds": [threshold]})}
    )


async def test_submit_applies_the_admission_rule_to_a_spec_built_without_validation(
    tmp_path: Path,
) -> None:
    settings = make_settings(tmp_path, max_active_runs=1, max_queued_runs=1)
    spec = _spec_past_admission("http://127.0.0.1:9/agent")
    async with _manager(settings) as manager:
        reservation = manager.reserve()
        with pytest.raises(ValueError, match=r"cannot pass with n=1 .*it needs n >= 2") as info:
            await manager.submit(spec, reservation)
        assert "stored as JSON" not in str(info.value)
        with pytest.raises(ValueError, match=r"cannot pass with n=1 .*it needs n >= 2"):
            await manager.submit(spec)
        assert await manager.list_runs(10) == []
        # The refused submissions hold no slot.
        reservation.release()
        _assert_free_slots(manager, 2)


# --- trial details are redacted off the event loop ---------------------------------------


async def test_a_trial_detail_is_redacted_off_the_event_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "abcdefgh-secret"
    threads: list[int] = []
    original = Settings.redact

    def recording(self: Settings, *args: Any, **kwargs: Any) -> str:
        threads.append(threading.get_ident())
        return original(self, *args, **kwargs)

    async def failing(*args: Any, **kwargs: Any) -> tuple[bool, str | None]:
        # The checker's own reason, unredacted: only the store-time pass masks it.
        return False, f"the answer quoted {secret}"

    monkeypatch.setattr(Settings, "redact", recording)
    monkeypatch.setattr(runner_module, "check", failing)
    loop_thread = threading.get_ident()
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    with stub(seed=2026) as url:
        spec = _one_trial_spec(url)
        async with _manager(settings) as manager:
            run_id = (await manager.submit(spec)).id
            deadline = time.monotonic() + 20
            while True:
                view = await manager.view(run_id)
                assert view is not None
                if view.status.value in TERMINAL or time.monotonic() > deadline:
                    break
                await asyncio.sleep(0.02)
            recorded = list(threads)
            trials = await manager.trials(run_id)
    assert view.status is RunStatus.COMPLETED
    assert trials is not None
    assert [trial.detail for trial in trials] == ["the answer quoted [redacted]"]
    assert recorded, "the trial detail was not redacted"
    assert loop_thread not in recorded
