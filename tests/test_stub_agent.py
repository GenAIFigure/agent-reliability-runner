"""The seeded stub agent: exact outcomes for fixed seeds, error and slow modes."""

from __future__ import annotations

import time

import httpx
import pytest

from reliability_runner.stub_agent import (
    CORRECT,
    DEFAULT_SEED,
    RATES,
    WRONG,
    create_stub_app,
    is_error,
    stub_options_from_env,
    succeeds,
)


def _row(seed: int, task: str, trials: int = 20) -> str:
    return "".join("P" if succeeds(seed, task, i) else "F" for i in range(trials))


def test_default_seed_exact_outcomes() -> None:
    assert DEFAULT_SEED == 2026
    assert _row(2026, "check_order_status") == "PPPPPPPPPPPPPPPPPPPP"
    assert _row(2026, "cancel_order") == "FPPPPPPFPPPPPPPPFPFP"
    assert _row(2026, "change_address") == "PFFFPFPFPFFFPPFFFPFP"
    assert _row(2026, "refund_damaged_item") == "FFFFFFFFFFFFFFFFFFFF"
    assert _row(2026, "unknown_task") == "PPFFFFFPPPPPPPFPFFFF"


def test_other_seed_changes_positions_not_rates() -> None:
    assert _row(7, "cancel_order") == "PFPPPFPPPPPPPPPFPPFP"
    assert _row(7, "cancel_order") != _row(2026, "cancel_order")


@pytest.mark.parametrize("seed", [0, 1, 7, 2026, 99_999])
def test_every_block_of_ten_holds_the_rate(seed: int) -> None:
    for task, rate in [*RATES.items(), ("unknown_task", 0.5)]:
        for block in range(5):
            passed = sum(succeeds(seed, task, block * 10 + i) for i in range(10))
            assert passed == round(rate * 10), (seed, task, block)


def test_error_mode_is_deterministic() -> None:
    row = "".join("E" if is_error(2026, "cancel_order", i, 0.3) else "." for i in range(10))
    assert row == "........EE"
    assert not any(is_error(2026, "cancel_order", i, 0.0) for i in range(100))
    assert all(is_error(2026, "cancel_order", i, 1.0) for i in range(100))


async def _post(app: object, body: object, trial: str | None = None) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    headers = {} if trial is None else {"X-Reliability-Trial": trial}
    async with httpx.AsyncClient(transport=transport, base_url="http://stub") as client:
        return await client.post("/agent", json=body, headers=headers)


async def test_answers_correct_and_wrong_values() -> None:
    app = create_stub_app(seed=2026)
    ok = await _post(app, {"task": "cancel_order", "order_id": "A-1"}, trial="1")
    assert ok.status_code == 200
    assert ok.json() == {"answer": {"status": CORRECT["cancel_order"], "order_id": "A-1"}}
    wrong = await _post(app, {"task": "cancel_order", "order_id": "A-1"}, trial="0")
    assert wrong.json() == {"answer": {"status": WRONG["cancel_order"], "order_id": "A-1"}}
    unknown = await _post(app, {"task": "unknown_task"}, trial="0")
    assert unknown.json() == {"answer": {"status": "done", "order_id": None}}


async def test_missing_trial_header_uses_a_counter_per_task() -> None:
    app = create_stub_app(seed=2026)
    statuses = []
    for _ in range(3):
        response = await _post(app, {"task": "cancel_order"})
        statuses.append(response.json()["answer"]["status"])
    assert statuses == [WRONG["cancel_order"], CORRECT["cancel_order"], CORRECT["cancel_order"]]


async def test_error_mode_answers_500() -> None:
    app = create_stub_app(seed=2026, error_rate=1.0)
    response = await _post(app, {"task": "check_order_status"}, trial="0")
    assert response.status_code == 500


async def test_slow_mode_sleeps() -> None:
    app = create_stub_app(seed=2026, slow_rate=1.0, slow_s=0.3)
    started = time.monotonic()
    response = await _post(app, {"task": "check_order_status"}, trial="0")
    assert response.status_code == 200
    assert time.monotonic() - started >= 0.3


async def test_invalid_body_is_422_and_health_is_ok() -> None:
    app = create_stub_app()
    response = await _post(app, {"order_id": "x"})
    assert response.status_code == 422
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://stub") as client:
        health = await client.get("/health")
    assert health.json() == {"status": "ok"}


def test_options_from_env() -> None:
    options = stub_options_from_env(
        {"STUB_SEED": "7", "STUB_ERROR_RATE": "0.25", "STUB_SLOW_RATE": "0.5", "STUB_SLOW_S": "1"}
    )
    assert options == {"seed": 7, "error_rate": 0.25, "slow_rate": 0.5, "slow_s": 1.0}
    assert stub_options_from_env({})["seed"] == 2026
    with pytest.raises(ValueError, match="STUB_ERROR_RATE"):
        stub_options_from_env({"STUB_ERROR_RATE": "2"})
    with pytest.raises(ValueError, match="STUB_SEED"):
        stub_options_from_env({"STUB_SEED": "abc"})
