"""A seeded, flaky stand-in agent for the quickstart and the tests.

POST /agent takes {"task": str, "order_id": str (optional)} and answers
{"answer": {"status": <value>, "order_id": <order_id>}}. The status is the
correct value for the task when the trial succeeds and a plausible wrong
value when it does not.

Success is deterministic. The trial number comes from the
X-Reliability-Trial header that the runner sends (a per-task counter when it
is missing). Trials are grouped in blocks of ten; within a block, the ten
positions are ranked by sha256 of (seed, task, block, position) and the
first round(rate * 10) positions succeed. Every block of ten trials therefore
holds exactly the task's success rate, and the seed only decides which
trials those are. The rates reproduce agent v1 of the article:

    check_order_status   1.0
    cancel_order         0.8
    change_address       0.4
    refund_damaged_item  0.0
    any other task       0.5

Optional failure modes, decided per trial from sha256 as well:
error_rate answers HTTP 500, slow_rate sleeps slow_s seconds before answering.

Environment: STUB_SEED, STUB_ERROR_RATE, STUB_SLOW_RATE, STUB_SLOW_S.
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import os
from collections.abc import Mapping
from typing import Any

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "BLOCK",
    "CORRECT",
    "DEFAULT_SEED",
    "RATES",
    "UNKNOWN_RATE",
    "WRONG",
    "create_stub_app",
    "create_stub_app_from_env",
    "is_error",
    "is_slow",
    "succeeds",
]

DEFAULT_SEED = 2026
DEFAULT_SLOW_S = 5.0
BLOCK = 10

RATES: Mapping[str, float] = {
    "check_order_status": 1.0,
    "cancel_order": 0.8,
    "change_address": 0.4,
    "refund_damaged_item": 0.0,
}
UNKNOWN_RATE = 0.5

CORRECT: Mapping[str, str] = {
    "check_order_status": "shipped",
    "cancel_order": "cancelled",
    "change_address": "address_updated",
    "refund_damaged_item": "refund_issued",
}
WRONG: Mapping[str, str] = {
    "check_order_status": "processing",
    "cancel_order": "cancellation_pending",
    "change_address": "address_unchanged",
    "refund_damaged_item": "replacement_sent",
}
UNKNOWN_CORRECT = "done"
UNKNOWN_WRONG = "not_done"

_MAX_TRIAL = 1_000_000_000


def _digest(*parts: object) -> bytes:
    text = "\x1f".join(str(part) for part in parts)
    return hashlib.sha256(text.encode("utf-8")).digest()


def _unit(*parts: object) -> float:
    """A number in [0, 1) derived from sha256 of the parts."""
    return int.from_bytes(_digest(*parts)[:8], "big") / 2**64


def succeeds(seed: int, task: str, trial: int) -> bool:
    """Whether trial ``trial`` (0-based) of ``task`` gives the correct answer."""
    rate = RATES.get(task, UNKNOWN_RATE)
    block, position = divmod(trial, BLOCK)
    ranked = sorted(range(BLOCK), key=lambda i: _digest(seed, "rank", task, block, i))
    return ranked.index(position) < round(rate * BLOCK)


def is_error(seed: int, task: str, trial: int, error_rate: float) -> bool:
    return error_rate > 0 and _unit(seed, "error", task, trial) < error_rate


def is_slow(seed: int, task: str, trial: int, slow_rate: float) -> bool:
    return slow_rate > 0 and _unit(seed, "slow", task, trial) < slow_rate


class AgentRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    task: str = Field(min_length=1, max_length=128)
    order_id: str | None = Field(default=None, max_length=128)


def _rate(name: str, value: float) -> float:
    if not 0.0 <= value <= 1.0:
        raise ValueError(f"{name} must be between 0 and 1, got {value}")
    return value


def create_stub_app(
    seed: int = DEFAULT_SEED,
    error_rate: float = 0.0,
    slow_rate: float = 0.0,
    slow_s: float = DEFAULT_SLOW_S,
) -> FastAPI:
    """The stub agent as a FastAPI app."""
    _rate("error_rate", error_rate)
    _rate("slow_rate", slow_rate)
    if slow_s < 0:
        raise ValueError("slow_s must not be negative")
    counters: dict[str, itertools.count[int]] = {}

    app = FastAPI(title="Reliability stub agent", docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/agent", response_model=None)
    async def agent(
        request: AgentRequest,
        x_reliability_trial: str | None = Header(default=None),
    ) -> dict[str, Any] | JSONResponse:
        task = request.task
        trial: int | None = None
        if x_reliability_trial is not None and x_reliability_trial.isdigit():
            value = int(x_reliability_trial)
            if value < _MAX_TRIAL:
                trial = value
        if trial is None:
            trial = next(counters.setdefault(task, itertools.count()))
        if is_error(seed, task, trial, error_rate):
            return JSONResponse(status_code=500, content={"error": "stub agent failure"})
        if is_slow(seed, task, trial, slow_rate):
            await asyncio.sleep(slow_s)
        if task in RATES:
            status = CORRECT[task] if succeeds(seed, task, trial) else WRONG[task]
        else:
            status = UNKNOWN_CORRECT if succeeds(seed, task, trial) else UNKNOWN_WRONG
        return {"answer": {"status": status, "order_id": request.order_id}}

    return app


def _env_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        raise ValueError(f"{name} must be a number, got {raw!r}") from None


def _env_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from None


def stub_options_from_env(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Keyword arguments of create_stub_app from STUB_* variables. Raises ValueError."""
    env = os.environ if env is None else env
    return {
        "seed": _env_int(env, "STUB_SEED", DEFAULT_SEED),
        "error_rate": _rate("STUB_ERROR_RATE", _env_float(env, "STUB_ERROR_RATE", 0.0)),
        "slow_rate": _rate("STUB_SLOW_RATE", _env_float(env, "STUB_SLOW_RATE", 0.0)),
        "slow_s": _env_float(env, "STUB_SLOW_S", DEFAULT_SLOW_S),
    }


def create_stub_app_from_env() -> FastAPI:
    """Factory for ``uvicorn reliability_runner.stub_agent:create_stub_app_from_env --factory``."""
    return create_stub_app(**stub_options_from_env())
