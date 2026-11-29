"""Request and result models shared by the API, the runner and the CLI.

Run specs are JSON. Every model forbids unknown keys, so a typo fails loudly
instead of being ignored.
"""

from __future__ import annotations

import math
from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    ValidationInfo,
    field_validator,
    model_validator,
)

# Hard limits on what one run may ask for. The server can lower some of them
# through environment variables (see config.py), never raise them.
MAX_CASES = 500
MAX_N = 200
MAX_TRIALS_PER_RUN = 10_000
MAX_PARALLELISM = 64
MAX_TIMEOUT_S = 600.0
# Largest k accepted by POST /score, where n comes from an imported matrix.
MAX_SCORE_K = 1000
# Two-sided 95% quantile of the standard normal distribution, 1.9599639845400542355...
# This literal is its correctly rounded double. It is fixed, not computed with
# NormalDist().inv_cdf(0.975), because that result comes from the platform's math
# library and differs by one unit in the last place (1.9599639845400534 on macOS,
# 1.9599639845400536 with glibc). Everything after it uses +, -, *, / and sqrt only,
# which are correctly rounded, so intervals and gate boundaries match on every platform.
Z95 = 1.9599639845400543
# Absorbs float rounding at a gate boundary, so 4/10 = 0.4 meets min 0.4. The
# gate (gate.py) and the run spec reachability check below use the same value.
GATE_TOLERANCE = 1e-12


def wilson_interval(c: int, n: int, z: float = Z95) -> tuple[float, float] | None:
    """Wilson score interval for the proportion c / n, or None when n = 0.

    center = (p + z^2 / 2n) / (1 + z^2 / n)
    half   = z / (1 + z^2 / n) * sqrt(p (1 - p) / n + z^2 / 4n^2)

    The bounds are clamped to [0, 1]. At c = 0 the lower bound is exactly 0 and
    at c = n the upper bound is exactly 1, as in the closed form.

    Scoring (metrics.py) and the run spec check below share this function, so
    a minimum the spec accepts is met by the value the gate later compares.
    """
    if n < 0 or c < 0 or c > n:
        raise ValueError(f"need 0 <= c <= n, got c={c}, n={n}")
    if not z > 0:
        raise ValueError(f"z must be positive, got {z}")
    if n == 0:
        return None
    p = c / n
    z2 = z * z
    denom = 1.0 + z2 / n
    center = (p + z2 / (2 * n)) / denom
    half = z / denom * math.sqrt(p * (1.0 - p) / n + z2 / (4 * n * n))
    low = 0.0 if c == 0 else max(0.0, center - half)
    high = 1.0 if c == n else min(1.0, center + half)
    return (low, high)


def meets_minimum(value: float, minimum: float) -> bool:
    """The gate's comparison: value is at least minimum, within GATE_TOLERANCE."""
    return value >= minimum - GATE_TOLERANCE


def best_lower_bound(n: int) -> float:
    """Wilson lower bound when all of n >= 1 counted trials pass, as scoring computes it.

    Mathematically n / (n + z^2), below 1 for every n. The value comes from
    wilson_interval itself, not from that closed form, because the two can
    differ in the last bits and the gate compares the scored value.
    """
    bounds = wilson_interval(n, n)
    if bounds is None:
        raise ValueError("n must be at least 1")
    return bounds[0]


# best_lower_bound(n) for n = 1 .. MAX_N, the only counts a run spec can ask for.
_ALL_PASS_LOWER = tuple(best_lower_bound(n) for n in range(1, MAX_N + 1))


def lower_bound_reachable(n: int, minimum: float) -> bool:
    """Whether n passing trials meet a pass_rate_lower threshold, by the gate's own rule."""
    return meets_minimum(best_lower_bound(n), minimum)


def trials_needed_for_lower_bound(minimum: float) -> int | None:
    """Smallest n in 1 .. MAX_N whose all-pass run meets the minimum; None when none does.

    A scan over the MAX_N precomputed all-pass bounds with the gate's own
    comparison, so its cost is bounded and the n it names is accepted.
    """
    for n, bound in enumerate(_ALL_PASS_LOWER, start=1):
        if meets_minimum(bound, minimum):
            return n
    return None


def format_bound(bound: float, minimum: float) -> str:
    """bound to three decimals, or in full when three decimals would not read as below minimum."""
    short = f"{bound:.3f}"
    return short if float(short) < minimum else repr(bound)


def _lower_bound_unreachable(n: int, minimum: float) -> str:
    """Message for a pass_rate_lower minimum that n passing trials cannot meet."""
    if minimum >= 1:
        return "pass_rate_lower >= 1 can never pass"
    best = best_lower_bound(n)
    message = (
        f"pass_rate_lower >= {minimum} cannot pass with n={n} (best {format_bound(best, minimum)})"
    )
    need = trials_needed_for_lower_bound(minimum)
    if need is not None:
        return f"{message}; it needs n >= {need}"
    message = f"{message}; no n up to {MAX_N} reaches it"
    if n == MAX_N:
        return message
    return f"{message} (n={MAX_N} gives at most {format_bound(_ALL_PASS_LOWER[-1], minimum)})"


CASE_ID_PATTERN = r"^[A-Za-z0-9_.:\-]{1,128}$"
# Secrets are passed by environment variable name only, and only names with
# this prefix may be read, so a run spec cannot read the server's own settings.
SECRET_ENV_PATTERN = r"^RUNNER_SECRET_[A-Z0-9_]{1,64}$"  # noqa: S105 (a name pattern, not a secret)
HEADER_NAME_PATTERN = r"^[A-Za-z0-9\-]{1,64}$"
# Deepest nesting accepted in case inputs, expected values and schemas. Well
# below the JSON parser's own limit, so every accepted spec can be read back.
MAX_JSON_DEPTH = 64
# Trial details are cut to this many characters wherever they are stored.
MAX_DETAIL_CHARS = 200


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def json_depth(value: Any, limit: int = MAX_JSON_DEPTH) -> int:
    """Nesting depth of a JSON value; stops counting once ``limit`` is passed."""
    depth = 0
    stack: list[tuple[Any, int]] = [(value, 1)]
    while stack:
        item, level = stack.pop()
        if isinstance(item, dict | list):
            depth = max(depth, level)
            if depth > limit:
                return depth
            children = item.values() if isinstance(item, dict) else item
            stack.extend((child, level + 1) for child in children)
    return depth


def _check_depth(value: Any) -> Any:
    if json_depth(value) > MAX_JSON_DEPTH:
        raise ValueError(f"JSON nesting deeper than {MAX_JSON_DEPTH} levels")
    return value


JsonValue = Annotated[Any, AfterValidator(_check_depth)]


class Outcome(StrEnum):
    """Result of one trial: one call of the target for one case, then the checker."""

    PASSED = "passed"
    FAILED = "failed"
    ERRORED = "errored"
    TIMED_OUT = "timed_out"


class ErrorPolicy(StrEnum):
    """How errored and timed-out trials enter n.

    fail: they count as failed trials (default, the conservative choice).
    exclude: they are left out of n and reported separately, as ADK does with
    crashed and undecided runs. As in ADK, excluded trials still fail the gate
    unless the gate tolerates them (Gate.max_excluded_per_case).
    """

    FAIL = "fail"
    EXCLUDE = "exclude"


class RunStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    CANCELLING = "cancelling"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"


TERMINAL_STATUSES = frozenset({RunStatus.COMPLETED, RunStatus.CANCELLED, RunStatus.FAILED})


# --- targets -----------------------------------------------------------------


class HttpTarget(_Strict):
    """POST the case input as the JSON body to ``url``; the answer is ``answer_path``."""

    type: Literal["http"] = "http"
    url: str = Field(min_length=1, max_length=2048)
    answer_path: str = Field(default="$", max_length=256)
    # Header name -> environment variable name holding the value.
    headers_from_env: dict[
        Annotated[str, Field(pattern=HEADER_NAME_PATTERN)],
        Annotated[str, Field(pattern=SECRET_ENV_PATTERN)],
    ] = Field(default_factory=dict, max_length=16)
    # Sent as "Authorization: Bearer <value>".
    bearer_token_env: Annotated[str, Field(pattern=SECRET_ENV_PATTERN)] | None = None
    # Plain, non-secret headers. Stored with the spec and returned by the API.
    headers: dict[
        Annotated[str, Field(pattern=HEADER_NAME_PATTERN)],
        Annotated[str, Field(max_length=1024)],
    ] = Field(default_factory=dict, max_length=16)
    # Extra attempts after an HTTP 429 or 503 answer, within the trial timeout.
    # Retry-After is honoured when it fits in the time left.
    retries: int = Field(default=0, ge=0, le=5)


class CommandTarget(_Strict):
    """Run a local program per trial: case input as JSON on stdin, answer on stdout.

    Only available when the server sets RUNNER_ALLOW_COMMAND_TARGETS=true.
    Never run through a shell.
    """

    type: Literal["command"] = "command"
    argv: list[Annotated[str, Field(min_length=1, max_length=1024)]] = Field(
        min_length=1, max_length=64
    )
    answer_path: str = Field(default="$", max_length=256)
    # Environment variables passed to the program, besides PATH. Names only.
    env_from: list[Annotated[str, Field(pattern=SECRET_ENV_PATTERN)]] = Field(
        default_factory=list, max_length=16
    )


Target = Annotated[HttpTarget | CommandTarget, Field(discriminator="type")]


# --- checkers ----------------------------------------------------------------


class EqualsChecker(_Strict):
    """Pass when the value at ``path`` equals ``value`` (JSON equality)."""

    type: Literal["equals"] = "equals"
    path: str = Field(default="$", max_length=256)
    value: JsonValue


class RegexChecker(_Strict):
    """Pass when ``pattern`` matches the string at ``path`` (search, not fullmatch)."""

    type: Literal["regex"] = "regex"
    path: str = Field(default="$", max_length=256)
    pattern: str = Field(min_length=1, max_length=1024)
    fullmatch: bool = False
    ignore_case: bool = False


class JsonSchemaChecker(_Strict):
    """Pass when the value at ``path`` is valid against ``json_schema``.

    Remote references are never fetched.
    """

    type: Literal["json_schema"] = "json_schema"
    path: str = Field(default="$", max_length=256)
    json_schema: Annotated[dict[str, Any], AfterValidator(_check_depth)]


class HttpChecker(_Strict):
    """POST {case_id, trial, input, output} to ``url``; it answers {"pass": true|false}."""

    type: Literal["http"] = "http"
    url: str = Field(min_length=1, max_length=2048)
    headers_from_env: dict[
        Annotated[str, Field(pattern=HEADER_NAME_PATTERN)],
        Annotated[str, Field(pattern=SECRET_ENV_PATTERN)],
    ] = Field(default_factory=dict, max_length=16)
    bearer_token_env: Annotated[str, Field(pattern=SECRET_ENV_PATTERN)] | None = None


Checker = Annotated[
    EqualsChecker | RegexChecker | JsonSchemaChecker | HttpChecker,
    Field(discriminator="type"),
]


# --- gate --------------------------------------------------------------------


class Threshold(_Strict):
    """One gate condition: ``metric`` (at ``k`` where needed) must be at least ``min``.

    pass_rate_lower is the lower bound of the 95% Wilson interval on the trial
    success rate: a stricter gate that accounts for few trials.
    """

    metric: Literal["pass_at_k", "pass_hat_k", "pass_rate", "pass_rate_lower"]
    k: int | None = Field(default=None, ge=1, le=MAX_SCORE_K)
    min: float = Field(ge=0.0, le=1.0)

    @model_validator(mode="after")
    def _k_matches_metric(self) -> Threshold:
        needs_k = self.metric in ("pass_at_k", "pass_hat_k")
        if needs_k and self.k is None:
            raise ValueError(f"{self.metric} needs k")
        if not needs_k and self.k is not None:
            raise ValueError(f"{self.metric} takes no k")
        return self


class Gate(_Strict):
    """Thresholds applied to the mean over cases (scope=mean) or to every case.

    A metric without a value fails its threshold. With scope=mean, a k metric
    also fails when the mean does not cover every case, and the pass rate fails
    when a case has no counted trial. With error_policy=exclude, a case with
    more than ``max_excluded_per_case`` errored or timed-out trials fails the
    gate (ADK's ``max_crashed_runs`` rule, default 0).
    """

    scope: Literal["mean", "every_case"] = "mean"
    thresholds: list[Threshold] = Field(min_length=1, max_length=32)
    max_excluded_per_case: int = Field(default=0, ge=0, le=MAX_TRIALS_PER_RUN)

    @model_validator(mode="after")
    def _lower_bound_per_case(self) -> Gate:
        if self.scope == "mean" and any(t.metric == "pass_rate_lower" for t in self.thresholds):
            # The pooled interval assumes every trial of every case is drawn
            # from one rate; when cases differ its coverage is not guaranteed.
            raise ValueError("pass_rate_lower needs scope every_case")
        return self


# --- run spec ----------------------------------------------------------------


class Case(_Strict):
    id: str = Field(pattern=CASE_ID_PATTERN)
    # Sent as the JSON body (HTTP target) or as JSON on stdin (command target).
    input: JsonValue
    # Overrides the run-level checker for this case.
    checker: Checker | None = None


def _check_k_list(k: list[int]) -> list[int]:
    if len(set(k)) != len(k):
        raise ValueError("k values must be unique")
    return sorted(k)


class RunSpec(_Strict):
    name: str = Field(default="run", min_length=1, max_length=128)
    target: Target
    checker: Checker | None = None
    cases: list[Case] = Field(min_length=1, max_length=MAX_CASES)
    n: int = Field(ge=1, le=MAX_N)
    k: list[Annotated[int, Field(ge=1, le=MAX_N)]] = Field(min_length=1, max_length=16)
    parallelism: int = Field(default=4, ge=1, le=MAX_PARALLELISM)
    timeout_s: float = Field(default=30.0, gt=0, le=MAX_TIMEOUT_S)
    error_policy: ErrorPolicy = ErrorPolicy.FAIL
    gate: Gate | None = None

    @field_validator("k")
    @classmethod
    def _sort_k(cls, k: list[int]) -> list[int]:
        return _check_k_list(k)

    @model_validator(mode="after")
    def _consistent(self, info: ValidationInfo) -> RunSpec:
        if max(self.k) > self.n:
            # Checked before any trial runs, so a typo costs nothing.
            raise ValueError(f"every k must be at most n ({self.n})")
        ids = [case.id for case in self.cases]
        if len(set(ids)) != len(ids):
            raise ValueError("case ids must be unique")
        if self.checker is None and any(case.checker is None for case in self.cases):
            raise ValueError("set a run-level checker or a checker on every case")
        if len(self.cases) * self.n > MAX_TRIALS_PER_RUN:
            raise ValueError(f"cases x n must be at most {MAX_TRIALS_PER_RUN}")
        if self.gate is not None:
            for threshold in self.gate.thresholds:
                if threshold.k is not None and threshold.k not in self.k:
                    raise ValueError(f"gate uses k={threshold.k}, which is not in k")
        if not (isinstance(info.context, dict) and info.context.get(_STORED_SPEC) is True):
            check_admission(self)
        return self


# Validation context key under which read_stored_spec reads a stored spec back.
_STORED_SPEC = "reliability_runner.stored_spec"


def check_admission(spec: RunSpec) -> None:
    """The rules a new run spec must meet beyond its structure. Raises ValueError.

    The one admission rule of the HTTP API, the CLI (both modes) and
    RunManager.submit. RunSpec validation applies it, except when a stored
    spec is read back (read_stored_spec): a rule added or tightened in a
    later release belongs here, so every run an earlier release stored
    stays readable.

    A pass_rate_lower minimum must be reachable with the spec's n. Best case:
    every trial passes. The check reuses the scoring path's bound and the
    gate's comparison, so a spec is accepted exactly when an all-pass run
    passes the gate.
    """
    if spec.gate is None:
        return
    for threshold in spec.gate.thresholds:
        if threshold.metric == "pass_rate_lower" and not lower_bound_reachable(
            spec.n, threshold.min
        ):
            raise ValueError(_lower_bound_unreachable(spec.n, threshold.min))


def read_stored_spec(spec_json: str) -> RunSpec:
    """A stored run spec as a RunSpec: its structure is validated, check_admission is not.

    0.1.1 admitted some pass_rate_lower minima that the current rule refuses
    (its bound came from a closed form); their runs are read back unchanged.
    """
    return RunSpec.model_validate_json(spec_json, context={_STORED_SPEC: True})


# --- score request (imported success matrix) -----------------------------------

# One trial per letter: P passed, F failed, E errored, T timed out.
# A list may also hold booleans (true = passed) or the outcome names. The
# booleans are strict: a JSON number such as an exit code 1 is refused instead
# of being read as true.
MatrixRow = str | list[StrictBool | str]


class ScoreRequest(_Strict):
    matrix: dict[Annotated[str, Field(pattern=CASE_ID_PATTERN)], MatrixRow] = Field(
        min_length=1, max_length=MAX_CASES * 4
    )
    k: list[Annotated[int, Field(ge=1, le=MAX_SCORE_K)]] = Field(min_length=1, max_length=16)
    error_policy: ErrorPolicy = ErrorPolicy.FAIL
    gate: Gate | None = None

    @field_validator("k")
    @classmethod
    def _sort_k(cls, k: list[int]) -> list[int]:
        return _check_k_list(k)

    @model_validator(mode="after")
    def _gate_k_in_k(self) -> ScoreRequest:
        if self.gate is not None:
            for threshold in self.gate.thresholds:
                if threshold.k is not None and threshold.k not in self.k:
                    raise ValueError(f"gate uses k={threshold.k}, which is not in k")
        return self


# --- results -----------------------------------------------------------------


class Counts(_Strict):
    trials: int
    passed: int
    failed: int
    errored: int
    timed_out: int
    # Trials that enter n under the error policy.
    counted: int


class Interval(_Strict):
    low: float
    high: float


class CaseMetrics(_Strict):
    case_id: str
    counts: Counts
    pass_rate: float | None
    ci95: Interval | None
    # Keyed by k as a string (JSON object keys). None when counted < k.
    pass_at_k: dict[str, float | None]
    pass_hat_k: dict[str, float | None]


class OverallMetrics(_Strict):
    counts: Counts
    # Mean of the per-case pass rates over the cases with at least one counted
    # trial. Equal to the mean pass@1 and pass^1, as in the article and ADK.
    pass_rate: float | None
    # Counted passes over counted trials of all cases, with its Wilson interval.
    # Assumes one rate for all trials; descriptive only, not used by the gate.
    pooled_pass_rate: float | None
    ci95: Interval | None
    # Cases with at least one counted trial.
    cases_with_trials: int
    # Mean over the cases that have a value for that k.
    pass_at_k: dict[str, float | None]
    pass_hat_k: dict[str, float | None]
    # Number of cases the mean for that k covers.
    cases_covered: dict[str, int]
    cases: int


class ThresholdResult(_Strict):
    metric: str
    k: int | None
    min: float
    # Case id, or None for the mean.
    case_id: str | None
    value: float | None
    ok: bool
    # Why a check failed when the value alone does not say it.
    reason: str | None = None


class GateResult(_Strict):
    result: Literal["pass", "fail"]
    scope: Literal["mean", "every_case"]
    checks: list[ThresholdResult]


class ScoreResult(_Strict):
    error_policy: ErrorPolicy
    k: list[int]
    cases: list[CaseMetrics]
    overall: OverallMetrics
    gate: GateResult | None


class TrialView(_Strict):
    case_id: str
    trial: int
    outcome: Outcome
    detail: str | None
    duration_ms: int | None


class RunCreated(_Strict):
    id: str
    status: RunStatus


class RunSummary(_Strict):
    """One entry of GET /runs."""

    id: str
    name: str
    status: RunStatus
    created_at: str
    # "pass" or "fail" for a completed run with a gate; None otherwise.
    gate: Literal["pass", "fail"] | None


class RunView(_Strict):
    id: str
    name: str
    status: RunStatus
    created_at: str
    updated_at: str
    error: str | None
    trials_total: int
    trials_done: int
    # Present once at least one trial has finished; final when status is terminal.
    score: ScoreResult | None
    # "pass" or "fail" only for a completed run with a gate; None otherwise.
    gate: Literal["pass", "fail"] | None
