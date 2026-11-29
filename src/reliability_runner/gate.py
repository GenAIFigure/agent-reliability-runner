"""CI gate: thresholds on the overall metrics or on every case."""

from __future__ import annotations

from typing import Literal

from reliability_runner.models import (
    GATE_TOLERANCE,
    CaseMetrics,
    ErrorPolicy,
    Gate,
    GateResult,
    OverallMetrics,
    Threshold,
    ThresholdResult,
    best_lower_bound,
    format_bound,
    meets_minimum,
)

__all__ = ["EXCLUDED_METRIC", "TOLERANCE", "evaluate_gate", "threshold_ok"]

# Absorbs float rounding at the boundary, so 4/10 = 0.4 meets min 0.4. Shared
# with the run spec check that refuses an unreachable pass_rate_lower minimum.
TOLERANCE = GATE_TOLERANCE

# Metric name of the check on excluded trials (error_policy exclude).
EXCLUDED_METRIC = "excluded_trials"


def threshold_ok(value: float | None, minimum: float) -> bool:
    """True when value is at least minimum (within TOLERANCE); None never passes."""
    return value is not None and meets_minimum(value, minimum)


def _result(
    threshold: Threshold,
    case_id: str | None,
    value: float | None,
    ok: bool,
    reason: str | None,
) -> ThresholdResult:
    return ThresholdResult(
        metric=threshold.metric,
        k=threshold.k,
        min=threshold.min,
        case_id=case_id,
        value=value,
        ok=ok,
        reason=None if ok else reason,
    )


def _k_value(
    threshold: Threshold, at: dict[str, float | None], hat: dict[str, float | None]
) -> tuple[bool, float | None]:
    """(scored, value) of a k metric; scored is False when that k was not scored."""
    key = str(threshold.k)
    values = at if threshold.metric == "pass_at_k" else hat
    return key in values, values.get(key)


def _mean_check(threshold: Threshold, overall: OverallMetrics) -> ThresholdResult:
    cases = overall.cases
    if threshold.metric == "pass_rate_lower":
        # Gate refuses this combination; kept safe for a Gate built without validation.
        return _result(threshold, None, None, False, "pass_rate_lower needs scope every_case")
    if threshold.metric == "pass_rate":
        value = overall.pass_rate
        covered = overall.cases_with_trials
    else:
        scored, value = _k_value(threshold, overall.pass_at_k, overall.pass_hat_k)
        if not scored:
            return _result(threshold, None, None, False, f"k={threshold.k} was not scored")
        covered = overall.cases_covered.get(str(threshold.k), 0)
    if value is None:
        reason = "no case" if cases == 0 else f"mean covers 0 of {cases} cases"
        return _result(threshold, None, None, False, reason)
    if covered < cases:
        return _result(threshold, None, value, False, f"mean covers {covered} of {cases} cases")
    return _result(threshold, None, value, threshold_ok(value, threshold.min), None)


def _case_check(threshold: Threshold, case: CaseMetrics) -> ThresholdResult:
    n = case.counts.counted
    if threshold.metric == "pass_rate":
        value = case.pass_rate
    elif threshold.metric == "pass_rate_lower":
        value = None if case.ci95 is None else case.ci95.low
    else:
        scored, value = _k_value(threshold, case.pass_at_k, case.pass_hat_k)
        if not scored:
            return _result(threshold, case.case_id, None, False, f"k={threshold.k} was not scored")
    if value is None:
        missing = "no counted trial" if n == 0 else f"fewer than {threshold.k} counted trials"
        return _result(threshold, case.case_id, None, False, missing)
    reason: str | None = None
    if threshold.metric == "pass_rate_lower":
        # Even with every trial passed, the Wilson lower bound is n / (n + z^2),
        # taken from the same scoring path as the value checked here.
        best = best_lower_bound(n)
        if not threshold_ok(best, threshold.min):
            reason = f"best reachable lower bound with n={n} is {format_bound(best, threshold.min)}"
    return _result(threshold, case.case_id, value, threshold_ok(value, threshold.min), reason)


def _excluded_check(gate: Gate, case: CaseMetrics) -> ThresholdResult | None:
    excluded = case.counts.errored + case.counts.timed_out
    limit = gate.max_excluded_per_case
    if excluded <= limit:
        return None
    return ThresholdResult(
        metric=EXCLUDED_METRIC,
        k=None,
        min=float(limit),
        case_id=case.case_id,
        value=float(excluded),
        ok=False,
        reason=f"{excluded} errored or timed out trials excluded, at most {limit} allowed",
    )


def evaluate_gate(
    gate: Gate,
    cases: list[CaseMetrics],
    overall: OverallMetrics,
    error_policy: ErrorPolicy,
) -> GateResult:
    """Apply the gate. The result is "pass" only when every check is ok.

    scope=mean: one check per threshold against the overall values. A k
    metric fails when its mean does not cover every case (reason "mean covers
    X of Y cases"); pass_rate fails the same way when a case has no counted
    trial.

    scope=every_case: one check per case and threshold, in case order. A
    metric without a value fails (reason "no counted trial" or "fewer than K
    counted trials"). A failed pass_rate_lower check says when n trials
    cannot reach the minimum even if all of them pass.

    error_policy=exclude: one extra check for every case whose errored plus
    timed out trials exceed ``gate.max_excluded_per_case``. Such a check
    always fails and reads: metric "excluded_trials", k None, value the
    number of excluded trials, and ``min`` holding the allowed MAXIMUM
    (gate.max_excluded_per_case), so for this metric ``min`` is an upper
    bound, not a lower one. Cases within the limit get no such check. With
    scope=mean these checks follow the threshold checks; with
    scope=every_case each one follows the threshold checks of its case.

    A threshold on a k that was not scored fails (reason "k=K was not scored").
    Failed checks carry a reason when the value alone does not explain them.
    """
    checks: list[ThresholdResult] = []
    exclude = error_policy is ErrorPolicy.EXCLUDE
    if gate.scope == "mean":
        checks.extend(_mean_check(threshold, overall) for threshold in gate.thresholds)
    for case in cases:
        if gate.scope == "every_case":
            checks.extend(_case_check(threshold, case) for threshold in gate.thresholds)
        extra = _excluded_check(gate, case) if exclude else None
        if extra is not None:
            checks.append(extra)
    result: Literal["pass", "fail"] = "pass" if all(check.ok for check in checks) else "fail"
    return GateResult(result=result, scope=gate.scope, checks=checks)
