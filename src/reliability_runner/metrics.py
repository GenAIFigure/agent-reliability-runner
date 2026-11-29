"""Reliability metrics: pass@k, pass^k, the Wilson interval and per-case scoring.

Definitions, with n the counted trials of a case and c the passed trials:

- pass@k = 1 - C(n - c, k) / C(n, k): the probability that at least one of k
  trials drawn without replacement from the n passes (Chen et al. 2021,
  arXiv 2107.03374, eq. 1).
- pass^k = C(c, k) / C(n, k): the probability that all k drawn trials pass
  (Yao et al. 2024, arXiv 2406.12045, section 3).

Both are None when n < k. The ratios are computed exactly on integers and
rounded to float once at the end, so the result is the float nearest to the
true value.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from fractions import Fraction
from statistics import NormalDist

from reliability_runner.gate import evaluate_gate
from reliability_runner.models import (
    CaseMetrics,
    Counts,
    ErrorPolicy,
    Gate,
    Interval,
    Outcome,
    OverallMetrics,
    ScoreResult,
)

__all__ = [
    "Z95",
    "case_metrics",
    "count_outcomes",
    "pass_at_k",
    "pass_at_k_exact",
    "pass_hat_k",
    "pass_hat_k_exact",
    "pass_rate",
    "score_outcomes",
    "wilson_interval",
]

# Two-sided 95% quantile of the standard normal distribution, 1.959963984540054.
Z95 = NormalDist().inv_cdf(0.975)


def _check_nck(n: int, c: int, k: int) -> None:
    if n < 0 or c < 0:
        raise ValueError(f"n and c must not be negative, got n={n}, c={c}")
    if c > n:
        raise ValueError(f"c must be at most n, got n={n}, c={c}")
    if k < 1:
        raise ValueError(f"k must be at least 1, got k={k}")


def pass_at_k_exact(n: int, c: int, k: int) -> Fraction | None:
    """Exact pass@k as a fraction, or None when n < k."""
    _check_nck(n, c, k)
    if n < k:
        return None
    if n - c < k:
        # Every k-subset contains at least one passed trial.
        return Fraction(1)
    total = math.comb(n, k)
    return Fraction(total - math.comb(n - c, k), total)


def pass_hat_k_exact(n: int, c: int, k: int) -> Fraction | None:
    """Exact pass^k as a fraction, or None when n < k."""
    _check_nck(n, c, k)
    if n < k:
        return None
    if c < k:
        # No k-subset consists of passed trials only.
        return Fraction(0)
    return Fraction(math.comb(c, k), math.comb(n, k))


def pass_at_k(n: int, c: int, k: int) -> float | None:
    """pass@k for c passed trials out of n counted trials, or None when n < k.

    Raises ValueError when k < 1, c > n or n or c is negative.
    """
    exact = pass_at_k_exact(n, c, k)
    return None if exact is None else float(exact)


def pass_hat_k(n: int, c: int, k: int) -> float | None:
    """pass^k for c passed trials out of n counted trials, or None when n < k.

    Raises ValueError when k < 1, c > n or n or c is negative.
    """
    exact = pass_hat_k_exact(n, c, k)
    return None if exact is None else float(exact)


def pass_rate(c: int, n: int) -> float | None:
    """c / n, or None when n = 0."""
    if n < 0 or c < 0 or c > n:
        raise ValueError(f"need 0 <= c <= n, got c={c}, n={n}")
    if n == 0:
        return None
    return float(Fraction(c, n))


def wilson_interval(c: int, n: int, z: float = Z95) -> tuple[float, float] | None:
    """Wilson score interval for the proportion c / n, or None when n = 0.

    center = (p + z^2 / 2n) / (1 + z^2 / n)
    half   = z / (1 + z^2 / n) * sqrt(p (1 - p) / n + z^2 / 4n^2)

    The bounds are clamped to [0, 1]. At c = 0 the lower bound is exactly 0 and
    at c = n the upper bound is exactly 1, as in the closed form.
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


def count_outcomes(outcomes: Sequence[Outcome], policy: ErrorPolicy) -> Counts:
    """Count trial outcomes; ``counted`` is n under the error policy.

    fail: every trial counts, errored and timed out trials as failures.
    exclude: only passed and failed trials count.
    """
    passed = failed = errored = timed_out = 0
    for outcome in outcomes:
        if outcome is Outcome.PASSED:
            passed += 1
        elif outcome is Outcome.FAILED:
            failed += 1
        elif outcome is Outcome.ERRORED:
            errored += 1
        elif outcome is Outcome.TIMED_OUT:
            timed_out += 1
        else:
            raise ValueError(f"unknown outcome {outcome!r}")
    trials = passed + failed + errored + timed_out
    counted = trials if policy is ErrorPolicy.FAIL else passed + failed
    return Counts(
        trials=trials,
        passed=passed,
        failed=failed,
        errored=errored,
        timed_out=timed_out,
        counted=counted,
    )


def _interval(c: int, n: int) -> Interval | None:
    bounds = wilson_interval(c, n)
    return None if bounds is None else Interval(low=bounds[0], high=bounds[1])


def _case_exact(
    n: int, c: int, k: Sequence[int]
) -> tuple[dict[int, Fraction | None], dict[int, Fraction | None]]:
    """Exact pass@k and pass^k of one case for every k, computed once."""
    at = {kk: pass_at_k_exact(n, c, kk) for kk in k}
    hat = {kk: pass_hat_k_exact(n, c, kk) for kk in k}
    return at, hat


def _to_float(value: Fraction | None) -> float | None:
    return None if value is None else float(value)


def _build_case(
    case_id: str,
    counts: Counts,
    at: Mapping[int, Fraction | None],
    hat: Mapping[int, Fraction | None],
) -> CaseMetrics:
    n, c = counts.counted, counts.passed
    return CaseMetrics(
        case_id=case_id,
        counts=counts,
        pass_rate=pass_rate(c, n),
        ci95=_interval(c, n),
        pass_at_k={str(kk): _to_float(v) for kk, v in at.items()},
        pass_hat_k={str(kk): _to_float(v) for kk, v in hat.items()},
    )


def case_metrics(case_id: str, counts: Counts, k: Sequence[int]) -> CaseMetrics:
    """Metrics of one case from its counts."""
    at, hat = _case_exact(counts.counted, counts.passed, k)
    return _build_case(case_id, counts, at, hat)


def _mean(values: list[Fraction]) -> float | None:
    if not values:
        return None
    return float(sum(values, Fraction(0)) / len(values))


def score_outcomes(
    by_case: Mapping[str, Sequence[Outcome]],
    k: Sequence[int],
    policy: ErrorPolicy,
    gate: Gate | None,
) -> ScoreResult:
    """Score trial outcomes per case, aggregate them and apply the gate.

    Cases keep the insertion order of ``by_case``. Overall values:

    - pass_rate: exact mean of the per-case pass rates over the cases with at
      least one counted trial (``cases_with_trials`` of them). Every case
      weighs the same, whatever its number of trials. Once every case has a
      counted trial it equals the mean pass@1 and the mean pass^1.
    - pass_at_k, pass_hat_k: exact mean over the cases that have a value for
      that k (``cases_covered``).
    - pooled_pass_rate and ci95: counted passes over counted trials of all
      cases, with the Wilson interval. Descriptive only.

    Every exact value is computed once and rounded to float once.

    Raises ValueError when a k is below 1 or k repeats. A gate threshold on a
    k that is not in ``k`` is not refused here (RunSpec and ScoreRequest
    refuse it); its check has no value and fails.
    """
    ks = list(k)
    if len(set(ks)) != len(ks):
        raise ValueError("k values must be unique")
    for kk in ks:
        if kk < 1:
            raise ValueError(f"k must be at least 1, got k={kk}")

    cases: list[CaseMetrics] = []
    exact_at: dict[int, list[Fraction]] = {kk: [] for kk in ks}
    exact_hat: dict[int, list[Fraction]] = {kk: [] for kk in ks}
    rates: list[Fraction] = []
    totals = {"trials": 0, "passed": 0, "failed": 0, "errored": 0, "timed_out": 0, "counted": 0}
    for case_id, outcomes in by_case.items():
        counts = count_outcomes(outcomes, policy)
        for key in totals:
            totals[key] += getattr(counts, key)
        n, c = counts.counted, counts.passed
        if n > 0:
            rates.append(Fraction(c, n))
        at, hat = _case_exact(n, c, ks)
        cases.append(_build_case(case_id, counts, at, hat))
        for kk in ks:
            at_k, hat_k = at[kk], hat[kk]
            if at_k is not None:
                exact_at[kk].append(at_k)
            if hat_k is not None:
                exact_hat[kk].append(hat_k)

    overall_counts = Counts(**totals)
    n_all, c_all = overall_counts.counted, overall_counts.passed
    overall = OverallMetrics(
        counts=overall_counts,
        pass_rate=_mean(rates),
        pooled_pass_rate=pass_rate(c_all, n_all),
        ci95=_interval(c_all, n_all),
        cases_with_trials=len(rates),
        pass_at_k={str(kk): _mean(exact_at[kk]) for kk in ks},
        pass_hat_k={str(kk): _mean(exact_hat[kk]) for kk in ks},
        cases_covered={str(kk): len(exact_at[kk]) for kk in ks},
        cases=len(cases),
    )
    gate_result = None if gate is None else evaluate_gate(gate, cases, overall, policy)
    return ScoreResult(error_policy=policy, k=ks, cases=cases, overall=overall, gate=gate_result)
