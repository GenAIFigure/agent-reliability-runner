"""pass@k, pass^k, Wilson interval and scoring."""

from __future__ import annotations

import itertools
import math
import random
from decimal import Decimal, localcontext
from fractions import Fraction

import pytest

from reliability_runner import metrics
from reliability_runner.matrix import parse_row
from reliability_runner.metrics import (
    Z95,
    count_outcomes,
    pass_at_k,
    pass_at_k_exact,
    pass_hat_k,
    pass_hat_k_exact,
    pass_rate,
    score_outcomes,
    wilson_interval,
)
from reliability_runner.models import ErrorPolicy, Gate, Outcome


def _brute(n: int, c: int, k: int) -> tuple[Fraction, Fraction]:
    """Enumerate every k-subset of n trials whose first c passed."""
    trials = [True] * c + [False] * (n - c)
    subsets = list(itertools.combinations(range(n), k))
    any_pass = sum(1 for s in subsets if any(trials[i] for i in s))
    all_pass = sum(1 for s in subsets if all(trials[i] for i in s))
    return Fraction(any_pass, len(subsets)), Fraction(all_pass, len(subsets))


@pytest.mark.parametrize("n", range(1, 10))
def test_estimators_match_brute_force(n: int) -> None:
    for c in range(n + 1):
        for k in range(1, n + 1):
            at, hat = _brute(n, c, k)
            assert pass_at_k_exact(n, c, k) == at
            assert pass_hat_k_exact(n, c, k) == hat
            assert pass_at_k(n, c, k) == float(at)
            assert pass_hat_k(n, c, k) == float(hat)


@pytest.mark.parametrize("n", range(0, 9))
def test_none_when_n_below_k(n: int) -> None:
    for c in range(n + 1):
        assert pass_at_k(n, c, n + 1) is None
        assert pass_hat_k(n, c, n + 1) is None


def test_k1_equals_pass_rate() -> None:
    for n in range(1, 12):
        for c in range(n + 1):
            assert pass_at_k(n, c, 1) == pass_rate(c, n)
            assert pass_hat_k(n, c, 1) == pass_rate(c, n)


def test_closed_forms_at_edges() -> None:
    # n - c < k: every subset holds a pass.
    assert pass_at_k(5, 4, 3) == 1.0
    # c < k: no subset of passes only.
    assert pass_hat_k(5, 2, 3) == 0.0
    assert pass_at_k(5, 0, 3) == 0.0
    assert pass_hat_k(5, 5, 5) == 1.0


def test_large_n_is_exact() -> None:
    n, c, k = 10_000, 9_000, 50
    expected = Fraction(math.comb(c, k), math.comb(n, k))
    assert pass_hat_k(n, c, k) == float(expected)
    expected_at = 1 - Fraction(math.comb(n - c, k), math.comb(n, k))
    assert pass_at_k(n, c, k) == float(expected_at)


@pytest.mark.parametrize(
    ("n", "c", "k"),
    [(-1, 0, 1), (3, -1, 1), (3, 4, 1), (3, 1, 0), (3, 1, -2)],
)
def test_invalid_arguments(n: int, c: int, k: int) -> None:
    with pytest.raises(ValueError):
        pass_at_k(n, c, k)
    with pytest.raises(ValueError):
        pass_hat_k(n, c, k)


def test_cancel_order_pass_hat_3() -> None:
    row = parse_row("PPFPP")
    counts = count_outcomes(row, ErrorPolicy.FAIL)
    assert (counts.counted, counts.passed) == (5, 4)
    assert pass_hat_k(5, 4, 3) == 0.4
    assert pass_hat_k_exact(5, 4, 3) == Fraction(2, 5)


# The article's two agents, five trials per case. v1 passes 5, 4, 2 and 0
# times; v2 passes 3, 3, 3 and 2 times. Same mean pass rate, very different
# pass@3 and pass^3.
V1 = {
    "check_order_status": "PPPPP",
    "cancel_order": "PPFPP",
    "change_address": "PFPFF",
    "refund_damaged_item": "FFFFF",
}
V2 = {
    "check_order_status": "PPFPF",
    "cancel_order": "PFPPF",
    "change_address": "FPPFP",
    "refund_damaged_item": "PFFPF",
}


@pytest.mark.parametrize(
    ("matrix", "rate", "at3", "hat3"),
    [
        (V1, Fraction(55, 100), Fraction(725, 1000), Fraction(35, 100)),
        (V2, Fraction(55, 100), Fraction(975, 1000), Fraction(75, 1000)),
    ],
)
def test_article_numbers(
    matrix: dict[str, str], rate: Fraction, at3: Fraction, hat3: Fraction
) -> None:
    by_case = {case: parse_row(row) for case, row in matrix.items()}
    score = score_outcomes(by_case, [1, 3], ErrorPolicy.FAIL, None)
    overall = score.overall
    assert overall.pass_rate == float(rate)
    # Equal n in every case: the pooled rate equals the mean rate.
    assert overall.pooled_pass_rate == float(rate)
    assert overall.cases_with_trials == 4
    assert overall.pass_at_k["1"] == float(rate)
    assert overall.pass_hat_k["1"] == float(rate)
    assert overall.pass_at_k["3"] == float(at3)
    assert overall.pass_hat_k["3"] == float(hat3)
    assert overall.cases_covered == {"1": 4, "3": 4}
    assert overall.cases == 4
    assert [case.case_id for case in score.cases] == list(matrix)


def _closed_form(c: int, n: int, z: float) -> tuple[float, float]:
    p = c / n
    center = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z / (1 + z * z / n) * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return center - half, center + half


def _wilson(c: int, n: int) -> tuple[float, float]:
    interval = wilson_interval(c, n)
    assert interval is not None
    return interval


def _normal_quantile_975(digits: int = 50) -> Decimal:
    """The 0.975 standard normal quantile, by Newton's method on a Decimal erf series."""
    with localcontext() as ctx:
        ctx.prec = digits + 10

        def atan_inverse(x: int) -> Decimal:
            total, term, k, sign = Decimal(0), Decimal(1) / x, 1, 1
            while term / k > Decimal(10) ** -(digits + 8):
                total += sign * term / k
                term /= x * x
                k += 2
                sign = -sign
            return total

        pi = 16 * atan_inverse(5) - 4 * atan_inverse(239)

        def cdf(z: Decimal) -> Decimal:
            x = z / Decimal(2).sqrt()
            total, k, factorial = Decimal(0), 0, Decimal(1)
            while True:
                term = (-1) ** k * x ** (2 * k + 1) / (factorial * (2 * k + 1))
                if abs(term) < Decimal(10) ** -(digits + 8):
                    break
                total += term
                k += 1
                factorial *= k
            return (1 + 2 / pi.sqrt() * total) / 2

        z = Decimal("1.96")
        for _ in range(8):
            density = (-(z * z) / 2).exp() / (2 * pi).sqrt()
            z -= (cdf(z) - Decimal("0.975")) / density
        return +z


def test_z95_is_the_correctly_rounded_normal_quantile() -> None:
    # A literal, so it is the same on every platform; the math library's
    # inv_cdf differs by one unit in the last place between platforms.
    quantile = _normal_quantile_975()
    assert str(quantile).startswith("1.95996398454005423552459443052055")
    assert Z95 == float(str(quantile)) == 1.9599639845400543


def test_wilson_closed_form() -> None:
    low, high = _wilson(4, 5)
    ref_low, ref_high = _closed_form(4, 5, Z95)
    assert low == pytest.approx(ref_low, abs=1e-15)
    assert high == pytest.approx(ref_high, abs=1e-15)
    assert (round(low, 4), round(high, 4)) == (0.3755, 0.9638)


def test_wilson_zero_successes() -> None:
    # Closed form at c = 0: upper bound z^2 / (n + z^2).
    low, high = _wilson(0, 10)
    assert low == 0.0
    assert high == pytest.approx(Z95**2 / (10 + Z95**2), abs=1e-15)
    assert round(high, 4) == 0.2775


@pytest.mark.parametrize(
    ("c", "n", "expected"),
    [
        # Newcombe (1998), Statistics in Medicine 17:857-872, method 3
        # (score interval without continuity correction), four published examples.
        (81, 263, (0.2553, 0.3662)),
        (15, 148, (0.0624, 0.1605)),
        (0, 20, (0.0000, 0.1611)),
        (1, 29, (0.0061, 0.1718)),
    ],
)
def test_wilson_published_values(c: int, n: int, expected: tuple[float, float]) -> None:
    low, high = _wilson(c, n)
    assert (round(low, 4), round(high, 4)) == expected


def test_wilson_symmetry_and_bounds() -> None:
    for n in range(1, 60):
        for c in range(n + 1):
            interval = wilson_interval(c, n)
            mirror = wilson_interval(n - c, n)
            assert interval is not None and mirror is not None
            low, high = interval
            assert 0.0 <= low <= c / n <= high <= 1.0
            assert low == pytest.approx(1.0 - mirror[1], abs=1e-12)
            assert high == pytest.approx(1.0 - mirror[0], abs=1e-12)
    assert _wilson(10, 10)[1] == 1.0


def test_wilson_none_and_invalid() -> None:
    assert wilson_interval(0, 0) is None
    with pytest.raises(ValueError):
        wilson_interval(3, 2)
    with pytest.raises(ValueError):
        wilson_interval(-1, 2)


def test_error_policy_fail_counts_errors_as_failures() -> None:
    outcomes = parse_row("PPETF")
    counts = count_outcomes(outcomes, ErrorPolicy.FAIL)
    assert counts.model_dump() == {
        "trials": 5,
        "passed": 2,
        "failed": 1,
        "errored": 1,
        "timed_out": 1,
        "counted": 5,
    }
    score = score_outcomes({"a": outcomes}, [1, 3], ErrorPolicy.FAIL, None)
    case = score.cases[0]
    assert case.pass_rate == 0.4
    assert case.pass_hat_k["3"] == pass_hat_k(5, 2, 3)


def test_error_policy_exclude_leaves_errors_out() -> None:
    outcomes = parse_row("PPETF")
    counts = count_outcomes(outcomes, ErrorPolicy.EXCLUDE)
    assert counts.counted == 3
    assert (counts.errored, counts.timed_out) == (1, 1)
    score = score_outcomes({"a": outcomes}, [1, 3, 4], ErrorPolicy.EXCLUDE, None)
    case = score.cases[0]
    assert case.pass_rate == float(Fraction(2, 3))
    assert case.pass_at_k["3"] == 1.0
    assert case.pass_hat_k["3"] == 0.0
    # Only three counted trials, so k = 4 has no value.
    assert case.pass_at_k["4"] is None
    assert case.pass_hat_k["4"] is None
    assert score.overall.cases_covered["4"] == 0
    assert score.overall.pass_at_k["4"] is None


def test_all_errors_excluded_gives_no_values() -> None:
    score = score_outcomes({"a": parse_row("EETT")}, [1], ErrorPolicy.EXCLUDE, None)
    case = score.cases[0]
    assert case.counts.counted == 0
    assert case.pass_rate is None
    assert case.ci95 is None
    assert case.pass_at_k == {"1": None}
    assert score.overall.pass_rate is None
    assert score.overall.pooled_pass_rate is None
    assert score.overall.ci95 is None
    assert score.overall.cases_with_trials == 0


def test_overall_pools_trials_and_averages_covered_cases() -> None:
    by_case = {"a": parse_row("PPPF"), "b": parse_row("PF"), "c": parse_row("")}
    score = score_outcomes(by_case, [1, 3], ErrorPolicy.FAIL, None)
    overall = score.overall
    assert overall.counts.trials == 6
    assert overall.counts.passed == 4
    # Mean of the per-case rates over a and b; c has no trial.
    assert overall.pass_rate == float((Fraction(3, 4) + Fraction(1, 2)) / 2)
    assert overall.cases_with_trials == 2
    assert overall.pooled_pass_rate == float(Fraction(4, 6))
    interval = wilson_interval(4, 6)
    assert interval is not None
    assert overall.ci95 is not None
    assert (overall.ci95.low, overall.ci95.high) == interval
    # k = 1: a and b covered (c has no trials); k = 3: only a.
    assert overall.cases_covered == {"1": 2, "3": 1}
    assert overall.pass_at_k["1"] == float((Fraction(3, 4) + Fraction(1, 2)) / 2)
    assert overall.pass_at_k["3"] == pass_at_k(4, 3, 3)
    assert overall.pass_hat_k["3"] == pass_hat_k(4, 3, 3)
    assert overall.cases == 3


def test_score_outcomes_rejects_bad_k() -> None:
    with pytest.raises(ValueError):
        score_outcomes({"a": [Outcome.PASSED]}, [0], ErrorPolicy.FAIL, None)
    with pytest.raises(ValueError):
        score_outcomes({"a": [Outcome.PASSED]}, [1, 1], ErrorPolicy.FAIL, None)


def test_result_keys_are_strings() -> None:
    score = score_outcomes({"a": parse_row("PFP")}, [1, 2], ErrorPolicy.FAIL, None)
    dumped = score.model_dump(mode="json")
    assert set(dumped["cases"][0]["pass_at_k"]) == {"1", "2"}
    assert set(dumped["overall"]["cases_covered"]) == {"1", "2"}
    assert dumped["k"] == [1, 2]


@pytest.mark.parametrize(
    ("row_b", "mean", "pooled"),
    [
        # Each case weighs the same: (1 + 0) / 2, while the pooled rate is 10 / 11.
        ("F", Fraction(1, 2), Fraction(10, 11)),
        # (1 + 1/2) / 2 = 0.75, pooled 11 / 12.
        ("PF", Fraction(3, 4), Fraction(11, 12)),
    ],
)
def test_overall_rate_is_mean_of_cases_not_pooled(
    row_b: str, mean: Fraction, pooled: Fraction
) -> None:
    by_case = {"a": parse_row("PPPPPPPPPP"), "b": parse_row(row_b)}
    overall = score_outcomes(by_case, [1], ErrorPolicy.FAIL, None).overall
    assert overall.pass_rate == float(mean)
    assert overall.pass_at_k["1"] == float(mean)
    assert overall.pass_hat_k["1"] == float(mean)
    assert overall.pooled_pass_rate == float(pooled)
    interval = wilson_interval(pooled.numerator, pooled.denominator)
    assert interval is not None and overall.ci95 is not None
    assert (overall.ci95.low, overall.ci95.high) == interval


def test_k1_means_equal_mean_rate_on_random_matrices() -> None:
    rng = random.Random(2026)
    for _ in range(300):
        cases = rng.randint(1, 8)
        by_case = {
            f"c{i}": [rng.choice(list(Outcome)) for _ in range(rng.randint(1, 12))]
            for i in range(cases)
        }
        for policy in ErrorPolicy:
            overall = score_outcomes(by_case, [1, 2], policy, None).overall
            if overall.cases_with_trials < overall.cases:
                # Under exclude a case may have no counted trial; the means then
                # still agree, all three over the same covered cases.
                assert overall.cases_covered["1"] == overall.cases_with_trials
            assert overall.pass_rate == overall.pass_at_k["1"] == overall.pass_hat_k["1"]


def test_ragged_matrix_overall() -> None:
    by_case = {"a": parse_row("PPPFF"), "b": parse_row("PF")}
    overall = score_outcomes(by_case, [1, 3], ErrorPolicy.FAIL, None).overall
    assert overall.cases_covered == {"1": 2, "3": 1}
    assert overall.cases_with_trials == 2
    assert overall.pass_at_k["3"] == pass_at_k(5, 3, 3)
    assert overall.pass_rate == float((Fraction(3, 5) + Fraction(1, 2)) / 2)


def test_each_exact_value_is_computed_once(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"at": 0, "hat": 0}
    real_at, real_hat = metrics.pass_at_k_exact, metrics.pass_hat_k_exact

    def count_at(n: int, c: int, k: int) -> Fraction | None:
        calls["at"] += 1
        return real_at(n, c, k)

    def count_hat(n: int, c: int, k: int) -> Fraction | None:
        calls["hat"] += 1
        return real_hat(n, c, k)

    monkeypatch.setattr(metrics, "pass_at_k_exact", count_at)
    monkeypatch.setattr(metrics, "pass_hat_k_exact", count_hat)
    by_case = {"a": parse_row("PPF"), "b": parse_row("PF"), "c": parse_row("FFFF")}
    score_outcomes(by_case, [1, 2, 3], ErrorPolicy.FAIL, None)
    assert calls == {"at": 9, "hat": 9}


def test_direct_call_with_gate_on_unscored_k_fails() -> None:
    # The models refuse such a gate; called directly it fails instead of raising.
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_at_k", "k": 4, "min": 0.0}]})
    score = score_outcomes({"a": parse_row("PPPPP")}, [1], ErrorPolicy.FAIL, gate)
    assert score.gate is not None
    [check] = score.gate.checks
    assert check.value is None
    assert not check.ok
    assert check.reason == "k=4 was not scored"
    assert score.gate.result == "fail"
