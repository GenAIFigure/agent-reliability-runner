"""Gate evaluation on overall and per-case metrics."""

from __future__ import annotations

import itertools
import json
import math
import re
from typing import Any

import pytest
from pydantic import ValidationError

from reliability_runner.gate import EXCLUDED_METRIC, evaluate_gate, threshold_ok
from reliability_runner.matrix import parse_row
from reliability_runner.metrics import Z95, score_outcomes, wilson_interval
from reliability_runner.models import (
    GATE_TOLERANCE,
    MAX_N,
    ErrorPolicy,
    Gate,
    Outcome,
    RunSpec,
    RunStatus,
    ScoreResult,
    TrialView,
    trials_needed_for_lower_bound,
)
from reliability_runner.runner import build_junit, build_view
from reliability_runner.store import RunRow

V1 = {
    "check_order_status": "PPPPP",
    "cancel_order": "PPFPP",
    "change_address": "PFPFF",
    "refund_damaged_item": "FFFFF",
}


def _score(
    matrix: dict[str, str],
    gate: dict[str, Any],
    k: list[int] | None = None,
    policy: ErrorPolicy = ErrorPolicy.FAIL,
) -> ScoreResult:
    by_case = {case: parse_row(row) for case, row in matrix.items()}
    return score_outcomes(by_case, k or [1, 3], policy, Gate.model_validate(gate))


def test_mean_scope_pass_and_fail() -> None:
    passing = _score(V1, {"thresholds": [{"metric": "pass_at_k", "k": 3, "min": 0.7}]})
    assert passing.gate is not None
    assert passing.gate.result == "pass"
    assert passing.gate.scope == "mean"
    [check] = passing.gate.checks
    assert check.case_id is None
    assert check.value == 0.725
    assert check.ok

    failing = _score(
        V1,
        {
            "thresholds": [
                {"metric": "pass_at_k", "k": 3, "min": 0.7},
                {"metric": "pass_hat_k", "k": 3, "min": 0.5},
            ]
        },
    )
    assert failing.gate is not None
    assert failing.gate.result == "fail"
    assert [c.ok for c in failing.gate.checks] == [True, False]
    assert failing.gate.checks[1].value == 0.35


def test_boundary_0_4_meets_min_0_4() -> None:
    # cancel_order: pass^3 = C(4,3)/C(5,3) = 0.4 exactly as a fraction.
    score = _score(
        {"cancel_order": "PPFPP"},
        {"scope": "every_case", "thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.4}]},
    )
    assert score.gate is not None
    assert score.gate.result == "pass"
    # 4/10 as a pass rate also meets 0.4.
    rate = _score({"a": "PPPPFFFFFF"}, {"thresholds": [{"metric": "pass_rate", "min": 0.4}]}, k=[1])
    assert rate.gate is not None
    assert rate.gate.checks[0].value == 0.4
    assert rate.gate.result == "pass"
    above = _score(
        {"cancel_order": "PPFPP"},
        {"thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.41}]},
    )
    assert above.gate is not None
    assert above.gate.result == "fail"


def test_threshold_ok_tolerance() -> None:
    assert threshold_ok(0.1 + 0.2, 0.3)
    assert threshold_ok(0.3 - 1e-13, 0.3)
    assert not threshold_ok(0.3 - 1e-9, 0.3)
    assert not threshold_ok(None, 0.0)
    assert threshold_ok(0.0, 0.0)


def test_every_case_scope() -> None:
    score = _score(
        V1,
        {
            "scope": "every_case",
            "thresholds": [
                {"metric": "pass_rate", "min": 0.4},
                {"metric": "pass_hat_k", "k": 3, "min": 0.4},
            ],
        },
    )
    gate = score.gate
    assert gate is not None
    assert gate.scope == "every_case"
    assert len(gate.checks) == 8
    summary = [(c.case_id, c.metric, c.ok) for c in gate.checks]
    assert summary == [
        ("check_order_status", "pass_rate", True),
        ("check_order_status", "pass_hat_k", True),
        ("cancel_order", "pass_rate", True),
        ("cancel_order", "pass_hat_k", True),
        ("change_address", "pass_rate", True),
        ("change_address", "pass_hat_k", False),
        ("refund_damaged_item", "pass_rate", False),
        ("refund_damaged_item", "pass_hat_k", False),
    ]
    assert gate.result == "fail"


def test_none_value_fails() -> None:
    # Two trials only: pass^3 has no value and fails even at min 0.
    score = _score(
        {"short": "PP", "long": "PPPPP"},
        {"scope": "every_case", "thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.0}]},
    )
    gate = score.gate
    assert gate is not None
    short, long = gate.checks
    assert short.value is None and not short.ok
    assert long.value == 1.0 and long.ok
    assert gate.result == "fail"


def test_mean_none_value_fails() -> None:
    score = _score(
        {"a": "EE"},
        {
            "max_excluded_per_case": 2,
            "thresholds": [
                {"metric": "pass_rate", "min": 0.0},
                {"metric": "pass_at_k", "k": 1, "min": 0.0},
            ],
        },
        k=[1],
        policy=ErrorPolicy.EXCLUDE,
    )
    assert score.gate is not None
    assert [c.value for c in score.gate.checks] == [None, None]
    assert [c.reason for c in score.gate.checks] == ["mean covers 0 of 1 cases"] * 2
    assert score.gate.result == "fail"


def test_pass_rate_lower_with_scope_mean_is_refused() -> None:
    with pytest.raises(ValidationError, match="pass_rate_lower needs scope every_case"):
        Gate.model_validate({"thresholds": [{"metric": "pass_rate_lower", "min": 0.3}]})


def test_pass_rate_lower_mean_built_without_validation_fails() -> None:
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_rate", "min": 0.0}]})
    unchecked = Gate.model_construct(
        scope="mean",
        thresholds=[gate.thresholds[0].model_copy(update={"metric": "pass_rate_lower"})],
        max_excluded_per_case=0,
    )
    score = _score(V1, {"thresholds": [{"metric": "pass_rate", "min": 0.0}]})
    result = evaluate_gate(unchecked, score.cases, score.overall, ErrorPolicy.FAIL)
    assert result.result == "fail"
    assert result.checks[0].reason == "pass_rate_lower needs scope every_case"


def test_pass_rate_lower_every_case() -> None:
    score = _score(
        {"a": "PPPPP", "b": "PPFPP"},
        {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": 0.5}]},
    )
    gate = score.gate
    assert gate is not None
    a_low = wilson_interval(5, 5)
    b_low = wilson_interval(4, 5)
    assert a_low is not None and b_low is not None
    assert [c.value for c in gate.checks] == [a_low[0], b_low[0]]
    assert [c.ok for c in gate.checks] == [True, False]


def test_evaluate_gate_direct_unknown_k_fails() -> None:
    score = _score(V1, {"thresholds": [{"metric": "pass_rate", "min": 0.5}]})
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_at_k", "k": 4, "min": 0.0}]})
    result = evaluate_gate(gate, score.cases, score.overall, ErrorPolicy.FAIL)
    assert result.checks[0].value is None
    assert result.checks[0].reason == "k=4 was not scored"
    assert result.result == "fail"


# --- coverage and excluded trials ------------------------------------------------


def test_advisor_reproduction_all_but_one_excluded_now_fails() -> None:
    # One counted pass in 30 trials used to give mean pass rate 1.0 and pass the gate.
    matrix = {"a": "PEEEEEEEEE", "b": "EEEEEEEEEE", "c": "TTTTTTTTTT"}
    gate = {
        "thresholds": [
            {"metric": "pass_rate", "min": 0.9},
            {"metric": "pass_at_k", "k": 1, "min": 0.9},
        ]
    }
    score = _score(matrix, gate, k=[1], policy=ErrorPolicy.EXCLUDE)
    assert score.gate is not None
    assert score.gate.result == "fail"
    rate, at1, *excluded = score.gate.checks
    assert (rate.value, rate.ok, rate.reason) == (1.0, False, "mean covers 1 of 3 cases")
    assert (at1.value, at1.ok, at1.reason) == (1.0, False, "mean covers 1 of 3 cases")
    assert [(c.metric, c.case_id, c.value, c.min, c.ok) for c in excluded] == [
        (EXCLUDED_METRIC, "a", 9.0, 0.0, False),
        (EXCLUDED_METRIC, "b", 10.0, 0.0, False),
        (EXCLUDED_METRIC, "c", 10.0, 0.0, False),
    ]
    assert excluded[0].reason == "9 errored or timed out trials excluded, at most 0 allowed"
    assert all(c.k is None for c in excluded)


def test_case_with_only_errored_trials_fails_the_gate_when_errors_are_excluded() -> None:
    matrix = {"good": "PPPPPPPPPP", "broken": "EEEEEEEEEE"}
    gate: dict[str, Any] = {"thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.9}]}
    score = _score(matrix, gate, k=[3], policy=ErrorPolicy.EXCLUDE)
    assert score.gate is not None
    assert score.gate.result == "fail"
    check = score.gate.checks[0]
    assert (check.value, check.ok, check.reason) == (1.0, False, "mean covers 1 of 2 cases")
    # Tolerating the excluded trials does not fix the coverage.
    gate["max_excluded_per_case"] = 10
    tolerant = _score(matrix, gate, k=[3], policy=ErrorPolicy.EXCLUDE)
    assert tolerant.gate is not None
    assert len(tolerant.gate.checks) == 1
    assert tolerant.gate.result == "fail"


def test_ragged_matrix_mean_k_fails_on_coverage() -> None:
    gate = {
        "thresholds": [
            {"metric": "pass_at_k", "k": 1, "min": 0.5},
            {"metric": "pass_at_k", "k": 3, "min": 0.5},
        ]
    }
    score = _score({"a": "PPPPP", "b": "PP"}, gate)
    assert score.gate is not None
    at1, at3 = score.gate.checks
    assert at1.ok and at1.reason is None
    assert (at3.value, at3.ok, at3.reason) == (1.0, False, "mean covers 1 of 2 cases")
    assert score.gate.result == "fail"


def test_mean_pass_rate_is_case_mean() -> None:
    gate = {"thresholds": [{"metric": "pass_rate", "min": 0.75}]}
    score = _score({"a": "PPPPPPPPPP", "b": "PF"}, gate, k=[1])
    assert score.gate is not None
    assert score.gate.checks[0].value == 0.75
    assert score.gate.result == "pass"
    low = _score({"a": "PPPPPPPPPP", "b": "F"}, gate, k=[1])
    assert low.gate is not None
    # (1 + 0) / 2; the pooled 10/11 would have passed.
    assert low.gate.checks[0].value == 0.5
    assert low.gate.result == "fail"


def test_every_case_none_reasons() -> None:
    gate = {
        "scope": "every_case",
        "max_excluded_per_case": 10,
        "thresholds": [
            {"metric": "pass_hat_k", "k": 3, "min": 0.0},
            {"metric": "pass_rate", "min": 0.0},
        ],
    }
    score = _score({"short": "PP", "none": "EE"}, gate, policy=ErrorPolicy.EXCLUDE)
    assert score.gate is not None
    reasons = [(c.case_id, c.metric, c.ok, c.reason) for c in score.gate.checks]
    assert reasons == [
        ("short", "pass_hat_k", False, "fewer than 3 counted trials"),
        ("short", "pass_rate", True, None),
        ("none", "pass_hat_k", False, "no counted trial"),
        ("none", "pass_rate", False, "no counted trial"),
    ]


def test_excluded_checks_follow_their_case_in_every_case_scope() -> None:
    gate = {
        "scope": "every_case",
        "max_excluded_per_case": 1,
        "thresholds": [{"metric": "pass_rate", "min": 0.5}],
    }
    score = _score({"a": "PPE", "b": "PPET", "c": "PP"}, gate, policy=ErrorPolicy.EXCLUDE)
    assert score.gate is not None
    order = [(c.case_id, c.metric) for c in score.gate.checks]
    assert order == [
        ("a", "pass_rate"),
        ("b", "pass_rate"),
        ("b", EXCLUDED_METRIC),
        ("c", "pass_rate"),
    ]
    extra = score.gate.checks[2]
    assert (extra.value, extra.min, extra.ok) == (2.0, 1.0, False)
    assert score.gate.result == "fail"


def test_excluded_within_limit_adds_no_check() -> None:
    gate = {"max_excluded_per_case": 2, "thresholds": [{"metric": "pass_rate", "min": 0.5}]}
    score = _score({"a": "PPET", "b": "PPE"}, gate, policy=ErrorPolicy.EXCLUDE)
    assert score.gate is not None
    assert [c.metric for c in score.gate.checks] == ["pass_rate"]
    assert score.gate.result == "pass"


def test_policy_fail_adds_no_excluded_check() -> None:
    gate = {"thresholds": [{"metric": "pass_rate", "min": 0.0}]}
    score = _score({"a": "PEEE"}, gate)
    assert score.gate is not None
    assert [c.metric for c in score.gate.checks] == ["pass_rate"]
    assert score.gate.result == "pass"


def test_pass_rate_lower_unreachable_reason() -> None:
    # n = 5: even five passes give a lower bound of 5 / (5 + z^2) = 0.566.
    gate = {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": 0.6}]}
    score = _score({"a": "PPPPP"}, gate, k=[1])
    assert score.gate is not None
    check = score.gate.checks[0]
    assert not check.ok
    assert check.value == pytest.approx(5 / (5 + Z95 * Z95), abs=1e-12)
    assert check.reason == "best reachable lower bound with n=5 is 0.566"
    # Reachable but not reached: no reason, the value says it.
    reachable = _score({"a": "PPPPPPPPPPFFFFFFFFFF"}, gate, k=[1])
    assert reachable.gate is not None
    assert not reachable.gate.checks[0].ok
    assert reachable.gate.checks[0].reason is None


def test_ok_checks_have_no_reason() -> None:
    score = _score(V1, {"thresholds": [{"metric": "pass_at_k", "k": 3, "min": 0.7}]})
    assert score.gate is not None
    assert score.gate.checks[0].ok
    assert score.gate.checks[0].reason is None


# --- pass_rate_lower reachability in the run spec --------------------------------------


def _lower_spec(n: int, minimum: float) -> dict[str, Any]:
    return {
        "target": {"type": "http", "url": "http://127.0.0.1:9/agent"},
        "checker": {"type": "equals", "value": 1},
        "cases": [{"id": "a", "input": {}}],
        "n": n,
        "k": [1],
        "gate": {
            "scope": "every_case",
            "thresholds": [{"metric": "pass_rate_lower", "min": minimum}],
        },
    }


def test_pass_rate_lower_min_1_is_refused_not_a_crash() -> None:
    with pytest.raises(ValidationError, match="pass_rate_lower >= 1 can never pass"):
        RunSpec.model_validate(_lower_spec(200, 1))
    with pytest.raises(ValidationError, match="pass_rate_lower >= 1 can never pass"):
        RunSpec.model_validate(_lower_spec(1, 1.0))


@pytest.mark.parametrize("n", [1, 5, 10, 37, 200])
def test_pass_rate_lower_boundary_agrees_with_the_gate(n: int) -> None:
    # The best lower bound of n trials is accepted and passes the gate on n passes.
    best = n / (n + Z95 * Z95)
    spec = RunSpec.model_validate(_lower_spec(n, best))
    assert spec.gate is not None
    score = _score({"a": "P" * n}, spec.gate.model_dump(), k=[1])
    assert score.gate is not None and score.gate.result == "pass"
    # Just above it is refused, and the n it names is accepted.
    above = best + 1e-9
    if n == MAX_N:
        # No supported n reaches it, and the message says so instead of naming one.
        with pytest.raises(ValidationError, match=rf"no n up to {MAX_N} reaches it"):
            RunSpec.model_validate(_lower_spec(n, above))
        return
    with pytest.raises(ValidationError, match=r"it needs n >= (\d+)") as info:
        RunSpec.model_validate(_lower_spec(n, above))
    match = re.search(r"it needs n >= (\d+)", str(info.value))
    assert match is not None
    need = int(match.group(1))
    assert need == n + 1
    RunSpec.model_validate(_lower_spec(need, above))
    with pytest.raises(ValidationError):
        RunSpec.model_validate(_lower_spec(need - 1, above))


# --- pass_rate_lower: the trial search and the gate use one bound --------------------------


def _all_pass_lower(n: int) -> float:
    bounds = wilson_interval(n, n)
    assert bounds is not None
    return bounds[0]


def _all_pass_meets_gate(n: int, minimum: float) -> bool:
    gate = {"scope": "every_case", "thresholds": [{"metric": "pass_rate_lower", "min": minimum}]}
    score = _score({"a": "P" * n}, gate, k=[1])
    assert score.gate is not None
    return score.gate.result == "pass"


def _spec_accepted(n: int, minimum: float) -> bool:
    try:
        RunSpec.model_validate(_lower_spec(n, minimum))
    except ValidationError:
        return False
    return True


# A minimum whose closed-form bound n / (n + z^2) met the tolerance at n=1 while
# the scored Wilson bound of one passing trial did not (reported against 0.1.1).
ONE_TRIAL_BOUNDARY_MIN = 0.20654931437823754

# With the fixed Z95, one passing trial scores this lower bound on every platform,
# and this is the largest minimum it meets within GATE_TOLERANCE.
ONE_TRIAL_BOUND = 0.20654931437723745
ONE_TRIAL_LARGEST_MIN = 0.20654931437823745

# NormalDist().inv_cdf(0.975), which 0.1.1 used for z: macOS and glibc results.
EARLIER_Z_VALUES = (1.9599639845400534, 1.9599639845400536)

# Minima just below 1. The trial search used to start from an estimate without
# the tolerance and step down one trial at a time, which took minutes or more
# for the minima in the middle of this list.
NEAR_ONE_MINIMA = [
    1 - 1e-6,
    1 - 1e-9,
    1 - 1e-10,
    1 - 2**-39,
    1 - 1.5e-12,
    math.nextafter(1 - 1e-12, 0.0),
    1 - 1e-12,
    1 - 2**-40,
    1 - 2**-52,
    1.0,
]

_TRIAL_SEARCH_TIMING = """
import json, sys, time
from pydantic import ValidationError
from reliability_runner.models import RunSpec, trials_needed_for_lower_bound

out = {}
for text in sys.argv[2:]:
    minimum = float(text)
    start = time.perf_counter()
    trials_needed_for_lower_bound(minimum)
    search = time.perf_counter() - start
    spec = json.loads(sys.argv[1])
    spec["gate"]["thresholds"][0]["min"] = minimum
    start = time.perf_counter()
    try:
        RunSpec.model_validate(spec)
    except ValidationError:
        pass
    validate = time.perf_counter() - start
    out[text] = [search, validate]
print(json.dumps(out))
"""


def test_trial_search_for_minima_near_1_finishes_quickly() -> None:
    # Runs in a child process with a wall-clock cap, so a search that stalls is
    # killed instead of hanging the suite.
    import json
    import os
    import subprocess
    import sys
    from pathlib import Path

    import reliability_runner

    package_root = str(Path(reliability_runner.__file__).resolve().parents[1])
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [package_root, env.get("PYTHONPATH")]))
    spec = json.dumps(_lower_spec(200, 0.5))
    try:
        done = subprocess.run(
            [sys.executable, "-c", _TRIAL_SEARCH_TIMING, spec, *map(repr, NEAR_ONE_MINIMA)],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
            check=True,
        )
    except subprocess.TimeoutExpired:
        pytest.fail("the pass_rate_lower trial search was still running after 30 s")
    timings = json.loads(done.stdout)
    slow = {text: t for text, t in timings.items() if max(t) >= 0.05}
    assert not slow, f"trial search or spec validation took 50 ms or more: {slow}"


@pytest.mark.parametrize("minimum", [0.5, 0.9, 0.97, 0.98, 0.99, 0.995])
def test_trial_search_names_a_supported_count_that_the_gate_accepts(minimum: float) -> None:
    need = trials_needed_for_lower_bound(minimum)
    if need is None:
        assert not _all_pass_meets_gate(MAX_N, minimum)
        return
    assert 1 <= need <= MAX_N
    assert _all_pass_meets_gate(need, minimum)
    if need > 1:
        assert not _all_pass_meets_gate(need - 1, minimum)


def test_trial_search_does_not_go_past_the_maximum_n() -> None:
    above_max = _all_pass_lower(MAX_N) + 1e-9
    assert trials_needed_for_lower_bound(above_max) is None
    with pytest.raises(ValidationError, match=rf"no n up to {MAX_N} reaches it"):
        RunSpec.model_validate(_lower_spec(MAX_N, above_max))
    # With a smaller n, the message also gives the best bound the maximum n reaches.
    with pytest.raises(ValidationError, match=rf"no n up to {MAX_N} reaches it") as info:
        RunSpec.model_validate(_lower_spec(10, above_max))
    assert f"n={MAX_N} gives at most 0.981" in str(info.value)


def test_pass_rate_lower_validation_matches_the_gate_for_every_supported_n() -> None:
    # Validation accepts a pass_rate_lower minimum exactly when an all-pass run
    # with the spec's n passes that gate through the real scoring path.
    mismatches = []
    for n in range(1, MAX_N + 1):
        low = _all_pass_lower(n)
        edge = low + GATE_TOLERANCE
        minima = [
            low,
            math.nextafter(low, 0.0),
            math.nextafter(low, 1.0),
            edge,
            math.nextafter(edge, 0.0),
            math.nextafter(edge, 1.0),
            ONE_TRIAL_BOUNDARY_MIN,
        ]
        for minimum in minima:
            accepted = _spec_accepted(n, minimum)
            passes = _all_pass_meets_gate(n, minimum)
            if accepted != passes:
                mismatches.append((n, minimum, accepted, passes))
    assert not mismatches, mismatches[:10]


def test_one_trial_boundary_minimum_is_refused_with_the_count_that_passes() -> None:
    assert not _all_pass_meets_gate(1, ONE_TRIAL_BOUNDARY_MIN)
    with pytest.raises(ValidationError, match=r"it needs n >= 2\b") as info:
        RunSpec.model_validate(_lower_spec(1, ONE_TRIAL_BOUNDARY_MIN))
    # The best bound is printed with enough digits to show it is below the minimum.
    assert repr(_all_pass_lower(1)) in str(info.value)
    assert _spec_accepted(2, ONE_TRIAL_BOUNDARY_MIN)
    assert _all_pass_meets_gate(2, ONE_TRIAL_BOUNDARY_MIN)


def test_one_trial_boundary_is_the_same_on_every_platform() -> None:
    assert _all_pass_lower(1) == ONE_TRIAL_BOUND
    assert math.nextafter(ONE_TRIAL_LARGEST_MIN, 1.0) == 0.20654931437823748
    assert _spec_accepted(1, ONE_TRIAL_LARGEST_MIN)
    assert _all_pass_meets_gate(1, ONE_TRIAL_LARGEST_MIN)
    assert not _spec_accepted(1, math.nextafter(ONE_TRIAL_LARGEST_MIN, 1.0))
    assert not _all_pass_meets_gate(1, math.nextafter(ONE_TRIAL_LARGEST_MIN, 1.0))
    # The minimum from the report lies above the boundary on every platform.
    assert ONE_TRIAL_BOUNDARY_MIN > ONE_TRIAL_LARGEST_MIN


def _closed_form_rule_admits(n: int, minimum: float, z: float) -> bool:
    """The pass_rate_lower admission rule of 0.1.1: the closed form n / (n + z^2)."""
    if minimum >= 1 - GATE_TOLERANCE:
        return False
    return n / (n + z * z) >= minimum - GATE_TOLERANCE


def test_every_minimum_the_earlier_rule_admitted_is_read_back_from_a_stored_run() -> None:
    # Runs stored by 0.1.1 keep their view and JUnit report after an upgrade,
    # also where the current admission rule refuses their minimum. 0.1.1 took z
    # from the platform's math library, so both of its values are swept.
    unreadable = []
    refused_now = []
    for z, n in itertools.product(EARLIER_Z_VALUES, range(1, MAX_N + 1)):
        closed = n / (n + z * z)
        edge = closed + GATE_TOLERANCE
        minima = [closed, edge, math.nextafter(edge, 0.0), math.nextafter(edge, 1.0)]
        for minimum in (value for value in minima if _closed_form_rule_admits(n, value, z)):
            if not _spec_accepted(n, minimum):
                refused_now.append((n, minimum))
            row = RunRow(
                id="r1",
                name="earlier",
                spec_json=json.dumps(_lower_spec(n, minimum)),
                status=RunStatus.COMPLETED,
                created_at="2026-11-01T00:00:00.000Z",
                updated_at="2026-11-01T00:00:00.000Z",
                error=None,
                trials_total=n,
            )
            trials = [
                TrialView(case_id="a", trial=t, outcome=Outcome.PASSED, detail=None, duration_ms=1)
                for t in range(n)
            ]
            try:
                view = build_view(row, trials)
                build_junit(row, trials, "trials")
            except ValidationError:
                unreadable.append((n, minimum))
                continue
            assert view.score is not None
    assert not unreadable, unreadable[:10]
    # The sweep covers minima that admission refuses now, the n=1 boundary among them.
    assert (1, ONE_TRIAL_BOUNDARY_MIN) in refused_now
