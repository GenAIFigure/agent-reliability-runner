"""Parsing and scoring of success matrices."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from reliability_runner.matrix import (
    MAX_ROW_TRIALS,
    matrix_trials,
    parse_matrix,
    parse_row,
    score_request,
)
from reliability_runner.models import ErrorPolicy, Outcome, ScoreRequest

P, F, E, T = Outcome.PASSED, Outcome.FAILED, Outcome.ERRORED, Outcome.TIMED_OUT


def test_letters_case_insensitive_and_whitespace_ignored() -> None:
    assert parse_row("PFET") == [P, F, E, T]
    assert parse_row(" p f\te\nt ") == [P, F, E, T]
    assert parse_row("") == []
    assert parse_row("   ") == []


def test_list_of_booleans() -> None:
    assert parse_row([True, False, True]) == [P, F, P]
    assert parse_row([]) == []


def test_list_of_names() -> None:
    row: list[bool | str] = [
        "passed",
        "failed",
        "errored",
        "timed_out",
        "pass",
        "fail",
        "error",
        "timeout",
        " PASSED ",
        True,
    ]
    assert parse_row(row) == [P, F, E, T, P, F, E, T, P, P]


@pytest.mark.parametrize(
    ("row", "fragment"),
    [
        ("PPX", "'X' at trial 2"),
        ("P1", "'1' at trial 1"),
        (["passed", "maybe"], "'maybe' at trial 1"),
        (["P"], "'P' at trial 0"),
        ([True, 3], "type int at trial 1"),
        ([None], "type NoneType at trial 0"),
    ],
)
def test_invalid_rows(row: object, fragment: str) -> None:
    with pytest.raises(ValueError, match="invalid") as info:
        parse_row(row)  # type: ignore[arg-type]
    assert fragment in str(info.value)


def test_row_not_string_or_list() -> None:
    with pytest.raises(ValueError, match="string or a list"):
        parse_row(5)  # type: ignore[arg-type]


def test_row_length_limit() -> None:
    assert len(parse_row("P" * MAX_ROW_TRIALS)) == MAX_ROW_TRIALS
    with pytest.raises(ValueError, match="at most"):
        parse_row("P" * (MAX_ROW_TRIALS + 1))
    with pytest.raises(ValueError, match="at most"):
        parse_row([True] * (MAX_ROW_TRIALS + 1))


def test_score_request_keeps_case_order() -> None:
    req = ScoreRequest(matrix={"b": "PF", "a": [True, True], "c": ""}, k=[2, 1])
    score = score_request(req)
    assert [case.case_id for case in score.cases] == ["b", "a", "c"]
    assert score.k == [1, 2]
    assert score.error_policy is ErrorPolicy.FAIL
    assert score.gate is None
    empty = score.cases[2]
    assert empty.counts.trials == 0
    assert empty.pass_rate is None
    assert empty.ci95 is None
    assert empty.pass_at_k == {"1": None, "2": None}
    assert empty.pass_hat_k == {"1": None, "2": None}


def test_score_request_from_json() -> None:
    req = ScoreRequest.model_validate_json(
        '{"matrix": {"x": "PPETF", "y": [true, "timeout"]}, "k": [1], "error_policy": "exclude"}'
    )
    score = score_request(req)
    assert score.cases[0].counts.counted == 3
    assert score.cases[1].counts.counted == 1
    assert score.overall.counts.timed_out == 2


def test_score_request_names_the_bad_case() -> None:
    req = ScoreRequest(matrix={"good": "PP", "bad": "PQ"}, k=[1])
    with pytest.raises(ValueError, match="case bad: invalid letter 'Q'"):
        score_request(req)


def test_gate_k_must_be_in_k() -> None:
    # Rejected by the model, so POST /score answers 422 before any scoring.
    with pytest.raises(ValueError, match="k=3"):
        ScoreRequest.model_validate(
            {
                "matrix": {"a": "PPP"},
                "k": [1],
                "gate": {"thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.5}]},
            }
        )


def test_model_rejects_bad_case_id() -> None:
    with pytest.raises(ValidationError):
        ScoreRequest.model_validate({"matrix": {"bad id": "P"}, "k": [1]})


def test_parse_matrix_and_trial_views() -> None:
    req = ScoreRequest(matrix={"b": "PF", "a": [True, "timeout"]}, k=[1])
    by_case = parse_matrix(req)
    assert by_case == {"b": [P, F], "a": [P, T]}
    views = matrix_trials(by_case)
    assert list(views) == ["b", "a"]
    assert [(v.case_id, v.trial, v.outcome, v.detail, v.duration_ms) for v in views["a"]] == [
        ("a", 0, P, None, None),
        ("a", 1, T, None, None),
    ]
    assert score_request(req, by_case) == score_request(req)


def test_parse_matrix_names_the_bad_case() -> None:
    req = ScoreRequest(matrix={"good": "PP", "bad": "PQ"}, k=[1])
    with pytest.raises(ValueError, match="case bad: invalid letter 'Q'"):
        parse_matrix(req)


# Review finding 13: a JSON number in a list row must not become a boolean.
NUMERIC_ROW_REQUEST = {
    "matrix": {"a": [1]},
    "k": [1],
    "gate": {"thresholds": [{"metric": "pass_rate", "min": 1}]},
}


@pytest.mark.parametrize("entry", [1, 0, 1.0, "1", "true", "yes"])
def test_score_request_refuses_non_boolean_list_entries(entry: object) -> None:
    request = {**NUMERIC_ROW_REQUEST, "matrix": {"a": [entry]}}
    # Numbers fail model validation (StrictBool); strings fail as unknown outcome names.
    with pytest.raises(ValueError):
        score_request(ScoreRequest.model_validate(request))


def test_score_request_from_json_keeps_booleans() -> None:
    req = ScoreRequest.model_validate_json('{"matrix": {"a": [true, false]}, "k": [1]}')
    assert parse_matrix(req) == {"a": [P, F]}
