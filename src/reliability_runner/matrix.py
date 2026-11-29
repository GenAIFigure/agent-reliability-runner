"""Success matrices: trial outcomes per case, imported from elsewhere and scored."""

from __future__ import annotations

from reliability_runner.metrics import score_outcomes
from reliability_runner.models import MatrixRow, Outcome, ScoreRequest, ScoreResult, TrialView

__all__ = ["MAX_ROW_TRIALS", "matrix_trials", "parse_matrix", "parse_row", "score_request"]

# Largest number of trials in one matrix row.
MAX_ROW_TRIALS = 10_000

_LETTERS = {
    "P": Outcome.PASSED,
    "F": Outcome.FAILED,
    "E": Outcome.ERRORED,
    "T": Outcome.TIMED_OUT,
}

_NAMES = {
    "passed": Outcome.PASSED,
    "pass": Outcome.PASSED,
    "failed": Outcome.FAILED,
    "fail": Outcome.FAILED,
    "errored": Outcome.ERRORED,
    "error": Outcome.ERRORED,
    "timed_out": Outcome.TIMED_OUT,
    "timeout": Outcome.TIMED_OUT,
}

_ALLOWED_NAMES = "passed, failed, errored, timed_out, pass, fail, error, timeout"


def _check_length(count: int) -> None:
    if count > MAX_ROW_TRIALS:
        raise ValueError(f"a row may hold at most {MAX_ROW_TRIALS} trials, got {count}")


def parse_row(row: MatrixRow) -> list[Outcome]:
    """Parse one matrix row into outcomes, in trial order.

    A string holds one letter per trial: P passed, F failed, E errored,
    T timed out (case-insensitive, whitespace ignored). A list holds booleans
    (true = passed) or outcome names (passed, failed, errored, timed_out, or
    pass, fail, error, timeout; case-insensitive). An empty row is allowed.

    Raises ValueError with the position of the first invalid entry.
    """
    if isinstance(row, str):
        letters = [ch for ch in row if not ch.isspace()]
        _check_length(len(letters))
        outcomes: list[Outcome] = []
        for position, letter in enumerate(letters):
            outcome = _LETTERS.get(letter.upper())
            if outcome is None:
                raise ValueError(f"invalid letter {letter!r} at trial {position}: use P, F, E or T")
            outcomes.append(outcome)
        return outcomes
    if isinstance(row, list):
        _check_length(len(row))
        outcomes = []
        for position, item in enumerate(row):
            if isinstance(item, bool):
                outcomes.append(Outcome.PASSED if item else Outcome.FAILED)
                continue
            if isinstance(item, str):
                outcome = _NAMES.get(item.strip().lower())
                if outcome is not None:
                    outcomes.append(outcome)
                    continue
                raise ValueError(
                    f"invalid outcome {item[:40]!r} at trial {position}: "
                    f"use true, false or one of {_ALLOWED_NAMES}"
                )
            raise ValueError(
                f"invalid entry of type {type(item).__name__} at trial {position}: "
                "use booleans or outcome names"
            )
        return outcomes
    raise ValueError(f"a row must be a string or a list, got {type(row).__name__}")


def parse_matrix(req: ScoreRequest) -> dict[str, list[Outcome]]:
    """Parse every row of the request, in case order.

    Raises ValueError naming the case when a row is invalid.
    """
    by_case: dict[str, list[Outcome]] = {}
    for case_id, row in req.matrix.items():
        try:
            by_case[case_id] = parse_row(row)
        except ValueError as exc:
            raise ValueError(f"case {case_id}: {exc}") from exc
    return by_case


def matrix_trials(by_case: dict[str, list[Outcome]]) -> dict[str, list[TrialView]]:
    """Parsed rows as trial views for the JUnit report.

    Trials are numbered from 0 in row order, as the runner numbers them. A
    matrix holds no details or durations, so both are None.
    """
    return {
        case_id: [
            TrialView(case_id=case_id, trial=index, outcome=outcome, detail=None, duration_ms=None)
            for index, outcome in enumerate(outcomes)
        ]
        for case_id, outcomes in by_case.items()
    }


def score_request(
    req: ScoreRequest, by_case: dict[str, list[Outcome]] | None = None
) -> ScoreResult:
    """Score an imported success matrix.

    ``by_case`` is the result of parse_matrix(req) when the caller already has
    it; otherwise the rows are parsed here. Raises ValueError naming the case
    when a row is invalid. ScoreRequest already refuses a gate on a k that is
    not in ``req.k``.
    """
    if by_case is None:
        by_case = parse_matrix(req)
    return score_outcomes(by_case, req.k, req.error_policy, req.gate)
