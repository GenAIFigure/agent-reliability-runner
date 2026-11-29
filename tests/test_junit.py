"""JUnit XML output in both layouts, parsed back with ElementTree."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
from servers import make_settings

from reliability_runner.config import Settings
from reliability_runner.junit import GATE_SUITE, RUN_SUITE, _clean, to_junit_xml
from reliability_runner.matrix import parse_row
from reliability_runner.metrics import score_outcomes, wilson_interval
from reliability_runner.models import (
    MAX_DETAIL_CHARS,
    ErrorPolicy,
    Gate,
    Outcome,
    RunStatus,
    ScoreResult,
    TrialView,
)

P, F, E, T = Outcome.PASSED, Outcome.FAILED, Outcome.ERRORED, Outcome.TIMED_OUT


def _views(
    case_id: str, rows: list[tuple[Outcome, str | None, int | None]], start: int = 0
) -> list[TrialView]:
    return [
        TrialView(case_id=case_id, trial=start + i, outcome=o, detail=d, duration_ms=ms)
        for i, (o, d, ms) in enumerate(rows)
    ]


TRIALS: dict[str, list[TrialView]] = {
    "cancel_order": _views(
        "cancel_order",
        [(P, None, 120), (P, None, 80), (F, "value differs", 95), (P, None, 101), (P, None, None)],
    ),
    "change_address": _views(
        "change_address",
        [(P, None, 1500), (E, "exit code 3", 2), (T, None, 30000), (F, None, 7)],
    ),
}

EVERY_CASE = Gate.model_validate(
    {
        "scope": "every_case",
        "thresholds": [
            {"metric": "pass_hat_k", "k": 3, "min": 0.4},
            {"metric": "pass_rate", "min": 0.5},
        ],
    }
)


def _score(gate: Gate | None, policy: ErrorPolicy = ErrorPolicy.FAIL) -> ScoreResult:
    by_case = {case: [view.outcome for view in rows] for case, rows in TRIALS.items()}
    return score_outcomes(by_case, [1, 3], policy, gate)


def _parse(data: bytes) -> ET.Element:
    assert data.startswith(b"<?xml version='1.0' encoding='utf-8'?>")
    return ET.fromstring(data)  # noqa: S314 (output of our own serializer)


def _props(element: ET.Element) -> dict[str, str]:
    container = element.find("properties")
    assert container is not None
    return {p.attrib["name"]: p.attrib["value"] for p in container.findall("property")}


def _totals(element: ET.Element) -> tuple[str, str, str]:
    return (element.attrib["tests"], element.attrib["failures"], element.attrib["errors"])


# --- layout cases (default) ------------------------------------------------------------


def test_cases_layout_is_default_with_one_metrics_testcase_per_case() -> None:
    root = _parse(to_junit_xml("nightly", _score(None), TRIALS))
    assert root.tag == "testsuites"
    assert root.attrib["name"] == "nightly"
    suites = root.findall("testsuite")
    assert [s.attrib["name"] for s in suites] == ["cancel_order", "change_address"]
    outcome_strings = []
    for suite in suites:
        [testcase] = suite.findall("testcase")
        assert testcase.attrib["name"] == "metrics"
        assert testcase.attrib["classname"] == suite.attrib["name"]
        assert testcase.find("failure") is None and testcase.find("error") is None
        assert _props(testcase) == _props(suite)
        assert _totals(suite) == ("1", "0", "0")
        out = testcase.find("system-out")
        assert out is not None
        outcome_strings.append(out.text)
    assert outcome_strings == ["PPFPP", "PETF"]
    assert _totals(root) == ("2", "0", "0")
    assert to_junit_xml("nightly", _score(None), TRIALS, "cases") == to_junit_xml(
        "nightly", _score(None), TRIALS
    )


def test_cases_layout_without_trials_has_no_outcome_string() -> None:
    root = _parse(to_junit_xml("matrix", _score(None), None))
    for suite in root.findall("testsuite"):
        [testcase] = suite.findall("testcase")
        assert testcase.find("system-out") is None
    assert _totals(root) == ("2", "0", "0")


def test_outcome_string_follows_trial_numbers() -> None:
    views = _views("a", [(P, None, None), (F, None, None), (E, None, None)])
    shuffled = {"a": list(reversed(views))}
    score = score_outcomes({"a": [P, F, E]}, [1], ErrorPolicy.FAIL, None)
    root = _parse(to_junit_xml("r", score, shuffled))
    out = root.find("testsuite/testcase/system-out")
    assert out is not None
    assert out.text == "PFE"


def test_properties() -> None:
    root = _parse(to_junit_xml("nightly", _score(None), TRIALS))
    cancel = root.findall("testsuite")[0]
    props = _props(cancel)
    low, high = wilson_interval(4, 5) or (0.0, 0.0)
    assert props == {
        "pass_rate": "0.8",
        "ci95_low": repr(low),
        "ci95_high": repr(high),
        "pass_at_1": "0.8",
        "pass_at_3": "1.0",
        "pass_hat_1": "0.8",
        "pass_hat_3": "0.4",
        "n": "5",
        "c": "4",
    }
    assert float(props["ci95_low"]) == low


def test_missing_values_are_empty_properties() -> None:
    score = score_outcomes({"short": parse_row("PP")}, [1, 3], ErrorPolicy.FAIL, None)
    root = _parse(to_junit_xml("r", score, None))
    props = _props(root.findall("testsuite")[0])
    assert props["pass_at_3"] == ""
    assert props["pass_hat_3"] == ""
    assert props["n"] == "2"


def test_cases_layout_fails_a_case_only_on_its_gate_checks() -> None:
    score = _score(EVERY_CASE)
    assert score.gate is not None
    root = _parse(to_junit_xml("nightly", score, TRIALS))
    cancel, change, gate = root.findall("testsuite")
    assert cancel.find("testcase/failure") is None
    assert _totals(cancel) == ("1", "0", "0")
    failure = change.find("testcase/failure")
    assert failure is not None
    # change_address: pass^3 = 0 (one pass of four) and pass rate 0.25.
    assert failure.attrib["message"] == (
        "case change_address: pass_hat_k[k=3] >= 0.4; case change_address: pass_rate >= 0.5"
    )
    assert _totals(change) == ("1", "1", "0")
    assert gate.attrib["name"] == GATE_SUITE == "(gate)"
    assert _totals(gate) == ("4", "2", "0")
    assert _totals(root) == ("6", "3", "0")


def test_cases_layout_with_passing_gate_has_no_failures() -> None:
    # Mean pass@3 = (1 + 0.75) / 2 = 0.875; failed and errored trials do not show up as failures.
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_at_k", "k": 3, "min": 0.85}]})
    score = _score(gate)
    assert score.gate is not None and score.gate.result == "pass"
    root = _parse(to_junit_xml("nightly", score, TRIALS))
    assert _totals(root) == ("3", "0", "0")
    trials = _parse(to_junit_xml("nightly", score, TRIALS, layout="trials"))
    assert _totals(trials) == ("10", "2", "2")


def test_cases_layout_mean_gate_failure_is_only_in_gate_suite() -> None:
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.5}]})
    root = _parse(to_junit_xml("nightly", _score(gate), TRIALS))
    suites = root.findall("testsuite")
    assert all(s.find("testcase/failure") is None for s in suites[:-1])
    assert _totals(suites[-1]) == ("1", "1", "0")
    assert _totals(root) == ("3", "1", "0")


def test_excluded_check_fails_its_case_and_names_the_maximum() -> None:
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_rate", "min": 0.0}]})
    score = _score(gate, ErrorPolicy.EXCLUDE)
    root = _parse(to_junit_xml("nightly", score, TRIALS))
    cancel, change, gate_suite = root.findall("testsuite")
    assert cancel.find("testcase/failure") is None
    failure = change.find("testcase/failure")
    assert failure is not None
    assert failure.attrib["message"] == "case change_address: excluded_trials <= 0"
    names = [tc.attrib["name"] for tc in gate_suite.findall("testcase")]
    assert names == ["mean: pass_rate >= 0.0", "case change_address: excluded_trials <= 0"]
    gate_failure = gate_suite.findall("testcase")[1].find("failure")
    assert gate_failure is not None
    assert gate_failure.attrib["message"] == (
        "2 excluded trials, maximum 0: 2 errored or timed out trials excluded, at most 0 allowed"
    )


# --- layout trials -----------------------------------------------------------------------


def test_trials_layout_counts_names_and_times() -> None:
    root = _parse(to_junit_xml("nightly", _score(None), TRIALS, layout="trials"))
    cancel, change = root.findall("testsuite")
    cases = cancel.findall("testcase")
    assert [tc.attrib["name"] for tc in cases] == [f"trial-{i}" for i in range(5)]
    assert [tc.get("time") for tc in cases] == ["0.120", "0.080", "0.095", "0.101", None]
    assert _totals(cancel) == ("5", "1", "0")
    failure = cases[2].find("failure")
    assert failure is not None
    assert failure.attrib["message"] == "value differs"

    assert _totals(change) == ("4", "1", "2")
    tcs = change.findall("testcase")
    assert tcs[0].find("failure") is None and tcs[0].find("error") is None
    errored = tcs[1].find("error")
    timed_out = tcs[2].find("error")
    assert errored is not None and timed_out is not None
    assert errored.attrib == {"type": "errored", "message": "exit code 3"}
    assert timed_out.attrib == {"type": "timed_out", "message": "timed_out"}
    assert tcs[2].attrib["time"] == "30.000"
    assert tcs[3].find("failure") is not None
    assert cancel.find("testcase/system-out") is None
    assert _totals(root) == ("9", "2", "2")


def test_trials_layout_uses_trial_numbers_in_order() -> None:
    views = _views("a", [(P, None, None), (F, None, None)], start=7)
    score = score_outcomes({"a": [P, F]}, [1], ErrorPolicy.FAIL, None)
    root = _parse(to_junit_xml("r", score, {"a": list(reversed(views))}, layout="trials"))
    names = [tc.attrib["name"] for tc in root.findall("testsuite/testcase")]
    assert names == ["trial-7", "trial-8"]


def test_trials_layout_with_gate() -> None:
    score = _score(EVERY_CASE)
    root = _parse(to_junit_xml("nightly", score, TRIALS, layout="trials"))
    gate = root.findall("testsuite")[-1]
    assert gate.attrib["name"] == "(gate)"
    assert _totals(gate) == ("4", "2", "0")
    assert _totals(root) == ("13", "4", "2")


def test_trials_layout_needs_trials() -> None:
    with pytest.raises(ValueError, match="layout trials needs the trials"):
        to_junit_xml("r", _score(None), None, layout="trials")
    with pytest.raises(ValueError, match="unknown layout"):
        to_junit_xml("r", _score(None), TRIALS, layout="other")  # type: ignore[arg-type]


# --- gate suite ------------------------------------------------------------------------


def test_gate_suite_names_and_properties() -> None:
    score = _score(EVERY_CASE)
    assert score.gate is not None
    root = _parse(to_junit_xml("nightly", score, TRIALS))
    gate = root.findall("testsuite")[-1]
    checks = gate.findall("testcase")
    assert len(checks) == len(score.gate.checks) == 4
    assert checks[0].attrib["name"] == "case cancel_order: pass_hat_k[k=3] >= 0.4"
    assert all(tc.attrib["classname"] == "(gate)" for tc in checks)
    failed = [tc.attrib["name"] for tc in checks if tc.find("failure") is not None]
    assert failed == [
        "case change_address: pass_hat_k[k=3] >= 0.4",
        "case change_address: pass_rate >= 0.5",
    ]
    assert _props(gate) == {"result": "fail", "scope": "every_case"}


def test_gate_message_includes_reason() -> None:
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.1}]})
    score = score_outcomes(
        {"a": parse_row("PPPPP"), "b": parse_row("PP")}, [3], ErrorPolicy.FAIL, gate
    )
    root = _parse(to_junit_xml("r", score, None))
    failure = root.findall("testsuite")[-1].find("testcase/failure")
    assert failure is not None
    assert failure.attrib["message"] == "1.0 is below the minimum 0.1: mean covers 1 of 2 cases"
    every = Gate.model_validate(
        {"scope": "every_case", "thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.1}]}
    )
    score = score_outcomes({"a": parse_row("PP")}, [3], ErrorPolicy.FAIL, every)
    root = _parse(to_junit_xml("r", score, None))
    failure = root.findall("testsuite")[-1].find("testcase/failure")
    assert failure is not None
    assert failure.attrib["message"] == "no value, minimum 0.1: fewer than 3 counted trials"


def test_case_named_gate_does_not_clash_with_gate_suite() -> None:
    gate = Gate.model_validate({"thresholds": [{"metric": "pass_rate", "min": 0.5}]})
    score = score_outcomes({"gate": parse_row("PPF")}, [1], ErrorPolicy.FAIL, gate)
    trials = {"gate": _views("gate", [(P, None, None), (P, None, None), (F, None, None)])}
    for layout in ("cases", "trials"):
        root = _parse(to_junit_xml("r", score, trials, layout=layout))  # type: ignore[arg-type]
        names = [s.attrib["name"] for s in root.findall("testsuite")]
        assert names == ["gate", "(gate)"]


# --- escaping ------------------------------------------------------------------------


def test_invalid_xml_characters_are_replaced_and_details_cut() -> None:
    trials = {"a": _views("a", [(F, "bad\x00byte\x1b[0m", None), (E, "x" * 2000, None)])}
    score = score_outcomes({"a": [F, E]}, [1], ErrorPolicy.FAIL, None)
    root = _parse(to_junit_xml("run\x01", score, trials, layout="trials"))
    assert root.attrib["name"] == "run?"
    failure = root.find("testsuite/testcase/failure")
    error = root.find("testsuite/testcase/error")
    assert failure is not None and error is not None
    assert failure.attrib["message"] == "bad?byte?[0m"
    assert len(error.attrib["message"]) == MAX_DETAIL_CHARS


def _xml_char(code: int) -> bool:
    """The Char production of XML 1.0 (section 2.2), written as numbers."""
    return (
        code in (0x9, 0xA, 0xD)
        or 0x20 <= code <= 0xD7FF
        or 0xE000 <= code <= 0xFFFD
        or 0x10000 <= code <= 0x10FFFF
    )


def test_cleaning_keeps_exactly_the_xml_characters() -> None:
    # Every code point, lone surrogates included, against the production.
    every = "".join(map(chr, range(0x110000)))
    cleaned = _clean(every)
    assert len(cleaned) == len(every)
    wrong = [
        f"U+{code:04X}"
        for code, char in enumerate(cleaned)
        if char != (chr(code) if _xml_char(code) else "?")
    ]
    assert wrong == []


@pytest.mark.parametrize(
    ("code", "kept"),
    [
        (0x0, False),
        (0x8, False),
        (0x9, True),
        (0xA, True),
        (0xB, False),
        (0xC, False),
        (0xD, True),
        (0xE, False),
        (0x1F, False),
        (0x20, True),
        (0xD7FF, True),
        (0xD800, False),
        (0xDFFF, False),
        (0xE000, True),
        (0xFFFD, True),
        (0xFFFE, False),
        (0xFFFF, False),
        (0x10000, True),
        (0x10FFFF, True),
    ],
    ids=lambda value: (
        ("kept" if value else "replaced") if isinstance(value, bool) else f"U+{value:04X}"
    ),
)
def test_cleaning_at_each_range_boundary(code: int, kept: bool) -> None:
    text = f"a{chr(code)}b"
    assert _clean(text) == (text if kept else "a?b")


def test_kept_boundary_characters_survive_the_report() -> None:
    name = "".join(map(chr, (0x20, 0xD7FF, 0xE000, 0xFFFD, 0x10000, 0x10FFFF)))
    score = score_outcomes({"a": [P]}, [1], ErrorPolicy.FAIL, None)
    assert _parse(to_junit_xml(name, score, None)).attrib["name"] == name


# --- run status -------------------------------------------------------------------------


@pytest.mark.parametrize("layout", ["cases", "trials"])
def test_failed_run_has_a_run_level_error(layout: str) -> None:
    data = to_junit_xml(
        "run",
        _score(None),
        TRIALS,
        layout=layout,  # type: ignore[arg-type]
        run_status=RunStatus.FAILED,
        run_error="run exceeded RUNNER_MAX_RUN_SECONDS",
    )
    root = _parse(data)
    suite = root.find(f"testsuite[@name='{RUN_SUITE}']")
    assert suite is not None
    assert _totals(suite) == ("1", "0", "1")
    assert _props(suite) == {"status": "failed"}
    error = suite.find("testcase[@name='status']/error")
    assert error is not None
    assert error.attrib == {
        "type": "failed",
        "message": "run failed: run exceeded RUNNER_MAX_RUN_SECONDS",
    }
    # The run error is counted in the root totals next to the trial errors.
    trial_errors = 2 if layout == "trials" else 0
    assert int(root.attrib["errors"]) == trial_errors + 1


@pytest.mark.parametrize("layout", ["cases", "trials"])
def test_cancelled_run_has_a_cancellation_error(layout: str) -> None:
    data = to_junit_xml(
        "run",
        _score(None),
        TRIALS,
        layout=layout,  # type: ignore[arg-type]
        run_status=RunStatus.CANCELLED,
    )
    error = _parse(data).find(f"testsuite[@name='{RUN_SUITE}']/testcase/error")
    assert error is not None
    assert error.attrib == {"type": "cancelled", "message": "run cancelled"}


def test_completed_run_or_matrix_has_no_run_suite() -> None:
    for status in (None, RunStatus.COMPLETED):
        root = _parse(to_junit_xml("run", _score(None), TRIALS, run_status=status))
        assert root.find(f"testsuite[@name='{RUN_SUITE}']") is None
        assert root.attrib["errors"] == "0"


# --- masking around XML cleaning -----------------------------------------------------

# U+000B is not allowed in XML 1.0 and is written as "?". One configured value
# holds it, the other is what the cleaning writes.
SPLIT = "orchid\x0bmaple"
SPLIT_SECRETS = {"in the given text": "orchid\x0bmaple", "in the cleaned text": "orchid?maple"}


def _written(settings: Settings, given: str, written: str) -> str:
    # Imported here, so the rest of this module does not depend on the helper.
    from reliability_runner.runner import written_detail

    return written_detail(settings, given, written)


def _masked_messages(data: bytes) -> dict[str, str]:
    messages: dict[str, str] = {}
    for suite in _parse(data).iter("testsuite"):
        for testcase in suite.iter("testcase"):
            for element in testcase:
                if element.tag in ("failure", "error"):
                    messages[f"{suite.attrib['name']}/{testcase.attrib['name']}"] = element.attrib[
                        "message"
                    ]
    return messages


def test_redact_gets_the_given_and_the_cleaned_text() -> None:
    seen: list[tuple[str, ...]] = []

    def redact(*texts: str) -> str:
        seen.append(texts)
        return "masked"

    trials = {"a": _views("a", [(F, f"saw {SPLIT}", None)])}
    score = score_outcomes({"a": [F]}, [1], ErrorPolicy.FAIL, None)
    data = to_junit_xml(
        "r",
        score,
        trials,
        layout="trials",
        run_status=RunStatus.FAILED,
        run_error=SPLIT,
        redact=redact,
    )
    assert seen == [
        (f"saw {SPLIT}", "saw orchid?maple"),
        (f"run failed: {SPLIT}", "run failed: orchid?maple"),
    ]
    assert _masked_messages(data) == {"a/trial-0": "masked", "(run)/status": "masked"}


@pytest.mark.parametrize("layout", ["cases", "trials"])
@pytest.mark.parametrize("secret", SPLIT_SECRETS.values(), ids=SPLIT_SECRETS.keys())
def test_a_value_on_either_side_of_xml_cleaning_is_masked(
    tmp_path: Path, layout: str, secret: str
) -> None:
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    trials = {"a": _views("a", [(F, f"saw {SPLIT} here", None), (T, SPLIT, None)])}
    score = score_outcomes({"a": [F, T]}, [1], ErrorPolicy.FAIL, None)
    data = to_junit_xml(
        "r",
        score,
        trials,
        layout=layout,  # type: ignore[arg-type]
        run_status=RunStatus.CANCELLED,
        run_error=f"stopped at {SPLIT}",
        redact=lambda g, w: _written(settings, g, w),
    )
    expected = {"(run)/status": "run cancelled: stopped at [redacted]"}
    if layout == "trials":
        expected["a/trial-0"] = "saw [redacted] here"
        expected["a/trial-1"] = "[redacted]"
    assert _masked_messages(data) == expected
    text = data.decode()
    assert "orchid" not in text and "maple" not in text


@pytest.mark.parametrize("secret", SPLIT_SECRETS.values(), ids=SPLIT_SECRETS.keys())
def test_a_value_split_by_xml_cleaning_is_masked_before_the_cut(
    tmp_path: Path, secret: str
) -> None:
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": secret})
    lead = "x" * (MAX_DETAIL_CHARS - 5)
    trials = {"a": _views("a", [(E, f"{lead} {SPLIT}", None)])}
    score = score_outcomes({"a": [E]}, [1], ErrorPolicy.FAIL, None)
    data = to_junit_xml(
        "r", score, trials, layout="trials", redact=lambda g, w: _written(settings, g, w)
    )
    assert _masked_messages(data) == {"a/trial-0": f"{lead} [redacted]"[:MAX_DETAIL_CHARS]}
    assert "orc" not in data.decode()


def test_values_that_overlap_across_xml_cleaning_are_both_masked(tmp_path: Path) -> None:
    # "maple\x0bfern" occurs only as given, "oak?maple" only as cleaned.
    environ = {"RUNNER_SECRET_A": "maple\x0bfern", "RUNNER_SECRET_B": "oak?maple"}
    settings = make_settings(tmp_path, environ=environ)
    given = "saw oak\x0bmaple\x0bfern here"
    assert _written(settings, given, given.replace("\x0b", "?")) == "saw [redacted] here"
    trials = {"a": _views("a", [(F, given, None)])}
    score = score_outcomes({"a": [F]}, [1], ErrorPolicy.FAIL, None)
    data = to_junit_xml(
        "r", score, trials, layout="trials", redact=lambda g, w: _written(settings, g, w)
    )
    assert _masked_messages(data) == {"a/trial-0": "saw [redacted] here"}


def test_written_detail_without_cleaning_matches_the_stored_masking(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, environ={"RUNNER_SECRET_X": "maple"})
    text = "a maple and " + "y" * 300
    assert _written(settings, text, text) == settings.redact(text, limit=MAX_DETAIL_CHARS)
    assert _written(make_settings(tmp_path), SPLIT, "orchid?maple") == "orchid?maple"
