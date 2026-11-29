"""JUnit XML report of a scored run, for CI systems that read test reports.

Both layouts write one <testsuites> element named after the run and one
<testsuite> per case, named after the case id, with the case metrics as
<properties> (pass_rate, ci95_low, ci95_high, pass_at_<k>, pass_hat_<k>,
n, c). A metric without a value is written as an empty property value.

Layout "cases" (default): each case suite holds ONE <testcase name="metrics">
with the same properties and, when trials are given, the outcome of every
trial as one letter (P passed, F failed, E errored, T timed out) in
<system-out>. That testcase has a <failure> only when a gate check for that
case failed (scope every_case, or the excluded trials check); single trials
never fail it, so a passing gate gives a report without failures.

Layout "trials": one <testcase name="trial-<n>"> per trial, n being the
trial number. A failed trial has a <failure>, an errored or timed out trial
an <error type="errored"> or <error type="timed_out">. The ``time``
attribute is the trial duration in seconds, left out when it is unknown.

With a gate, both layouts end with a <testsuite name="(gate)"> (parentheses
cannot occur in a case id) with one <testcase> per gate check, failing when
the check is not ok; the failure message includes the reason.

A run that did not complete (``run_status`` failed or cancelled) gets a
<testsuite name="(run)"> with one <testcase name="status"> holding an
<error type="failed"> or <error type="cancelled">, its message being the run
status and, when there is one, the run error. The report therefore never
reads as green for such a run, in either layout, even when every recorded
trial passed. Its gate is not evaluated, so it has no gate suite.

Trial details and the run error are cut to MAX_DETAIL_CHARS. With
``redact`` it receives each of them twice, as given and with the characters
XML does not allow replaced, and returns the text to write: the replaced
text with every span masked that holds a configured value in either, then
cut. So neither a value that holds such a character nor one that the
replacement completes leaves a part of itself in the report.
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping, Sequence
from typing import Literal

from reliability_runner.gate import EXCLUDED_METRIC
from reliability_runner.models import (
    MAX_DETAIL_CHARS,
    CaseMetrics,
    Outcome,
    RunStatus,
    ScoreResult,
    ThresholdResult,
    TrialView,
)

__all__ = ["GATE_SUITE", "RUN_SUITE", "to_junit_xml"]

# Name of the gate suite; the case id pattern cannot produce it.
GATE_SUITE = "(gate)"
# Name of the suite that reports a run that did not complete; same rule.
RUN_SUITE = "(run)"

_LETTER = {
    Outcome.PASSED: "P",
    Outcome.FAILED: "F",
    Outcome.ERRORED: "E",
    Outcome.TIMED_OUT: "T",
}

# Characters that XML 1.0 does not allow, even escaped: everything outside its Char
# production, #x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF].
# The class spells each boundary as an escape, so the source holds no invisible,
# private use or replacement character.
_INVALID_XML = re.compile(r"[^\t\n\r\x20-\uD7FF\uE000-\uFFFD\U00010000-\U0010FFFF]")


def _clean(text: str) -> str:
    return _INVALID_XML.sub("?", text)


def _number(value: float | int | None) -> str:
    if value is None:
        return ""
    return repr(value)


def _case_properties(case: CaseMetrics) -> list[tuple[str, str]]:
    props = [
        ("pass_rate", _number(case.pass_rate)),
        ("ci95_low", _number(None if case.ci95 is None else case.ci95.low)),
        ("ci95_high", _number(None if case.ci95 is None else case.ci95.high)),
    ]
    props.extend((f"pass_at_{k}", _number(v)) for k, v in case.pass_at_k.items())
    props.extend((f"pass_hat_{k}", _number(v)) for k, v in case.pass_hat_k.items())
    props.append(("n", str(case.counts.counted)))
    props.append(("c", str(case.counts.passed)))
    return props


def _add_properties(parent: ET.Element, props: list[tuple[str, str]]) -> None:
    element = ET.SubElement(parent, "properties")
    for name, value in props:
        ET.SubElement(element, "property", name=name, value=value)


# Called with a text as given and as cleaned (the same length, position by
# position); returns the cleaned text with every span masked that holds a
# configured value in either of them, then cut to MAX_DETAIL_CHARS
# (runner.written_detail).
Redact = Callable[[str, str], str]


def _detail(detail: str | None, fallback: str, redact: Redact | None) -> str:
    text = detail if detail else fallback
    if redact is None:
        return _clean(text[:MAX_DETAIL_CHARS])
    # Both texts: cleaning can break a value (masked in the text as given)
    # or complete one (masked in the cleaned text). Masked before the cut.
    return redact(text, _clean(text))[:MAX_DETAIL_CHARS]


def _set_totals(element: ET.Element, tests: int, failures: int, errors: int) -> None:
    element.set("tests", str(tests))
    element.set("failures", str(failures))
    element.set("errors", str(errors))
    element.set("skipped", "0")


def _check_name(check: ThresholdResult) -> str:
    scope = "mean" if check.case_id is None else f"case {check.case_id}"
    if check.metric == EXCLUDED_METRIC:
        # For this metric ``min`` holds the allowed maximum (see gate.evaluate_gate).
        return f"{scope}: {check.metric} <= {int(check.min)}"
    metric = check.metric if check.k is None else f"{check.metric}[k={check.k}]"
    return f"{scope}: {metric} >= {check.min!r}"


def _check_message(check: ThresholdResult) -> str:
    if check.metric == EXCLUDED_METRIC:
        count = "no value" if check.value is None else str(int(check.value))
        base = f"{count} excluded trials, maximum {int(check.min)}"
    elif check.value is None:
        base = f"no value, minimum {check.min!r}"
    else:
        base = f"{check.value!r} is below the minimum {check.min!r}"
    return _clean(base if check.reason is None else f"{base}: {check.reason}")


def _trials_of(trials: Mapping[str, Sequence[TrialView]], case_id: str) -> list[TrialView]:
    return sorted(trials.get(case_id, ()), key=lambda view: view.trial)


def _cases_suite(
    suite: ET.Element,
    case: CaseMetrics,
    props: list[tuple[str, str]],
    trials: Mapping[str, Sequence[TrialView]] | None,
    failed_checks: list[ThresholdResult],
) -> tuple[int, int, int]:
    testcase = ET.SubElement(suite, "testcase", name="metrics", classname=case.case_id)
    _add_properties(testcase, props)
    failures = 0
    if failed_checks:
        message = "; ".join(_check_name(check) for check in failed_checks)
        failure = ET.SubElement(testcase, "failure", message=_clean(message))
        failure.text = "\n".join(_check_message(check) for check in failed_checks)
        failures = 1
    if trials is not None:
        out = ET.SubElement(testcase, "system-out")
        out.text = "".join(_LETTER[view.outcome] for view in _trials_of(trials, case.case_id))
    return 1, failures, 0


def _trials_suite(
    suite: ET.Element,
    case: CaseMetrics,
    trials: Mapping[str, Sequence[TrialView]],
    redact: Redact | None,
) -> tuple[int, int, int]:
    tests = failures = errors = 0
    for view in _trials_of(trials, case.case_id):
        testcase = ET.SubElement(
            suite, "testcase", name=f"trial-{view.trial}", classname=case.case_id
        )
        if view.duration_ms is not None:
            testcase.set("time", f"{view.duration_ms / 1000:.3f}")
        tests += 1
        if view.outcome is Outcome.FAILED:
            ET.SubElement(testcase, "failure", message=_detail(view.detail, "failed", redact))
            failures += 1
        elif view.outcome in (Outcome.ERRORED, Outcome.TIMED_OUT):
            ET.SubElement(
                testcase,
                "error",
                type=view.outcome.value,
                message=_detail(view.detail, view.outcome.value, redact),
            )
            errors += 1
    return tests, failures, errors


def _run_suite(
    root: ET.Element, run_status: RunStatus, run_error: str | None, redact: Redact | None
) -> None:
    suite = ET.SubElement(root, "testsuite", name=RUN_SUITE)
    _add_properties(suite, [("status", run_status.value)])
    testcase = ET.SubElement(suite, "testcase", name="status", classname=RUN_SUITE)
    message = f"run {run_status.value}" + (f": {run_error}" if run_error else "")
    ET.SubElement(testcase, "error", type=run_status.value, message=_detail(message, "", redact))
    _set_totals(suite, 1, 0, 1)


def to_junit_xml(
    run_name: str,
    score: ScoreResult,
    trials: Mapping[str, Sequence[TrialView]] | None,
    layout: Literal["cases", "trials"] = "cases",
    *,
    run_status: RunStatus | None = None,
    run_error: str | None = None,
    redact: Redact | None = None,
) -> bytes:
    """Render the score as JUnit XML (UTF-8, with an XML declaration).

    ``trials`` maps a case id to its trials; they are written in order of
    TrialView.trial. With layout "cases" it may be None (no outcome string is
    written). Layout "trials" needs it and raises ValueError without it.
    Trials of a case id that is not in the score are ignored.

    ``run_status`` is the status of the run the score belongs to; None (an
    imported matrix) and completed add nothing. Any other status adds the
    run suite with an error naming the status and ``run_error``.

    ``redact`` masks each trial detail and the run error message before it
    is written (the runner passes written_detail with the current settings);
    see Redact for what it receives and returns.
    """
    if layout not in ("cases", "trials"):
        raise ValueError(f"unknown layout {layout!r}: use cases or trials")
    if layout == "trials" and trials is None:
        raise ValueError("layout trials needs the trials")
    failed_by_case: dict[str, list[ThresholdResult]] = {}
    if score.gate is not None:
        for check in score.gate.checks:
            if not check.ok and check.case_id is not None:
                failed_by_case.setdefault(check.case_id, []).append(check)

    root = ET.Element("testsuites", name=_clean(run_name))
    total_tests = total_failures = total_errors = 0
    for case in score.cases:
        suite = ET.SubElement(root, "testsuite", name=case.case_id)
        props = _case_properties(case)
        _add_properties(suite, props)
        if layout == "trials" and trials is not None:
            tests, failures, errors = _trials_suite(suite, case, trials, redact)
        else:
            failed = failed_by_case.get(case.case_id, [])
            tests, failures, errors = _cases_suite(suite, case, props, trials, failed)
        _set_totals(suite, tests, failures, errors)
        total_tests += tests
        total_failures += failures
        total_errors += errors

    if score.gate is not None:
        suite = ET.SubElement(root, "testsuite", name=GATE_SUITE)
        _add_properties(suite, [("result", score.gate.result), ("scope", score.gate.scope)])
        failures = 0
        for check in score.gate.checks:
            testcase = ET.SubElement(
                suite, "testcase", name=_clean(_check_name(check)), classname=GATE_SUITE
            )
            if not check.ok:
                ET.SubElement(testcase, "failure", message=_check_message(check))
                failures += 1
        _set_totals(suite, len(score.gate.checks), failures, 0)
        total_tests += len(score.gate.checks)
        total_failures += failures

    if run_status is not None and run_status is not RunStatus.COMPLETED:
        _run_suite(root, run_status, run_error, redact)
        total_tests += 1
        total_errors += 1

    _set_totals(root, total_tests, total_failures, total_errors)
    ET.indent(root)
    data: bytes = ET.tostring(root, encoding="utf-8", xml_declaration=True)
    return data
