"""The score subcommand, through main()."""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest

from reliability_runner import __version__
from reliability_runner.cli import format_table, main
from reliability_runner.matrix import score_request
from reliability_runner.models import ScoreRequest

V1 = {
    "check_order_status": "PPPPP",
    "cancel_order": "PPFPP",
    "change_address": "PFPFF",
    "refund_damaged_item": "FFFFF",
}


def _write(tmp_path: Path, name: str, data: Any) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(data), encoding="utf-8")
    return str(path)


def test_no_gate_exits_0_and_prints_table(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    matrix = _write(tmp_path, "m.json", {"matrix": V1})
    assert main(["score", matrix, "--k", "1,3"]) == 0
    out = capsys.readouterr().out
    lines = out.splitlines()
    assert lines[0].split() == [
        "case",
        "trials",
        "passed",
        "failed",
        "errored",
        "timed_out",
        "rate",
        "ci95",
        "pass@1",
        "pass@3",
        "pass^1",
        "pass^3",
    ]
    cancel = next(line for line in lines if line.startswith("cancel_order"))
    assert cancel.split()[1:7] == ["5", "4", "1", "0", "0", "0.800"]
    assert cancel.split()[-1] == "0.400"
    overall = next(line for line in lines if line.startswith("(overall)"))
    assert overall.split()[-4:] == ["0.550", "0.725", "0.550", "0.350"]
    assert "gate" not in out


def test_gate_pass_exits_0(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    matrix = _write(tmp_path, "m.json", {"matrix": V1})
    gate = _write(tmp_path, "g.json", {"thresholds": [{"metric": "pass_at_k", "k": 3, "min": 0.7}]})
    assert main(["score", matrix, "--k", "1,3", "--gate", gate]) == 0
    out = capsys.readouterr().out
    assert "gate (mean): pass" in out
    assert "ok    mean: pass_at_k[k=3] = 0.725 (min 0.7)" in out


def test_gate_fail_exits_1(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    matrix = _write(tmp_path, "m.json", {"matrix": V1})
    gate = _write(
        tmp_path,
        "g.json",
        {"gate": {"thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.5}]}},
    )
    assert main(["score", matrix, "--k", "3", "--gate", gate]) == 1
    out = capsys.readouterr().out
    assert "FAIL  mean: pass_hat_k[k=3] = 0.350 (min 0.5)" in out
    assert "gate (mean): fail" in out


def test_full_request_file_with_json_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    request = {
        "matrix": {"a": "PPET", "b": [True, "timeout"]},
        "k": [1, 2],
        "error_policy": "exclude",
        "gate": {
            "scope": "every_case",
            "max_excluded_per_case": 2,
            "thresholds": [{"metric": "pass_rate", "min": 0.5}],
        },
    }
    path = _write(tmp_path, "req.json", request)
    assert main(["score", path, "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["error_policy"] == "exclude"
    assert result["k"] == [1, 2]
    assert result["cases"][0]["counts"]["counted"] == 2
    assert result["cases"][1]["pass_at_k"] == {"1": 1.0, "2": None}
    assert result["gate"]["result"] == "pass"
    assert result["overall"]["cases_with_trials"] == 2
    assert "pooled_pass_rate" in result["overall"]
    # Without the tolerance, every excluded trial fails the gate.
    del request["gate"]["max_excluded_per_case"]  # type: ignore[attr-defined]
    path = _write(tmp_path, "strict.json", request)
    assert main(["score", path, "--json"]) == 1
    strict = json.loads(capsys.readouterr().out)
    metrics = [check["metric"] for check in strict["gate"]["checks"]]
    assert metrics == ["pass_rate", "excluded_trials", "pass_rate", "excluded_trials"]


def test_options_override_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = _write(tmp_path, "req.json", {"matrix": {"a": "PE"}, "k": [1]})
    assert main(["score", path, "--error-policy", "exclude", "--k", "1", "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["error_policy"] == "exclude"
    assert result["overall"]["pass_rate"] == 1.0


def test_junit_output(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    matrix = _write(tmp_path, "nightly.json", {"matrix": V1})
    gate = _write(tmp_path, "g.json", {"thresholds": [{"metric": "pass_rate", "min": 0.9}]})
    out_path = tmp_path / "report.xml"
    code = main(["score", matrix, "--k", "1", "--gate", gate, "--junit", str(out_path)])
    assert code == 1
    capsys.readouterr()
    root = ET.fromstring(out_path.read_bytes())  # noqa: S314 (file written by the test)
    assert root.attrib["name"] == "nightly"
    names = [suite.attrib["name"] for suite in root.findall("testsuite")]
    assert names == [*V1, "(gate)"]
    # Layout cases: only the failed mean check counts as a failure.
    assert root.attrib["failures"] == "1"
    assert root.attrib["tests"] == str(len(V1) + 1)
    out = root.find("testsuite/testcase/system-out")
    assert out is not None
    assert out.text == "PPPPP"


def test_junit_trials_layout(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    matrix = _write(tmp_path, "nightly.json", {"matrix": V1})
    out_path = tmp_path / "report.xml"
    argv = ["score", matrix, "--k", "1", "--junit", str(out_path), "--junit-layout", "trials"]
    assert main(argv) == 0
    capsys.readouterr()
    root = ET.fromstring(out_path.read_bytes())  # noqa: S314 (file written by the test)
    cancel = root.findall("testsuite")[1]
    testcases = cancel.findall("testcase")
    assert [tc.attrib["name"] for tc in testcases] == [f"trial-{i}" for i in range(5)]
    # A matrix has no durations.
    assert all("time" not in tc.attrib for tc in testcases)
    assert testcases[2].find("failure") is not None
    assert (root.attrib["tests"], root.attrib["failures"]) == ("20", "9")


def test_junit_layout_choices(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    matrix = _write(tmp_path, "m.json", {"matrix": V1})
    out_path = str(tmp_path / "report.xml")
    assert main(["score", matrix, "--k", "1", "--junit", out_path, "--junit-layout", "x"]) == 2
    assert "--junit-layout" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("setup", "args", "message"),
    [
        ("missing", [], "cannot read matrix file"),
        ("not_json", [], "is not valid JSON"),
        ("list", ["--k", "1"], "JSON object"),
        ("no_matrix", ["--k", "1"], "no 'matrix' key"),
        ("ok", [], "no k given"),
        ("bad_row", ["--k", "1"], "case a: invalid letter 'X'"),
        ("bad_case_id", ["--k", "1"], "invalid score request"),
        ("ok", ["--k", "1", "--gate", "GATE_BAD"], "invalid gate"),
        ("ok", ["--k", "1", "--gate", "GATE_K"], "gate uses k=3"),
    ],
)
def test_input_errors_exit_2(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    setup: str,
    args: list[str],
    message: str,
) -> None:
    path = tmp_path / "m.json"
    if setup == "not_json":
        path.write_text("{not json", encoding="utf-8")
    elif setup == "list":
        path.write_text("[]", encoding="utf-8")
    elif setup == "no_matrix":
        path.write_text('{"k": [1]}', encoding="utf-8")
    elif setup == "ok":
        path.write_text('{"matrix": {"a": "PP"}}', encoding="utf-8")
    elif setup == "bad_row":
        path.write_text('{"matrix": {"a": "PX"}}', encoding="utf-8")
    elif setup == "bad_case_id":
        path.write_text('{"matrix": {"a b": "PP"}}', encoding="utf-8")
    gates = {
        "GATE_BAD": _write(tmp_path, "bad.json", {"thresholds": [{"metric": "pass_at_k"}]}),
        "GATE_K": _write(
            tmp_path, "k.json", {"thresholds": [{"metric": "pass_at_k", "k": 3, "min": 0.1}]}
        ),
    }
    args = [gates.get(arg, arg) for arg in args]
    assert main(["score", str(path), *args]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert message in captured.err
    assert captured.err.startswith("reliability-runner: error: ")


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["score"],
        ["score", "m.json", "--k", "0"],
        ["score", "m.json", "--k", "a,b"],
        ["score", "m.json", "--error-policy", "ignore"],
        ["nonsense"],
    ],
)
def test_usage_errors_exit_2(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    assert main(argv) == 2
    assert capsys.readouterr().err


def test_unwritable_junit_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    matrix = _write(tmp_path, "m.json", {"matrix": V1})
    target = tmp_path / "missing-dir" / "out.xml"
    assert main(["score", matrix, "--k", "1", "--junit", str(target)]) == 2
    assert "cannot write" in capsys.readouterr().err


def test_help_and_version_exit_0(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--help"]) == 0
    assert "score" in capsys.readouterr().out
    assert main(["--version"]) == 0
    assert __version__ in capsys.readouterr().out


def test_format_table_notes_and_missing_values() -> None:
    req = ScoreRequest.model_validate(
        {"matrix": {"a": "PPPP", "b": "PE"}, "k": [1, 3], "error_policy": "exclude"}
    )
    table = format_table(score_request(req))
    lines = table.splitlines()
    b_row = next(line for line in lines if line.startswith("b "))
    assert b_row.split()[-4:] == ["1.000", "-", "1.000", "-"]
    assert "note: mean at k=3 covers 1 of 2 cases" in table
    assert "excluded from n" in table
    assert all(line == line.rstrip() for line in lines)
    assert chr(0x2014) not in table


def test_format_table_overall_mean_and_pooled_line() -> None:
    req = ScoreRequest.model_validate({"matrix": {"a": "PPPPPPPPPP", "b": "F"}, "k": [1]})
    table = format_table(score_request(req))
    lines = table.splitlines()
    overall = next(line for line in lines if line.startswith("(overall)"))
    # Mean of the case rates, no interval in the row.
    assert overall.split()[6:] == ["0.500", "-", "0.500", "0.500"]
    pooled = next(line for line in lines if line.startswith("pooled:"))
    assert pooled.startswith("pooled: rate 0.909, ci95 [")
    assert pooled.endswith("over 11 counted trials")


def test_format_table_notes_cases_without_trials() -> None:
    req = ScoreRequest.model_validate(
        {"matrix": {"a": "PP", "b": "EE"}, "k": [1], "error_policy": "exclude"}
    )
    table = format_table(score_request(req))
    assert "note: mean rate covers 1 of 2 cases (the others have no counted trial)" in table


def test_format_gate_prints_reasons(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    matrix = _write(
        tmp_path,
        "m.json",
        {"matrix": {"good": "PPPPPPPPPP", "broken": "EEEEEEEEEE"}, "error_policy": "exclude"},
    )
    threshold = {"metric": "pass_hat_k", "k": 3, "min": 0.9}
    gate = _write(tmp_path, "g.json", {"thresholds": [threshold]})
    assert main(["score", matrix, "--k", "3", "--gate", gate]) == 1
    out = capsys.readouterr().out
    assert "FAIL  mean: pass_hat_k[k=3] = 1.000 (min 0.9): mean covers 1 of 2 cases" in out
    assert (
        "FAIL  broken: excluded_trials = 10 (max 0): "
        "10 errored or timed out trials excluded, at most 0 allowed"
    ) in out
    assert "gate (mean): fail" in out
    assert chr(0x2014) not in out


def test_numeric_outcomes_are_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # Exit code 1 from an importer must not become a passed trial.
    request = {
        "matrix": {"a": [1]},
        "k": [1],
        "gate": {"thresholds": [{"metric": "pass_rate", "min": 1}]},
    }
    assert main(["score", _write(tmp_path, "m.json", request)]) == 2
    captured = capsys.readouterr()
    assert "invalid" in captured.err
    assert "gate" not in captured.out


# --- JSON the parser cannot take exits 2, never 1 ----------------------------------------------


@pytest.mark.parametrize(
    "content",
    ["[" * 100_000, '{"matrix": {"a": "P"}, "k": [' + "1" * 5000 + "]}"],
    ids=["deep", "long-number"],
)
@pytest.mark.parametrize("which", ["matrix", "gate"])
def test_unreadable_json_file_exits_2_on_score(
    content: str, which: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bad = tmp_path / "bad.json"
    bad.write_text(content)
    if which == "matrix":
        argv = ["score", str(bad), "--k", "1"]
    else:
        matrix = _write(tmp_path, "m.json", {"matrix": V1})
        argv = ["score", matrix, "--k", "1", "--gate", str(bad)]
    code = main(argv)
    err = capsys.readouterr().err
    assert code == 2, err
    assert str(bad) in err
    assert "Traceback" not in err
    assert len(err) < 400, err
