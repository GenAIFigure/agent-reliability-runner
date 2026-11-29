"""Checks on repository files: workflows, Dependabot, the changelog, the docs and the examples.

The workflow checks read the YAML as text (no YAML parser is a dependency), so they
assume the layout the files use: two-space indentation, one key per line.
"""

from __future__ import annotations

import os
import re
import tomllib
import unicodedata
from collections.abc import Iterator
from pathlib import Path

import pytest
from servers import stub

from reliability_runner import __version__
from reliability_runner.cli import main

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
# Workflow files: the repository's own and the example a user copies.
WORKFLOW_FILES = [*WORKFLOWS, ROOT / "examples" / "github-actions.yml"]
EXAMPLES = ROOT / "examples"


def _rel(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


# --- workflows: pinned actions, permissions, uv version ---------------------------------

_USES = re.compile(r"^\s*(?:-\s+)?uses:\s*(\S+)(.*)$")
_PINNED = re.compile(r"^[\w.-]+/[\w./-]+@[0-9a-f]{40}$")
_VERSION_COMMENT = re.compile(r"^\s+# v\d+\.\d+\.\d+$")


def unpinned_actions(text: str) -> list[str]:
    """`uses:` lines that do not name a full commit SHA with a `# vX.Y.Z` comment."""
    bad = []
    for line in text.splitlines():
        match = _USES.match(line)
        if match and not (_PINNED.match(match.group(1)) and _VERSION_COMMENT.match(match.group(2))):
            bad.append(line.strip())
    return bad


def test_the_pin_check_refuses_tags_and_missing_comments() -> None:
    sha = "11d5960a326750d5838078e36cf38b85af677262"
    assert unpinned_actions(f"      - uses: actions/checkout@{sha} # v4.4.0") == []
    assert unpinned_actions("      - uses: actions/checkout@v4") != []
    assert unpinned_actions(f"      - uses: actions/checkout@{sha}") != []
    assert unpinned_actions(f"      - uses: actions/checkout@{sha} # main") != []


def _top_level_block(text: str, key: str) -> list[str] | None:
    """The lines of a top-level YAML key (its own line included), or None when absent."""
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.startswith(f"{key}:"):
            block = [line]
            for following in lines[index + 1 :]:
                if following and not following[0].isspace() and not following.startswith("#"):
                    break
                block.append(following)
            return block
    return None


def _dockerfile_uv_version() -> str:
    match = re.search(
        r"^COPY --from=ghcr\.io/astral-sh/uv:(\d+\.\d+\.\d+)@sha256:[0-9a-f]{64} ",
        (ROOT / "Dockerfile").read_text(),
        re.MULTILINE,
    )
    assert match, "the Dockerfile copies uv from a pinned ghcr.io/astral-sh/uv image"
    return match.group(1)


def test_the_repository_has_the_expected_workflows() -> None:
    names = {path.name for path in WORKFLOWS}
    assert {"ci.yml", "codeql.yml", "scorecard.yml", "release.yml"} <= names


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=_rel)
def test_workflow_actions_are_pinned_by_sha_with_a_version(path: Path) -> None:
    text = path.read_text()
    assert "uses:" in text
    assert unpinned_actions(text) == []


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=_rel)
def test_workflow_top_level_permissions_are_read_only(path: Path) -> None:
    block = _top_level_block(path.read_text(), "permissions")
    assert block is not None, "top-level permissions are missing"
    body = "\n".join(block)
    assert "write" not in body
    assert "contents: read" in body


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=_rel)
def test_workflow_setup_uv_uses_the_uv_of_the_docker_image(path: Path) -> None:
    text = path.read_text()
    uses = text.count("uses: astral-sh/setup-uv@")
    versions = re.findall(r'^\s+version: "(\d+\.\d+\.\d+)"$', text, re.MULTILINE)
    # Every setup-uv step names a version, and it is the Docker image's uv.
    assert len(versions) == uses
    assert set(versions) <= {_dockerfile_uv_version()}


@pytest.mark.parametrize("path", WORKFLOW_FILES, ids=_rel)
def test_workflow_checkouts_do_not_keep_credentials(path: Path) -> None:
    lines = path.read_text().splitlines()
    for index, line in enumerate(lines):
        if "uses: actions/checkout@" in line:
            following = lines[index + 1 : index + 3]
            assert [item.strip() for item in following] == [
                "with:",
                "persist-credentials: false",
            ], f"line {index + 1}"


def test_release_workflow_writes_only_in_the_publish_job() -> None:
    text = (ROOT / ".github" / "workflows" / "release.yml").read_text()
    assert re.search(r'^on:\n  push:\n    tags:\n      - "v\*"$', text, re.MULTILINE)
    assert text.count("contents: write") == 1
    publish = text[text.index("\n  publish:\n") :]
    assert "contents: write" in publish
    build = text[text.index("\n  build:\n") : text.index("\n  publish:\n")]
    for step in ("uv lock --check", "pytest", "uv build", "__version__", "github.ref_name"):
        assert step in build, step
    assert "gh release" in publish
    # No third-party release action: the gh CLI with the job token.
    assert "GH_TOKEN: ${{ github.token }}" in publish


def test_ci_runs_the_dependency_audit_and_the_image_scan() -> None:
    text = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert re.search(r"uvx --from pip-audit==\d+\.\d+\.\d+ pip-audit", text)
    assert "uv export --locked" in text
    assert re.search(r"uses: aquasecurity/trivy-action@[0-9a-f]{40} # v", text)
    assert re.search(r"^          version: v\d+\.\d+\.\d+$", text, re.MULTILINE)


def test_scorecard_workflow_publishes_its_results() -> None:
    text = (ROOT / ".github" / "workflows" / "scorecard.yml").read_text()
    assert "uses: ossf/scorecard-action@" in text
    assert "publish_results: true" in text
    assert _top_level_block(text, "env") is None
    assert _top_level_block(text, "defaults") is None


# --- Dependabot ------------------------------------------------------------------------


def test_dependabot_covers_uv_actions_and_docker() -> None:
    text = (ROOT / ".github" / "dependabot.yml").read_text()
    ecosystems = re.findall(r"^  - package-ecosystem: (\S+)$", text, re.MULTILINE)
    assert sorted(ecosystems) == ["docker", "github-actions", "uv"]


# --- the example workflow runs in CI as written ---------------------------------------


def _job_steps(text: str, job: str) -> str:
    """The steps block of a job, from its "    steps:" line to the next job or the end."""
    start = text.index(f"\n  {job}:\n")
    body = text[start + 1 :]
    steps = body.index("\n    steps:\n") + 1
    end = re.search(r"\n(?=  \S|\S)", body[steps:])
    block = body[steps:] if end is None else body[steps : steps + end.start() + 1]
    return block.rstrip("\n") + "\n"


def test_ci_runs_the_example_workflow_steps_unchanged() -> None:
    example = (EXAMPLES / "github-actions.yml").read_text()
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert _job_steps(ci, "example-workflow") == _job_steps(example, "reliability")


# --- the image build inputs ------------------------------------------------------------


def test_image_build_inputs_are_pinned() -> None:
    # The Dockerfile frontend and the isolated project build.
    first = (ROOT / "Dockerfile").read_text().splitlines()[0]
    assert re.fullmatch(r"# syntax=docker/dockerfile:1@sha256:[0-9a-f]{64}", first)
    pyproject = (ROOT / "pyproject.toml").read_text()
    assert 'requires = ["hatchling==1.33.0"]' in pyproject
    lock = (ROOT / "uv.lock").read_text()
    assert '{ name = "hatchling", specifier = "==1.33.0" }' in lock
    for name in ("packaging", "pathspec", "pluggy", "tomlkit", "trove-classifiers"):
        assert f'{{ name = "{name}", specifier = "==' in lock, name


def _dockerfile_instructions() -> list[str]:
    """The Dockerfile's instructions, continuation lines joined, comments left out."""
    lines = [
        line
        for line in (ROOT / "Dockerfile").read_text().splitlines()
        if not line.lstrip().startswith("#")
    ]
    joined = re.sub(r"\\\n\s*", " ", "\n".join(lines))
    return [line.strip() for line in joined.splitlines() if line.strip()]


def test_runtime_image_applies_debian_security_updates_as_root() -> None:
    # The pinned base can lag Debian security fixes, so the runtime stage upgrades
    # its packages at build time, before it drops to the non-root user, and keeps no
    # package lists in the image.
    steps = _dockerfile_instructions()
    starts = [index for index, step in enumerate(steps) if step.startswith("FROM ")]
    runtime = steps[starts[-1] :]
    assert re.fullmatch(r"FROM python:3\.12-slim@sha256:[0-9a-f]{64}", runtime[0])
    upgrades = [
        index
        for index, step in enumerate(runtime)
        if step.startswith("RUN ") and "apt-get upgrade -y" in step
    ]
    assert len(upgrades) == 1
    layer = runtime[upgrades[0]]
    assert "apt-get update" in layer
    assert "DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends" in layer
    assert layer.endswith("rm -rf /var/lib/apt/lists/*")
    user = next(index for index, step in enumerate(runtime) if step.startswith("USER "))
    assert upgrades[0] < user


# --- version and changelog -------------------------------------------------------------


def test_changelog_newest_version_is_the_package_version() -> None:
    text = (ROOT / "CHANGELOG.md").read_text()
    headings = re.findall(r"^## \[([^\]]+)\]", text, re.MULTILINE)
    assert headings[0] == "Unreleased"
    assert headings[1] == __version__
    assert re.search(rf"^## \[{re.escape(__version__)}\] - \d{{4}}-\d{{2}}-\d{{2}}$", text, re.M)


def test_the_version_lives_in_one_place() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert pyproject["project"]["dynamic"] == ["version"]
    assert pyproject["tool"]["hatch"]["version"]["path"] == "src/reliability_runner/__init__.py"


def test_release_notes_exist_for_the_package_version() -> None:
    assert (ROOT / "docs" / "releases" / f"{__version__}.md").is_file()


def test_pyproject_has_keywords_and_no_license_classifier() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert project["license"] == "MIT"
    assert project["keywords"]
    assert not [item for item in project["classifiers"] if item.startswith("License ::")]


# --- documentation links ---------------------------------------------------------------

_LINK = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)\)")
_FENCE = re.compile(r"^```.*?^```", re.MULTILINE | re.DOTALL)


def _markdown_files() -> list[Path]:
    top = [ROOT / name for name in ("README.md", "CONTRIBUTING.md", "SECURITY.md", "ROADMAP.md")]
    return [*top, ROOT / "CHANGELOG.md", EXAMPLES / "README.md", *sorted(ROOT.glob("docs/**/*.md"))]


def _anchor(heading: str) -> str:
    """GitHub's anchor for a heading: lower case, punctuation dropped, spaces to hyphens."""
    text = re.sub(r"[`*]", "", heading.strip().lower())
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def _anchors(path: Path) -> set[str]:
    text = _FENCE.sub("", path.read_text())
    return {_anchor(match) for match in re.findall(r"^#{1,6} (.+)$", text, re.MULTILINE)}


def _relative_links(path: Path) -> Iterator[tuple[str, str]]:
    text = _FENCE.sub("", path.read_text())
    for target in _LINK.findall(text):
        if re.match(r"^[a-z][a-z0-9+.-]*:", target):
            continue  # https:, mailto: and the like
        file_part, _, fragment = target.partition("#")
        yield file_part, fragment


def test_the_anchor_rule_matches_github() -> None:
    assert _anchor("Admission and the CLI") == "admission-and-the-cli"
    assert _anchor("`pass_rate_lower`") == "pass_rate_lower"
    assert _anchor("With uv, without Docker") == "with-uv-without-docker"


@pytest.mark.parametrize("path", _markdown_files(), ids=_rel)
def test_relative_links_point_to_existing_files_and_headings(path: Path) -> None:
    assert path.is_file()
    broken = []
    for file_part, fragment in _relative_links(path):
        target = path if not file_part else (path.parent / file_part).resolve()
        if not target.exists():
            broken.append(f"{file_part}: no such file")
        elif fragment and target.suffix == ".md" and fragment not in _anchors(target):
            broken.append(f"{file_part}#{fragment}: no such heading")
    assert broken == []


def test_readme_links_every_docs_page() -> None:
    readme = (ROOT / "README.md").read_text()
    for page in sorted((ROOT / "docs").glob("*.md")):
        assert f"(docs/{page.name})" in readme, page.name


def test_readme_sections_follow_the_public_repository_order() -> None:
    headings = re.findall(r"^## (.+)$", _FENCE.sub("", (ROOT / "README.md").read_text()), re.M)
    assert headings == [
        "Why it exists",
        "Features",
        "Quick start",
        "Architecture",
        "Configuration",
        "Documentation",
        "Security",
        "Contributing",
        "License",
    ]


def test_configuration_reference_lists_every_runner_variable() -> None:
    source = "\n".join(
        path.read_text() for path in (ROOT / "src" / "reliability_runner").glob("*.py")
    )
    names = set(re.findall(r'"(RUNNER_[A-Z_]+[A-Z])"', source)) - {"RUNNER_SECRET_"}
    reference = (ROOT / "docs" / "configuration.md").read_text()
    missing = sorted(name for name in names if f"`{name}`" not in reference)
    assert names
    assert missing == []


# --- examples --------------------------------------------------------------------------


def _example_files() -> list[Path]:
    return sorted(path for path in EXAMPLES.iterdir() if path.name != "README.md")


def test_every_example_is_exercised_by_a_test_or_a_workflow() -> None:
    tests = [
        path.read_text()
        for path in sorted((ROOT / "tests").glob("test_*.py"))
        if path.name != Path(__file__).name
    ]
    workflows = [path.read_text() for path in WORKFLOWS]
    unused = []
    for example in _example_files():
        in_workflow = any(f"examples/{example.name}" in text for text in workflows)
        in_test = any("examples" in text and f'"{example.name}"' in text for text in tests)
        if not (in_workflow or in_test):
            unused.append(example.name)
    assert unused == []


def test_examples_readme_has_a_section_per_example() -> None:
    text = (EXAMPLES / "README.md").read_text()
    headings = set(re.findall(r"^## `([^`]+)`$", text, re.MULTILINE))
    assert headings == {path.name for path in _example_files()}


def _fenced_after(text: str, marker: str) -> str:
    """The first fenced ``text`` block after ``marker``."""
    rest = text[text.index(marker) :]
    match = re.search(r"^```text\n(.*?)^```", rest, re.MULTILINE | re.DOTALL)
    assert match, marker
    return match.group(1)


def _table(output: str) -> str:
    """The score table of a CLI output: from the header line to the pooled line."""
    start = output.index("case ")
    end = output.index("\n", output.index("pooled: "))
    return output[start:end]


def test_matrix_example_scores_as_documented(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["score", str(EXAMPLES / "matrix.json")])
    out = capsys.readouterr().out
    assert code == 0
    documented = _fenced_after((ROOT / "docs" / "cli.md").read_text(), "## `score`\n\n`score`")
    assert _table(out) == _table(documented)


@pytest.fixture
def _local_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("RUNNER_"):
            monkeypatch.delenv(name)
    # The stub listens on a loopback address.
    monkeypatch.setenv("RUNNER_ALLOW_PRIVATE_NETWORKS", "true")
    monkeypatch.setenv("RUNNER_EVAL_WORKERS", "1")


@pytest.mark.usefixtures("_local_env")
def test_quickstart_examples_give_the_documented_result(
    capsys: pytest.CaptureFixture[str],
) -> None:
    readme = (ROOT / "README.md").read_text()
    documented = _table(_fenced_after(readme, "The first run uses a gate on the mean"))
    strict_lines = _fenced_after(readme, "The strict run asks for pass^3").splitlines()[:5]
    with stub(seed=2026) as url:
        for name, expected in (
            ("quickstart.json", 0),
            ("quickstart-strict.json", 1),
            ("local.json", 0),
            ("local-strict.json", 1),
        ):
            code = main(["run", str(EXAMPLES / name), "--target-url", url, "--poll", "0.05"])
            captured = capsys.readouterr()
            assert code == expected, (name, captured.err)
            assert _table(captured.out) == documented, name
            if "strict" in name:
                for line in strict_lines:
                    assert line in captured.out, (name, line)


# --- security policy -------------------------------------------------------------------

REPORT_URL = "https://github.com/GenAIFigure/agent-reliability-runner/security/advisories/new"


def test_security_policy_links_the_private_report_form() -> None:
    # A reporter reaches the form from the policy itself, not only by a description
    # of where to click.
    policy = (ROOT / "SECURITY.md").read_text()
    assert f"]({REPORT_URL})" in policy


# --- source text -----------------------------------------------------------------------

# Characters a reader of the source cannot see or cannot tell apart: controls other
# than tab and newline (Cc), format characters such as bidirectional overrides and
# zero-width spaces (Cf), surrogates (Cs), private use (Co), unassigned code points
# (Cn), spaces other than the ASCII space (Zs), line and paragraph separators (Zl,
# Zp), and the blank fillers, joiners and variation selectors listed below, which
# fall in other categories. A pattern or string that needs one of them spells it as
# an escape.
_HIDDEN_CATEGORIES = {"Cc", "Cf", "Cs", "Co", "Cn", "Zs", "Zl", "Zp"}
_HIDDEN_RANGES = (
    (0x034F, 0x034F),  # combining grapheme joiner
    (0x115F, 0x1160),  # Hangul choseong and jungseong fillers
    (0x17B4, 0x17B5),  # Khmer inherent vowels
    (0x180B, 0x180F),  # Mongolian free variation selectors
    (0x3164, 0x3164),  # Hangul filler
    (0xFE00, 0xFE0F),  # variation selectors
    (0xFFA0, 0xFFA0),  # halfwidth Hangul filler
    (0xFFFD, 0xFFFD),  # replacement character
    (0xE0100, 0xE01EF),  # variation selectors supplement
)


def _hidden(char: str) -> bool:
    if char in ("\t", " "):
        return False
    code = ord(char)
    return unicodedata.category(char) in _HIDDEN_CATEGORIES or any(
        low <= code <= high for low, high in _HIDDEN_RANGES
    )


def hidden_characters(text: str) -> list[str]:
    """Each character of ``text`` a reader cannot see, as line and code point."""
    found = []
    for number, line in enumerate(text.split("\n"), start=1):
        found.extend(f"line {number}: U+{ord(char):04X}" for char in line if _hidden(char))
    return found


def _source_text(path: Path) -> str:
    # Decoded without newline translation, which would turn a lone CR into a newline.
    return path.read_bytes().decode("utf-8")


HIDDEN_SAMPLES = [
    0x0B,
    0x0D,
    0xD800,
    0x200B,
    0x202E,
    0xFEFF,
    0xE000,
    0xD7FF,
    0x00A0,
    0x2028,
    0x2029,
    0x034F,
    0x115F,
    0x17B4,
    0x180B,
    0x3164,
    0xFE0F,
    0xFFA0,
    0xFFFD,
    0xE0100,
]


def test_the_hidden_character_check_finds_each_kind(tmp_path: Path) -> None:
    visible = "plain text, a tab\tand " + chr(0xFC) + chr(0x2603) + "\n"
    assert hidden_characters(visible) == []
    for code in HIDDEN_SAMPLES:
        assert hidden_characters(f"ok\nx{chr(code)}y") == [f"line 2: U+{code:04X}"]
    source = tmp_path / "lone_cr.py"
    source.write_bytes(b"x = 1\ry = 2\n")
    assert hidden_characters(_source_text(source)) == ["line 1: U+000D"]


@pytest.mark.parametrize(
    "path", sorted([*ROOT.glob("src/**/*.py"), *ROOT.glob("tests/**/*.py")]), ids=_rel
)
def test_python_sources_hold_no_hidden_characters(path: Path) -> None:
    assert hidden_characters(_source_text(path)) == []
