# Contributing

Issues and pull requests are welcome. Keep changes small and focused, one concern per pull request.

## Setup

Needs [uv](https://docs.astral.sh/uv/) and Python 3.12 or 3.13. Docker with Compose v2 is needed only for the container check.

```sh
git clone https://github.com/GenAIFigure/agent-reliability-runner.git
cd agent-reliability-runner
uv sync
```

`uv sync` creates `.venv` with the project and the `dev` dependency group (pytest, ruff, mypy and the type stubs) from `uv.lock`.

## Checks before a pull request

Run all of them; CI runs the same commands on Python 3.12 and 3.13.

```sh
uv lock --check
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -q
```

- `uv lock --check` fails when `uv.lock` no longer matches `pyproject.toml`; run `uv lock` after changing dependencies and commit both files.
- To check the other Python version without touching `.venv`, point uv at a second environment outside the repository, for example `UV_PROJECT_ENVIRONMENT=../venv-py312 uv run --python 3.12 pytest -q`.
- Before a change to the container, the server or the CLI, also run the Compose quick start, which CI runs too:

```sh
docker compose up -d --build --wait
docker compose exec runner reliability-runner run examples/quickstart.json --server http://127.0.0.1:8080; echo "exit $?"         # 0
docker compose exec runner reliability-runner run examples/quickstart-strict.json --server http://127.0.0.1:8080; echo "exit $?"  # 1
docker compose down
```

CI also runs CodeQL, the dependency audit, the image scan and the example workflow. They download tools and databases, so they run on GitHub only.

## Pinned tooling

- The build backend is pinned: a hatchling upgrade changes `[build-system] requires` and every entry of `[tool.uv] build-constraint-dependencies` (hatchling and its dependencies) together, followed by `uv lock`.
- GitHub Actions are pinned by full commit SHA with the version as a comment, and `setup-uv` by uv version, the same uv as the Docker build image (`tests/test_repo_files.py` checks both). Resolve a new SHA from the tag with `gh api repos/<owner>/<repo>/git/ref/tags/<tag>` (and `git/tags/<sha>` for an annotated tag).
- `examples/github-actions.yml` is bumped together with `.github/workflows/ci.yml`: its steps must stay the same as those of the `example-workflow` job in CI (`tests/test_repo_files.py` checks this), and Dependabot does not scan the example.
- `jsonschema` and `referencing` are bounded to 4.26.x and 0.37.x in `pyproject.toml`, because the JSON Schema check at submit follows their resolution rules. An upgrade of either needs the schema check tests in `tests/test_evalpool.py` to pass, since they assert the installed validator's behaviour.
- The version lives in `src/reliability_runner/__init__.py` only; `pyproject.toml` reads it.

## Commit style

- One logical change per commit, with a subject line in the imperative mood that says what the change does, for example `Refuse a bearer token outside the b64token grammar`. Keep it under about 72 characters, without a trailing period.
- A body, when needed, says why the change is made and what it affects, wrapped at about 72 characters.
- Every user-visible change gets a line in the `Unreleased` section of `CHANGELOG.md`, under Added, Changed, Fixed or Security (Keep a Changelog).

## How the tests are organised

- One test module per source module: `tests/test_<module>.py` tests `src/reliability_runner/<module>.py` (`test_api.py` for `app.py`, `test_cli_run.py` and `test_cli_score.py` for the two CLI commands). `tests/test_repo_files.py` checks repository files: workflow pins and permissions, Dependabot, the changelog version, documentation links and that every example is exercised.
- `tests/conftest.py` holds the shared fixtures: an evaluation pool and a local HTTP server that records requests and plays targets and checkers. `tests/servers.py` has the helpers that serve an app or the stub agent on an ephemeral port, build test settings and specs, and wait for a run status.
- Tests use local servers on 127.0.0.1 with a port picked by the operating system. No test may need the internet.
- Name a test after the behaviour it checks, for example `test_bearer_token_with_a_comma_is_refused`. A regression test fails on the code before the fix because of behaviour, not only because a new name is missing.
- Timing tests use generous margins that still fail on the wrong behaviour.

## Rules

- Metric definitions follow their primary sources (Chen et al. 2021 for pass@k, Yao et al. 2024 for pass^k, the Wilson score interval). A change to a formula cites the source and section, and comes with a test against a brute-force or published reference value.
- The API models in `src/reliability_runner/models.py` are the contract. A change there is a change to the run spec or the API and is described in `docs/` and the CHANGELOG.
- Every security-relevant change (outbound guard, secrets, authentication, size limits, timeouts, command targets, evaluation workers) needs a test.
- Never commit tokens, keys or `.env` files. Secrets reach the runner only as `RUNNER_SECRET_*` environment variables.

## Proposing a change

1. For anything larger than a small fix, open an issue first that describes the problem and the proposed change, so the approach can be agreed before the work starts.
2. Fork the repository, create a branch, make the change with its tests and docs, and run the checks above.
3. Open a pull request that says what changes and why, links the issue, and lists the commands you ran. CI must pass before review.
4. Security problems are not proposed in public: see [SECURITY.md](SECURITY.md).
