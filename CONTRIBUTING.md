# Contributing

Issues and pull requests are welcome. Keep changes small and focused.

## Setup

```sh
uv sync
```

## Before opening a pull request

```sh
uv lock --check
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -q
```

All five must pass on Python 3.12 and 3.13; CI runs them on both. `uv lock --check` fails when `uv.lock` no longer matches `pyproject.toml`; run `uv lock` after changing dependencies. The build backend is pinned too: a hatchling upgrade changes `[build-system] requires` and every entry of `[tool.uv] build-constraint-dependencies` (hatchling and its dependencies) together, followed by `uv lock`. GitHub Actions are pinned by full commit SHA with the version as a comment, and `setup-uv` by uv version, the same uv as the Docker build image. To check the other version locally without touching `.venv`, point uv at a second environment outside the repository, for example `UV_PROJECT_ENVIRONMENT=../venv-py312 uv run --python 3.12 pytest -q`.

CI also runs the Compose quickstart from the README. Run it before a change to the container, the server or the CLI:

```sh
docker compose up -d --build --wait
docker compose exec runner reliability-runner run examples/quickstart.json --server http://127.0.0.1:8080; echo "exit $?"         # 0
docker compose exec runner reliability-runner run examples/quickstart-strict.json --server http://127.0.0.1:8080; echo "exit $?"  # 1
docker compose down
```

`docker compose down` keeps the `runner-data` volume. Release notes go in `CHANGELOG.md`; the version lives in `src/reliability_runner/__init__.py` only.

## Rules

- Metric definitions follow their primary sources (Chen et al. 2021 for pass@k, Yao et al. 2024 for pass^k, the Wilson score interval). A change to a formula cites the source and section, and comes with a test against a brute-force or published reference value.
- The API models in `src/reliability_runner/models.py` are the contract. A change there is a change to the run spec or the API and is listed in the README.
- Every security-relevant change (outbound guard, secrets, authentication, size limits, timeouts, command targets) needs a test.
- Tests use local servers on 127.0.0.1 with a port picked by the operating system. No test may need the internet.
- Never commit tokens, keys or `.env` files. Secrets reach the runner only as `RUNNER_SECRET_*` environment variables.
