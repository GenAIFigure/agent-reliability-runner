# Examples

Each file here is exercised in CI or in a test, so it runs as described. `tests/test_repo_files.py` checks that every example is referenced by a test or a workflow and that the tables below match what the runner prints.

All run specs call the seeded stub agent (`reliability-runner stub-agent`, see [CLI](../docs/cli.md#stub-agent)) with the same four cases, each checked on `$.status` of the answer: `check_order_status` (equals `shipped`; the stub succeeds always), `cancel_order` (equals `cancelled`; 8 times in 10), `change_address` (regex `^address_updated$`; 4 times in 10) and `refund_damaged_item` (equals `refund_issued`; never). Each has n = 10, k = 1, 3 and 5, a parallelism of 4 and a timeout of 10 s. The fields are described in [Run spec](../docs/run-spec.md).

## `quickstart.json`

The Compose quick start spec. The target is `http://stub:8081/agent`, the stub's address on the Compose network, and the gate is on the mean: pass rate at least 0.5 and pass@3 at least 0.7. Against the stub it passes and exits 0.

```sh
docker compose up -d --build --wait
docker compose exec runner reliability-runner run examples/quickstart.json --server http://127.0.0.1:8080; echo "exit $?"
```

Exercised by the `compose-smoke` job in `.github/workflows/ci.yml` and, in local mode with `--target-url`, by `tests/test_repo_files.py`.

## `quickstart-strict.json`

The same spec with a strict gate: pass^3 at least 0.9 on every case. The stub fails it on three cases, so the command exits 1.

```sh
docker compose exec runner reliability-runner run examples/quickstart-strict.json --server http://127.0.0.1:8080; echo "exit $?"
```

Exercised by the `compose-smoke` job (which asserts exit 1) and by `tests/test_repo_files.py`.

## `local.json`

The quick start spec for local mode: the same cases and gate, with the target at `http://127.0.0.1:8081/agent`, where `reliability-runner stub-agent` listens by default. No server is needed; the loopback target needs `RUNNER_ALLOW_PRIVATE_NETWORKS=true`.

```sh
uv run reliability-runner stub-agent &
export RUNNER_ALLOW_PRIVATE_NETWORKS=true
uv run reliability-runner run examples/local.json --junit report.xml; echo "exit $?"
```

It exits 0 and writes a JUnit report with six test cases (four cases, two gate checks) and no failures. Against another agent address, add `--target-url URL`. Exercised by `tests/test_cli_run.py` (local mode and server mode) and by the `example-workflow` job of `ci.yml`.

## `local-strict.json`

`local.json` with the strict gate of `quickstart-strict.json`; it exits 1 against the stub. Its gate also serves as a gate file: `--gate examples/local-strict.json` takes the gate of another spec.

```sh
uv run reliability-runner run examples/local-strict.json; echo "exit $?"
uv run reliability-runner run examples/local.json --n 5 --gate examples/local-strict.json; echo "exit $?"
```

Exercised by `tests/test_cli_run.py`.

## `matrix.json`

A success matrix from another tool, five trials per case of the same example agent (`PPPPP`, `PPFPP`, `FPFFP`, `FFFFF`) with k = 1 and 3. No agent and no server are needed.

```sh
uv run reliability-runner score examples/matrix.json
```

The table it prints is in [CLI](../docs/cli.md#score); the same request answers `POST /score` (see [HTTP API](../docs/api.md#examples)). Exercised by `tests/test_api.py` and `tests/test_repo_files.py`.

## `github-actions.yml`

A GitHub Actions workflow that gates a pull request on the runner in local mode: it starts the agent in the job, waits for it, runs `reliability-runner run examples/local.json` as the gate, prints the agent log on failure and uploads the JUnit report. The job fails when the gate fails (exit 1) or the run fails (exit 2).

To use it, copy it to `.github/workflows/` of your repository, install the runner in the job instead of `uv sync` of this repository, replace the "Start the agent" step with whatever starts your agent (or point the spec at a deployed test environment with `--target-url`), and replace `examples/local.json` with your spec. Every action is pinned by commit SHA, and uv by version.

The agent is started from the synced environment (`.venv/bin/reliability-runner`), not through `uv run`, and stopped in the last step: a uv process left running holds the uv cache lock, and a later uv command that needs the lock, such as a cache prune, would wait for it until it times out. The `example-workflow` job of `.github/workflows/ci.yml` runs exactly these steps on every push; `tests/test_repo_files.py` checks that the two stay the same.
