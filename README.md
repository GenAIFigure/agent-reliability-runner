# agent-reliability-runner

[![CI](https://github.com/GenAIFigure/agent-reliability-runner/actions/workflows/ci.yml/badge.svg)](https://github.com/GenAIFigure/agent-reliability-runner/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/GenAIFigure/agent-reliability-runner/badge)](https://scorecard.dev/viewer/?uri=github.com/GenAIFigure/agent-reliability-runner)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Python 3.12 | 3.13](https://img.shields.io/badge/python-3.12%20%7C%203.13-blue.svg)](pyproject.toml)

agent-reliability-runner runs every task of an agent n times and reports pass@k, pass^k and a 95% Wilson interval per task, writes a JUnit report and turns the result into a CI gate. It calls any agent behind an HTTP endpoint (or a local program, when enabled), checks each answer with an equals, regex, JSON Schema or HTTP checker, and scores the results. It ships as a small HTTP service with a SQLite store and a CLI that runs a spec on that service or in its own process, waits for the result and exits with a code a CI job can use. It can also score a success matrix you already have.

## Why it exists

One green run says little about an agent: the same prompt can pass once and fail the next three times. Two numbers answer two different questions:

- pass@k: can the agent do it? The probability that at least one of k trials passes.
- pass^k: does it do it every time? The probability that all k trials pass.

An agent that passes a task 8 times in 10 has a pass@3 of 1.000, but a pass^3 of only 0.467: three runs in a row succeed less than half the time. A CI gate on the pass rate or on pass@k alone hides that. The runner measures both, per task, with the trial count in view, and works the same for any agent framework because it only needs an HTTP endpoint or a program to call. The background is in the article [Measuring agent reliability with pass@k and pass^k in Google ADK 2.15](https://www.genaifigure.com/articles/agent-reliability-pass-at-k-google-adk).

## Features

- Metrics per case: pass@k (Chen et al. 2021), pass^k (Yao et al. 2024) and the pass rate with a 95% Wilson interval; overall means with their case coverage and a pooled rate. See [Metrics](docs/metrics.md).
- Gates on the mean or on every case, including the Wilson lower bound per case and a limit on excluded errored trials. The exit code is 0 for a passed gate, 1 for a failed gate and 2 for anything else.
- HTTP targets with secret headers bound to origins, plain headers and retries on 429 and 503; command targets behind an explicit switch.
- Checkers: `equals`, `regex`, `json_schema` (Draft 7 and 2020-12) and `http` (your own judge). Regex, JSON Schema and JSONPath work runs in worker processes with a hard time limit.
- JUnit reports per case or per trial; failed and cancelled runs never read as green.
- CLI with local mode (no server), overrides for gate, n and target URL, a wall-clock wait limit and a strict check of the server's final answer.
- Secure defaults: outbound guard against SSRF and DNS rebinding, Host and token checks before a body is read, size, nesting, time and queue limits, redaction of every stored detail, a non-root read-only container.

## Quick start

Two paths from a fresh clone to a first real result: Docker Compose, or local mode with [uv](https://docs.astral.sh/uv/). Both start a seeded stub agent that behaves like a typical flaky agent (one task always works, one works 8 times in 10, one 4 times in 10, one never) and run a spec that passes its gate and one that fails it.

Measured on 29 November 2026 on an Apple silicon Mac, from a fresh copy of the repository to both results: 11 s with uv starting from an empty package cache (all 40 packages downloaded), and 25 s with Docker Compose, 11 s of it the image build without build cache, which also applies the Debian security updates. For the Compose path the base images (`python:3.12-slim` and the pinned uv image) were already on the machine; a first pull adds their download time.

### With Docker Compose

Needs Docker with Compose v2.

```sh
git clone https://github.com/GenAIFigure/agent-reliability-runner.git
cd agent-reliability-runner
docker compose up -d --build --wait
docker compose exec runner reliability-runner run examples/quickstart.json --server http://127.0.0.1:8080; echo "exit $?"
docker compose exec runner reliability-runner run examples/quickstart-strict.json --server http://127.0.0.1:8080; echo "exit $?"
docker compose down
```

The first run uses a gate on the mean (pass rate at least 0.5 and pass@3 at least 0.7) and exits 0:

```text
run e3f3d4aa07679ef3d468cfbe1b850721 submitted to http://127.0.0.1:8080
running: 0/40 trials
completed: 40/40 trials
run e3f3d4aa07679ef3d468cfbe1b850721 (quickstart): completed, 40/40 trials

case                 trials  passed  failed  errored  timed_out   rate            ci95  pass@1  pass@3  pass@5  pass^1  pass^3  pass^5
-------------------  ------  ------  ------  -------  ---------  -----  --------------  ------  ------  ------  ------  ------  ------
check_order_status       10      10       0        0          0  1.000  [0.722, 1.000]   1.000   1.000   1.000   1.000   1.000   1.000
cancel_order             10       8       2        0          0  0.800  [0.490, 0.943]   0.800   1.000   1.000   0.800   0.467   0.222
change_address           10       4       6        0          0  0.400  [0.168, 0.687]   0.400   0.833   0.976   0.400   0.033   0.000
refund_damaged_item      10       0      10        0          0  0.000  [0.000, 0.278]   0.000   0.000   0.000   0.000   0.000   0.000
(overall)                40      22      18        0          0  0.550               -   0.550   0.708   0.744   0.550   0.375   0.306
pooled: rate 0.550, ci95 [0.398, 0.693] over 40 counted trials

ok    mean: pass_rate = 0.550 (min 0.5)
ok    mean: pass_at_k[k=3] = 0.708 (min 0.7)
gate (mean): pass

failure details (up to 3 distinct per case):
  cancel_order: failed: value differs (2 trials: 0, 7)
  change_address: failed: pattern did not match (6 trials: 1, 2, 3, 5, 7, ...)
  refund_damaged_item: failed: value differs (10 trials: 0, 1, 2, 3, 4, ...)
exit 0
```

The strict run asks for pass^3 of at least 0.9 on every case. The same agent fails it, and the command exits 1 (same table, then):

```text
ok    check_order_status: pass_hat_k[k=3] = 1.000 (min 0.9)
FAIL  cancel_order: pass_hat_k[k=3] = 0.467 (min 0.9)
FAIL  change_address: pass_hat_k[k=3] = 0.033 (min 0.9)
FAIL  refund_damaged_item: pass_hat_k[k=3] = 0.000 (min 0.9)
gate (every_case): fail
...
exit 1
```

The progress lines (`submitted`, `running`, `completed`) go to stderr, the table to stdout; the run id differs on every run. The runner port is bound to 127.0.0.1 (set `RUNNER_PORT` for another host port), so the CLI and curl also work from the host. For the quick start only, `compose.yaml` turns off the API token and allows private networks; [Operations](docs/operations.md#deploy) lists what to change before anyone else can reach the server. `docker compose down` keeps the `runner-data` volume.

### With uv, without Docker

Needs uv and Python 3.12 or 3.13. `run` without `--server` executes the run in its own process (local mode) with the same checks, evaluation workers and settings as the server and an in-memory database, so no server and no token are needed.

```sh
git clone https://github.com/GenAIFigure/agent-reliability-runner.git
cd agent-reliability-runner
uv sync --frozen
uv run reliability-runner stub-agent > stub.log 2>&1 &
STUB_PID=$!
curl --retry 30 --retry-connrefused --retry-delay 1 -fsS http://127.0.0.1:8081/health
export RUNNER_ALLOW_PRIVATE_NETWORKS=true
uv run reliability-runner run examples/local.json --junit report.xml; echo "exit $?"
uv run reliability-runner run examples/local-strict.json; echo "exit $?"
kill "$STUB_PID"
```

The two runs print the same tables as above and exit 0 and 1; the first also writes `report.xml`. The first progress line reads `run <id> started in this process (local mode)`. `RUNNER_ALLOW_PRIVATE_NETWORKS=true` is needed because the stub listens on a loopback address, which the runner refuses by default:

```text
reliability-runner: error: invalid run spec: target: URL points to a loopback address 127.0.0.1
```

To score a matrix you already have: `uv run reliability-runner score examples/matrix.json` (see [CLI](docs/cli.md#score)). The examples are described in [examples/README.md](examples/README.md), including a GitHub Actions workflow that gates a pull request.

## Architecture

A FastAPI front (`app.py`) and the CLI (`cli.py`) share one run manager (`runner.py`). It queues runs, calls the targets through an outbound guard (`netguard.py`), hands regex, JSON Schema and JSONPath work to a pool of worker processes with a hard time limit (`evalpool.py`), stores runs and redacted trial details in SQLite (`store.py`) and scores them (`metrics.py`, `gate.py`). [docs/architecture.md](docs/architecture.md) has the component diagram, the request flow from submit to final view, the run state machine and the trust boundaries.

## Configuration

All settings are environment variables, read at startup (server) or per command (local mode). The ones you set first:

| Variable | Default | Purpose |
|---|---|---|
| `RUNNER_API_TOKEN` | unset | Bearer token for the API, at least 16 characters (RFC 6750 b64token) |
| `RUNNER_ALLOWED_HOSTS` | `localhost,127.0.0.1,::1` | Host header values the server accepts |
| `RUNNER_DB_PATH` | `reliability-runner.db` | SQLite file; one server per file |
| `RUNNER_SECRET_<NAME>` and `RUNNER_SECRET_<NAME>_HOSTS` | unset | Secrets a spec can reference by name, and the origins each may go to |
| `RUNNER_ALLOW_PRIVATE_NETWORKS` | `false` | Allow private and loopback targets (local tests) |
| `RUNNER_ALLOW_COMMAND_TARGETS` | `false` | Allow local programs as targets |

[docs/configuration.md](docs/configuration.md) lists every variable with its default and limits.

## Documentation

- [Architecture](docs/architecture.md): components, request flow, state machine, trust boundaries.
- [Run spec](docs/run-spec.md): how a run works, fields, targets, checkers, gates.
- [HTTP API](docs/api.md): endpoints, examples, JUnit report.
- [CLI](docs/cli.md): commands, flags, exit codes.
- [Metrics](docs/metrics.md): estimators, error policy, overall row, importing a matrix.
- [Configuration](docs/configuration.md): every `RUNNER_*` variable.
- [Operations](docs/operations.md): deploy, health, backup, upgrade.
- [Security model](docs/security-model.md): inbound, outbound, secrets, evaluation, container.
- [Limits and known gaps](docs/limits.md).
- [Examples](examples/README.md), [Changelog](CHANGELOG.md), [Roadmap](ROADMAP.md), [release notes 0.1.2](docs/releases/0.1.2.md).

## Security

Secrets are sent only to the origins an operator lists, never stored, logged or returned, and masked in every stored detail. Targets and checkers go through an outbound guard that checks every resolved address at connect time. Requests pass Host, token and size checks before their body is read, and hostile patterns and schemas run in separate processes with a time limit. Command targets have no sandbox and are off by default. The details are in [docs/security-model.md](docs/security-model.md); report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers the setup, the checks to run before a pull request, the commit style and how the tests are organised.

## License

MIT, see [LICENSE](LICENSE).
