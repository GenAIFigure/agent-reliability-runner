# CLI

The `reliability-runner` command is defined in `src/reliability_runner/cli.py`.

```text
reliability-runner run SPEC.json [--server URL] [--token-env RUNNER_API_TOKEN] [--poll 1.0]
                       [--wait-timeout 3600] [--gate GATE.json] [--n N] [--target-url URL]
                       [--junit OUT.xml] [--junit-layout cases|trials] [--json]
reliability-runner score MATRIX.json [--k 1,3] [--error-policy fail|exclude] [--gate GATE.json]
                         [--json] [--junit OUT.xml] [--junit-layout cases|trials]
reliability-runner serve [--host 127.0.0.1] [--port 8080]
reliability-runner stub-agent [--host 127.0.0.1] [--port 8081] [--seed N]
reliability-runner --version
```

## Exit codes

Every command (`run`, `score`, `serve`, `stub-agent`):

| Code | Meaning |
|---|---|
| 0 | completed, and the gate passed or there is no gate |
| 1 | completed, and the gate failed. Nothing else exits 1 |
| 2 | everything else: the run failed (for example `no trial produced an answer`) or was cancelled; it was interrupted or passed `--wait-timeout`; a server answer was malformed, unreadable, too large or compressed; the final view does not match the submitted spec, including a `completed` view in which no trial passed or failed; a usage, input, network or server error, including a JSON file nested deeper than the parser's recursion limit or holding an integer of more than 4300 digits, and a spec that holds NaN, an infinity or a number beyond the float range, and a duration flag out of range; `serve` or `stub-agent` that cannot serve (for example a port in use); or an unexpected error, reported by its exception class only (message on stderr) |

A CI job can therefore read exit 1 as a failed gate and nothing else.

## `run`

```text
--server URL          submit to that server; without it the run executes in this process (local mode)
--token-env NAME      environment variable holding the API token (default RUNNER_API_TOKEN)
--poll S              seconds between polls (default 1, at most 604800)
--wait-timeout S      wall-clock limit of the wait, then the run is cancelled (default 3600, at most 604800)
--gate GATE.json      replaces the spec's gate
--n N                 replaces n
--target-url URL      replaces the target URL (HTTP targets only)
--junit OUT.xml       writes the JUnit report
--junit-layout        cases (default) or trials
--json                prints the final run view as JSON instead of the table
```

`--poll` and `--wait-timeout` take a value above 0 and at most 604800 s (7 days, `cli.MAX_DURATION_S`, never more than `threading.TIMEOUT_MAX`). NaN, an infinity, 0, a negative value or a larger value exits 2 with a usage message while the arguments are read, so before anything is submitted or started.

Either way, `run` waits until the run finishes, prints the table (or the run view with `--json`), then up to three distinct failure details for every case with failed, errored or timed out trials, and writes the JUnit report when asked. Progress lines go to stderr, the table to stdout.

Overrides, applied to the spec before it is submitted:

- `--gate GATE.json`: the file holds a gate object, `{"gate": {...}}`, or another spec whose gate is taken.
- `--n N`: every k must still be at most n.
- `--target-url URL`: HTTP targets only.

The spec is used as written, with these overrides applied; the `--gate` value is the gate as the file holds it. Before anything is sent or started, it is validated with the server's own `RunSpec` model, and a spec the model refuses exits 2 with `invalid run spec: ...`. In both modes a spec that holds NaN, an infinity or a number beyond the float range (such as `1e400`, which the JSON reader takes as infinity) exits 2 the same way (`... which JSON cannot carry`). The validated form is what local mode runs and what the final view is checked against.

For example, the strict gate on the local spec with five trials per case: `reliability-runner run examples/local.json --n 5 --gate examples/local-strict.json`.

### Local mode

Without `--server`, `run` executes the spec in its own process: the same run manager, submit checks and evaluation workers as the server, settings from the same `RUNNER_*` variables (so `RUNNER_ALLOW_PRIVATE_NETWORKS` and `RUNNER_ALLOW_COMMAND_TARGETS` apply), an in-memory database and no token (`RUNNER_API_TOKEN` is not read). A CI job needs no server. The final view is checked the same way as a server's answer.

### With `--server`

The token is read from the environment variable named by `--token-env` and never printed. It must be an RFC 6750 b64token: letters, digits and `- . _ ~ + /`, optionally followed by `=` padding. Any other value (a trailing newline from a file, a space, a comma, a quote, a non-ASCII character) is refused before any request is made, and the message names the variable only:

```text
reliability-runner: error: the value of RUNNER_API_TOKEN is not a valid bearer token: use letters, digits and - . _ ~ + / only, optionally followed by = padding (RFC 6750)
```

The server applies the same rule to its own `RUNNER_API_TOKEN` at startup. Errors while talking to the server name the exception class only, since their text can quote request headers.

Polling:

- A poll that fails (no connection, 429 or 5xx) is retried after a pause that doubles from `--poll` up to 10 s. After 5 failures in a row the CLI gives up.
- `--wait-timeout` is a hard wall-clock bound. Each request runs in its own thread and the CLI waits for it at most the time left, so a slow name lookup or connect, a stalled read or an answer that trickles in byte by byte cannot hold it past the deadline. At the deadline or on Ctrl-C the request's connection is shut down, so a read or write blocked in its thread fails and the thread ends at once. Every request asks for a connection of its own (`Connection: close`), so each poll opens a new connection. A system name lookup cannot be interrupted: a thread inside one runs until the lookup returns, and its connection is then shut down at once (see [Limits](limits.md#admission-and-the-cli)). Every pause, retry and request is cut to the time left, and an answer that arrives after the deadline is not accepted, even when the run has finished.
- Server answers are read with size limits (8 MiB for the run view, 32 MiB each for the trials and the JUnit report, 1 MiB for other calls) and must be uncompressed; a larger or compressed answer is refused before it is decoded.
- Every status field is type-checked before it is used: an unknown status, a malformed count or a view of another run is an error, never a crash.
- A final status counts only when the answer carries the run's own id and its view passes the final view check below. A final status without the id, with another id, or with a view that fails that check is a fatal polling error: the run may still be calling its target, so the CLI sends one cancel and exits 2.
- After the run was submitted, every fatal polling error (the deadline, five failed polls, a refused, oversized, compressed or malformed answer, a final status that is not accepted, Ctrl-C, SIGTERM, any other error) sends exactly one cancel, bounded at 2 s, and then exits 2. No cancel is sent once an accepted final view was seen. The message says whether the cancel was taken: `cancel was sent` (the server answered 202 or 409) or `the cancel was not confirmed`; in local mode the second form reads `the cancel was not confirmed within 2 s; the run stops when this process exits`, and Ctrl-C prints `interrupted, cancel sent for run <id>`.
- `POST /runs` sends the spec as written, with the overrides applied, as compact UTF-8 JSON (non-ASCII characters as they are, no defaults added). The server reads it with the same `RunSpec` model, so a lenient form such as `"n": 2.0` is read the same way on both sides; the final view is checked against the CLI's validated form.

### The final view

Before the exit code is taken from it, the final run view is checked against the submitted spec. The view must read as a run view with strict JSON types; a completed run must have every trial of the spec and a score. The CLI then recomputes the score from the returned trial counts per case with the submitted k, error policy and gate, using the same scoring code as the server (`score_outcomes` in `src/reliability_runner/metrics.py`), and compares every metric and every gate check one by one; only the metrics recomputed from the counts keep a rounding tolerance. What the view copies from the spec must equal the submitted values exactly: k, the error policy, the case ids, n, the gate's scope, and each check's metric, k, case and minimum (for `excluded_trials`, the allowed maximum). Each check's ok must be what the gate's own comparison (`evaluate_gate`) gives for the reported metric against the submitted minimum. Each check's reported value must also equal exactly the reported metric it names: the overall metric for a `mean` check, the case metric for a case check, `ci95.low` of the case for `pass_rate_lower`, and the case's errored plus timed out trials for `excluded_trials`. A `completed` view in which no case has a passed or failed trial gives exit 2 (`status completed, but no trial produced an answer`), since the runner marks such a run failed. A copied value that differs from the submitted one, a check whose ok is not what the gate gives for its reported metric, a check whose value is not the metric it names, a check reported ok whose own value misses its own minimum, a gate result that does not follow from its checks, a verdict that contradicts the recomputed gate, a missing verdict for a gated run, or a verdict for a run without a gate gives exit 2. So does a server that scores with a different formula. For example:

```text
reliability-runner: error: run ffffffffffffffffffffffffffffffff: the final view does not match the submitted spec: verdict pass contradicts the gate result fail
```

The run view model forbids unknown fields, so a server that adds fields to it is refused with exit 2 until the CLI is upgraded as well. Keep the CLI and the server on the same version.

Ctrl-C and SIGTERM cancel the run and exit 2 in both modes. The limits of the wait (the bounded cleanup in local mode, a lost `POST /runs` answer) are in [Limits](limits.md#admission-and-the-cli).

`reliability_runner.cli.main(argv)` returns the exit code and never ends the process, so an application can call it. This holds for `serve` and `stub-agent` too: when Uvicorn cannot start (a port in use, an address it cannot bind, an application whose startup failed), `main()` returns 2 with `<command> could not serve on HOST:PORT (server exit status N; the server log above gives the reason)` instead of raising `SystemExit`. The `reliability-runner` command runs it through `reliability_runner.cli:run_and_exit`, which exits with that code and ends the process at once (`os._exit`, after flushing its output) only when a non-daemon thread is still alive 0.25 s after `main` returned, for example a thread inside a call that cannot be interrupted.

## `score`

`score` reads either a full score request (`matrix`, `k`, `error_policy`, `gate`) or `{"matrix": ...}` with `--k`, and prints the same table. The matrix format is in [Metrics](metrics.md#from-adk-or-inspect-logs).

```sh
uv run reliability-runner score examples/matrix.json
```

```text
case                 trials  passed  failed  errored  timed_out   rate            ci95  pass@1  pass@3  pass^1  pass^3
-------------------  ------  ------  ------  -------  ---------  -----  --------------  ------  ------  ------  ------
check_order_status        5       5       0        0          0  1.000  [0.566, 1.000]   1.000   1.000   1.000   1.000
cancel_order              5       4       1        0          0  0.800  [0.376, 0.964]   0.800   1.000   0.800   0.400
change_address            5       2       3        0          0  0.400  [0.118, 0.769]   0.400   0.900   0.400   0.000
refund_damaged_item       5       0       5        0          0  0.000  [0.000, 0.434]   0.000   0.000   0.000   0.000
(overall)                20      11       9        0          0  0.550               -   0.550   0.725   0.550   0.350
pooled: rate 0.550, ci95 [0.342, 0.742] over 20 counted trials
```

## `serve`

`serve` reads its settings from the environment (see [Configuration](configuration.md)) and binds `127.0.0.1:8080` by default. To try the server path of the uv quick start, start `RUNNER_ALLOW_PRIVATE_NETWORKS=true uv run reliability-runner serve` and add `--server http://127.0.0.1:8080` to `run`. Without `RUNNER_API_TOKEN` it serves without a token when `--host` is a loopback address (127.0.0.0/8, `::1`, `localhost`) and says so on stderr; for any other address it refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true`:

```text
reliability-runner: error: RUNNER_API_TOKEN is not set and --host 0.0.0.0 is not a loopback address: set RUNNER_API_TOKEN, or RUNNER_ALLOW_ANONYMOUS=true to serve without a token
```

## `stub-agent`

A seeded stand-in agent for the quick start and the tests (`src/reliability_runner/stub_agent.py`). It reads `STUB_SEED` (default 2026), `STUB_ERROR_RATE` and `STUB_SLOW_RATE` (probability per trial of an HTTP 500 or a slow answer, default 0) and `STUB_SLOW_S` (default 5). Its success rates are 1.0, 0.8, 0.4 and 0.0 for `check_order_status`, `cancel_order`, `change_address` and `refund_damaged_item`, and 0.5 for any other task. Within every block of ten trials exactly that share succeeds; the seed decides which trials.
