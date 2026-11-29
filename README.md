# agent-reliability-runner

Run an agent task n times per case and report pass@k, pass^k and a 95% Wilson interval, with a JUnit report and a CI gate.

One green run says little about an agent: the same prompt can pass once and fail the next three times. Two numbers answer two different questions:

- pass@k: can the agent do it? The probability that at least one of k trials passes.
- pass^k: does it do it every time? The probability that all k trials pass.

The runner is framework neutral. It calls any agent behind an HTTP endpoint (or a local program, when enabled), checks each answer, and scores the results. It ships as a small HTTP service with a SQLite store, and a CLI that runs a spec on that service or in its own process (local mode, no server needed), waits for the result and exits with a code a CI job can use. It can also score a success matrix you already have.

## Quickstart

Docker with Compose. This starts the runner and a seeded stub agent that behaves like a typical flaky agent: one task always works, one works 8 times in 10, one 4 times in 10, and one never.

```sh
docker compose up -d --build --wait
docker compose exec runner reliability-runner run examples/quickstart.json --server http://127.0.0.1:8080; echo "exit $?"
docker compose exec runner reliability-runner run examples/quickstart-strict.json --server http://127.0.0.1:8080; echo "exit $?"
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

failure details (up to 3 distinct per case):
  cancel_order: failed: value differs (2 trials: 0, 7)
  change_address: failed: pattern did not match (6 trials: 1, 2, 3, 5, 7, ...)
  refund_damaged_item: failed: value differs (10 trials: 0, 1, 2, 3, 4, ...)
exit 1
```

`cancel_order` passes 8 of 10 trials, so pass@3 is 1.000, but the chance that three trials in a row pass is only 0.467. The progress lines (`submitted`, `running`, `completed`) go to stderr, the table to stdout. The overall row shows the mean of the per-case rates; the `pooled:` line pools all trials (see Metrics).

The runner port is bound to 127.0.0.1 (set `RUNNER_PORT` to use another host port), so the CLI and curl also work from the host against the same server. The stub is reachable only on the Compose network. For the quickstart only, `compose.yaml` sets `RUNNER_ALLOW_ANONYMOUS=true` (no API token), `RUNNER_ALLOWED_HOSTS=localhost,127.0.0.1` and `RUNNER_ALLOW_PRIVATE_NETWORKS=true`; change all three before anyone else can reach the server. `docker compose down` stops both containers and keeps the `runner-data` volume.

### Without Docker: local mode

With [uv](https://docs.astral.sh/uv/) and Python 3.12 or 3.13. `run` without `--server` executes the run in its own process with the same checks, evaluation workers and settings as the server, and an in-memory database. No server and no token are needed:

```sh
uv sync
uv run reliability-runner stub-agent &                                  # 127.0.0.1:8081
curl --retry 30 --retry-connrefused --retry-delay 1 -fsS http://127.0.0.1:8081/health
export RUNNER_ALLOW_PRIVATE_NETWORKS=true
uv run reliability-runner run examples/local.json --junit report.xml; echo "exit $?"
uv run reliability-runner run examples/local-strict.json; echo "exit $?"
```

The first run prints the same table as the quickstart and exits 0, the second exits 1. Only the progress lines differ:

```text
run a37a6beb9b9330eec9e215f9ccda77a3 started in this process (local mode)
queued: 0/40 trials
completed: 40/40 trials
```

`RUNNER_ALLOW_PRIVATE_NETWORKS=true` is needed because the stub listens on a loopback address, which the runner refuses by default. Without it the run is refused before any trial:

```text
reliability-runner: error: invalid run spec: target: URL points to a loopback address 127.0.0.1
```

To run a server instead, start `RUNNER_ALLOW_PRIVATE_NETWORKS=true uv run reliability-runner serve` (127.0.0.1:8080) and add `--server http://127.0.0.1:8080` to `run`. Without `RUNNER_API_TOKEN`, `serve` runs without a token on a loopback `--host` and says so on stderr; on any other address it refuses to start:

```text
reliability-runner: error: RUNNER_API_TOKEN is not set and --host 0.0.0.0 is not a loopback address: set RUNNER_API_TOKEN, or RUNNER_ALLOW_ANONYMOUS=true to serve without a token
```

### Score a matrix you already have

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

`examples/matrix.json` holds five trials per case of the same example agent (v1): `PPPPP`, `PPFPP`, `FPFFP`, `FFFFF`.

## How a run works

1. `POST /runs` (or `run` in local mode) parses the spec and reserves a place in the queue. When `RUNNER_MAX_QUEUED_RUNS` runs already wait (submissions still being checked count as waiting), `POST /runs` answers 429 at this point, before any pattern or schema of the spec is compiled.
2. It then checks the target and every checker against the settings: outbound guard, command targets, secrets bound to the target origin and, for an `http` checker, the forwarding rule, header rules, JSONPath rules, and every regex and JSON Schema compiled in the evaluation workers. Anything wrong is a 422 (exit 2 in local mode) with a short message, before any trial runs, and the reserved place is given back, also when the client goes away during the checks.
3. The run is queued. At most `RUNNER_MAX_ACTIVE_RUNS` runs execute at once; the others wait in FIFO order.
4. A trial is one call of the target for one case, then the checker. Each run executes at most `parallelism` trials at once, and at most `RUNNER_MAX_CONCURRENCY` trials are in flight across all runs.
5. Trials are interleaved: trial 0 of every case, then trial 1 of every case, and so on. A partial score therefore covers every case early.
6. Each trial is recorded with its outcome (`passed`, `failed`, `errored`, `timed_out`), a short detail and its duration. Before it is stored, the detail has every `RUNNER_SECRET_*` value replaced by `[redacted]` and is cut to 200 characters. `GET /runs/{id}` shows a live score over the recorded trials, `GET /runs/{id}/trials` the trials themselves.
7. When all trials are done the run is `completed` and the gate is evaluated, unless no trial produced an answer: a run whose trials all errored or timed out ends `failed` with the error `no trial produced an answer` and no gate verdict.

States: `queued -> running -> completed | failed`, `queued -> cancelled`, `running -> cancelling -> cancelled`. Cancelling stops new trials and cancels the trials in flight; those are not recorded. The score of a cancelled run covers the recorded trials, and its gate is not evaluated. A cancel answered with 202 always ends the run `cancelled`, also when it arrives while the final score is computed; once a run is `completed`, `failed` or `cancelled`, a cancel answers 409. A run that runs longer than `RUNNER_MAX_RUN_SECONDS` is stopped the same way and ends `failed` with the error `run exceeded RUNNER_MAX_RUN_SECONDS`. Runs left unfinished by a stopped or crashed server are marked `failed` with the error `interrupted by a server restart` when it starts again; they are not resumed.

How a trial ends:

| What happened | Outcome | Detail (examples) |
|---|---|---|
| Checker passed | passed | |
| Checker did not pass | failed | `value differs`, `pattern did not match`, `path matched nothing`, `schema validation failed: /properties/status/type` |
| Target call exceeded `timeout_s` (retries included) | timed_out | `timed out after 10 s` |
| Target unreachable, blocked, non-2xx, too large, compressed, not JSON | errored | `HTTP status 500`, `HTTP status 429 after 2 retries`, `compressed responses are not accepted`, `response is not valid JSON` |
| `answer_path` matched nothing or too much | errored | `answer_path matched nothing`, `answer_path matched too many values` |
| Checker could not decide (evaluation time limit, unresolvable schema `$ref`, bad HTTP checker answer) | errored | `regex evaluation timed out after 2 s`, `checker answer must be an object with a boolean "pass"` |
| HTTP checker request not sent (forwarding rule, a secret value in the output, size budget) | errored | `checker request not sent: the output contains a configured secret value`, `checker request not sent: the output is larger than 1048576 bytes` |
| Command target failed | errored | `exit code 1`, `output larger than 1048576 bytes` |
| Any other exception | errored | the exception class name only |

Details never quote the agent's answer, the case input or an expected value; a JSON Schema failure names the schema path and keyword only.

## API

All bodies are JSON. Every request passes three checks before its body is read, in this order:

1. Host: the `Host` header (port ignored) must be one of `RUNNER_ALLOWED_HOSTS` (default `localhost`, `127.0.0.1`, `::1`; `*` turns the check off), otherwise 400. This stops DNS rebinding against a server on a local address.
2. Token: when `RUNNER_API_TOKEN` is set, every endpoint except `/health` and the OpenAPI pages (`/docs`, `/redoc`, `/openapi.json`, which hold no run data) needs `Authorization: Bearer <token>`, otherwise 401 with `WWW-Authenticate: Bearer`, whatever the body holds. Without a token the server refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true`, and then logs a warning at startup.
3. Size: a body larger than `RUNNER_MAX_REQUEST_BYTES` gets 413.

| Method and path | Success | Errors |
|---|---|---|
| `POST /runs` | 202 `{"id", "status"}` | 401, 413, 422, 429 when the queue is full |
| `GET /runs?limit=50` | 200 the newest runs first (`id`, `name`, `status`, `created_at`, `gate`); `limit` 1 to 500 | 401, 422 |
| `GET /runs/{id}` | 200 run view | 401, 404 |
| `GET /runs/{id}/trials` | 200 recorded trials, in case order then trial order | 401, 404 |
| `GET /runs/{id}/junit.xml?layout=cases` | 200 `application/xml`; `layout` is `cases` (default) or `trials` | 401, 404, 409 until the run has finished, 422 for another layout |
| `POST /runs/{id}/cancel` | 202 run view | 401, 404, 409 when already finished |
| `POST /score` | 200 score | 401, 413, 422 on an invalid matrix |
| `GET /health` | 200 `{"status": "ok"}` | 400 on a Host that is not allowed |

An unexpected server error answers 500 with `{"detail": "internal error"}`.

Submit a run:

```sh
curl -s -X POST http://127.0.0.1:8080/runs -H 'Content-Type: application/json' --data-binary @examples/quickstart.json
```

```json
{"id":"5936fa17dac95632bb7d204a1fd22dc4","status":"queued"}
```

Run ids are 128-bit random hex strings. Poll the run (shortened: one of the four cases is shown):

```sh
curl -s http://127.0.0.1:8080/runs/5936fa17dac95632bb7d204a1fd22dc4
```

```json
{
  "id": "5936fa17dac95632bb7d204a1fd22dc4",
  "name": "quickstart",
  "status": "completed",
  "created_at": "2026-11-29T00:47:34.348Z",
  "updated_at": "2026-11-29T00:47:34.416Z",
  "error": null,
  "trials_total": 40,
  "trials_done": 40,
  "score": {
    "error_policy": "fail",
    "k": [1, 3, 5],
    "cases": [
      {
        "case_id": "cancel_order",
        "counts": {"trials": 10, "passed": 8, "failed": 2, "errored": 0, "timed_out": 0, "counted": 10},
        "pass_rate": 0.8,
        "ci95": {"low": 0.49016247153664183, "high": 0.9433178485456247},
        "pass_at_k": {"1": 0.8, "3": 1.0, "5": 1.0},
        "pass_hat_k": {"1": 0.8, "3": 0.4666666666666667, "5": 0.2222222222222222}
      }
    ],
    "overall": {
      "counts": {"trials": 40, "passed": 22, "failed": 18, "errored": 0, "timed_out": 0, "counted": 40},
      "pass_rate": 0.55,
      "pooled_pass_rate": 0.55,
      "ci95": {"low": 0.3982909179893206, "high": 0.6929469218909508},
      "cases_with_trials": 4,
      "pass_at_k": {"1": 0.55, "3": 0.7083333333333334, "5": 0.7440476190476191},
      "pass_hat_k": {"1": 0.55, "3": 0.375, "5": 0.3055555555555556},
      "cases_covered": {"1": 4, "3": 4, "5": 4},
      "cases": 4
    },
    "gate": {
      "result": "pass",
      "scope": "mean",
      "checks": [
        {"metric": "pass_rate", "k": null, "min": 0.5, "case_id": null, "value": 0.55, "ok": true, "reason": null},
        {"metric": "pass_at_k", "k": 3, "min": 0.7, "case_id": null, "value": 0.7083333333333334, "ok": true, "reason": null}
      ]
    }
  },
  "gate": "pass"
}
```

`score` is null until the first trial is recorded. While the run is not completed, `score.gate` and `gate` are null; `gate` is `"pass"` or `"fail"` only for a completed run with a gate. `overall.ci95` belongs to `pooled_pass_rate`.

The trials (two of forty shown) and the run list:

```sh
curl -s http://127.0.0.1:8080/runs/5936fa17dac95632bb7d204a1fd22dc4/trials
curl -s 'http://127.0.0.1:8080/runs?limit=2'
```

```json
[{"case_id": "cancel_order", "trial": 0, "outcome": "failed", "detail": "value differs", "duration_ms": 9}, {"case_id": "cancel_order", "trial": 1, "outcome": "passed", "detail": null, "duration_ms": 5}]
[{"id":"372dc89318971edc10e3c6d1ed989984","name":"quickstart-strict","status":"completed","created_at":"2026-11-29T00:44:55.784Z","gate":"fail"},{"id":"e3f3d4aa07679ef3d468cfbe1b850721","name":"quickstart","status":"completed","created_at":"2026-11-29T00:44:54.194Z","gate":"pass"}]
```

Errors carry a `detail` string, never a stack trace or the submitted input. Real answers (a command target on this server, a cancel of a finished run, an unknown id, a Host that is not allowed):

```json
{"detail":"target: command targets are disabled on this server"}
{"detail":"the run has already finished"}
{"detail":"run not found"}
{"detail":"invalid host header (see RUNNER_ALLOWED_HOSTS)"}
```

Score a matrix (`examples/matrix.json`); the `overall` part of the answer:

```sh
curl -s -X POST http://127.0.0.1:8080/score -H 'Content-Type: application/json' --data-binary @examples/matrix.json
```

```json
{
  "counts": {"trials": 20, "passed": 11, "failed": 9, "errored": 0, "timed_out": 0, "counted": 20},
  "pass_rate": 0.55,
  "pooled_pass_rate": 0.55,
  "ci95": {"low": 0.3420853424503424, "high": 0.7418021417443758},
  "cases_with_trials": 4,
  "pass_at_k": {"1": 0.55, "3": 0.725},
  "pass_hat_k": {"1": 0.55, "3": 0.35},
  "cases_covered": {"1": 4, "3": 4},
  "cases": 4
}
```

An invalid row gives 422, for example `{"detail":"case a: invalid letter 'X' at trial 1: use P, F, E or T"}`.

### JUnit report

`GET /runs/{id}/junit.xml` (or `run --junit OUT.xml`) writes one `<testsuite>` per case, named after the case id, with the case metrics as `<properties>` (`pass_rate`, `ci95_low`, `ci95_high`, `pass_at_<k>`, `pass_hat_<k>`, `n`, `c`). A completed run with a gate ends with a `<testsuite name="(gate)">` (parentheses cannot occur in a case id) holding one test case per gate check; a check that is not ok has a `<failure>` whose message includes the reason. Two layouts:

- `cases` (default): one `<testcase name="metrics">` per case, with the outcome of every trial as one letter (`P`, `F`, `E`, `T`) in `<system-out>`. It fails only when a gate check for that case failed (scope `every_case`, or the excluded trials check), so a passing gate gives a report without failures. For the strict quickstart run: `tests="8" failures="6"` (three failing cases and three failing checks).
- `trials` (`?layout=trials`, `--junit-layout trials`): one `<testcase name="trial-<n>">` per trial, `n` being the trial number, with `time` from its duration. A failed trial has a `<failure>`, an errored or timed out trial an `<error type="errored|timed_out">`, each with the trial detail as message. For the strict quickstart run: `tests="44" failures="21"`.

A run that ended `failed` or `cancelled` has no gate verdict, and in both layouts its report ends with a `<testsuite name="(run)">` holding one `<testcase name="status">` with an `<error type="failed">` or `<error type="cancelled">`; the message is the run status and its error. A CI system that reads only the XML therefore never sees such a run as green, even when every recorded trial passed. The local spec against an address where nothing listens (`run examples/local.json --target-url http://127.0.0.1:9/agent --n 5 --junit report.xml`, exit 2):

```xml
<testsuites name="local" tests="5" failures="0" errors="1" skipped="0">
  ...
  <testsuite name="(run)" tests="1" failures="0" errors="1" skipped="0">
    <properties>
      <property name="status" value="failed" />
    </properties>
    <testcase name="status" classname="(run)">
      <error type="failed" message="run failed: no trial produced an answer" />
    </testcase>
  </testsuite>
</testsuites>
```

`score --junit` has the same layouts; with `trials` it has no durations, so `time` is left out.

## Run spec

Unknown keys are rejected, so a typo fails at submit time.

```json
{
  "name": "quickstart",
  "target": {"type": "http", "url": "http://stub:8081/agent", "answer_path": "$.answer"},
  "cases": [
    {
      "id": "cancel_order",
      "input": {"task": "cancel_order", "order_id": "A-1002"},
      "checker": {"type": "equals", "path": "$.status", "value": "cancelled"}
    }
  ],
  "n": 10,
  "k": [1, 3, 5],
  "parallelism": 4,
  "timeout_s": 10,
  "error_policy": "fail",
  "gate": {"scope": "mean", "thresholds": [{"metric": "pass_at_k", "k": 3, "min": 0.7}]}
}
```

| Field | Meaning | Limits |
|---|---|---|
| `name` | Run name, also the JUnit `testsuites` name | 1 to 128 characters, default `run` |
| `target` | What to call, see below | |
| `checker` | Run-level checker; a case checker overrides it | required unless every case has one |
| `cases` | `id` (letters, digits, `_ . : -`, up to 128), `input` (any JSON), optional `checker` | 1 to 500 cases, unique ids; `input` nested at most 64 levels |
| `n` | Trials per case | 1 to 200; cases x n at most 10,000 |
| `k` | k values for pass@k and pass^k | 1 to 16 unique values, each at most n |
| `parallelism` | Trials of this run in flight at once | 1 to 64, default 4 |
| `timeout_s` | Limit for one target call, including reading the answer | above 0, at most 600, default 30 |
| `error_policy` | `fail` or `exclude`, see Metrics | default `fail` |
| `gate` | Optional thresholds, see below | |

Equals values and JSON Schemas are nested at most 64 levels as well. JSON has no NaN or infinity; a spec that holds them (Python's JSON reader accepts `NaN` and `Infinity`) is refused with 422, because it could not be stored unchanged.

### Targets

HTTP (`"type": "http"`): the case `input` is POSTed as the JSON body to `url`. The runner adds `Content-Type: application/json`, `X-Reliability-Case: <case id>` and `X-Reliability-Trial: <trial>` (0-based). The response must be 2xx JSON with no `Content-Encoding` other than `identity` (compressed responses are refused before the body is read); redirects are not followed. The answer is the value at `answer_path` (JSONPath, default `$`).

- `headers_from_env`: header name to environment variable name, for example `{"X-Api-Key": "RUNNER_SECRET_AGENT_KEY"}`. Up to 16. Only `RUNNER_SECRET_*` names are accepted, and headers that the runner sets or that change request framing (`Host`, `Content-Length`, `Content-Type`, `Transfer-Encoding`, `Connection`, `Upgrade`, `TE`, `Trailer`, `Keep-Alive`, `Accept-Encoding`, `Proxy-*`, `X-Reliability-Case`, `X-Reliability-Trial`) are refused, as is an `Authorization` header together with `bearer_token_env`.
- `bearer_token_env`: a `RUNNER_SECRET_*` name; sent as `Authorization: Bearer <value>`.
- Secrets are bound to origins. A secret is sent only to an origin listed in `RUNNER_SECRET_<NAME>_HOSTS`, a comma-separated list where `host` means https on port 443 and `host:port` means that port (IPv6 as `[2001:db8::1]` or `[2001:db8::1]:9443`); hosts are compared case-insensitively without a trailing dot, and the port must match. A host name with non-ASCII characters is compared in the Unicode form that the URL parser reports, also for a URL written in punycode: list `bücher.example`, since the entry `xn--bcher-kva.example` never matches that host. A mismatch fails closed: the secret is not sent and the spec is refused. For example `RUNNER_SECRET_AGENT_KEY_HOSTS=agent.example.com` covers `https://agent.example.com/` but neither `https://agent.example.com:8443/` nor `http://agent.example.com/`. A request that carries a secret over cleartext `http` is refused even when its host and port are listed, unless `RUNNER_ALLOW_HTTP_SECRETS=true`; cleartext then needs an explicit `host:port` entry such as `127.0.0.1:8000`. An invalid entry stops the server at startup. A spec that names a secret that is unset, empty or not bound to the URL origin is refused with 422 at submit, and a request that is not allowed at run time is an errored trial; the message names the variable, never its value:

  ```text
  environment variable RUNNER_SECRET_AGENT_KEY is not bound to this host and port (agent.example.com:8443; list it in RUNNER_SECRET_AGENT_KEY_HOSTS as host for port 443 or host:port)
  environment variable RUNNER_SECRET_AGENT_KEY is only sent over https (RUNNER_ALLOW_HTTP_SECRETS=true allows http)
  ```

  A run spec therefore cannot send a server secret to a URL of its choice, nor over a transport or port the operator did not list.
- `headers`: plain, non-secret headers sent as given, for example `{"X-Tenant": "demo"}`. Up to 16, values up to 1024 characters. They are stored with the spec and returned by the API, so never put a secret here. The same name rules apply, and a header may not appear in both `headers` and `headers_from_env`.
- `retries` (0 to 5, default 0): extra attempts after an HTTP 429 or 503 answer. A `Retry-After` header (seconds or an HTTP date) is honoured when it fits in the time left of `timeout_s`; otherwise the pause is 0.5 s, 1 s, 2 s and so on, if that fits. The last answer decides the trial; no other status is retried.

Command (`"type": "command"`): runs `argv` without a shell, writes the case input as JSON to stdin and reads the answer from stdout (parsed as JSON, otherwise the stripped text; HTTP answers must be JSON). Only available when the server sets `RUNNER_ALLOW_COMMAND_TARGETS=true`; `RUNNER_COMMAND_ALLOWLIST` restricts `argv[0]`. The program gets a clean environment: `PATH`, the `RUNNER_SECRET_*` variables named in `env_from` (each must be set, or the spec is refused with 422), `RELIABILITY_CASE` and `RELIABILITY_TRIAL`. Stderr is discarded and a non-zero exit is an errored trial. When the trial ends, also after a normal exit, the program's process group is killed; see [Limits](#limits) for what that cleanup does not reach.

### Checkers

Paths are JSONPath expressions into the answer (default `$`). A path that matches several values gives the list of them. A path may use at most one descendant segment (`..`), and a lookup that matches more than 10,000 values fails (`path matched too many values`); a path that breaks the first rule is refused at submit.

Regex, JSON Schema and JSONPath work runs in evaluation worker processes (`RUNNER_EVAL_WORKERS`, default 2), never in the server's event loop. Each evaluation has a hard limit of `RUNNER_EVAL_TIMEOUT_S` (default 2 s); a worker that passes it is killed and replaced, and the trial is errored (`regex evaluation timed out after 2 s`). At submit, every pattern and schema is compiled the same way, so one that takes too long to compile is a 422 instead of a stalled server.

| Type | Fields | Passes when |
|---|---|---|
| `equals` | `path`, `value` | the value equals `value` with JSON semantics (`true` is not `1`; `1` equals `1.0`) |
| `regex` | `path`, `pattern`, `fullmatch` (false), `ignore_case` (false) | the value is a string and the pattern matches (search, or the whole string with `fullmatch`) |
| `json_schema` | `path`, `json_schema` | the value is valid against the schema: Draft 7 or Draft 2020-12 (from `$schema`, default 2020-12; other dialects are refused). Remote `$ref`s are never fetched. Patterns are checked before the run in the schema-bearing keywords of the dialect only; values of `const`, `enum`, `examples` and `default` are data, so `{"const": {"pattern": "["}}` is accepted. A failure detail is the schema path and keyword, for example `schema validation failed: /properties/status/type` |
| `http` | `url`, `headers_from_env`, `bearer_token_env` | the checker answers `{"pass": true}`. It receives `{"case_id", "trial", "input", "output"}`; an optional `"reason"` string becomes the detail. Limited by `RUNNER_CHECKER_TIMEOUT_S`; its secrets are bound to origins as for targets. See below for what it may receive |

An `http` checker receives the target's output, so two rules guard what leaves the runner through it:

- Forwarding: when the target used any secret (`headers_from_env`, `bearer_token_env`, or a command target's `env_from`), the checker receives the output only when its origin is allowed for every one of those secrets, by the same rule as sending the secret itself (listed in that secret's `_HOSTS`, https unless `RUNNER_ALLOW_HTTP_SECRETS=true`). A command target secret without a `_HOSTS` list therefore cannot be combined with an `http` checker. This is refused with 422 at submit (`checker: ` or `case <id>: checker: ` before the message) and is an errored trial at run time: `the target uses RUNNER_SECRET_AGENT_KEY, which is not bound to the checker origin judge.example.com:443, so its output is not forwarded (list the origin in RUNNER_SECRET_AGENT_KEY_HOSTS)`.
- Content: an output that contains any configured nonempty `RUNNER_SECRET_*` value (as it is or in its JSON string escaping, in values, keys or numbers) is never sent; the trial is errored with `checker request not sent: the output contains a configured secret value`.
- Size: the request body is encoded in a worker thread and stops as soon as the encoded output passes `RUNNER_MAX_RESPONSE_BYTES` or the encoded case input passes `RUNNER_MAX_REQUEST_BYTES`, so an `answer_path` that selects overlapping or repeated parts of the answer cannot expand without bound. Nothing is sent; the trial is errored with `checker request not sent: the output is larger than <N> bytes` (or `the case input is larger than <N> bytes`).

### Gate

```json
{"scope": "every_case", "thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.9}], "max_excluded_per_case": 0}
```

- `metric`: `pass_at_k` or `pass_hat_k` (with `k`, which must be one of the run's k values), `pass_rate`, or `pass_rate_lower` (the lower bound of the 95% Wilson interval per case, a stricter gate that accounts for few trials).
- `scope`: `mean` checks the overall values; `every_case` checks every case.
- Coverage with `mean`: a k metric fails when its mean does not cover every case (`mean covers 3 of 4 cases`: a case has fewer than k counted trials), and `pass_rate` fails when a case has no counted trial. A mean over the cases that happen to have values never passes the gate on its own.
- With `every_case`, a metric without a value fails (`fewer than 3 counted trials`, `no counted trial`).
- `pass_rate_lower` needs `every_case`: the pooled interval assumes one common rate for all trials, and with cases of different rates its coverage is not guaranteed (see Limits). Even with every trial passed, the Wilson lower bound is n / (n + z^2), which is below 1 for every n, so a minimum needs enough trials: n >= min z^2 / (1 - min), for example n >= 4 for 0.5, n >= 16 for 0.8 and n >= 35 for 0.9. A spec whose n cannot reach the minimum is refused with 422 (`pass_rate_lower >= 0.9 cannot pass with n=10 (best 0.722); it needs n >= 35`), and a minimum of 1 is always refused (`pass_rate_lower >= 1 can never pass`). The check uses the same comparison and tolerance as the gate, so the n it names is accepted.
- `max_excluded_per_case` (default 0) applies with `error_policy: exclude`: every case with more errored and timed out trials than this fails the gate with an `excluded_trials` check, as ADK's crashed-runs rule does. With the default 0, excluding errored trials can never turn a failing gate into a passing one.
- Values are compared with a tolerance of 1e-12, so 4/10 meets a minimum of 0.4. The gate passes only when every check is ok; a failing check prints its reason.

An agent that answers one case and crashes on the other, scored with `error_policy: exclude` and a mean gate on pass^3 (`reliability-runner score`):

```text
FAIL  mean: pass_hat_k[k=3] = 1.000 (min 0.9): mean covers 1 of 2 cases
FAIL  broken: excluded_trials = 10 (max 0): 10 errored or timed out trials excluded, at most 0 allowed
gate (mean): fail
```

## CLI

```text
reliability-runner run SPEC.json [--server URL] [--token-env RUNNER_API_TOKEN] [--poll 1.0]
                       [--wait-timeout 3600] [--gate GATE.json] [--n N] [--target-url URL]
                       [--junit OUT.xml] [--junit-layout cases|trials] [--json]
reliability-runner score MATRIX.json [--k 1,3] [--error-policy fail|exclude] [--gate GATE.json]
                         [--json] [--junit OUT.xml] [--junit-layout cases|trials]
reliability-runner serve [--host 127.0.0.1] [--port 8080]
reliability-runner stub-agent [--host 127.0.0.1] [--port 8081] [--seed N]
```

`run` with `--server` submits the spec to that server; the token is read from the environment variable named by `--token-env` and never printed. A token with whitespace (a trailing newline from a file, say), control characters or non-ASCII characters is refused before any request is made, and errors while talking to the server name the exception class only, since their text can quote request headers:

```text
reliability-runner: error: the value of RUNNER_API_TOKEN is not a valid bearer token: use printable ASCII characters without spaces, line breaks or other control characters
```
 Without `--server` it runs the spec in its own process (local mode): the same run manager, submit checks and evaluation workers as the server, settings from the same `RUNNER_*` variables (so `RUNNER_ALLOW_PRIVATE_NETWORKS` and `RUNNER_ALLOW_COMMAND_TARGETS` apply), an in-memory database and no token. A CI job needs no server.

Either way it waits until the run finishes, prints the table (or the run view with `--json`), then up to three distinct failure details for every case with failed, errored or timed out trials, and writes the JUnit report when asked. A poll that fails (no connection, 429 or 5xx) is retried after a pause that doubles from `--poll` up to 10 s; after 5 failures in a row it sends a cancel and exits 2. `--wait-timeout` is a wall-clock deadline: every pause, retry and request is cut to the time left, an answer that arrives after it is not accepted even when the run has finished, and the run is cancelled with exit 2. Ctrl-C and SIGTERM cancel the run and exit 2 as well. Server answers are read with size limits (8 MiB for the run view, 32 MiB each for the trials and the JUnit report, 1 MiB for other calls); a larger answer is refused.

With `--server`, the final run view is checked against the submitted spec before the exit code is taken from it. A view the client cannot read, a completed run without its score or with trials missing, a gated run without an explicit `"pass"` or `"fail"` verdict, a verdict that contradicts the gate result in the score, or a verdict for a run submitted without a gate gives exit 2, for example:

```text
reliability-runner: error: run ffffffffffffffffffffffffffffffff: the final view does not match the submitted spec: verdict pass contradicts the gate result fail
```

Overrides, applied to the spec before it is submitted:

- `--gate GATE.json`: replaces the gate; the file holds a gate object, `{"gate": {...}}`, or another spec whose gate is taken.
- `--n N`: replaces n (every k must still be at most n).
- `--target-url URL`: replaces the target URL; HTTP targets only.

For example, the strict gate on the local spec with five trials per case: `reliability-runner run examples/local.json --n 5 --gate examples/local-strict.json`.

`score` reads either a full score request (`matrix`, `k`, `error_policy`, `gate`) or `{"matrix": ...}` with `--k`.

Exit codes of `run` and `score`:

| Code | Meaning |
|---|---|
| 0 | completed, and the gate passed or there is no gate |
| 1 | completed, and the gate failed |
| 2 | the run failed (for example `no trial produced an answer`) or was cancelled, it was interrupted or passed `--wait-timeout`, the server's final view does not match the submitted spec, or a usage, input, network or server error (message on stderr) |

`serve` reads its settings from the environment (see Configuration). Without `RUNNER_API_TOKEN` it serves without a token when `--host` is a loopback address (127.0.0.0/8, `::1`, `localhost`) and says so on stderr; for any other address it refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true`. `stub-agent` reads `STUB_SEED` (default 2026), `STUB_ERROR_RATE` and `STUB_SLOW_RATE` (probability per trial of an HTTP 500 or a slow answer, default 0) and `STUB_SLOW_S` (default 5). Its success rates are 1.0, 0.8, 0.4 and 0.0 for `check_order_status`, `cancel_order`, `change_address` and `refund_damaged_item`, and 0.5 for any other task. Within every block of ten trials exactly that share succeeds; the seed decides which trials.

`examples/github-actions.yml` is a workflow that starts the agent in the job, waits for it, runs `reliability-runner run` in local mode as the gate, prints the agent log on failure and uploads the JUnit report.

## Metrics

For one case, n is the number of counted trials and c the number of passed trials.

- pass@k = 1 - C(n - c, k) / C(n, k), the unbiased estimator of Chen et al. 2021, "Evaluating Large Language Models Trained on Code", arXiv:2107.03374, section 2.1, equation 1. It is 1 when n - c < k.
- pass^k = C(c, k) / C(n, k), from Yao et al. 2024, "tau-bench", arXiv:2406.12045, section 3. It is 0 when c < k.
- pass_rate = c / n. At k = 1 both metrics equal the pass rate.
- ci95: the Wilson score interval on p = c / n with z = 1.959964 (the 0.975 quantile of the standard normal distribution): center = (p + z^2 / 2n) / (1 + z^2 / n), half width = z / (1 + z^2 / n) * sqrt(p (1 - p) / n + z^2 / 4n^2), clamped to [0, 1].
- When n < k, pass@k and pass^k have no value (null). This matches Google ADK v2.15.0, `src/google/adk/evaluation/_multi_run_aggregation_methods.py` ([source](https://github.com/google/adk-python/blob/v2.15.0/src/google/adk/evaluation/_multi_run_aggregation_methods.py)): n is the decided runs (passed plus failed), and the value is None when fewer than k runs are decided. Inspect AI offers the same two metrics as the `pass_at_{k}` and `pass_k_{k}` epoch reducers (its documentation gives the definitions and cites the same two papers, not the formula it computes) ([metrics](https://inspect.aisi.org.uk/metrics.html)). Both sources checked 28 November 2026.
- The ratios are computed exactly on integers and rounded to float once.

Error policy: with `fail` (default) every trial counts and errored and timed out trials count as failures. With `exclude` only passed and failed trials count; errored and timed out trials are left out of n and still shown in the counts.

Overall row: the counts are summed. `pass_rate` is the mean of the per-case pass rates over the cases with at least one counted trial (`cases_with_trials` says how many), so every case weighs the same, as in the pass@k and pass^k means; at k = 1, once every case has a counted trial, it equals the mean pass@1 and pass^1. `pooled_pass_rate` and `ci95` pool all counted trials of all cases (the `pooled:` line of the table); the interval is a binomial interval for one common rate, is descriptive only and is not used by the gate (see Limits). pass@k and pass^k are the mean over the cases that have a value for that k (`cases_covered` says how many).

Mean and pooled rate differ when cases have different numbers of counted trials. For the matrix `{"a": "PPPPPPPPPP", "b": "F"}` the mean pass rate is 0.5 and the pooled rate 10/11 = 0.909; with `error_policy: exclude` errored trials make the counts uneven in the same way.

### From ADK or Inspect logs

There are no converters in v1. Build the neutral matrix yourself: one row per case, one entry per run (ADK) or epoch (Inspect), in order, as a string of `P`, `F`, `E`, `T` or a list of booleans or outcome names (`passed`, `failed`, `errored`, `timed_out`). Booleans must be JSON `true` or `false`: a number such as a process exit code `1` is refused (422, exit 2), never read as `true`. Then call `reliability-runner score` or `POST /score`.

```json
{"matrix": {"cancel_order": "PPFPP", "change_address": [false, true, false, false, true]}, "k": [1, 3]}
```

## Limits

- Trials must be independent. Turn off every cache in front of the agent (HTTP caches, prompt or response caches, memoised tool results), or the repeated trials measure the cache, not the agent.
- The pooled interval is a Wilson interval for one common success rate of independent trials. When cases have different rates, that binomial model does not hold and its coverage is not guaranteed; different rates alone do not make it too narrow or too wide (two equally sampled deterministic cases with rates 0 and 1 always pool to 1/2, yet the interval has positive width). Dependence between trials of a case, and the choice of cases themselves, also affect how it can be read. It is descriptive only: read the per-case rows, and use `pass_rate_lower` per case for a gate.
- Small n gives coarse values: with n = 5 the pass rate moves in steps of 0.2 and the Wilson interval is wide.
- HTTP answers must be JSON; command answers may be plain text.
- No model-as-judge checker. Use an `http` checker to call your own judge.
- Interrupted runs are marked failed, not resumed.
- Command targets run as the server user without a sandbox. The allowlist checks `argv[0]` only: an interpreter on it (`python`, `sh`, `node`) means arbitrary code. Enable command targets only where the run specs are trusted.
- Command target cleanup: when a trial ends, also after a normal exit, the program's process group is killed, which stops background children that stayed in that group. A descendant that leaves the group (`setsid`, `setpgid`, a daemonizing double fork) is not reached and can outlive the trial; run untrusted programs inside a container or another OS-level boundary if that matters. The answer is read until stdout closes, so a background child that keeps the inherited stdout open makes the trial run until it closes or the trial times out.
- One process per database: the server takes an exclusive lock on its SQLite file, and a second server on the same file fails at startup. No horizontal scaling.
- Evaluation workers have a time limit, not a memory limit. Hostile patterns in one run can keep the workers busy for other runs (raise `RUNNER_EVAL_WORKERS` to give them more room); a submit-time check that finds no free worker within four times `RUNNER_EVAL_TIMEOUT_S` is refused with 422 instead of waiting without end, while a trial waits until a worker is free, so load from one run delays the trials of other runs but does not turn them into errors (the trial wait is bounded by `RUNNER_MAX_RUN_SECONDS` and by cancelling the run). A worker that cannot be replaced because the operating system refuses a pipe, a process or a thread (too many open files, for example) is retried with a backoff of 0.1 s doubling to 5 s, so the pool recovers once the system does. A regex checker can take up to twice `RUNNER_EVAL_TIMEOUT_S` (compile, then match). Parsing a response of up to `RUNNER_MAX_RESPONSE_BYTES` as JSON stays in the server process (linear time).
- Runs that completed before the gate verdict was stored show `gate: null` in `GET /runs`; their run view still computes it.

## Security

- Outbound guard: targets and HTTP checkers may use http or https only, with no credentials in the URL, no IPv6 zone ids and no non-canonical IPv4 forms (`2130706433`, `0x7f.1`). Every resolved address is checked at connect time and the connection goes to the vetted address, so DNS rebinding cannot redirect it. By default only public addresses pass. Public-only mode also refuses IPv6 site-local addresses (`fec0::/10`), which Python reports as global. `RUNNER_ALLOW_PRIVATE_NETWORKS=true` admits private and loopback addresses for local tests; cloud metadata (169.254.169.254 and others, also when embedded in 6to4, Teredo or SIIT IPv6 forms), link-local, multicast and unspecified addresses (0.0.0.0/8), and the NAT64 local-use prefix `64:ff9b:1::/48` (its embedded IPv4 destination cannot be checked without the deployment's translation prefix) stay blocked in every mode. Redirects are never followed, compressed responses are refused, proxy settings from the environment are ignored, and the outbound client never stores or sends cookies: a `Set-Cookie` from a target or checker has no effect on later calls, so a target that needs a session must get it from a header secret.
- Secrets: a spec names environment variables, and only names starting with `RUNNER_SECRET_` are read. A secret goes only to the origins in its `RUNNER_SECRET_<NAME>_HOSTS` list, over https unless `RUNNER_ALLOW_HTTP_SECRETS=true`, and the output of a target that used secrets goes only to an `http` checker on an origin allowed for all of them; an output that contains a secret value is never forwarded. Values are never stored, logged or returned. Before a trial detail is stored, every nonempty secret value in it is replaced by `[redacted]` (all occurrences, overlapping values merged into one marker so no part of a longer value stays visible), then the detail is cut to 200 characters; details name the variable at most. A nonempty secret value shorter than 8 characters stops the server (and local `run`) at startup with an error that names the variable only, since such a value matches ordinary text: it would be redacted wherever that text occurs in a detail and would block checker forwarding of every output that contains it.
- Bounded evaluation: regex, JSON Schema and JSONPath work runs in worker processes with a hard time limit (`RUNNER_EVAL_TIMEOUT_S`), so catastrophic backtracking, schema `$ref` fan-out or `uniqueItems` on a large array cannot stall the server. JSON in specs is nested at most 64 levels.
- Size limits and timeouts: request bodies above `RUNNER_MAX_REQUEST_BYTES` get 413 (by Content-Length, and while reading a chunked body); target, checker and program output above `RUNNER_MAX_RESPONSE_BYTES` is an errored trial; every target call is bounded by `timeout_s`, HTTP checkers by `RUNNER_CHECKER_TIMEOUT_S`, a run by `RUNNER_MAX_RUN_SECONDS`, the queue by `RUNNER_MAX_QUEUED_RUNS`.
- Access: set `RUNNER_API_TOKEN` (at least 16 characters) whenever anyone else can reach the port. It is checked in constant time before the request body is read. Without a token the server refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true` (`serve` on a loopback address allows it on its own). The Host header must be in `RUNNER_ALLOWED_HOSTS`, which blocks DNS rebinding from a browser against a local server.
- Command targets are off by default and set off explicitly in the container image.
- Bind to localhost (the default for `serve` and in `compose.yaml`) and put a TLS reverse proxy in front to expose the API. The container runs as uid 10001 with a read-only root file system, no capabilities and `no-new-privileges`; the evaluation workers need no writable path. The base images and the Dockerfile frontend are pinned by digest, and the isolated project build uses hatchling and its dependencies at exact versions (`[tool.uv] build-constraint-dependencies` in `pyproject.toml`, recorded in `uv.lock`). CI and the example workflow pin every action by full commit SHA and uv by version.
- Logs carry run ids, statuses and outcome counts, never header values or agent output.

See [SECURITY.md](SECURITY.md) for reporting vulnerabilities.

## Configuration

All settings come from environment variables, read once at startup (server) or per command (local mode). Booleans accept `true`, `1`, `yes`, `on` and `false`, `0`, `no`, `off`, case-insensitive; an empty value is false. An empty integer or list value means the default.

| Variable | Default | Meaning |
|---|---|---|
| `RUNNER_DB_PATH` | `reliability-runner.db` (`/data/runner.db` in the image) | SQLite database file; one server process per file. Local mode uses an in-memory database |
| `RUNNER_API_TOKEN` | unset | Bearer token for every endpoint except `/health` and the OpenAPI pages; at least 16 characters; empty means unset. Not read in local mode |
| `RUNNER_ALLOW_ANONYMOUS` | `false` | Start without `RUNNER_API_TOKEN` (a warning is logged). `serve` on a loopback `--host` sets it on its own |
| `RUNNER_ALLOWED_HOSTS` | `localhost,127.0.0.1,::1` | Comma-separated Host header values accepted (port ignored); `*` accepts any |
| `RUNNER_ALLOW_PRIVATE_NETWORKS` | `false` | Allow private and loopback addresses for targets and checkers |
| `RUNNER_ALLOW_COMMAND_TARGETS` | `false` | Allow command targets |
| `RUNNER_ALLOW_HTTP_SECRETS` | `false` | Allow a request that carries a `RUNNER_SECRET_*` value (target or HTTP checker header, or a checker that receives the output of a target that used secrets) to use cleartext `http`. Without it, secrets go over https only |
| `RUNNER_COMMAND_ALLOWLIST` | unset | Comma-separated list; `argv[0]` of a command target must be one of them |
| `RUNNER_MAX_RESPONSE_BYTES` | `1048576` | Largest target, checker or program output read (1024 to 16777216) |
| `RUNNER_MAX_REQUEST_BYTES` | `2097152` | Largest request body accepted (1024 to 33554432) |
| `RUNNER_CHECKER_TIMEOUT_S` | `10` | Timeout of one HTTP checker call in seconds (1 to 120) |
| `RUNNER_MAX_CONCURRENCY` | `32` | Trials in flight across all runs (1 to 256) |
| `RUNNER_MAX_ACTIVE_RUNS` | `4` | Runs executing at once; the others wait (1 to 64) |
| `RUNNER_MAX_QUEUED_RUNS` | `100` | Runs waiting in the queue; `POST /runs` answers 429 beyond it (0 to 10000) |
| `RUNNER_MAX_RUN_SECONDS` | `3600` | Wall-clock limit of one run once it runs; past it the run is cancelled and failed (10 to 86400) |
| `RUNNER_EVAL_WORKERS` | `2` | Evaluation worker processes for regex, JSON Schema and JSONPath work (1 to 32) |
| `RUNNER_EVAL_TIMEOUT_S` | `2` | Time limit of one evaluation in seconds; the worker is killed and replaced past it (1 to 60). A submit-time check waits at most four times this for a free worker (8 s by default), then the submit is refused with 422; a trial waits until a worker is free |
| `RUNNER_SECRET_<NAME>` | | Values that specs reference by name in `headers_from_env`, `bearer_token_env` and `env_from`. A nonempty value must be at least 8 characters, or startup fails naming the variable |
| `RUNNER_SECRET_<NAME>_HOSTS` | unset | Comma-separated origins that may receive `RUNNER_SECRET_<NAME>` (HTTP targets and checkers, and checkers that receive the output of a target that used it): `host` for https on 443, `host:port`, `[ipv6]:port`. A non-ASCII host name is listed in its Unicode form (a punycode entry never matches it). An invalid entry stops the server at startup; names ending in `_HOSTS` are never secrets |

## Development

```sh
uv sync
uv lock --check
uv run ruff check . && uv run ruff format --check . && uv run mypy src && uv run pytest -q
```

CI runs these on Python 3.12 and 3.13 and the Compose quickstart; `uv lock --check` fails when `uv.lock` no longer matches `pyproject.toml`. See [CONTRIBUTING.md](CONTRIBUTING.md) and [CHANGELOG.md](CHANGELOG.md).

## License

MIT, see [LICENSE](LICENSE).
