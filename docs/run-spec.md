# Run spec

A run spec says what to call, how to check each answer, how many trials to run and which gate decides the exit code. `POST /runs` and `reliability-runner run` both take it. The models are in `src/reliability_runner/models.py`; the submit-time checks are in `src/reliability_runner/runner.py` (`validate_for_submit`), `targets.py` and `checkers.py`.

## How a run works

1. `POST /runs` (or `run` in local mode) parses the spec and reserves a place in the queue. When `RUNNER_MAX_QUEUED_RUNS` runs already wait (submissions still being checked count as waiting), `POST /runs` answers 429 at this point, before any pattern or schema of the spec is compiled.
2. It then checks the target and every checker against the settings: outbound guard, command targets, secrets bound to the target origin and, for an `http` checker, the forwarding rule, header rules, JSONPath rules, and every regex and JSON Schema compiled in the evaluation workers. Anything wrong is a 422 (exit 2 in local mode) with a short message, before any trial runs, and the reserved place is given back.
3. A client that closes its connection while its spec is checked, or before the run is stored, gets no run, and its place in the queue is free again at once (the server answers 499, which nobody reads). A client that goes away during or after the store write leaves a queued run it never saw; see [Limits](limits.md#admission-and-the-cli).
4. The run is queued. At most `RUNNER_MAX_ACTIVE_RUNS` runs execute at once; the others wait in FIFO order.
5. A trial is one call of the target for one case, then the checker. Each run executes at most `parallelism` trials at once, and at most `RUNNER_MAX_CONCURRENCY` trials are in flight across all runs.
6. Trials are interleaved: trial 0 of every case, then trial 1 of every case, and so on. A partial score therefore covers every case early.
7. Each trial is recorded with its outcome (`passed`, `failed`, `errored`, `timed_out`), a short detail and its duration. Before it is stored, the detail has every nonempty `RUNNER_SECRET_*` value masked as `[redacted]` and is then cut to 200 characters (see [Security model](security-model.md#secrets)). `GET /runs/{id}` shows a live score over the recorded trials, `GET /runs/{id}/trials` the trials themselves.
8. When all trials are done the run is `completed` and the gate is evaluated, unless no trial produced an answer: a run whose trials all errored or timed out ends `failed` with the error `no trial produced an answer` and no gate verdict.

States and their transitions are drawn in [Architecture](architecture.md#run-state-machine). Cancelling stops new trials and cancels the trials in flight; those are not recorded. The score of a cancelled run covers the recorded trials, and its gate is not evaluated. A cancel answered with 202 always ends the run `cancelled`, also when it arrives while the final score is computed; once a run is `completed`, `failed` or `cancelled`, a cancel answers 409. A run that runs longer than `RUNNER_MAX_RUN_SECONDS` is stopped the same way and ends `failed` with the error `run exceeded RUNNER_MAX_RUN_SECONDS`. Runs left unfinished by a stopped or crashed server are marked `failed` with the error `interrupted by a server restart` when it starts again; they are not resumed.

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
| No thread could be started to hand the work to an evaluation worker | errored | `regex: evaluation did not start: no thread is available`, `answer_path: evaluation did not start: no thread is available` |
| Any other exception | errored | the exception class name only |

Details never quote the agent's answer, the case input or an expected value; a JSON Schema failure names the schema path and keyword only.

## Fields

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
| `error_policy` | `fail` or `exclude`, see [Metrics](metrics.md#error-policy) | default `fail` |
| `gate` | Optional thresholds, see below | |

Equals values and JSON Schemas are nested at most 64 levels as well. JSON has no NaN or infinity; a spec that holds them (Python's JSON reader accepts `NaN` and `Infinity`) is refused with 422, because it could not be stored unchanged. The CLI refuses such a spec, and one with a number beyond the float range such as `1e400`, with exit 2 before anything is sent or started, in both modes; it sends the spec as written, with its overrides applied (see [CLI](cli.md#run)).

## Targets

HTTP (`"type": "http"`): the case `input` is POSTed as the JSON body to `url`. The runner adds `Content-Type: application/json`, `X-Reliability-Case: <case id>` and `X-Reliability-Trial: <trial>` (0-based). The response must be 2xx JSON with no `Content-Encoding` other than `identity` (compressed responses are refused before the body is read); redirects are not followed. The answer is the value at `answer_path` (JSONPath, default `$`).

- `headers_from_env`: header name to environment variable name, for example `{"X-Api-Key": "RUNNER_SECRET_AGENT_KEY"}`. Up to 16. Only `RUNNER_SECRET_*` names are accepted, and headers that the runner sets or that change request framing (`Host`, `Content-Length`, `Content-Type`, `Transfer-Encoding`, `Connection`, `Upgrade`, `TE`, `Trailer`, `Keep-Alive`, `Accept-Encoding`, `Proxy-*`, `X-Reliability-Case`, `X-Reliability-Trial`) are refused, as is an `Authorization` header together with `bearer_token_env`.
- `bearer_token_env`: a `RUNNER_SECRET_*` name; sent as `Authorization: Bearer <value>`.
- Secrets are bound to origins by `RUNNER_SECRET_<NAME>_HOSTS`. The rules are in [Security model](security-model.md#secrets) and [Configuration](configuration.md#secrets). A spec that names a secret that is unset, empty or not bound to the URL origin is refused with 422 at submit, and a request that is not allowed at run time is an errored trial; the message names the variable, never its value:

  ```text
  environment variable RUNNER_SECRET_AGENT_KEY is not bound to this host and port (agent.example.com:8443; list it in RUNNER_SECRET_AGENT_KEY_HOSTS as host for port 443 or host:port)
  environment variable RUNNER_SECRET_AGENT_KEY is only sent over https (RUNNER_ALLOW_HTTP_SECRETS=true allows http)
  environment variable RUNNER_SECRET_AGENT_KEY is sent over http only to an origin listed with its port (agent.example.com:443; a bare host in RUNNER_SECRET_AGENT_KEY_HOSTS means https on port 443)
  ```

  A run spec therefore cannot send a server secret to a URL of its choice, nor over a transport or port the operator did not list.
- `headers`: plain, non-secret headers sent as given, for example `{"X-Tenant": "demo"}`. Up to 16, values up to 1024 characters. They are stored with the spec and returned by the API, so never put a secret here. The same name rules apply, and a header may not appear in both `headers` and `headers_from_env`.
- `retries` (0 to 5, default 0): extra attempts after an HTTP 429 or 503 answer. A `Retry-After` header (seconds or an HTTP date) is honoured when it fits in the time left of `timeout_s`; otherwise the pause is 0.5 s, 1 s, 2 s and so on, if that fits. The last answer decides the trial; no other status is retried.

Command (`"type": "command"`): runs `argv` without a shell, writes the case input as JSON to stdin and reads the answer from stdout (parsed as JSON, otherwise the stripped text; HTTP answers must be JSON). Only available when the server sets `RUNNER_ALLOW_COMMAND_TARGETS=true`; `RUNNER_COMMAND_ALLOWLIST` restricts `argv[0]`. The program gets a clean environment: `PATH`, the `RUNNER_SECRET_*` variables named in `env_from` (each must be set, or the spec is refused with 422), `RELIABILITY_CASE` and `RELIABILITY_TRIAL`. Stderr is discarded and a non-zero exit is an errored trial. When the trial ends, also after a normal exit, the program's process group is killed; see [Limits](limits.md#command-targets) for what that cleanup does not reach.

## Checkers

Paths are JSONPath expressions into the answer (default `$`). A path that matches several values gives the list of them. A path may use at most one descendant segment (`..`), and a lookup that matches more than 10,000 values fails (`path matched too many values`); a path that breaks the first rule is refused at submit.

Regex, JSON Schema and JSONPath work runs in evaluation worker processes (`RUNNER_EVAL_WORKERS`, default 2), never in the server's event loop. Each evaluation has a hard limit of `RUNNER_EVAL_TIMEOUT_S` (default 2 s); a worker that passes it is killed and replaced, and the trial is errored (`regex evaluation timed out after 2 s`). At submit, every pattern and schema is compiled the same way, so one that takes too long to compile is a 422 instead of a stalled server.

| Type | Fields | Passes when |
|---|---|---|
| `equals` | `path`, `value` | the value equals `value` with JSON semantics (`true` is not `1`; `1` equals `1.0`) |
| `regex` | `path`, `pattern`, `fullmatch` (false), `ignore_case` (false) | the value is a string and the pattern matches (search, or the whole string with `fullmatch`) |
| `json_schema` | `path`, `json_schema` | the value is valid against the schema: Draft 7 or Draft 2020-12 (from `$schema`, default 2020-12; other dialects are refused). A failure detail is the schema path and keyword, for example `schema validation failed: /properties/status/type`. See the schema check below |
| `http` | `url`, `headers_from_env`, `bearer_token_env` | the checker answers `{"pass": true}`. It receives `{"case_id", "trial", "input", "output"}`; an optional `"reason"` string becomes the detail, with secret values masked before it is cut. Limited by `RUNNER_CHECKER_TIMEOUT_S`; its secrets are bound to origins as for targets. See below for what it may receive |

### The JSON Schema check at submit

Before a run is queued, every `json_schema` checker is checked in an evaluation worker (`src/reliability_runner/evalpool.py`): the schema must be valid for its dialect, and every `pattern` and `patternProperties` regex of every subschema the validator can apply is compiled with the same time limit as at trial time. The walk follows the validator's own rules: the dialect's subschema positions, the dialect's reference keywords, the validator's resolver and registry for `$ref` and `$dynamicRef` (an embedded `$id`, a Draft 7 `$id` beside `$ref`, dynamic anchors and negative JSON pointer indexes included), and a subschema's own `$schema`. A keyword a dialect does not define is data there (for example `$dynamicRef` in Draft 7), and so are the values of `const`, `enum`, `examples` and `default` unless a reference points into them, so `{"const": {"pattern": "["}}` is accepted. References to the bundled Draft 7 and 2020-12 meta-schemas are followed; remote references are never fetched, so such a reference cannot resolve and the check errors at trial time.

Draft 7 ignores every keyword beside `$ref`, 2020-12 applies them all, and the check follows the same rule: the dialect of the validator that enters the subschema decides, and a `$schema` beside `$ref` is still read, since it picks the dialect that applies the `$ref`. A Draft 7 schema with an invalid or slow pattern beside a `$ref` is therefore accepted, as the validator never applies it, while what the reference reaches (for example a `definitions` entry) is still checked. Entries of `$defs` and `definitions` that no reference names are checked as well, unless they sit beside a Draft 7 `$ref`. A `$dynamicRef` is resolved as the validator resolves it, per dynamic scope: the check visits a subschema once per dynamic scope it is reached with and follows a dynamic anchor only where the validator can pick it, so the anchor of an `$id` resource that is in no dynamic scope of the reference does not lead the check to a schema the validator never applies there, and causes no refusal.

Each subschema is checked with the base URI and the dialect the validator gives it: its own `$id` for most applicators, the parent's for `contains`, `not`, `if` and `unevaluatedItems`, both for `oneOf` entries after the first, and the holder's for what `unevaluatedItems` and `unevaluatedProperties` apply while they collect the evaluated items or properties. A subschema's `$schema` must be a URI that jsonschema maps to Draft 7 or 2020-12 (`http://json-schema.org/draft-07/schema` and `https://json-schema.org/draft/2020-12/schema`, each with or without the trailing `#`); an unknown URI, null or a value that is not a URI is refused. The check mirrors the locked jsonschema 4.26 and referencing 0.37, the ranges `pyproject.toml` allows.

Refusals at submit (422, exit 2 in local mode) include:

- `unsupported $schema (use draft-07 or 2020-12)` and `unsupported $schema in a subschema (use draft-07 or 2020-12)`;
- `JSON Schema needs more than 200000 subschema visits to check`;
- `unevaluatedProperties together with patternProperties is not supported`, also when that `patternProperties` is read only while `unevaluatedProperties` collects;
- `invalid JSON Schema at <pointer>: <keyword>` and `invalid JSON Schema: <pattern problem>`.

### What an HTTP checker may receive

An `http` checker receives the target's output, so three rules guard what leaves the runner through it:

- Forwarding: when the target used any secret (`headers_from_env`, `bearer_token_env`, or a command target's `env_from`), the checker receives the output only when its origin is allowed for every one of those secrets, by the same rule as sending the secret itself (listed in that secret's `_HOSTS`; https, or http with `RUNNER_ALLOW_HTTP_SECRETS=true` and an entry that lists the port). A command target secret without a `_HOSTS` list therefore cannot be combined with an `http` checker. This is refused with 422 at submit (`checker: ` or `case <id>: checker: ` before the message) and is an errored trial at run time: `the target uses RUNNER_SECRET_AGENT_KEY, which is not bound to the checker origin judge.example.com:443, so its output is not forwarded (list the origin in RUNNER_SECRET_AGENT_KEY_HOSTS)`.
- Content: an output that contains any configured nonempty `RUNNER_SECRET_*` value (as it is or in its JSON string escaping, in values, keys or numbers) is never sent; the trial is errored with `checker request not sent: the output contains a configured secret value`.
- Size: the request body is encoded in a worker thread and stops as soon as the encoded output passes `RUNNER_MAX_RESPONSE_BYTES` or the encoded case input passes `RUNNER_MAX_REQUEST_BYTES`, so an `answer_path` that selects overlapping or repeated parts of the answer cannot expand without bound. Nothing is sent; the trial is errored with `checker request not sent: the output is larger than <N> bytes` (or `the case input is larger than <N> bytes`).

## Gate

```json
{"scope": "every_case", "thresholds": [{"metric": "pass_hat_k", "k": 3, "min": 0.9}], "max_excluded_per_case": 0}
```

- `metric`: `pass_at_k` or `pass_hat_k` (with `k`, which must be one of the run's k values), `pass_rate`, or `pass_rate_lower` (the lower bound of the 95% Wilson interval per case, a stricter gate that accounts for few trials).
- `scope`: `mean` checks the overall values; `every_case` checks every case.
- Coverage with `mean`: a k metric fails when its mean does not cover every case (`mean covers 3 of 4 cases`: a case has fewer than k counted trials), and `pass_rate` fails when a case has no counted trial. A mean over the cases that happen to have values never passes the gate on its own.
- With `every_case`, a metric without a value fails (`fewer than 3 counted trials`, `no counted trial`).
- `max_excluded_per_case` (default 0) applies with `error_policy: exclude`: every case with more errored and timed out trials than this fails the gate with an `excluded_trials` check, as ADK's crashed-runs rule does. With the default 0, excluding errored trials can never turn a failing gate into a passing one.
- Values are compared with a tolerance of 1e-12, so 4/10 meets a minimum of 0.4. The gate passes only when every check is ok; a failing check prints its reason.

### `pass_rate_lower`

`pass_rate_lower` needs `every_case`: the pooled interval assumes one common rate for all trials, and with cases of different rates its coverage is not guaranteed (see [Limits](limits.md#statistics)). Even with every trial passed, the Wilson lower bound is n / (n + z^2), which is below 1 for every n, so a minimum needs enough trials. The spec check takes the all-pass lower bound from the same function the score uses (`wilson_interval` in `src/reliability_runner/models.py`, re-exported by `metrics.py`) and compares it with the gate's own comparison, so a spec is accepted exactly when a run in which every trial passes would pass the gate. It searches only the supported n, 1 to 200. For example n >= 4 for 0.5, n >= 16 for 0.8 and n >= 35 for 0.9. The refusals (422, exit 2):

```text
pass_rate_lower >= 0.9 cannot pass with n=10 (best 0.722); it needs n >= 35
pass_rate_lower >= 0.99 cannot pass with n=10 (best 0.722); no n up to 200 reaches it (n=200 gives at most 0.981)
pass_rate_lower >= 1 can never pass
```

### Example

An agent that answers one case and crashes on the other, scored with `error_policy: exclude` and a mean gate on pass^3 (`reliability-runner score`):

```text
FAIL  mean: pass_hat_k[k=3] = 1.000 (min 0.9): mean covers 1 of 2 cases
FAIL  broken: excluded_trials = 10 (max 0): 10 errored or timed out trials excluded, at most 0 allowed
gate (mean): fail
```
