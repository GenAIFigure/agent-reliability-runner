# HTTP API

The server is a FastAPI application (`src/reliability_runner/app.py`), started with `reliability-runner serve` or `uvicorn reliability_runner.app:create_app --factory`. The request and response models are in `src/reliability_runner/models.py`; the OpenAPI description is served at `/openapi.json`, with `/docs` and `/redoc` as its pages.

## Request checks

All bodies are JSON. Every request passes three checks before its body is read, in this order:

1. Host: the `Host` header (port ignored) must be one of `RUNNER_ALLOWED_HOSTS` (default `localhost`, `127.0.0.1`, `::1`; `*` turns the check off), otherwise 400. This stops DNS rebinding against a server on a local address.
2. Token: when `RUNNER_API_TOKEN` is set, every endpoint except `/health` and the OpenAPI pages (`/docs`, `/redoc`, `/openapi.json`, which hold no run data) needs `Authorization: Bearer <token>`, otherwise 401 with `WWW-Authenticate: Bearer`, whatever the body holds. The token is compared in constant time. Without a token the server refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true`, and then logs a warning at startup. A token outside the RFC 6750 b64token grammar stops the server at startup (see [Configuration](configuration.md#access)).
3. Size: a body larger than `RUNNER_MAX_REQUEST_BYTES` gets 413 (by `Content-Length`, and while reading a chunked body).

## Endpoints

| Method and path | Success | Errors |
|---|---|---|
| `POST /runs` | 202 `{"id", "status"}` | 401, 413, 422, 429 when the queue is full, 499 when the client closed the request before the run was stored |
| `GET /runs?limit=50` | 200 the newest runs first (`id`, `name`, `status`, `created_at`, `gate`); `limit` 1 to 500 | 401, 422 |
| `GET /runs/{id}` | 200 run view | 401, 404 |
| `GET /runs/{id}/trials` | 200 recorded trials, in case order then trial order | 401, 404 |
| `GET /runs/{id}/junit.xml?layout=cases` | 200 `application/xml`; `layout` is `cases` (default) or `trials` | 401, 404, 409 until the run has finished, 422 for another layout |
| `POST /runs/{id}/cancel` | 202 run view | 401, 404, 409 when already finished |
| `POST /score` | 200 score | 401, 413, 422 on an invalid matrix |
| `GET /health` | 200 `{"status": "ok"}` | 400 on a Host that is not allowed |

An unexpected server error answers 500 with `{"detail": "internal error"}`. Errors carry a `detail` string, never a stack trace or the submitted input. Real answers (a command target on this server, a cancel of a finished run, an unknown id, a Host that is not allowed):

```json
{"detail":"target: command targets are disabled on this server"}
{"detail":"the run has already finished"}
{"detail":"run not found"}
{"detail":"invalid host header (see RUNNER_ALLOWED_HOSTS)"}
```

### Submission and disconnects

`POST /runs` reserves a queue place before the spec is checked, so a full queue answers 429 without compiling any pattern or schema. While the spec is checked, the server watches the connection: a client that disconnects then, or before the run is stored, gets no run, and its place is free again at once. The server answers 499 (`client closed the request`), which the client never reads. A client that disconnects during or after the store write leaves a queued run whose id it never received: find it with `GET /runs` and cancel it with `POST /runs/{id}/cancel` (see [Limits](limits.md#admission-and-the-cli)).

## Examples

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

`score` is null until the first trial is recorded. While the run is not completed, `score.gate` and `gate` are null; `gate` is `"pass"` or `"fail"` only for a completed run with a gate. `overall.ci95` belongs to `pooled_pass_rate`. The metrics are defined in [Metrics](metrics.md).

The trials (two of forty shown) and the run list:

```sh
curl -s http://127.0.0.1:8080/runs/5936fa17dac95632bb7d204a1fd22dc4/trials
curl -s 'http://127.0.0.1:8080/runs?limit=2'
```

```json
[{"case_id": "cancel_order", "trial": 0, "outcome": "failed", "detail": "value differs", "duration_ms": 9}, {"case_id": "cancel_order", "trial": 1, "outcome": "passed", "detail": null, "duration_ms": 5}]
[{"id":"372dc89318971edc10e3c6d1ed989984","name":"quickstart-strict","status":"completed","created_at":"2026-11-29T00:44:55.784Z","gate":"fail"},{"id":"e3f3d4aa07679ef3d468cfbe1b850721","name":"quickstart","status":"completed","created_at":"2026-11-29T00:44:54.194Z","gate":"pass"}]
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

An invalid row gives 422, for example `{"detail":"case a: invalid letter 'X' at trial 1: use P, F, E or T"}`. List entries must be JSON booleans or outcome names; a number such as an exit code `1` is refused, never read as `true`.

## JUnit report

`GET /runs/{id}/junit.xml` (or `run --junit OUT.xml`) writes one `<testsuite>` per case, named after the case id, with the case metrics as `<properties>` (`pass_rate`, `ci95_low`, `ci95_high`, `pass_at_<k>`, `pass_hat_<k>`, `n`, `c`). A completed run with a gate ends with a `<testsuite name="(gate)">` (parentheses cannot occur in a case id) holding one test case per gate check; a check that is not ok has a `<failure>` whose message includes the reason. The serializer is `src/reliability_runner/junit.py`. Two layouts:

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
