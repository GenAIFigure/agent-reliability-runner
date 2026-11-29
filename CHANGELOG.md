# Changelog

All notable changes to this project are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## [0.1.1] - 2026-11-29

Fixes from an independent security and correctness review of 0.1.0.

### Security

- A nonempty `RUNNER_SECRET_*` value (not `_HOSTS`) shorter than 8 characters stops the server and local `run` at startup with an error that names the variable only; such a value would mask ordinary text in every detail and block forwarding of any output that contains it.
- Secrets are bound to origins: `RUNNER_SECRET_<NAME>_HOSTS` entries are `host` (https on port 443) or `host:port` (also `[ipv6]` and `[ipv6]:port`), the port must match, and a request that carries a secret over cleartext http is refused unless the new setting `RUNNER_ALLOW_HTTP_SECRETS=true` (default `false`). An invalid entry stops the server at startup. Refused at submit (422) and at run time (errored trial).
- Forwarding to HTTP checkers: when the target used any secret (HTTP headers or a command target's `env_from`), an HTTP checker receives the output only when its origin is allowed for every one of those secrets; otherwise 422 at submit and an errored trial at run time. An output that contains any configured secret value is never sent to a checker (`checker request not sent: the output contains a configured secret value`).
- Redaction covers every nonempty secret value (the 4-character floor is gone); overlapping values are merged into one `[redacted]`, so a shorter value cannot leave part of a longer one visible. Details are still redacted before they are cut to 200 characters.
- The shared outbound client never stores or sends cookies, so a cookie set for one trial or run cannot reach another, also under concurrency.
- Address policy: public-only mode refuses IPv6 site-local `fec0::/10`; the NAT64 local-use prefix `64:ff9b:1::/48` is refused in every mode.
- CLI: a `--token-env` value with whitespace, control characters or non-ASCII characters is refused before any request, and errors while talking to the server print the exception class only, so a malformed token cannot reach CI logs.
- CI and `examples/github-actions.yml` pin every action by full commit SHA (version as a comment) and `setup-uv` to uv 0.13.0, the uv of the Docker build image. CI runs `uv lock --check`.
- Docker build: the Dockerfile frontend is pinned by digest, and the isolated project build uses hatchling 1.33.0 with its dependencies at exact versions (`[tool.uv] build-constraint-dependencies`, recorded in `uv.lock`).

### Fixed

- The HTTP checker request body is encoded in a worker thread within a byte budget (`RUNNER_MAX_RESPONSE_BYTES` for the output, `RUNNER_MAX_REQUEST_BYTES` for the case input); an `answer_path` that selects overlapping subtrees can no longer expand it without bound. Over budget the trial is errored and nothing is sent.
- Evaluation pool: an `OSError` while starting a replacement worker (pipe or process creation) is retried with the existing backoff after closing partial resources, so a one-worker pool recovers. A submit-time check waits at most four times `RUNNER_EVAL_TIMEOUT_S` for a free worker and is then refused with 422; a trial waits until a worker is free (bounded by `RUNNER_MAX_RUN_SECONDS` and cancellation), so load from one run does not turn the trials of other runs into errors.
- JSON Schema prevalidation walks only schema-bearing keywords of Draft 7 and 2020-12; values in `const`, `enum`, `examples` and `default` are data, so `{"const": {"pattern": "["}}` is accepted.
- `POST /score` and `score`: list entries of a matrix row must be JSON booleans or outcome names. A number such as exit code `1` was read as `true` and could pass a gate; it is now refused (422, exit 2).
- A `pass_rate_lower` minimum of 1 raised `ZeroDivisionError` (API 500, uncaught in local `run`); it is refused with `pass_rate_lower >= 1 can never pass` (422, exit 2). The reachability check and the n it names use the gate's comparison and tolerance.
- JUnit: a failed or cancelled run read as all green in both layouts. The report now ends with a `(run)` suite holding an `<error type="failed">` or `<error type="cancelled">` with the run status and error.
- A cancel accepted with 202 while the final score was computed could end the run `completed` with a gate verdict. An accepted cancel now always ends the run `cancelled`; a cancel after the run is terminal answers 409.
- `run --server`: the final run view is checked against the submitted spec. A missing, null, unknown or contradictory gate verdict, a completed run without its score or with trials missing, or a verdict for a run without a gate exits 2 instead of 0. An unknown run status in a poll exits 2 at once.
- `run --server`: `--wait-timeout` is a wall-clock deadline. Pauses, retries and requests are cut to the time left, an answer that arrives after it is not accepted, and server answers are read with size limits (run view 8 MiB, trials and JUnit report 32 MiB each, other calls 1 MiB).
- `run` in local mode: `--wait-timeout` is a wall-clock deadline too. The pause between polls is cut to the time left, and a terminal view first seen after the deadline is not accepted: the run is cancelled and the command exits 2.
- `run --server`: every request asks for `Accept-Encoding: identity` and an answer with any other `Content-Encoding` is refused before it is decoded, so the size limits count the bytes as received and a small compressed answer cannot expand in memory.
- JSON Schema prevalidation follows local `$ref` and `$dynamicRef` JSON pointers (into the document or an embedded `$id` resource, cycles ended), so a schema reached through a reference from a non-schema location such as `{"x": {"pattern": "["}, "$ref": "#/x"}` is checked, and the `unevaluatedProperties` with `patternProperties` refusal covers every reachable subschema. Data values that no reference points to are still accepted.
- Evaluation pool: a `RuntimeError` while handing work to a thread (for example `can't start new thread`) while reaping or replacing a worker is retried with the same backoff instead of losing the worker.
- `POST /runs` reserves its queue place before the spec is checked: a full queue answers 429 without compiling any pattern or schema, and the place is released on every rejection and on a cancelled request.

### Changed

- Migration: a deployment that sent secrets to a plain-http target or to a port other than 443 must list `host:port` entries in `RUNNER_SECRET_<NAME>_HOSTS`, and for http also set `RUNNER_ALLOW_HTTP_SECRETS=true`. A command target secret without a `_HOSTS` list can no longer be combined with an HTTP checker.
- Python API: `checkers.check` and `checkers.validate_checker_for_submit` take a keyword `target`; `to_junit_xml` takes keywords `run_status` and `run_error`; `EvalPool.run` takes keywords `wait_timeout_s` and `bounded` (`bounded=False` waits for a free worker without a limit, used for trials); `RunManager.reserve()` returns a queue reservation that `submit` accepts. `netguard.url_host` is removed; the secret functions take an `Endpoint` from `netguard.url_endpoint(url)`. `Settings.secret(name, host)` lost its `host` parameter (origin checks are `Settings.secret_bound_to` and `netguard.secret_value`), and `Settings.secret_hosts` is removed (use `Settings.secret_origins`).
- Configuration: `RUNNER_SECRET_<NAME>_HOSTS` host names are compared in the Unicode form the URL parser reports; a punycode entry for a non-ASCII host never matches, which fails closed (the secret is not sent).
- README: command target cleanup (under Limits) kills the program's process group only; a descendant that leaves the group can outlive the trial, and a background child that keeps stdout open keeps the trial running until it closes or times out.
- README: the pooled Wilson interval is described as a common-rate binomial interval whose coverage is not guaranteed when cases differ; dependence and the choice of cases also affect how it can be read.

## [0.1.0] - Unreleased

First version.

### Added

- HTTP service: `POST /runs`, `GET /runs`, `GET /runs/{id}`, `GET /runs/{id}/trials`, `GET /runs/{id}/junit.xml?layout=cases|trials`, `POST /runs/{id}/cancel`, `POST /score`, `GET /health`.
- Metrics per case: pass@k (Chen et al. 2021), pass^k (Yao et al. 2024), pass rate with a 95% Wilson interval. Overall: the mean pass rate over cases, the pooled rate with its interval, and the mean pass@k and pass^k with their case coverage.
- Gates on the mean or on every case, with coverage rules, `pass_rate_lower` per case, and `max_excluded_per_case` for `error_policy: exclude`.
- HTTP targets with secret headers bound to hosts (`RUNNER_SECRET_<NAME>_HOSTS`), plain headers and retries on 429 and 503; command targets behind `RUNNER_ALLOW_COMMAND_TARGETS`.
- Checkers: `equals`, `regex`, `json_schema` (Draft 7 and 2020-12), `http`. Regex, JSON Schema and JSONPath work runs in evaluation worker processes with a hard time limit.
- CLI: `run` against a server or in-process (local mode), with `--gate`, `--n`, `--target-url` overrides, poll retries, failure details and `--junit-layout`; `score` for an imported success matrix; `serve`; `stub-agent`.
- Security defaults: outbound guard against SSRF and DNS rebinding, compressed responses refused, Host header check, token check before the body is read, refusal to start without a token unless anonymous access is allowed, request, response and JSON nesting limits, one process per database.
- Docker image pinned by digest, Compose quickstart, CI on Python 3.12 and 3.13 with a Compose smoke test.
