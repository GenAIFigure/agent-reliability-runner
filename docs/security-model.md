# Security model

What the runner protects, and how. The trust boundaries are drawn in [Architecture](architecture.md#trust-boundaries); reporting a vulnerability is described in [SECURITY.md](../SECURITY.md).

## Inbound

- Bind to localhost (the default for `serve` and in `compose.yaml`) and put a TLS reverse proxy in front to expose the API.
- Set `RUNNER_API_TOKEN` (at least 16 characters, an RFC 6750 b64token) whenever anyone else can reach the port. It is checked in constant time before the request body is read (`AuthMiddleware` in `src/reliability_runner/app.py`). Without a token the server refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true` (`serve` on a loopback address allows it on its own).
- The Host header must be in `RUNNER_ALLOWED_HOSTS`, which blocks DNS rebinding from a browser against a local server.
- Request bodies above `RUNNER_MAX_REQUEST_BYTES` get 413; JSON in specs is nested at most 64 levels; the queue is bounded by `RUNNER_MAX_QUEUED_RUNS`, checked before a spec is compiled.

## Outbound

The outbound guard is `src/reliability_runner/netguard.py`.

- Targets and HTTP checkers may use http or https only, with no credentials in the URL, no IPv6 zone ids and no non-canonical IPv4 forms (`2130706433`, `0x7f.1`). A host with an invalid internationalized label is refused.
- Every resolved address is checked at connect time and the connection goes to the vetted address, so DNS rebinding cannot redirect it.
- By default only public addresses pass. Public-only mode also refuses IPv6 site-local addresses (`fec0::/10`), which Python reports as global. `RUNNER_ALLOW_PRIVATE_NETWORKS=true` admits private and loopback addresses for local tests; cloud metadata (169.254.169.254 and others, also when embedded in 6to4, Teredo or SIIT IPv6 forms), link-local, multicast and unspecified addresses (0.0.0.0/8), and the NAT64 local-use prefix `64:ff9b:1::/48` (its embedded IPv4 destination cannot be checked without the deployment's translation prefix) stay blocked in every mode.
- Redirects are never followed, compressed responses are refused, proxy settings from the environment are ignored, and the outbound client never stores or sends cookies: a `Set-Cookie` from a target or checker has no effect on later calls, so a target that needs a session must get it from a header secret.
- Target, checker and program output above `RUNNER_MAX_RESPONSE_BYTES` is an errored trial; every target call is bounded by `timeout_s`, HTTP checkers by `RUNNER_CHECKER_TIMEOUT_S`, a run by `RUNNER_MAX_RUN_SECONDS`.

## Secrets

- A spec names environment variables, and only names starting with `RUNNER_SECRET_` are read. Values are never stored, logged or returned.
- A secret goes only to the origins in its `RUNNER_SECRET_<NAME>_HOSTS` list: https on 443 for a bare host, the listed port for `host:port`, cleartext http only with `RUNNER_ALLOW_HTTP_SECRETS=true` and an entry that lists the port. The rules are in [Configuration](configuration.md#secrets).
- The output of a target that used secrets goes only to an `http` checker on an origin allowed for all of them, by the same rule; an output that contains a secret value is never forwarded.
- Redaction (`Settings.redact` in `src/reliability_runner/config.py`): before a trial detail is stored (`runner.stored_detail`), every nonempty secret value in it is masked, then the detail is cut to 200 characters. All occurrences of all values are found in the original text, overlapping ones included, and each run of covered characters becomes one `[redacted]`, so a shorter value cannot leave part of a longer one visible. Existing `[redacted]` text gets no exemption. Because the text is masked before it is cut, a value that straddles the cut leaves no prefix. Only the first 200 + L - 1 characters of the original detail can reach the stored detail (L is the length of the longest secret value), so the work is bounded however long the text is, and a stored detail can be shorter than 200 characters when masking shortened it. Last, the result itself is checked: when masking would still show a configured value (a value that occurs in the marker, or one that the marker and its neighbours form), the stored detail is the fixed notice `detail withheld: masking it would still show a configured secret value`, or empty should a value occur in that notice too. Targets, checkers and the outbound guard pass their details on uncut for this reason. HTTP checker reasons and JSON Schema failure reasons use the same bounded form. Every redaction runs in a worker thread, never on the event loop.
- Redaction on read: trial details and run errors are redacted again with the current `RUNNER_SECRET_*` values when they leave the service (`RunManager.view`, `trials` and `junit` in `src/reliability_runner/runner.py`): `GET /runs/{id}/trials`, the error in the run view, and the JUnit report. In the JUnit report each detail and the run error is masked both as stored and as written after the characters XML does not allow are replaced (`runner.written_detail`): the replacement is one character for one, so positions map between the two texts, and every position a configured value covers in either text is masked in the written one before it is cut. A value that holds such a character, or one that a replacement completes, leaves no part of itself in the report. This covers rows an earlier release masked by an older rule and values configured after a row was stored; a 0.1.1 detail that still shows a configured value comes back as the withheld notice.
- A nonempty secret value shorter than 8 characters stops the server (and local `run`) at startup with an error that names the variable only.
- Details and error messages name the variable at most, never its value. Logs carry run ids, statuses and outcome counts, never header values or agent output.

## Evaluation

Regex, JSON Schema and JSONPath work runs in worker processes with a hard time limit (`RUNNER_EVAL_TIMEOUT_S`; `src/reliability_runner/evalpool.py`), so catastrophic backtracking, schema `$ref` fan-out or `uniqueItems` on a large array cannot stall the server. A worker past the limit is killed and replaced. A replacement that cannot start (no pipe, no process, no thread) is retried with a backoff from 0.1 s doubling to 5 s; a failed start no longer adds or loses a worker, and a failed pool start stops every worker already started. Remote schema references are never fetched.

## Command targets

Command targets are off by default and set off explicitly in the container image. When enabled they run as the server user without a sandbox, with a clean environment, and the allowlist checks `argv[0]` only. See [Limits](limits.md#command-targets).

## Container and supply chain

- The container runs as uid 10001 with a read-only root file system, no capabilities and `no-new-privileges` (`compose.yaml`); the evaluation workers need no writable path.
- The base images and the Dockerfile frontend are pinned by digest, and the isolated project build uses hatchling and its dependencies at exact versions (`[tool.uv] build-constraint-dependencies` in `pyproject.toml`, recorded in `uv.lock`).
- CI and the example workflow pin every action by full commit SHA with the version as a comment, and uv by version. CI also runs a dependency audit (`pip-audit` on the exported lock), an image scan (Trivy), CodeQL and OpenSSF Scorecard; Dependabot watches the uv, GitHub Actions and Docker dependencies.
