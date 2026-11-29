# Limits and known gaps

What the runner does not do, and the windows that remain. Planned work on some of these is in [ROADMAP.md](../ROADMAP.md).

## Measurement

- Trials must be independent. Turn off every cache in front of the agent (HTTP caches, prompt or response caches, memoised tool results), or the repeated trials measure the cache, not the agent.
- Small n gives coarse values: with n = 5 the pass rate moves in steps of 0.2 and the Wilson interval is wide.
- HTTP answers must be JSON; command answers may be plain text.
- No model-as-judge checker. Use an `http` checker to call your own judge.
- No converters for ADK or Inspect logs; build the matrix yourself (see [Metrics](metrics.md#from-adk-or-inspect-logs)).

## Statistics

- Results are the same on every platform: z is a fixed literal and the rest of the computation uses exact fractions or correctly rounded float operations. A run stored by 0.1.1 was scored with that platform's z, which differs in the last bit; its view recomputes the gate with the fixed z, so a `pass_rate_lower` minimum within one unit in the last place of its bound plus 1e-12 can show the other verdict than the one `GET /runs` lists for it.
- The pooled interval is a Wilson interval for one common success rate of independent trials. When cases have different rates, that binomial model does not hold and its coverage is not guaranteed; different rates alone do not make it too narrow or too wide (two equally sampled deterministic cases with rates 0 and 1 always pool to 1/2, yet the interval has positive width). Dependence between trials of a case, and the choice of cases themselves, also affect how it can be read. It is descriptive only: read the per-case rows, and use `pass_rate_lower` per case for a gate.
- A `pass_rate_lower` minimum is accepted only when some n up to 200 can reach it with every trial passed; a minimum above the all-pass bound at n = 200 (about 0.981) is refused. Accepted means accepted at submission (`models.check_admission`, at `POST /runs`, in the CLI and in `RunManager.submit`): a stored spec is read back without that rule (`models.read_stored_spec`), so a run that 0.1.1 accepted with a minimum the rule now refuses (n = 1 with 0.20654931437823754) stays readable, and its gate stays `fail`.

## Admission and the CLI

- A client that disconnects during or after the store write of `POST /runs` leaves a queued run whose id it never received. It runs like any other run. Find it with `GET /runs` and cancel it with `POST /runs/{id}/cancel`.
- `run --server`: when the answer to `POST /runs` is lost (the connection drops after the server stored the run), the CLI has no run id, so it cannot cancel that run; it exits 2 and the run stays queued or running on the server. Find and cancel it as above.
- `run --server`: a system name lookup cannot be interrupted. At the deadline the CLI stops waiting and shuts down the request's connection, but a thread inside a blocked lookup runs until the lookup returns.
- `run` in local mode: a call that blocks in a thread (a store call, a name lookup, a run view being built) does not hold the process. At the `--wait-timeout` deadline the command stops the evaluation workers and exits 2 within the deadline plus a bounded cleanup: cancel 2 s, run manager shutdown 1 s, then the pending tasks 0.25 s and the event loop's executor threads 1 s in parallel, and an exit grace of 0.25 s; the store is closed in the background. When a non-daemon thread is still alive after that grace, the `reliability-runner` command ends the process with `os._exit` after flushing its output. When the cancel did not finish within 2 s, the message says that it was not confirmed.
- An application that calls `reliability_runner.cli.main()` gets the exit code back and the process is not ended, so a thread stuck in such a call keeps running until its call returns.
- With `--server`, the CLI reads the final run view with a model that forbids unknown fields, so a newer server that adds fields to the run view is refused with exit 2. Keep the CLI and the server on the same version.
- A busy evaluation pool at submit time answers 422 (`could not be checked: no evaluation worker was free`), not 503.

## Evaluation workers

- Evaluation workers have a time limit, not a memory limit. Memory exhaustion by a single large but valid response within `RUNNER_MAX_RESPONSE_BYTES` is a known limit.
- Hostile patterns in one run can keep the workers busy for other runs (raise `RUNNER_EVAL_WORKERS` to give them more room). A submit-time check that finds no free worker within four times `RUNNER_EVAL_TIMEOUT_S` is refused with 422 instead of waiting without end, while a trial waits until a worker is free, so load from one run delays the trials of other runs but does not turn them into errors (the trial wait is bounded by `RUNNER_MAX_RUN_SECONDS` and by cancelling the run).
- A worker that cannot be replaced because the operating system refuses a pipe, a process or a thread (too many open files, for example) is retried with a backoff of 0.1 s doubling to 5 s, so the pool recovers once the system does.
- When no thread can be started, `EvalPool.close()` and a failed `start()` stop and reap the workers in the calling thread, which blocks the event loop for up to about 5 s per stop pass. A `close()` that raised leaves the pool closed but not stopped; call `close()` again to stop the rest.
- A regex checker can take up to twice `RUNNER_EVAL_TIMEOUT_S` (compile, then match).
- Parsing a response of up to `RUNNER_MAX_RESPONSE_BYTES` as JSON stays in the server process (linear time).
- A JSON Schema whose check needs more than 200,000 subschema visits is refused at submit.
- A long chain of subschemas that each declare an `$id` and use `unevaluatedItems` costs the check time that grows with the square of the chain length (measured: a chain of 400 such `$defs` entries linked by `$ref` took about 1.1 s, 800 about 4 s). A chain whose check passes `RUNNER_EVAL_TIMEOUT_S` is refused at submit with 422 (`JSON Schema check timed out after 2 s` at the default).
- The schema check mirrors the locked jsonschema 4.26 and referencing 0.37; `pyproject.toml` bounds both to those minor versions, and an upgrade needs the schema check tests to pass (see [CONTRIBUTING.md](../CONTRIBUTING.md#pinned-tooling)).

## Command targets

- Command targets run as the server user without a sandbox. The allowlist checks `argv[0]` only: an interpreter on it (`python`, `sh`, `node`) means arbitrary code. Enable command targets only where the run specs are trusted.
- Cleanup: when a trial ends, also after a normal exit, the program's process group is killed, which stops background children that stayed in that group. A descendant that leaves the group (`setsid`, `setpgid`, a daemonizing double fork) is not reached and can outlive the trial; run untrusted programs inside a container or another OS-level boundary if that matters.
- The answer is read until stdout closes, so a background child that keeps the inherited stdout open makes the trial run until it closes or the trial times out.

## Storage and scale

- One process per database: the server takes an exclusive lock on its SQLite file, and a second server on the same file fails at startup. No horizontal scaling.
- Interrupted runs are marked failed, not resumed.
- Runs that completed before the gate verdict was stored show `gate: null` in `GET /runs`; their run view still computes it.
- Details and run errors are redacted again with the current `RUNNER_SECRET_*` values on their way out. In the JUnit report, the gate check reasons and the run name are XML-cleaned but not redacted; they hold no trial output. Each `GET /runs/{id}/trials` and `GET /runs/{id}/junit.xml` re-redacts every detail of the run in a worker thread, so its cost grows with the trial count (up to 10,000 per run).

## Build and supply chain

- Build dependencies (hatchling and its dependencies) are pinned by version, not by hash.
- The dependency audit and the image scan run on GitHub only; a local check does not run them.
