# Configuration

All settings come from environment variables, read once at startup (server) or per command (local mode), by `Settings.from_env` in `src/reliability_runner/config.py`. An invalid value stops the server (and local `run`) at startup with a message that names the variable, never a secret value.

Parsing rules:

- Booleans accept `true`, `1`, `yes`, `on` and `false`, `0`, `no`, `off`, case-insensitive; an empty value is false. Anything else stops startup.
- Integers must be whole numbers within the limits below; an empty value means the default.
- Lists are comma-separated; an empty value means the default.

## Reference

| Variable | Default | Limits | Meaning |
|---|---|---|---|
| `RUNNER_DB_PATH` | `reliability-runner.db` (`/data/runner.db` in the image) | a file path | SQLite database file; one server process per file. Local mode uses an in-memory database |
| `RUNNER_API_TOKEN` | unset | at least 16 characters, RFC 6750 b64token | Bearer token for every endpoint except `/health` and the OpenAPI pages; empty means unset. Not read in local mode |
| `RUNNER_ALLOW_ANONYMOUS` | `false` | boolean | Start without `RUNNER_API_TOKEN` (a warning is logged). `serve` on a loopback `--host` sets it on its own |
| `RUNNER_ALLOWED_HOSTS` | `localhost,127.0.0.1,::1` | list | Host header values accepted (port ignored); `*` accepts any |
| `RUNNER_ALLOW_PRIVATE_NETWORKS` | `false` | boolean | Allow private and loopback addresses for targets and checkers |
| `RUNNER_ALLOW_COMMAND_TARGETS` | `false` (also set to `false` in the image) | boolean | Allow command targets |
| `RUNNER_ALLOW_HTTP_SECRETS` | `false` | boolean | Allow a request that carries a `RUNNER_SECRET_*` value (target or HTTP checker header, or a checker that receives the output of a target that used secrets) to use cleartext `http`, and only to an origin listed with its port. Without it, secrets go over https only |
| `RUNNER_COMMAND_ALLOWLIST` | unset | list | `argv[0]` of a command target must be one of them |
| `RUNNER_MAX_RESPONSE_BYTES` | `1048576` | 1024 to 16777216 | Largest target, checker or program output read |
| `RUNNER_MAX_REQUEST_BYTES` | `2097152` | 1024 to 33554432 | Largest request body accepted |
| `RUNNER_CHECKER_TIMEOUT_S` | `10` | 1 to 120 | Timeout of one HTTP checker call in seconds |
| `RUNNER_MAX_CONCURRENCY` | `32` | 1 to 256 | Trials in flight across all runs |
| `RUNNER_MAX_ACTIVE_RUNS` | `4` | 1 to 64 | Runs executing at once; the others wait |
| `RUNNER_MAX_QUEUED_RUNS` | `100` | 0 to 10000 | Runs waiting in the queue; `POST /runs` answers 429 beyond it |
| `RUNNER_MAX_RUN_SECONDS` | `3600` | 10 to 86400 | Wall-clock limit of one run once it runs; past it the run is cancelled and failed |
| `RUNNER_EVAL_WORKERS` | `2` | 1 to 32 | Evaluation worker processes for regex, JSON Schema and JSONPath work |
| `RUNNER_EVAL_TIMEOUT_S` | `2` | 1 to 60 | Time limit of one evaluation in seconds; the worker is killed and replaced past it. A submit-time check waits at most four times this for a free worker (8 s by default), then the submit is refused with 422; a trial waits until a worker is free |
| `RUNNER_SECRET_<NAME>` | unset | a nonempty value has at least 8 characters | Values that specs reference by name in `headers_from_env`, `bearer_token_env` and `env_from`. Names ending in `_HOSTS` are never secrets |
| `RUNNER_SECRET_<NAME>_HOSTS` | unset | list of origins, see below | Origins that may receive `RUNNER_SECRET_<NAME>` |

Variables outside the runner:

| Variable | Read by | Default | Meaning |
|---|---|---|---|
| `RUNNER_PORT` | `compose.yaml` | `8080` | Host port of the runner, bound to 127.0.0.1 |
| `STUB_SEED`, `STUB_ERROR_RATE`, `STUB_SLOW_RATE`, `STUB_SLOW_S` | `stub-agent` | `2026`, `0`, `0`, `5` | See [CLI](cli.md#stub-agent) |
| `RELIABILITY_CASE`, `RELIABILITY_TRIAL` | command target programs | | Set by the runner for each trial |

## Access

- `RUNNER_API_TOKEN` must be at least 16 characters and an RFC 6750 b64token: letters, digits and `- . _ ~ + /`, optionally followed by `=` padding. Any other value stops startup with `RUNNER_API_TOKEN is not a valid bearer token: use letters, digits and - . _ ~ + / only, optionally followed by = padding`. The CLI applies the same rule to the token it sends, so a token the server accepts is one the CLI can send.
- Without a token the server refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true`. `serve` on a loopback address allows it on its own and says so on stderr.

## Secrets

A secret is a `RUNNER_SECRET_<NAME>` variable. A spec names it, the server holds its value, and the value is sent only where `RUNNER_SECRET_<NAME>_HOSTS` allows:

- Entries are comma-separated. `host` means https on port 443 only. `host:port` means that port, over https, and also over cleartext http when `RUNNER_ALLOW_HTTP_SECRETS=true`. IPv6 literals are written `[2001:db8::1]` or `[2001:db8::1]:9443`.
- A bare host entry never allows http, also with `RUNNER_ALLOW_HTTP_SECRETS=true` and also on port 443: cleartext needs an entry that names the port, `host:443` included.
- Hosts are compared case-insensitively, without a trailing dot, in one ASCII (IDNA) form, the same form the URL parser produces. So `api.bücher.example` and `api.xn--bcher-kva.example` are one host, whichever form the entry and the URL use.
- An entry that is not a host or `host:port`, or a non-ASCII name that is not a valid internationalized name, stops the server at startup. So does an entry with an invalid punycode (`xn--`) label in any position; the error names the variable, never a secret value. A URL whose host has an invalid punycode label in any position is refused as blocked.
- A nonempty secret value shorter than 8 characters stops startup naming the variable only: such a value matches ordinary text, would be masked wherever that text occurs in a detail and would block checker forwarding of every output that contains it.

For example `RUNNER_SECRET_AGENT_KEY_HOSTS=agent.example.com` covers `https://agent.example.com/` but neither `https://agent.example.com:8443/` nor `http://agent.example.com/`; `RUNNER_SECRET_AGENT_KEY_HOSTS=127.0.0.1:8000` with `RUNNER_ALLOW_HTTP_SECRETS=true` covers `http://127.0.0.1:8000/` (a loopback target also needs `RUNNER_ALLOW_PRIVATE_NETWORKS=true`).

## Python API

`Settings` keeps every 0.1.0 field in its position; `allow_http_secrets` is keyword-only, after `environ`, so a caller that passes the 0.1.0 fields by position keeps their meaning. `Settings.redact(text, limit=None)` masks every nonempty secret value and then cuts to `limit`. With a limit, only the first `limit + L - 1` characters of the text (L: the longest secret value) can reach the result, so the work does not grow with the input; text after that prefix is dropped even when masking would have left room for it, for example a short note after several adjacent secret values (see [Security model](security-model.md#secrets)).
