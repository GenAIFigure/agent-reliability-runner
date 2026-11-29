# Operations

How to deploy, watch, back up and upgrade a runner server. Settings are in [Configuration](configuration.md); the security defaults are in [Security model](security-model.md).

## Deploy

The image is built from the `Dockerfile` in the repository: Python 3.12 slim, pinned by digest, the project installed from `uv.lock`, running as uid 10001 with `RUNNER_DB_PATH=/data/runner.db`, `RUNNER_ALLOW_COMMAND_TARGETS=false` and a volume at `/data`. It serves on port 8080 with `uvicorn reliability_runner.app:create_app --factory`. The pinned base can lag Debian security fixes, so the runtime stage applies them when the image is built (`apt-get upgrade`); rebuild the image to pick up later fixes. Two builds made at different times can therefore differ in their Debian packages.

`compose.yaml` starts the runner and the stub agent for the quick start. Before anyone else can reach the server, change the three settings that `compose.yaml` sets for the quick start only:

1. Remove `RUNNER_ALLOW_ANONYMOUS: "true"` and set `RUNNER_API_TOKEN` to a random value of at least 16 characters in the b64token alphabet, for example the output of `openssl rand -hex 32`.
2. Set `RUNNER_ALLOWED_HOSTS` to the host name clients use (the name behind your reverse proxy) and keep `127.0.0.1` in the list, for example `runner.example.com,127.0.0.1`. The image's health probe calls `http://127.0.0.1:8080/health`; without that entry the probe answers 400 and `docker compose up --wait` reports a working server as unhealthy.
3. Remove `RUNNER_ALLOW_PRIVATE_NETWORKS: "true"` unless the agents under test live on a private network you trust.

Keep the port bound to 127.0.0.1 and put a TLS reverse proxy in front. Keep the read-only root file system, `cap_drop: [ALL]` and `no-new-privileges`. Secrets for targets go in as `RUNNER_SECRET_<NAME>` with a `RUNNER_SECRET_<NAME>_HOSTS` list each; give the container only the secrets its specs need. Run one server per database file: a second server on the same file fails at startup.

Without Docker, `reliability-runner serve --host 127.0.0.1 --port 8080` runs the same application; `serve` without a token on a non-loopback address refuses to start unless `RUNNER_ALLOW_ANONYMOUS=true`.

## Health

- `GET /health` answers 200 `{"status": "ok"}` without a token; the Host header must still be allowed. The image's `HEALTHCHECK` calls it every 30 s on `127.0.0.1:8080`.
- At startup the server logs a warning when it serves without a token, and `marked N interrupted runs as failed` when it failed runs left unfinished by the previous process.
- Logs carry run ids, statuses and outcome counts (`run <id> queued`, `running`, `cancelling`, and the final line with passed, failed, errored and timed out counts), never header values or agent output. A dropped submission logs `run submission dropped: the client disconnected before the run was created`. Both `reliability-runner serve` and the image (which starts uvicorn directly) print these INFO lines: when no logging handler is configured, the app gives the runner's logger one at INFO (`_configure_logging` in `src/reliability_runner/app.py`).
- `GET /runs` lists the newest runs with their status and verdict; a run stuck in `queued` while others finish points at `RUNNER_MAX_ACTIVE_RUNS` or a full queue.

## Backup

The database is one SQLite file in WAL mode. The server holds an exclusive lock on it while it runs, so another process cannot read it consistently then. Back it up with the server stopped:

```sh
docker compose stop runner
docker cp "$(docker compose ps -aq runner)":/data/runner.db ./runner-backup.db
docker compose start runner
```

A clean stop checkpoints the WAL into the main file. After a crash a `runner.db-wal` file can remain next to it; copy it too and keep the two together, or start and stop the server once first so it is folded in. Outside Docker, stop `serve` and copy the file named by `RUNNER_DB_PATH` the same way. To restore, stop the server, put the file back at `RUNNER_DB_PATH` (owned by uid 10001 in the image) and start it.

Runs that were queued or running when the server stopped are marked `failed` with `interrupted by a server restart` at the next start; they are not resumed. Stop the server between runs when you can.

## Upgrade

1. Read the [CHANGELOG](../CHANGELOG.md) entry of every version between yours and the new one, in particular its Changed and Security sections.
2. Back up the database (above).
3. Pull or build the new image (`docker compose build`, or `uv sync` for a source install) and restart (`docker compose up -d --wait`).
4. Upgrade the CLI in CI to the same version: the CLI checks the final run view strictly and refuses a view with fields it does not know (exit 2).

The store creates its tables when they are missing and adds the `gate` column to a database written before it existed; no other migration step is needed for 0.1.x. Runs left unfinished by the old server are marked `failed` at the first start of the new one.

### 0.1.1 to 0.1.2

- `RUNNER_API_TOKEN` must be an RFC 6750 b64token (letters, digits, `- . _ ~ + /`, optional `=` padding). A token with other characters stops the server at startup; replace it, for example with `openssl rand -hex 32`.
- A bare host in `RUNNER_SECRET_<NAME>_HOSTS` no longer allows cleartext http on port 443 with `RUNNER_ALLOW_HTTP_SECRETS=true`. List `host:443` (or the real port) for an http origin.
- Unicode and punycode spellings of a host in `RUNNER_SECRET_<NAME>_HOSTS` now match each other. A non-ASCII entry that is not a valid internationalized name, or an entry with an invalid punycode (`xn--`) label in any position, stops startup; an ASCII entry that started on 0.1.1 can therefore refuse to start on 0.1.2.
- Runs stored by 0.1.1 stay readable. A stored spec is read without the admission rule, so a run whose `pass_rate_lower` minimum 0.1.2 refuses at submission (n = 1 with 0.20654931437823754) still answers 200 on its view, trials and JUnit report, and its gate stays `fail`.
- Trial details and run errors are redacted again with the current `RUNNER_SECRET_*` values whenever they leave the service (trials, run view, JUnit), so a detail 0.1.1 stored with a value still visible comes back as the withheld notice. The stored rows are not rewritten.
- Reinstall the package (or rebuild the image) so the `reliability-runner` console script points at the new entry point `reliability_runner.cli:run_and_exit`.
