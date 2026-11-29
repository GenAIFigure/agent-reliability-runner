# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub private vulnerability reporting, with the [report form](https://github.com/GenAIFigure/agent-reliability-runner/security/advisories/new) (it needs a GitHub account), or with the "Report a vulnerability" button on the repository's security page. Do not open a public issue, pull request or discussion for a security problem.

Include the affected version or commit, a description of the impact, and the steps or a minimal run spec or request that reproduces it.

## Response

- You get an acknowledgement in the advisory thread within 5 working days.
- The report is assessed and you hear whether it is accepted, with a severity, as soon as it is reproduced.
- The fix is coordinated in the advisory thread, released as a new version with a CHANGELOG entry in its Security section, and the advisory is published after the release in the [security advisories](https://github.com/GenAIFigure/agent-reliability-runner/security/advisories). The advisory offers you credit, which you can accept or decline.

## Supported versions

Only the latest release receives security fixes. The current version is in `src/reliability_runner/__init__.py` and [CHANGELOG.md](CHANGELOG.md).

## Scope

In scope: the runner service and CLI in this repository (server and local mode), including:

- the outbound guard (SSRF protection and DNS rebinding) for targets and HTTP checkers, the refusal of compressed responses, and the outbound client that never stores or sends cookies;
- secret handling: `RUNNER_SECRET_*` values sent only to the origins listed in `RUNNER_SECRET_<NAME>_HOSTS` (a bare host for https on 443, `host:port` for that port, cleartext http only with `RUNNER_ALLOW_HTTP_SECRETS=true` and a listed port); the output of a target that used secrets forwarded only to an HTTP checker on an origin allowed for all of them, and never when it contains a secret value; values never stored, logged or returned; every nonempty value masked in stored trial details, checker reasons and schema failure reasons, and masked again with the current values when details and run errors leave the service;
- the API token check (RFC 6750 b64token, checked before any request body is read), the anonymous-start rule and the Host header check (`RUNNER_ALLOWED_HOSTS`);
- the CLI's handling of the API token (refused when malformed, never printed, also in transport errors) and of server answers (uncompressed only, counted as received, a hard wall-clock `--wait-timeout`, a strict check of the final view);
- queue admission (429 before a spec is compiled, no run for a client that disconnects before it is stored) and the bounded wait for an evaluation worker at submit time;
- the evaluation workers: regex, JSON Schema and JSONPath work runs in separate processes with a hard time limit (`RUNNER_EVAL_TIMEOUT_S`), so a hostile pattern or schema cannot stall the server; a way around that limit, or a schema whose patterns escape the submit-time check, is in scope;
- request and response size limits, JSON nesting limits, timeouts and run limits;
- the isolation of command targets from the server environment;
- the container image and the workflows in `.github/`.

Out of scope:

- the stub agent, which exists for the quick start and tests, and the agents and checkers you point the runner at;
- deployments that set `RUNNER_ALLOW_PRIVATE_NETWORKS=true`, `RUNNER_ALLOW_COMMAND_TARGETS=true`, `RUNNER_ALLOW_ANONYMOUS=true` on a reachable address, or `RUNNER_ALLOWED_HOSTS=*`, which trust the run specs or clients they accept;
- the documented limits in [docs/limits.md](docs/limits.md): command targets run as the server user without a sandbox and the allowlist checks `argv[0]` only; command target cleanup kills the program's process group only, so a descendant that leaves the group can outlive the trial; the evaluation workers have a time limit, not a memory limit; the admission and CLI windows listed there;
- secret values that also occur in ordinary text: redaction and output matching work on exact values, a nonempty value shorter than 8 characters is refused at startup, and a longer value that also occurs in ordinary text is the operator's choice.

## How the project checks itself

CI runs CodeQL, a dependency audit with a pinned `pip-audit` on the locked dependencies, an image scan with a pinned Trivy, and OpenSSF Scorecard. Dependabot watches the uv, GitHub Actions and Docker dependencies. Every action is pinned by full commit SHA. The security model is described in [docs/security-model.md](docs/security-model.md).
