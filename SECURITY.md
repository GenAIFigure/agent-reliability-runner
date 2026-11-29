# Security policy

## Reporting a vulnerability

Report vulnerabilities privately through GitHub private vulnerability reporting: open the repository's Security tab and choose "Report a vulnerability". Do not open a public issue, pull request or discussion for a security problem.

Include the affected version or commit, a description of the impact, and the steps or a minimal run spec or request that reproduces it. You will get an acknowledgement in the advisory thread, and the fix is coordinated there before any public disclosure.

## Supported versions

Only the latest release receives security fixes.

## Scope

In scope: the runner service and CLI in this repository (server and local mode), including:

- the outbound guard (SSRF protection and DNS rebinding) for targets and HTTP checkers, and the refusal of compressed responses;
- secret handling: `RUNNER_SECRET_*` values sent only to the hosts listed in `RUNNER_SECRET_<NAME>_HOSTS`, never stored, logged or returned, and redacted from stored trial details;
- the API token check (before any request body is read), the anonymous-start rule and the Host header check (`RUNNER_ALLOWED_HOSTS`);
- the evaluation workers: regex, JSON Schema and JSONPath work runs in separate processes with a hard time limit (`RUNNER_EVAL_TIMEOUT_S`), so a hostile pattern or schema cannot stall the server; a way around that limit is in scope;
- request and response size limits, JSON nesting limits, timeouts and run limits;
- the isolation of command targets from the server environment.

Out of scope: the stub agent, which exists for the quickstart and tests; the agents and checkers you point the runner at; and deployments that set `RUNNER_ALLOW_PRIVATE_NETWORKS=true`, `RUNNER_ALLOW_COMMAND_TARGETS=true`, `RUNNER_ALLOW_ANONYMOUS=true` on a reachable address, or `RUNNER_ALLOWED_HOSTS=*`, which trust the run specs or clients they accept. Command targets run as the server user without a sandbox by design, and the allowlist checks `argv[0]` only. The evaluation workers have a time limit, not a memory limit; memory exhaustion by a single large but valid response within `RUNNER_MAX_RESPONSE_BYTES` is a known limit, not a vulnerability.
