# Changelog

All notable changes to this project are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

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
