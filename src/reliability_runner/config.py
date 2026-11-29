"""Settings, read from environment variables only."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off", ""}


class ConfigError(ValueError):
    pass


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None:
        return default
    value = raw.strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    raise ConfigError(f"{name} must be true or false, got {raw!r}")


def _int(env: Mapping[str, str], name: str, default: int, low: int, high: int) -> int:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if not low <= value <= high:
        raise ConfigError(f"{name} must be between {low} and {high}, got {value}")
    return value


def _list(env: Mapping[str, str], name: str) -> tuple[str, ...] | None:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return None
    return tuple(item.strip() for item in raw.split(",") if item.strip())


@dataclass(frozen=True)
class Settings:
    db_path: str = "reliability-runner.db"
    # When set, every endpoint except /health needs "Authorization: Bearer <token>".
    api_token: str | None = None
    # Allow HTTP targets and checkers on private, loopback and link-local
    # addresses. For local quickstarts and CI only.
    allow_private_networks: bool = False
    # Allow command targets (local programs). Off by default and off in the container.
    allow_command_targets: bool = False
    # When set, argv[0] of a command target must be one of these.
    command_allowlist: tuple[str, ...] | None = None
    # Largest response body read from a target, checker or program output.
    max_response_bytes: int = 1_048_576
    # Largest request body accepted by POST /runs and POST /score.
    max_request_bytes: int = 2_097_152
    # Timeout of one HTTP checker call, in seconds.
    checker_timeout_s: int = 10
    # Trials in flight across all runs.
    max_concurrency: int = 32
    # Runs executing at the same time; further runs wait in the queue.
    max_active_runs: int = 4
    # Runs waiting in the queue; POST /runs answers 429 beyond this.
    max_queued_runs: int = 100
    # Wall-clock limit of one run; a run past it is cancelled.
    max_run_seconds: int = 3600
    # Without an API token the server refuses to start unless this is true.
    allow_anonymous: bool = False
    # Accepted Host header values (port ignored). "*" accepts any host.
    allowed_hosts: tuple[str, ...] = ("localhost", "127.0.0.1", "::1")
    # Worker processes that evaluate regex, JSON Schema and JSONPath work, and
    # the time one evaluation may take before its worker is killed.
    eval_workers: int = 2
    eval_timeout_s: int = 2
    environ: Mapping[str, str] = field(default_factory=lambda: dict(os.environ), repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = dict(os.environ) if env is None else dict(env)
        token = env.get("RUNNER_API_TOKEN") or None
        if token is not None and len(token) < 16:
            raise ConfigError("RUNNER_API_TOKEN must be at least 16 characters")
        return cls(
            db_path=env.get("RUNNER_DB_PATH", "reliability-runner.db"),
            api_token=token,
            allow_private_networks=_bool(env, "RUNNER_ALLOW_PRIVATE_NETWORKS", False),
            allow_command_targets=_bool(env, "RUNNER_ALLOW_COMMAND_TARGETS", False),
            command_allowlist=_list(env, "RUNNER_COMMAND_ALLOWLIST"),
            max_response_bytes=_int(
                env, "RUNNER_MAX_RESPONSE_BYTES", 1_048_576, 1024, 16 * 1_048_576
            ),
            max_request_bytes=_int(
                env, "RUNNER_MAX_REQUEST_BYTES", 2_097_152, 1024, 32 * 1_048_576
            ),
            checker_timeout_s=_int(env, "RUNNER_CHECKER_TIMEOUT_S", 10, 1, 120),
            max_concurrency=_int(env, "RUNNER_MAX_CONCURRENCY", 32, 1, 256),
            max_active_runs=_int(env, "RUNNER_MAX_ACTIVE_RUNS", 4, 1, 64),
            max_queued_runs=_int(env, "RUNNER_MAX_QUEUED_RUNS", 100, 0, 10_000),
            max_run_seconds=_int(env, "RUNNER_MAX_RUN_SECONDS", 3600, 10, 86_400),
            allow_anonymous=_bool(env, "RUNNER_ALLOW_ANONYMOUS", False),
            allowed_hosts=_list(env, "RUNNER_ALLOWED_HOSTS") or ("localhost", "127.0.0.1", "::1"),
            eval_workers=_int(env, "RUNNER_EVAL_WORKERS", 2, 1, 32),
            eval_timeout_s=_int(env, "RUNNER_EVAL_TIMEOUT_S", 2, 1, 60),
            environ=env,
        )

    def secret(self, name: str, host: str | None = None) -> str | None:
        """Value of a RUNNER_SECRET_* variable. Never logged, never stored.

        With ``host`` (HTTP targets and checkers) the value is returned only
        when ``host`` is listed in RUNNER_SECRET_<NAME>_HOSTS, so a run spec
        cannot send a secret to a URL of its choice. ``host`` None is for
        command targets, which run locally. Names ending in _HOSTS are host
        lists, not secrets.
        """
        if not name.startswith("RUNNER_SECRET_") or name.endswith("_HOSTS"):
            return None
        if host is not None and host.rstrip(".").lower() not in self.secret_hosts(name):
            return None
        return self.environ.get(name)

    def secret_hosts(self, name: str) -> frozenset[str]:
        """Hosts that may receive the secret ``name`` (lower case, no trailing dot)."""
        raw = self.environ.get(f"{name}_HOSTS", "")
        return frozenset(h.strip().rstrip(".").lower() for h in raw.split(",") if h.strip())

    def redact(self, text: str) -> str:
        """Replace every RUNNER_SECRET_* value that occurs in ``text``."""
        for key, value in self.environ.items():
            if key.startswith("RUNNER_SECRET_") and not key.endswith("_HOSTS") and len(value) >= 4:
                text = text.replace(value, "[redacted]")
        return text
