"""Settings, read from environment variables only."""

from __future__ import annotations

import ipaddress
import os
from collections.abc import Mapping
from dataclasses import dataclass, field

SECRET_PREFIX = "RUNNER_SECRET_"  # noqa: S105 (a name prefix, not a secret)
# Shortest accepted nonempty RUNNER_SECRET_* value (Settings.from_env).
MIN_SECRET_CHARS = 8
HOSTS_SUFFIX = "_HOSTS"
# Replacement for a secret value in any text the runner stores or returns.
REDACTED = "[redacted]"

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


def _normal_host(host: str) -> str:
    """Host as the secret binding compares it: lower case, no trailing dot, IPv6 compressed."""
    host = host.strip().rstrip(".").lower()
    try:
        return str(ipaddress.ip_address(host))
    except ValueError:
        return host


def parse_origin_entry(entry: str) -> tuple[str, int]:
    """Parse one RUNNER_SECRET_<NAME>_HOSTS entry into (host, port).

    ``host`` means https on port 443; ``host:port`` means https on that port.
    An IPv6 literal is written ``[addr]`` or ``[addr]:port`` (a bare IPv6
    literal without brackets means port 443). Raises ValueError.
    """
    entry = entry.strip()
    if not entry:
        raise ValueError("empty entry")
    port_text: str | None = None
    if entry.startswith("["):
        close = entry.find("]")
        if close < 0:
            raise ValueError("unclosed [ in an IPv6 entry")
        host, rest = entry[1:close], entry[close + 1 :]
        if rest:
            if not rest.startswith(":"):
                raise ValueError("text after ] must be :port")
            port_text = rest[1:]
        try:
            ipaddress.IPv6Address(host)
        except ValueError:
            raise ValueError("[...] must hold an IPv6 address") from None
    elif entry.count(":") == 1:
        host, port_text = entry.split(":")
    else:
        host = entry
    if port_text is None:
        port = 443
    elif port_text.isdigit() and 1 <= int(port_text) <= 65535:
        port = int(port_text)
    else:
        raise ValueError("the port must be a number from 1 to 65535")
    host = _normal_host(host)
    if not host or any(ch in host for ch in "/@?#[] \t"):
        raise ValueError("not a host name or address")
    return host, port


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
    # Allow a request that carries a RUNNER_SECRET_* value to use cleartext
    # http. Off by default: secrets go over https only.
    allow_http_secrets: bool = False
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
        for key, raw in env.items():
            if _is_secret_name(key) and raw and len(raw) < MIN_SECRET_CHARS:
                # The name only: the value must not reach a log or a terminal.
                # A short value would be masked in every detail and would block
                # forwarding of any output that happens to contain it.
                raise ConfigError(f"{key} must be at least {MIN_SECRET_CHARS} characters")
            if key.startswith(SECRET_PREFIX) and key.endswith(HOSTS_SUFFIX):
                for item in raw.split(","):
                    if not item.strip():
                        continue
                    try:
                        parse_origin_entry(item)
                    except ValueError as exc:
                        raise ConfigError(
                            f"{key} has an invalid entry {item.strip()!r}: {exc} "
                            "(use host or host:port)"
                        ) from None
        return cls(
            db_path=env.get("RUNNER_DB_PATH", "reliability-runner.db"),
            api_token=token,
            allow_private_networks=_bool(env, "RUNNER_ALLOW_PRIVATE_NETWORKS", False),
            allow_command_targets=_bool(env, "RUNNER_ALLOW_COMMAND_TARGETS", False),
            allow_http_secrets=_bool(env, "RUNNER_ALLOW_HTTP_SECRETS", False),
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

    def secret(self, name: str) -> str | None:
        """Value of a RUNNER_SECRET_* variable, or None. Never logged, never stored.

        This is the raw lookup. Whether the value may go to a destination is
        decided by ``secret_bound_to`` and netguard.secret_value. Names ending
        in _HOSTS are origin lists, not secrets.
        """
        if not _is_secret_name(name):
            return None
        return self.environ.get(name)

    def secret_origins(self, name: str) -> frozenset[tuple[str, int]]:
        """(host, port) pairs listed in RUNNER_SECRET_<NAME>_HOSTS. Invalid entries are skipped
        (Settings.from_env refuses them at startup)."""
        raw = self.environ.get(f"{name}{HOSTS_SUFFIX}", "")
        origins: set[tuple[str, int]] = set()
        for item in raw.split(","):
            if not item.strip():
                continue
            try:
                origins.add(parse_origin_entry(item))
            except ValueError:
                continue
        return frozenset(origins)

    def secret_bound_to(self, name: str, host: str, port: int) -> bool:
        """True when RUNNER_SECRET_<NAME>_HOSTS lists ``host`` on ``port``.

        An entry without a port means port 443. The scheme rule (https unless
        allow_http_secrets) is applied by the caller, which knows the scheme.
        """
        return (_normal_host(host), port) in self.secret_origins(name)

    def secret_values(self) -> list[str]:
        """Every nonempty RUNNER_SECRET_* value, longest first, without duplicates."""
        values = {
            value for key, value in self.environ.items() if _is_secret_name(key) and value != ""
        }
        return sorted(values, key=lambda value: (-len(value), value))

    def redact(self, text: str) -> str:
        """Replace every occurrence of every nonempty RUNNER_SECRET_* value in ``text``.

        All occurrences of all values, overlapping ones included, are found in
        the original text first; each run of covered characters becomes one
        ``[redacted]``. So no value, however short, survives, and a shorter
        value that overlaps a longer one cannot leave part of the longer one
        visible. Callers redact before they cut a text to its stored length.
        """
        values = self.secret_values()
        if not values or not text:
            return text
        covered = bytearray(len(text))
        for value in values:
            start = text.find(value)
            while start >= 0:
                covered[start : start + len(value)] = b"\x01" * len(value)
                start = text.find(value, start + 1)
        if not any(covered):
            return text
        # An existing marker stays as it is, so redacting a text twice (the
        # checker, then the runner) does not split the marker when a secret
        # value happens to occur inside the word "[redacted]".
        start = text.find(REDACTED)
        while start >= 0:
            covered[start : start + len(REDACTED)] = bytes(len(REDACTED))
            start = text.find(REDACTED, start + len(REDACTED))
        parts: list[str] = []
        index = 0
        while index < len(text):
            if covered[index]:
                while index < len(text) and covered[index]:
                    index += 1
                parts.append(REDACTED)
            else:
                end = covered.find(b"\x01", index)
                end = len(text) if end < 0 else end
                parts.append(text[index:end])
                index = end
        return "".join(parts)


def _is_secret_name(name: str) -> bool:
    return name.startswith(SECRET_PREFIX) and not name.endswith(HOSTS_SUFFIX)
