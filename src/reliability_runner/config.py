"""Settings, read from environment variables only."""

from __future__ import annotations

import ipaddress
import os
import re
from collections.abc import Mapping
from dataclasses import KW_ONLY, dataclass, field

import httpx
import idna

SECRET_PREFIX = "RUNNER_SECRET_"  # noqa: S105 (a name prefix, not a secret)
# Shortest accepted nonempty RUNNER_SECRET_* value (Settings.from_env).
MIN_SECRET_CHARS = 8
HOSTS_SUFFIX = "_HOSTS"
# Replacement for a secret value in any text the runner stores or returns.
REDACTED = "[redacted]"
# Whole text stored instead when masking would still show a secret value: a
# configured value occurs in the marker, or the marker and the text next to
# it form one (see Settings.redact).
WITHHELD = "detail withheld: masking it would still show a configured secret value"

# RFC 6750 b64token, the form of a bearer token. The CLI applies the same
# rule to the token it sends (cli._B64TOKEN), so a server token it would
# refuse is refused here at startup.
_B64TOKEN = re.compile(r"[A-Za-z0-9\-._~+/]+=*")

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


def canonical_host(host: str) -> str:
    """Host as the secret binding compares it. Raises ValueError.

    IP literals in their compressed form; names in lower case without a
    trailing dot and in their ASCII (IDNA) form, encoded by the same parser
    that reads request URLs. So ``api.bücher.example``,
    ``API.Bücher.example.`` and ``api.xn--bcher-kva.example`` are one host,
    whether they come from a RUNNER_SECRET_<NAME>_HOSTS entry or a URL. A
    name with an invalid punycode (``xn--``) label in any position is a
    ValueError (``check_punycode_labels``).
    """
    host = host.strip().rstrip(".")
    try:
        return str(ipaddress.ip_address(host))
    except ValueError:
        pass
    if not host:
        return host
    try:
        encoded = httpx.URL(scheme="https", host=host).raw_host.decode("ascii")
    except (httpx.InvalidURL, UnicodeError) as exc:
        raise ValueError(f"not a valid host name: {exc}") from None
    check_punycode_labels(encoded)
    return encoded.lower()


def check_punycode_labels(host: str) -> None:
    """Raise ValueError when any ``xn--`` label of the ASCII ``host`` is not a valid A-label.

    The URL parser checks such a label only when it is the first one, so
    ``api.xn--a.example`` would otherwise pass. Every label is decoded with
    the IDNA codec the URL parser uses, whatever its position or case.
    """
    for label in host.split("."):
        if label[:4].lower() != "xn--":
            continue
        try:
            idna.decode(label)
        except (idna.IDNAError, UnicodeError) as exc:
            raise ValueError(f"invalid punycode label {label!r}: {exc}") from None


def parse_origin_entry(entry: str) -> tuple[str, int]:
    """Parse one RUNNER_SECRET_<NAME>_HOSTS entry into (host, port); see ``parse_origin``."""
    host, port, _ = parse_origin(entry)
    return host, port


def parse_origin(entry: str) -> tuple[str, int, bool]:
    """Parse one RUNNER_SECRET_<NAME>_HOSTS entry into (host, port, port_listed).

    ``host`` means https on port 443 only; ``host:port`` means that port,
    and cleartext http on it too when allow_http_secrets is set
    (``port_listed`` is True). An IPv6 literal is written ``[addr]`` or
    ``[addr]:port`` (a bare IPv6 literal without brackets means port 443).
    The host is in its ``canonical_host`` form. Raises ValueError.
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
    if not host.strip() or any(ch in host.strip() for ch in "/@?#[] \t"):
        raise ValueError("not a host name or address")
    host = canonical_host(host)
    if not host:
        raise ValueError("not a host name or address")
    return host, port, port_text is not None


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
    # Fields added after 0.1.0 are keyword-only, so a caller that passes the
    # 0.1.0 fields by position keeps their meaning.
    _: KW_ONLY
    # Allow a request that carries a RUNNER_SECRET_* value to use cleartext
    # http to an origin listed with its port. Off by default: secrets go over
    # https only.
    allow_http_secrets: bool = False

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = dict(os.environ) if env is None else dict(env)
        token = env.get("RUNNER_API_TOKEN") or None
        if token is not None and len(token) < 16:
            raise ConfigError("RUNNER_API_TOKEN must be at least 16 characters")
        if token is not None and _B64TOKEN.fullmatch(token) is None:
            # The name only: the value must not reach a log or a terminal.
            raise ConfigError(
                "RUNNER_API_TOKEN is not a valid bearer token: use letters, digits and "
                "- . _ ~ + / only, optionally followed by = padding"
            )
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
        return frozenset((host, port) for host, port, _ in self._origin_entries(name))

    def _origin_entries(self, name: str) -> set[tuple[str, int, bool]]:
        raw = self.environ.get(f"{name}{HOSTS_SUFFIX}", "")
        entries: set[tuple[str, int, bool]] = set()
        for item in raw.split(","):
            if not item.strip():
                continue
            try:
                entries.add(parse_origin(item))
            except ValueError:
                continue
        return entries

    def secret_bound_to(
        self, name: str, host: str, port: int, *, port_listed: bool = False
    ) -> bool:
        """True when RUNNER_SECRET_<NAME>_HOSTS lists ``host`` on ``port``.

        An entry without a port means port 443. With ``port_listed`` only an
        entry that names the port counts (cleartext http needs one). Hosts
        are compared in their ``canonical_host`` form; a host that has none
        is not bound. The rest of the scheme rule (https unless
        allow_http_secrets) is applied by the caller, which knows the scheme.
        """
        try:
            wanted = canonical_host(host)
        except ValueError:
            return False
        return any(
            entry_host == wanted and entry_port == port and (listed or not port_listed)
            for entry_host, entry_port, listed in self._origin_entries(name)
        )

    def secret_values(self) -> list[str]:
        """Every nonempty RUNNER_SECRET_* value, longest first, without duplicates."""
        values = {
            value for key, value in self.environ.items() if _is_secret_name(key) and value != ""
        }
        return sorted(values, key=lambda value: (-len(value), value))

    def redact(self, text: str, limit: int | None = None) -> str:
        """``text`` with every nonempty RUNNER_SECRET_* value masked, cut to ``limit``.

        All occurrences of all values, overlapping ones included, are found
        in the original text; each run of covered characters becomes one
        ``[redacted]``. So no value, however short, survives, and a shorter
        value that overlaps a longer one cannot leave part of the longer one
        visible. Existing marker text gets no exemption.

        With ``limit`` the text is masked first and then cut, so a value that
        straddles the cut leaves no prefix. Only the first ``limit + L - 1``
        characters of ``text`` (L: the longest value) can reach the result,
        enough for one masked value before the cut to shrink the text without
        shortening the result; the next ``L - 1`` characters are scanned to
        find values that start before that point. The work is bounded by
        ``limit`` and the configured values, not by the length of ``text``.

        Last, the result itself is checked: when it still holds a value (one
        that occurs in the marker, or one that the marker and the text next
        to it form), the whole result is WITHHELD instead, or the empty
        string should a value occur in that text too. The result never
        contains a configured value.
        """
        if limit is not None and limit < 0:
            raise ValueError("limit must not be negative")
        values = self.secret_values()
        if not values or not text:
            return text if limit is None else text[:limit]
        longest = len(values[0])
        visible = len(text) if limit is None else min(len(text), limit + longest - 1)
        window = text[: visible + longest - 1]
        covered = bytearray(visible)
        for value in values:
            size = len(value)
            # End of what this value already covers: each character is
            # written at most once per value, however many matches overlap.
            reach = 0
            start = window.find(value)
            while 0 <= start < visible:
                begin = max(start, reach)
                end = min(start + size, visible)
                if begin < end:
                    covered[begin:end] = b"\x01" * (end - begin)
                reach = start + size
                start = window.find(value, start + 1)
        parts: list[str] = []
        index = 0
        while index < visible:
            if covered[index]:
                end = covered.find(b"\x00", index)
                parts.append(REDACTED)
            else:
                end = covered.find(b"\x01", index)
                parts.append(text[index : visible if end < 0 else end])
            index = visible if end < 0 else end
        result = "".join(parts)
        if limit is not None:
            result = result[:limit]
        for candidate in (result, WITHHELD if limit is None else WITHHELD[:limit]):
            if not any(value in candidate for value in values):
                return candidate
        return ""


def _is_secret_name(name: str) -> bool:
    return name.startswith(SECRET_PREFIX) and not name.endswith(HOSTS_SUFFIX)
