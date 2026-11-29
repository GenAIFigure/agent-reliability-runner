"""Outbound HTTP guard for targets and HTTP checkers.

Every outbound call passes two checks:

1. ``check_url_shape`` checks the URL without DNS: http or https only, no
   userinfo, no IPv6 zone identifier, no non-canonical IPv4 literal, and a
   literal IP must be a public address unless private networks are allowed.
2. ``VettingBackend`` resolves the host at connect time, vets every address
   and opens the TCP connection to the vetted IP itself. httpcore still uses
   the original hostname for TLS SNI and certificate checks, so a DNS answer
   that changes between the shape check and the connect cannot point the
   request somewhere else (DNS rebinding).

``make_client`` builds an httpx client on that backend that never follows
redirects, never stores or sends cookies, and ignores proxy and TLS settings
from the environment. ``post_json_limited`` sends one JSON POST and reads at
most ``max_bytes`` of the response body.

Secrets (RUNNER_SECRET_*) are bound to origins: ``secret_value`` returns a
value for an HTTP destination only when RUNNER_SECRET_<NAME>_HOSTS lists its
host and port, and only over https unless RUNNER_ALLOW_HTTP_SECRETS is true.
"""

from __future__ import annotations

import asyncio
import http.cookiejar
import ipaddress
import json
import re
import socket
import ssl
import urllib.request
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpcore
import httpx

from reliability_runner.config import Settings, check_punycode_labels

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address
Resolver = Callable[[str, int], Awaitable[list[str]]]

# Special-use ranges that the ipaddress properties do not all cover.
_EXTRA_BLOCKED = [
    ipaddress.ip_network("100.64.0.0/10"),  # CGNAT shared address space
    ipaddress.ip_network("fc00::/7"),  # IPv6 unique local
    ipaddress.ip_network("64:ff9b::/96"),  # NAT64 well-known prefix
    ipaddress.ip_network("2002::/16"),  # 6to4
    ipaddress.ip_network("2001::/32"),  # Teredo
    ipaddress.ip_network("::/96"),  # IPv4-compatible (deprecated)
    ipaddress.ip_network("::ffff:0:0:0/96"),  # SIIT IPv4-translated
]

# Blocked even when private networks are allowed: cloud metadata services.
# Link-local, multicast, unspecified and "this network" addresses are blocked
# in every mode too.
_METADATA = [
    ipaddress.ip_network("169.254.169.254/32"),  # AWS, Azure, GCP, OpenStack
    ipaddress.ip_network("169.254.170.2/32"),  # AWS ECS task metadata
    ipaddress.ip_network("100.100.100.200/32"),  # Alibaba Cloud
    ipaddress.ip_network("fd00:ec2::254/128"),  # AWS IPv6 metadata
]

# "This network" (RFC 791): never a valid destination; some stacks route
# 0.x.y.z to the local host.
_THIS_NETWORK = ipaddress.ip_network("0.0.0.0/8")

# NAT64 local-use prefix (RFC 8215). Where the IPv4 address sits depends on
# the prefix length the deployment chose, so the translated destination
# cannot be checked here; the range is blocked in every mode.
_NAT64_LOCAL_USE = ipaddress.ip_network("64:ff9b:1::/48")

# Prefixes that embed an IPv4 address in the low 32 bits.
_EMBEDS_IPV4 = [
    ipaddress.ip_network("64:ff9b::/96"),  # NAT64
    ipaddress.ip_network("::/96"),  # IPv4-compatible
    ipaddress.ip_network("::ffff:0:0:0/96"),  # SIIT IPv4-translated
]
_SIXTOFOUR = ipaddress.ip_network("2002::/16")  # IPv4 in bits 16 to 47
_TEREDO = ipaddress.ip_network("2001::/32")  # client IPv4 in the low 32 bits, inverted

# RFC 9110 field-value: visible ASCII, space and tab, no leading or trailing whitespace.
_HEADER_VALUE = re.compile(r"[\x21-\x7e]([\t\x20-\x7e]*[\x21-\x7e])?")
_URL_FORBIDDEN = re.compile(r"[\x00-\x20\x7f\\]")

# Headers a run spec may not set: they are set by the runner or would change
# how the request is framed or routed.
RESERVED_HEADERS = frozenset(
    {
        "host",
        "content-length",
        "content-type",
        "transfer-encoding",
        "connection",
        "upgrade",
        "te",
        "trailer",
        "keep-alive",
        "accept-encoding",
        "proxy-authorization",
        "proxy-connection",
        "x-reliability-case",
        "x-reliability-trial",
    }
)


class GuardError(ValueError):
    """The URL or the address it resolves to is not allowed."""


class OutboundError(Exception):
    """An outbound call completed at the network level but its answer is unusable."""


class TargetHTTPError(OutboundError):
    """The response status is not 2xx. Redirects are not followed and land here."""

    def __init__(self, status: int, retry_after: str | None = None) -> None:
        self.status = status
        # Raw Retry-After header of a 429 or 503 answer, for the retry logic.
        self.retry_after = retry_after
        if 300 <= status < 400:
            message = f"HTTP status {status} (redirects are not followed)"
        else:
            message = f"HTTP status {status}"
        super().__init__(message)


class ResponseTooLarge(OutboundError):
    """The response body is larger than the limit."""

    def __init__(self, max_bytes: int) -> None:
        self.max_bytes = max_bytes
        super().__init__(f"response larger than {max_bytes} bytes")


class CompressedResponse(OutboundError):
    """The response has a Content-Encoding other than identity."""

    def __init__(self) -> None:
        super().__init__("compressed responses are not accepted")


class InvalidJSONResponse(OutboundError):
    """The response body is not valid JSON."""

    def __init__(self) -> None:
        super().__init__("response is not valid JSON")


class SecretError(Exception):
    """A secret environment variable is missing or unusable as a header value.

    The message names the variable, never its value.
    """


# --- addresses ----------------------------------------------------------------


def _always_blocked(ip: IPAddress) -> str | None:
    if ip.is_unspecified:
        return "unspecified"
    if ip.is_multicast:
        return "multicast"
    if any(ip in net for net in _METADATA if net.version == ip.version):
        return "cloud metadata"
    if ip.is_link_local:
        return "link-local"
    if isinstance(ip, ipaddress.IPv6Address) and ip in _NAT64_LOCAL_USE:
        return "NAT64 local-use"
    if isinstance(ip, ipaddress.IPv4Address):
        if ip in _THIS_NETWORK:
            return "this-network"
        if ip == ipaddress.IPv4Address("255.255.255.255"):
            return "broadcast"
        return None
    for inner in _embedded_ipv4(ip):
        reason = _always_blocked(inner)
        if reason:
            return f"embedded {reason}"
    return None


def _embedded_ipv4(ip: ipaddress.IPv6Address) -> list[ipaddress.IPv4Address]:
    """IPv4 addresses that a translation or tunnel form of ``ip`` would reach."""
    found: list[ipaddress.IPv4Address] = []
    low = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    for net in _EMBEDS_IPV4:
        if ip in net:
            # ::/96 also holds ::1 and other non-IPv4 values below ::1.0.0.0;
            # only addresses outside 0.0.0.0/8 there embed an IPv4 address.
            if net.prefixlen == 96 and int(net.network_address) == 0 and low in _THIS_NETWORK:
                continue
            found.append(low)
    if ip in _SIXTOFOUR:
        found.append(ipaddress.IPv4Address((int(ip) >> 80) & 0xFFFFFFFF))
    if ip in _TEREDO:
        found.append(ipaddress.IPv4Address((int(ip) & 0xFFFFFFFF) ^ 0xFFFFFFFF))
    return found


def blocked_reason(ip: IPAddress, allow_private: bool = False) -> str | None:
    """Return why ``ip`` may not be contacted, or None if it may.

    Without ``allow_private`` only public unicast addresses pass; IPv6
    site-local fec0::/10 is refused although Python reports it as global.
    With it, private, loopback, site-local and other special-use addresses
    pass, but link-local, multicast, unspecified, 0.0.0.0/8, cloud metadata
    and NAT64 local-use (64:ff9b:1::/48) addresses stay blocked, the first
    five also when embedded in an IPv4-mapped, NAT64, IPv4-compatible, SIIT,
    6to4 or Teredo address.
    """
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        inner = blocked_reason(ip.ipv4_mapped, allow_private)
        return f"IPv4-mapped {inner}" if inner else None
    always = _always_blocked(ip)
    if always:
        return f"{always} address {ip}"
    if allow_private:
        return None
    checks = [
        (ip.is_loopback, "loopback"),
        (ip.is_reserved, "reserved"),
        (ip.is_private, "private"),
        (isinstance(ip, ipaddress.IPv6Address) and ip.is_site_local, "site-local"),
        (any(ip in net for net in _EXTRA_BLOCKED if net.version == ip.version), "special-use"),
        (not ip.is_global, "not globally routable"),
    ]
    for hit, reason in checks:
        if hit:
            return f"{reason} address {ip}"
    return None


def _literal_ip(host: str) -> IPAddress | None:
    """Parse ``host`` as a canonical IP literal; reject legacy numeric IPv4 forms."""
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        pass
    # inet_aton accepts legacy forms such as 2130706433, 0x7f.1, 0177.0.0.1 and 127.1.
    try:
        packed = socket.inet_aton(host)
    except OSError:
        return None
    raise GuardError(
        f"non-canonical IPv4 literal {host!r} ({ipaddress.IPv4Address(packed)}) is not allowed"
    )


# --- URL shape ----------------------------------------------------------------


@dataclass(frozen=True)
class Endpoint:
    scheme: str
    host: str
    port: int


def parse_endpoint(url: str, allow_private: bool) -> Endpoint:
    """Check the shape of ``url`` without DNS and return its scheme, host and port.

    Raises GuardError.
    """
    if _URL_FORBIDDEN.search(url):
        raise GuardError("URL contains whitespace, control characters or a backslash")
    try:
        parsed = httpx.URL(url)
        netloc = urlsplit(url).netloc
    except (httpx.InvalidURL, ValueError) as exc:
        raise GuardError(f"invalid URL: {exc}") from None
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise GuardError("URL must use http or https")
    if parsed.userinfo or "@" in netloc:
        raise GuardError("URL must not contain credentials")
    try:
        # Decoding an internationalized name can fail (an invalid xn-- label).
        # The parser decodes only a first xn-- label; every one is checked.
        host = parsed.host.rstrip(".")
        check_punycode_labels(parsed.raw_host.decode("ascii"))
    except ValueError as exc:
        raise GuardError(f"invalid URL: {exc}") from None
    if not host:
        raise GuardError("URL has no host")
    if "%" in host:
        raise GuardError("IPv6 zone identifiers and percent-encoded hosts are not allowed")
    port = parsed.port
    if port is None:
        port = 443 if scheme == "https" else 80
    if not 1 <= port <= 65535:
        raise GuardError(f"port {port} is out of range")
    literal = _literal_ip(host)
    if literal is not None:
        reason = blocked_reason(literal, allow_private)
        if reason:
            raise GuardError(f"URL points to a {reason}")
    elif not allow_private and (host.lower() == "localhost" or host.lower().endswith(".localhost")):
        raise GuardError("URL points to a loopback name")
    return Endpoint(scheme, host, port)


def check_url_shape(url: str, allow_private: bool) -> None:
    """Validate ``url`` without DNS. Raises GuardError (a ValueError)."""
    parse_endpoint(url, allow_private)


# --- connect-time vetting -------------------------------------------------------


async def system_resolver(host: str, port: int) -> list[str]:
    """Resolve ``host`` with the system resolver; return unique addresses in order."""
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(str(info[4][0]) for info in infos))


async def vet_host(host: str, port: int, resolver: Resolver, allow_private: bool) -> list[str]:
    """Resolve ``host`` and return its addresses if every one of them is allowed.

    One disallowed address rejects the host, so a resolver answer that mixes a
    public and a private address cannot be used to reach the private one.
    """
    literal = _literal_ip(host)
    if literal is not None:
        addresses = [str(literal)]
    else:
        try:
            addresses = await resolver(host, port)
        except OSError:
            raise GuardError(f"cannot resolve {host!r}") from None
    if not addresses:
        raise GuardError(f"{host!r} resolves to no address")
    for address in addresses:
        try:
            ip = ipaddress.ip_address(address.split("%")[0])
        except ValueError:
            raise GuardError(f"{host!r} resolves to an invalid address") from None
        reason = blocked_reason(ip, allow_private)
        if reason:
            raise GuardError(f"{host!r} resolves to a {reason}")
    return addresses


class VettingBackend(httpcore.AsyncNetworkBackend):
    """Resolves, vets and connects to the vetted IP; TLS keeps the original hostname."""

    def __init__(
        self,
        resolver: Resolver,
        allow_private: bool,
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._resolver = resolver
        self._allow_private = allow_private
        self._inner = inner or httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            addresses = await vet_host(host, port, self._resolver, self._allow_private)
        except GuardError as exc:
            raise httpcore.ConnectError(str(exc)) from None
        last: Exception | None = None
        for address in addresses:
            try:
                return await self._inner.connect_tcp(
                    address, port, timeout, local_address, socket_options
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last = exc
        raise httpcore.ConnectError(f"could not connect to {host!r}") from last

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("unix sockets are not allowed")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class _NoCookies(http.cookiejar.CookieJar):
    """A cookie jar that never stores a cookie, so none is ever sent.

    The outbound client is shared by every target, checker, trial and run;
    a stored cookie from one call would be replayed on a later call to the
    same site. Refusing to store (rather than clearing between calls) holds
    under concurrency too.
    """

    def set_cookie(self, cookie: http.cookiejar.Cookie) -> None:
        return None

    def set_cookie_if_ok(
        self, cookie: http.cookiejar.Cookie, request: urllib.request.Request
    ) -> None:
        return None

    def extract_cookies(self, response: Any, request: urllib.request.Request) -> None:
        return None


def make_client(
    settings: Settings,
    resolver: Resolver | None = None,
    *,
    inner_backend: httpcore.AsyncNetworkBackend | None = None,
    ssl_context: ssl.SSLContext | None = None,
) -> httpx.AsyncClient:
    """httpx client for targets and checkers.

    Connects only to vetted addresses (private ones only when
    ``settings.allow_private_networks``), follows no redirects, never stores
    or sends cookies, and ignores proxy and certificate settings from the
    environment. ``inner_backend`` and ``ssl_context`` exist for tests.
    """
    transport = httpx.AsyncHTTPTransport(trust_env=False, retries=0)
    # httpx has no public hook for the network backend, so the pool is replaced
    # with an equivalent one that uses the vetting backend. The replaced pool
    # holds no connections yet. The attribute is private: refuse to run when a
    # different httpx layout would make the replacement silently ineffective
    # (pyproject.toml pins the tested httpx and httpcore ranges).
    if not isinstance(getattr(transport, "_pool", None), httpcore.AsyncConnectionPool):
        raise RuntimeError(
            "unsupported httpx version: AsyncHTTPTransport._pool is not an "
            "httpcore.AsyncConnectionPool, so the vetting network backend cannot be installed"
        )
    transport._pool = httpcore.AsyncConnectionPool(
        ssl_context=ssl_context or httpx.create_ssl_context(trust_env=False),
        max_connections=settings.max_concurrency,
        max_keepalive_connections=settings.max_concurrency,
        keepalive_expiry=5.0,
        http1=True,
        http2=False,
        retries=0,
        network_backend=VettingBackend(
            resolver or system_resolver, settings.allow_private_networks, inner_backend
        ),
    )
    return httpx.AsyncClient(
        transport=transport,
        timeout=httpx.Timeout(30.0),
        follow_redirects=False,
        trust_env=False,
        cookies=_NoCookies(),
    )


# --- headers --------------------------------------------------------------------


def check_header_names(names: Iterable[str], has_bearer: bool) -> None:
    """Reject header names the runner sets itself or that change request framing.

    Raises GuardError (a ValueError).
    """
    for name in names:
        lowered = name.lower()
        if lowered in RESERVED_HEADERS or lowered.startswith("proxy-"):
            raise GuardError(f"header {name!r} may not be set by a run spec")
        if has_bearer and lowered == "authorization":
            raise GuardError(
                "set Authorization through headers_from_env or bearer_token_env, not both"
            )


def url_endpoint(url: str) -> Endpoint:
    """Scheme, host and port of ``url`` for the secret origin binding. Raises GuardError."""
    return parse_endpoint(url, allow_private=True)


def _origin_text(origin: Endpoint) -> str:
    host = f"[{origin.host}]" if ":" in origin.host else origin.host
    return f"{host}:{origin.port}"


_UNBOUND = "unbound"
_HTTPS_ONLY = "https only"
_PORT_NOT_LISTED = "port not listed"


def _binding_problem(settings: Settings, name: str, origin: Endpoint) -> str | None:
    """The rule a secret ``name`` breaks at ``origin``, or None when it may go there.

    The origin must be listed in RUNNER_SECRET_<NAME>_HOSTS (``host`` means
    https on port 443 only, ``host:port`` that port). Cleartext http also
    needs ``settings.allow_http_secrets`` and an entry that lists the port,
    so a bare host entry never allows http, not even on port 443.
    """
    if not settings.secret_bound_to(name, origin.host, origin.port):
        return _UNBOUND
    if origin.scheme == "https":
        return None
    if not settings.allow_http_secrets:
        return _HTTPS_ONLY
    if not settings.secret_bound_to(name, origin.host, origin.port, port_listed=True):
        return _PORT_NOT_LISTED
    return None


def origin_refusal(settings: Settings, name: str, origin: Endpoint) -> str | None:
    """Why the secret ``name`` may not go to ``origin``, or None when it may.

    See ``_binding_problem`` for the rule. The text names the variable, never its value.
    """
    problem = _binding_problem(settings, name, origin)
    if problem == _UNBOUND:
        return (
            f"environment variable {name} is not bound to this host and port "
            f"({_origin_text(origin)}; list it in {name}_HOSTS as host for port 443 "
            "or host:port)"
        )
    if problem == _HTTPS_ONLY:
        return (
            f"environment variable {name} is only sent over https "
            "(RUNNER_ALLOW_HTTP_SECRETS=true allows http)"
        )
    if problem == _PORT_NOT_LISTED:
        return (
            f"environment variable {name} is sent over http only to an origin listed with "
            f"its port ({_origin_text(origin)}; a bare host in {name}_HOSTS means https "
            "on port 443)"
        )
    return None


def secret_value(settings: Settings, name: str, origin: Endpoint | None) -> str:
    """Value of the secret ``name`` for a destination ``origin`` (None: a local program).

    Raises SecretError naming the variable, never its value, when it is not
    set, not bound to ``origin`` (see ``origin_refusal``), sent over http
    without RUNNER_ALLOW_HTTP_SECRETS, or empty (empty is refused for HTTP
    destinations only).
    """
    value = settings.secret(name)
    if value is None:
        raise SecretError(f"environment variable {name} is not set")
    if origin is not None:
        refusal = origin_refusal(settings, name, origin)
        if refusal is not None:
            raise SecretError(refusal)
        if value == "":
            raise SecretError(f"environment variable {name} is empty")
    return value


def check_plain_headers(
    headers: Mapping[str, str], headers_from_env: Mapping[str, str], has_bearer: bool
) -> None:
    """Validate plain (non-secret) headers. Raises GuardError (a ValueError).

    Same name rules as headers_from_env, a valid value, and no name in both.
    """
    check_header_names(headers, has_bearer)
    secret_names = {name.lower() for name in headers_from_env}
    for name, value in headers.items():
        if name.lower() in secret_names:
            raise GuardError(f"header {name!r} is set in both headers and headers_from_env")
        if not _HEADER_VALUE.fullmatch(value):
            raise GuardError(f"header {name!r} has a value not allowed in an HTTP header")


def check_secrets_for_submit(
    names: Iterable[str], settings: Settings, origin: Endpoint | None
) -> None:
    """Refuse a spec whose secrets this server cannot send. Raises GuardError (a ValueError)."""
    for name in names:
        try:
            secret_value(settings, name, origin)
        except SecretError as exc:
            raise GuardError(str(exc)) from None


def check_forwarding(names: Iterable[str], settings: Settings, origin: Endpoint) -> None:
    """Refuse to forward the output of a target that used the secrets ``names`` to ``origin``.

    A target that received a secret can echo it in its answer, and the HTTP
    checker receives that answer. So the checker origin must be allowed for
    every secret the target used, by the same rule as a request carrying the
    secret (``origin_refusal``). Raises GuardError naming the variable only.
    """
    for name in names:
        problem = _binding_problem(settings, name, origin)
        if problem == _UNBOUND:
            raise GuardError(
                f"the target uses {name}, which is not bound to the checker origin "
                f"{_origin_text(origin)}, so its output is not forwarded (list the origin "
                f"in {name}_HOSTS)"
            )
        if problem == _HTTPS_ONLY:
            raise GuardError(
                f"the target uses {name}, which is only sent over https, so its output is "
                "not forwarded to an http checker (RUNNER_ALLOW_HTTP_SECRETS=true allows http)"
            )
        if problem == _PORT_NOT_LISTED:
            raise GuardError(
                f"the target uses {name}, which is sent over http only to an origin listed "
                f"with its port, so its output is not forwarded to {_origin_text(origin)} "
                f"over http (a bare host in {name}_HOSTS means https on port 443)"
            )


def secret_headers(
    headers_from_env: Mapping[str, str],
    bearer_token_env: str | None,
    settings: Settings,
    origin: Endpoint,
) -> dict[str, str]:
    """Build request headers from RUNNER_SECRET_* variables for a request to ``origin``.

    A secret is only used when ``origin`` is allowed for it (``origin_refusal``).
    Raises SecretError naming the variable when one is missing, not bound to
    the origin, refused over http, empty or holds characters not allowed in
    a header value. Values never enter a message.
    """
    check_header_names(headers_from_env, bearer_token_env is not None)
    headers: dict[str, str] = {}
    for header, env_name in headers_from_env.items():
        value = secret_value(settings, env_name, origin)
        if not _HEADER_VALUE.fullmatch(value):
            raise SecretError(
                f"environment variable {env_name} holds characters not allowed in an HTTP "
                "header (check for a trailing newline)"
            )
        headers[header] = value
    if bearer_token_env is not None:
        token = secret_value(settings, bearer_token_env, origin)
        if not _HEADER_VALUE.fullmatch(token) or " " in token or "\t" in token:
            raise SecretError(
                f"environment variable {bearer_token_env} holds characters not allowed in a "
                "bearer token (check for a trailing newline)"
            )
        headers["Authorization"] = f"Bearer {token}"
    return headers


# --- JSON POST ----------------------------------------------------------------


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not valid JSON")


def parse_json(data: bytes | str) -> Any:
    """Strict JSON parse: NaN and Infinity are rejected. Raises ValueError."""
    try:
        return json.loads(data, parse_constant=_reject_constant)
    except RecursionError:
        raise ValueError("JSON nesting is too deep") from None


class PayloadTooLarge(ValueError):
    """A request body would be larger than its byte budget; nothing was sent."""

    def __init__(self, max_bytes: int) -> None:
        self.max_bytes = max_bytes
        super().__init__(f"request body larger than {max_bytes} bytes")


@dataclass(frozen=True)
class EncodedJSON:
    """A JSON request body that is already encoded (see ``encode_json_limited``)."""

    data: bytes


_ENCODER = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def encode_json_limited(value: Any, max_bytes: int) -> str:
    """Encode ``value`` as compact JSON, stopping once it passes ``max_bytes`` UTF-8 bytes.

    The incremental encoder yields small pieces, so a value whose encoding
    would be far larger than the budget (for example many references to one
    subtree) costs at most about ``max_bytes`` of work and memory. Blocks the
    caller: run it off the event loop for large values. Raises
    PayloadTooLarge, or ValueError for a value that is not JSON serialisable.
    """
    parts: list[str] = []
    size = 0
    try:
        for piece in _ENCODER.iterencode(value):
            # ASCII pieces (the common case) have one byte per character.
            size += len(piece) if piece.isascii() else len(piece.encode("utf-8"))
            if size > max_bytes:
                raise PayloadTooLarge(max_bytes)
            parts.append(piece)
    except (TypeError, RecursionError) as exc:
        raise ValueError("value is not JSON serialisable") from exc
    return "".join(parts)


def dump_json(value: Any) -> bytes:
    """Serialise ``value`` as compact UTF-8 JSON. Raises ValueError for non-JSON values."""
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode(
            "utf-8"
        )
    except (TypeError, RecursionError) as exc:
        raise ValueError("value is not JSON serialisable") from exc


async def post_json_limited(
    client: httpx.AsyncClient,
    url: str,
    body: Any,
    headers: Mapping[str, str],
    timeout_s: float,
    max_bytes: int,
    *,
    allow_private: bool = False,
) -> Any:
    """POST ``body`` as JSON to ``url`` and return the parsed JSON answer.

    ``body`` is any JSON value, or an EncodedJSON whose bytes are sent as they are.

    The URL shape is checked first (``allow_private`` must match the client's
    setting; the client vets addresses again at connect time). The whole call,
    including reading the body, is bounded by ``timeout_s``. The body is read
    while streaming and the call aborts once it passes ``max_bytes``. A
    response with a Content-Encoding other than identity is refused before its
    body is read, and the limit counts raw bytes as received.

    Raises GuardError, TargetHTTPError (with Retry-After for 429 and 503),
    ResponseTooLarge, InvalidJSONResponse, httpx.HTTPError, or TimeoutError.
    No message includes a header value.
    """
    check_url_shape(url, allow_private)
    content = body.data if isinstance(body, EncodedJSON) else dump_json(body)
    request_headers = httpx.Headers(dict(headers))
    request_headers["Content-Type"] = "application/json"
    request_headers["Accept"] = "application/json"
    # Ask for an uncompressed body so the limit applies to bytes on the wire too.
    request_headers["Accept-Encoding"] = "identity"
    async with (
        asyncio.timeout(timeout_s),
        client.stream(
            "POST",
            url,
            content=content,
            headers=request_headers,
            timeout=httpx.Timeout(timeout_s),
            follow_redirects=False,
        ) as response,
    ):
        if not 200 <= response.status_code < 300:
            retry_after = None
            if response.status_code in (429, 503):
                retry_after = response.headers.get("retry-after")
            raise TargetHTTPError(response.status_code, retry_after)
        if not _identity_encoding(response.headers.get_list("content-encoding", split_commas=True)):
            raise CompressedResponse()
        declared = response.headers.get("content-length")
        if declared is not None and declared.strip().isdigit() and int(declared) > max_bytes:
            raise ResponseTooLarge(max_bytes)
        received = bytearray()
        async for chunk in response.aiter_raw():
            received += chunk
            if len(received) > max_bytes:
                raise ResponseTooLarge(max_bytes)
    try:
        return parse_json(bytes(received))
    except ValueError:
        raise InvalidJSONResponse() from None


def _identity_encoding(codings: Iterable[str]) -> bool:
    return all(coding.strip().lower() in ("", "identity") for coding in codings)


def describe_failure(exc: BaseException) -> str:
    """Description of an outbound failure for a trial detail.

    Guard, connect and outbound errors carry messages built here or by the
    vetting backend. For any other httpx error only the class name is used,
    because lower layers may quote header contents in their messages. The
    text is not cut here: the runner redacts it, then cuts it
    (runner.stored_detail), so a secret value at the cut is masked whole.
    """
    if isinstance(exc, GuardError):
        return f"blocked: {exc}"
    if isinstance(exc, OutboundError | SecretError):
        return str(exc)
    if isinstance(exc, httpx.ConnectError):
        return f"connection failed: {exc}"
    if isinstance(exc, httpx.HTTPError):
        return f"HTTP error: {type(exc).__name__}"
    return f"error: {type(exc).__name__}"
