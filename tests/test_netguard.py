from __future__ import annotations

import asyncio
import gzip
import ipaddress
import random
import socket
import time
from collections.abc import AsyncIterator
from typing import Any

import httpcore
import httpx
import pytest

from reliability_runner import netguard
from reliability_runner.config import ConfigError, Settings
from reliability_runner.models import MAX_DETAIL_CHARS
from reliability_runner.netguard import (
    CompressedResponse,
    GuardError,
    InvalidJSONResponse,
    ResponseTooLarge,
    SecretError,
    TargetHTTPError,
    VettingBackend,
    blocked_reason,
    check_header_names,
    check_plain_headers,
    check_secrets_for_submit,
    check_url_shape,
    describe_failure,
    make_client,
    parse_json,
    post_json_limited,
    secret_headers,
    secret_value,
    url_endpoint,
    vet_host,
)
from reliability_runner.runner import stored_detail

AGENT = url_endpoint("https://agent.example.com/")
H = url_endpoint("https://h/")

BLOCKED = [
    "127.0.0.1",
    "127.255.255.254",
    "10.0.0.1",
    "172.16.0.1",
    "172.31.255.254",
    "192.168.1.1",
    "169.254.169.254",
    "100.64.0.1",
    "100.127.255.254",
    "0.0.0.0",  # noqa: S104
    "224.0.0.1",
    "240.0.0.1",
    "255.255.255.255",
    "192.0.2.1",
    "198.18.0.1",
    "::1",
    "::",
    "fe80::1",
    "fc00::1",
    "fd12:3456::1",
    "ff02::1",
    "::ffff:127.0.0.1",
    "::ffff:10.0.0.1",
    "::ffff:169.254.169.254",
    "::127.0.0.1",
    "64:ff9b::a9fe:a9fe",
    "64:ff9b::7f00:1",
    "64:ff9b:1::1",
    "2002:7f00:1::",
    "2001::1",
    "2001:db8::1",
]
PUBLIC = ["93.184.216.34", "8.8.8.8", "2606:4700:4700::1111", "::ffff:8.8.8.8"]

# Allowed once private networks are allowed.
PRIVATE_OK = [
    "127.0.0.1",
    "::1",
    "10.0.0.1",
    "172.16.0.1",
    "192.168.1.1",
    "100.64.0.1",
    "fc00::1",
    "::ffff:127.0.0.1",
    # Tunnel and translation forms of private addresses are private, not metadata.
    "2002:7f00:1::",
    "2001:0:1:2:3:4:f5ff:fffe",  # Teredo client 10.0.0.1
    "::ffff:0:a00:1",  # SIIT 10.0.0.1
]
# Blocked in every mode: metadata, link-local, multicast, unspecified.
ALWAYS_BLOCKED = [
    "169.254.169.254",
    "169.254.170.2",
    "169.254.1.1",
    "100.100.100.200",
    "fd00:ec2::254",
    "fe80::1",
    "0.0.0.0",  # noqa: S104
    "::",
    "224.0.0.1",
    "ff02::1",
    "255.255.255.255",
    "::ffff:169.254.169.254",
    "64:ff9b::a9fe:a9fe",
    # "This network" 0.0.0.0/8.
    "0.1.2.3",
    "0.255.255.255",
    "::ffff:0.1.2.3",
    # Metadata and link-local addresses embedded in 6to4, Teredo and SIIT forms.
    "2002:a9fe:a9fe::",
    "2002:a9fe:a9fe:1:2:3:4:5",
    "2002:a9fe:aa02::1",
    "2002:6464:64c8::",
    "2002:a9fe:101::",
    "2001:0:4136:e378:8000:63bf:5601:5601",  # Teredo client 169.254.169.254
    "2001:0:1:2:3:4:5601:55fd",  # Teredo client 169.254.170.2
    "::ffff:0:a9fe:a9fe",  # SIIT 169.254.169.254
    "::ffff:0:6464:64c8",  # SIIT 100.100.100.200
    "::ffff:0:e000:1",  # SIIT 224.0.0.1
]


def ip(value: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    return ipaddress.ip_address(value)


@pytest.mark.parametrize("address", BLOCKED)
def test_blocked_ranges(address: str) -> None:
    assert blocked_reason(ip(address)) is not None


@pytest.mark.parametrize("address", PUBLIC)
def test_public_addresses_allowed(address: str) -> None:
    assert blocked_reason(ip(address)) is None
    assert blocked_reason(ip(address), allow_private=True) is None


@pytest.mark.parametrize("address", PRIVATE_OK)
def test_allow_private_lets_private_addresses_through(address: str) -> None:
    assert blocked_reason(ip(address)) is not None
    assert blocked_reason(ip(address), allow_private=True) is None


@pytest.mark.parametrize("address", ALWAYS_BLOCKED)
def test_metadata_and_link_local_blocked_even_when_private_allowed(address: str) -> None:
    assert blocked_reason(ip(address), allow_private=True) is not None


# --- URL shape --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url", ["ftp://example.com/", "file:///etc/passwd", "gopher://example.com/", "ws://x/"]
)
def test_other_schemes_rejected(url: str) -> None:
    with pytest.raises(GuardError):
        check_url_shape(url, allow_private=True)


@pytest.mark.parametrize(
    "url",
    [
        "https://user:pw@agent.example.com/",
        "https://user@agent.example.com/",
        "https://@agent.example.com/",
    ],
)
def test_userinfo_rejected(url: str) -> None:
    with pytest.raises(GuardError, match="credentials"):
        check_url_shape(url, allow_private=True)


@pytest.mark.parametrize(
    "url",
    [
        "http://agent.example.com\\@127.0.0.1/",
        "http://agent.example.com /x",
        "http://agent.example.com/\nx",
    ],
)
def test_parser_confusion_rejected(url: str) -> None:
    with pytest.raises(GuardError):
        check_url_shape(url, allow_private=False)


@pytest.mark.parametrize(
    "host",
    ["2130706433", "0x7f000001", "0177.0.0.1", "127.1", "0x7f.0.0.1", "017700000001", "10.1"],
)
def test_non_canonical_ipv4_rejected(host: str) -> None:
    # httpx rejects some forms itself (invalid URL); the guard rejects the rest.
    with pytest.raises(GuardError, match=r"non-canonical|invalid URL"):
        check_url_shape(f"http://{host}/agent", allow_private=False)
    # Also with private networks allowed: the literal is ambiguous, not just private.
    with pytest.raises(GuardError, match=r"non-canonical|invalid URL"):
        check_url_shape(f"http://{host}/agent", allow_private=True)


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/",
        "http://10.0.0.1:8080/",
        "http://172.16.0.1/",
        "http://192.168.1.1/",
        "http://169.254.169.254/latest/meta-data/",
        "http://100.64.0.1/",
        "http://0.0.0.0/",
        "http://[::1]/",
        "http://[fc00::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://[::ffff:7f00:1]/",
        "http://localhost:8080/",
        "http://agent.localhost/",
    ],
)
def test_private_literals_rejected(url: str) -> None:
    with pytest.raises(GuardError):
        check_url_shape(url, allow_private=False)


def test_allow_private_accepts_private_literals_but_not_metadata() -> None:
    check_url_shape("http://127.0.0.1:8081/agent", allow_private=True)
    check_url_shape("http://[::1]/", allow_private=True)
    check_url_shape("http://localhost/", allow_private=True)
    with pytest.raises(GuardError, match="metadata"):
        check_url_shape("http://169.254.169.254/", allow_private=True)


def test_ipv6_zone_id_rejected() -> None:
    with pytest.raises(GuardError, match="zone"):
        check_url_shape("http://[fe80::1%25eth0]/", allow_private=True)


@pytest.mark.parametrize("url", ["http://agent.example.com:0/", "http://agent.example.com:99999/"])
def test_port_out_of_range_rejected(url: str) -> None:
    with pytest.raises(GuardError):
        check_url_shape(url, allow_private=True)


def test_public_url_accepted() -> None:
    check_url_shape("https://agent.example.com/v1/run?x=1", allow_private=False)
    check_url_shape("http://93.184.216.34:8080/", allow_private=False)


def test_guard_error_is_a_value_error() -> None:
    assert issubclass(GuardError, ValueError)


# --- connect-time vetting ----------------------------------------------------------------


def resolver_for(*answers: list[str]) -> Any:
    calls: list[str] = []

    async def resolve(host: str, port: int) -> list[str]:
        calls.append(host)
        return answers[min(len(calls), len(answers)) - 1]

    resolve.calls = calls  # type: ignore[attr-defined]
    return resolve


class RecordingStream(httpcore.AsyncMockStream):
    def __init__(self, buffer: list[bytes], log: list[tuple[str, str | None]]) -> None:
        super().__init__(list(buffer))
        self._log = log

    async def start_tls(
        self, ssl_context: Any, server_hostname: str | None = None, timeout: float | None = None
    ) -> httpcore.AsyncNetworkStream:
        self._log.append(("tls", server_hostname))
        return self


class RecordingBackend(httpcore.AsyncNetworkBackend):
    """Fake inner backend: records connects and answers with a canned response."""

    def __init__(self, buffer: list[bytes]) -> None:
        self.buffer = buffer
        self.log: list[tuple[str, str | None]] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Any = None,
    ) -> httpcore.AsyncNetworkStream:
        self.log.append(("tcp", f"{host}:{port}"))
        return RecordingStream(self.buffer, self.log)

    async def sleep(self, seconds: float) -> None:
        return None


OK_JSON = [b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"]
REDIRECT = [b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/\r\nContent-Length: 0\r\n\r\n"]


async def test_backend_refuses_private_answer_without_connecting() -> None:
    inner = RecordingBackend(OK_JSON)
    backend = VettingBackend(resolver_for(["10.0.0.5"]), allow_private=False, inner=inner)
    with pytest.raises(httpcore.ConnectError, match="private"):
        await backend.connect_tcp("agent.example.com", 443)
    assert inner.log == []


async def test_backend_connects_to_the_vetted_ip() -> None:
    inner = RecordingBackend(OK_JSON)
    backend = VettingBackend(resolver_for(["93.184.216.34"]), allow_private=False, inner=inner)
    await backend.connect_tcp("agent.example.com", 443)
    assert inner.log == [("tcp", "93.184.216.34:443")]


async def test_backend_rejects_a_mixed_answer() -> None:
    inner = RecordingBackend(OK_JSON)
    resolve = resolver_for(["93.184.216.34", "127.0.0.1"])
    backend = VettingBackend(resolve, allow_private=False, inner=inner)
    with pytest.raises(httpcore.ConnectError, match="loopback"):
        await backend.connect_tcp("mixed.example.com", 443)
    assert inner.log == []


async def test_backend_with_allow_private_still_vets() -> None:
    inner = RecordingBackend(OK_JSON)
    backend = VettingBackend(resolver_for(["10.0.0.5"]), allow_private=True, inner=inner)
    await backend.connect_tcp("agent.internal", 80)
    assert inner.log == [("tcp", "10.0.0.5:80")]
    metadata = VettingBackend(resolver_for(["169.254.169.254"]), allow_private=True, inner=inner)
    with pytest.raises(httpcore.ConnectError, match="metadata"):
        await metadata.connect_tcp("metadata.internal", 80)


async def test_backend_refuses_unix_sockets() -> None:
    backend = VettingBackend(resolver_for(["93.184.216.34"]), allow_private=False)
    with pytest.raises(httpcore.ConnectError):
        await backend.connect_unix_socket("/var/run/docker.sock")


async def test_vet_host_rejects_non_canonical_literal_at_connect() -> None:
    with pytest.raises(GuardError, match="non-canonical"):
        await vet_host("2130706433", 80, resolver_for(["93.184.216.34"]), allow_private=False)


async def test_vet_host_reports_resolution_failure() -> None:
    async def failing(host: str, port: int) -> list[str]:
        raise socket.gaierror("no such host")

    with pytest.raises(GuardError, match="cannot resolve"):
        await vet_host("nowhere.example", 80, failing, allow_private=False)


async def test_client_tls_keeps_hostname_while_connecting_to_ip() -> None:
    inner = RecordingBackend(OK_JSON)
    settings = Settings(environ={})
    async with make_client(settings, resolver_for(["93.184.216.34"]), inner_backend=inner) as c:
        answer = await post_json_limited(c, "https://agent.example.com/run", {}, {}, 5, 1024)
    assert answer == {}
    assert inner.log == [("tcp", "93.184.216.34:443"), ("tls", "agent.example.com")]


async def test_dns_rebinding_blocked_at_connect_time() -> None:
    # The shape check passes (a hostname, no DNS), then DNS answers loopback.
    check_url_shape("https://rebind.example.com/", allow_private=False)
    inner = RecordingBackend(OK_JSON)
    settings = Settings(environ={})
    async with make_client(settings, resolver_for(["127.0.0.1"]), inner_backend=inner) as c:
        with pytest.raises(httpx.ConnectError, match="loopback"):
            await post_json_limited(c, "https://rebind.example.com/", {}, {}, 5, 1024)
    assert inner.log == []


async def test_redirect_is_not_followed() -> None:
    inner = RecordingBackend(REDIRECT)
    settings = Settings(environ={})
    async with make_client(settings, resolver_for(["93.184.216.34"]), inner_backend=inner) as c:
        with pytest.raises(TargetHTTPError) as info:
            await post_json_limited(c, "https://agent.example.com/", {}, {}, 5, 1024)
    assert info.value.status == 302
    assert "redirects are not followed" in str(info.value)
    assert [entry for entry in inner.log if entry[0] == "tcp"] == [("tcp", "93.184.216.34:443")]


def test_client_ignores_environment_and_redirects() -> None:
    client = make_client(Settings(environ={}))
    assert client.follow_redirects is False
    assert client.trust_env is False


async def test_proxy_environment_is_ignored(
    http_server: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A proxy on a closed port: the request only succeeds if it goes direct.
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "all_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    settings = Settings(allow_private_networks=True, environ={})
    async with make_client(settings) as client:
        answer = await post_json_limited(
            client, f"{http_server.base}/echo", {"a": 1}, {}, 5, 4096, allow_private=True
        )
    assert answer["received"] == {"a": 1}


# --- post_json_limited against a real local server ----------------------------------------


@pytest.fixture
async def local_client() -> AsyncIterator[httpx.AsyncClient]:
    async with make_client(Settings(allow_private_networks=True, environ={})) as client:
        yield client


async def post(client: httpx.AsyncClient, url: str, max_bytes: int = 65536, **kw: Any) -> Any:
    return await post_json_limited(
        client,
        url,
        kw.pop("body", {"q": 1}),
        kw.pop("headers", {}),
        kw.pop("timeout", 5),
        max_bytes,
        allow_private=True,
    )


async def test_post_sends_json_and_headers(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    answer = await post(local_client, f"{http_server.base}/echo", headers={"X-Key": "abc"})
    assert answer["received"] == {"q": 1}
    seen = http_server.requests[0].headers
    assert seen["x-key"] == "abc"
    assert seen["content-type"] == "application/json"
    assert seen["accept-encoding"] == "identity"


async def test_loopback_refused_without_allow_private(http_server: Any) -> None:
    async with make_client(Settings(environ={})) as client:
        with pytest.raises(GuardError):
            await post_json_limited(client, f"{http_server.base}/echo", {}, {}, 5, 1024)
        # Even if the caller skips the shape check, the backend refuses at connect.
        with pytest.raises(httpx.ConnectError, match="loopback"):
            await client.post(f"{http_server.base}/echo", json={})
    assert http_server.requests == []


async def test_real_redirect_not_followed(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    with pytest.raises(TargetHTTPError) as info:
        await post(local_client, f"{http_server.base}/redirect")
    assert info.value.status == 302
    assert [r.path for r in http_server.requests] == ["/redirect"]


async def test_non_2xx_raises(http_server: Any, local_client: httpx.AsyncClient) -> None:
    with pytest.raises(TargetHTTPError) as info:
        await post(local_client, f"{http_server.base}/status/500")
    assert info.value.status == 500


async def test_invalid_json_raises(http_server: Any, local_client: httpx.AsyncClient) -> None:
    with pytest.raises(InvalidJSONResponse):
        await post(local_client, f"{http_server.base}/notjson")


async def test_size_limit_with_content_length(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    with pytest.raises(ResponseTooLarge):
        await post(local_client, f"{http_server.base}/big?n=5000", max_bytes=4096)
    # Exactly at the limit is fine.
    answer = await post(local_client, f"{http_server.base}/big?n=4096", max_bytes=4096)
    assert len(answer) == 4094


async def test_size_limit_without_content_length(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    with pytest.raises(ResponseTooLarge):
        await post(local_client, f"{http_server.base}/big-stream?n=200000", max_bytes=8192)


async def test_declared_length_rejected_before_reading() -> None:
    read = []

    async def body() -> AsyncIterator[bytes]:
        read.append(True)
        yield b"{}"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Length": "999999"}, content=body())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ResponseTooLarge):
            await post_json_limited(client, "https://agent.example.com/", {}, {}, 5, 1024)
    assert read == []


async def test_streamed_size_limit_counts_chunks() -> None:
    async def body() -> AsyncIterator[bytes]:
        for _ in range(100):
            yield b"x" * 1000

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ResponseTooLarge):
            await post_json_limited(client, "https://agent.example.com/", {}, {}, 5, 5000)


async def test_slow_response_times_out(http_server: Any, local_client: httpx.AsyncClient) -> None:
    with pytest.raises((TimeoutError, httpx.TimeoutException)):
        await post(local_client, f"{http_server.base}/slow?s=3", timeout=0.3)


async def test_dripping_body_bounded_by_total_timeout(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    # Each byte arrives in time for the read timeout; only the total timeout stops it.
    with pytest.raises((TimeoutError, httpx.TimeoutException)):
        await post(local_client, f"{http_server.base}/drip?n=40", timeout=0.5)


def test_parse_json_is_strict() -> None:
    assert parse_json(b'{"a": [1, 2.5, null]}') == {"a": [1, 2.5, None]}
    for bad in (b"NaN", b"[Infinity]", b"", b"{", b"[" * 100_000):
        with pytest.raises(ValueError):
            parse_json(bad)


# --- secret headers ------------------------------------------------------------------------


SECRET = "s3cr3t-value-0123456789"


def test_secret_headers_resolve_runner_secret_variables() -> None:
    settings = Settings(
        environ={
            "RUNNER_SECRET_KEY": SECRET,
            "RUNNER_SECRET_KEY_HOSTS": "agent.example.com",
            "RUNNER_SECRET_TOKEN": "tok",
            "RUNNER_SECRET_TOKEN_HOSTS": "other.example.com, agent.example.com",
        }
    )
    headers = secret_headers(
        {"X-Api-Key": "RUNNER_SECRET_KEY"}, "RUNNER_SECRET_TOKEN", settings, AGENT
    )
    assert headers == {"X-Api-Key": SECRET, "Authorization": "Bearer tok"}


def test_missing_secret_names_the_variable_only() -> None:
    with pytest.raises(SecretError, match="RUNNER_SECRET_MISSING is not set"):
        secret_headers({"X-Api-Key": "RUNNER_SECRET_MISSING"}, None, Settings(environ={}), H)


def test_non_prefixed_name_is_never_read() -> None:
    settings = Settings(environ={"HOME": "/home/runner", "RUNNER_API_TOKEN": SECRET})
    assert settings.secret("HOME") is None
    assert settings.secret("RUNNER_API_TOKEN") is None
    with pytest.raises(SecretError, match="not set"):
        secret_headers({"X-Leak": "RUNNER_API_TOKEN"}, None, settings, H)


@pytest.mark.parametrize("value", [SECRET + "\n", SECRET + "\r\nX-Injected: 1", " " + SECRET])
def test_bad_header_value_rejected_without_echo(value: str) -> None:
    settings = Settings(environ={"RUNNER_SECRET_KEY": value, "RUNNER_SECRET_KEY_HOSTS": "h"})
    with pytest.raises(SecretError) as info:
        secret_headers({"X-Api-Key": "RUNNER_SECRET_KEY"}, None, settings, H)
    assert SECRET not in str(info.value)
    assert "RUNNER_SECRET_KEY" in str(info.value)


@pytest.mark.parametrize(
    "name", ["Host", "content-length", "Transfer-Encoding", "Proxy-Foo", "X-Reliability-Trial"]
)
def test_reserved_header_names_rejected(name: str) -> None:
    with pytest.raises(GuardError):
        check_header_names([name], has_bearer=False)


def test_authorization_and_bearer_together_rejected() -> None:
    check_header_names(["Authorization"], has_bearer=False)
    with pytest.raises(GuardError):
        check_header_names(["authorization"], has_bearer=True)


def test_describe_failure_uses_class_name_for_unknown_http_errors() -> None:
    exc = httpx.LocalProtocolError(f"Illegal header value {SECRET!r}")
    assert SECRET not in describe_failure(exc)
    assert describe_failure(exc) == "HTTP error: LocalProtocolError"


# --- fix round: encodings, private pool attribute, embedded metadata, secrets --------------------


@pytest.mark.parametrize(
    "url",
    [
        "http://0.1.2.3/",
        "http://0.0.0.1:8080/",
        "http://[2002:a9fe:a9fe::]/",
        "http://[2001:0:4136:e378:8000:63bf:5601:5601]/",
        "http://[::ffff:0:a9fe:a9fe]/",
    ],
)
def test_this_network_and_embedded_metadata_refused_with_private_allowed(url: str) -> None:
    with pytest.raises(GuardError):
        check_url_shape(url, allow_private=True)
    with pytest.raises(GuardError):
        check_url_shape(url, allow_private=False)


async def test_compressed_response_refused_before_reading() -> None:
    read: list[bool] = []

    async def body() -> AsyncIterator[bytes]:
        read.append(True)
        yield gzip.compress(b"{}")

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["accept-encoding"] == "identity"
        return httpx.Response(200, headers={"Content-Encoding": "gzip"}, content=body())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(CompressedResponse, match="compressed responses are not accepted"):
            await post_json_limited(client, "https://agent.example.com/", {}, {}, 5, 1024)
    assert read == []


async def chunks(data: bytes) -> AsyncIterator[bytes]:
    # A streamed body: httpx decodes a bytes body when the response is built.
    yield data


@pytest.mark.parametrize("encoding", ["identity", "Identity", ""])
async def test_identity_encoding_accepted(encoding: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, headers={"Content-Encoding": encoding}, content=chunks(b'{"ok": 1}')
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert await post_json_limited(client, "https://a.example.com/", {}, {}, 5, 1024) == {
            "ok": 1
        }


@pytest.mark.parametrize("encoding", ["gzip", "br", "deflate", "identity, gzip", "zstd"])
async def test_every_other_encoding_refused(encoding: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Encoding": encoding}, content=chunks(b"{}"))

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(CompressedResponse):
            await post_json_limited(client, "https://a.example.com/", {}, {}, 5, 1024)


async def test_gzip_body_from_a_real_server_refused(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    with pytest.raises(CompressedResponse):
        await post(local_client, f"{http_server.base}/gzip")


async def test_retry_after_is_kept_for_429_and_503_only() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        status = int(request.url.path.strip("/"))
        return httpx.Response(status, headers={"Retry-After": "7"}, content=b"{}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        for status, expected in ((429, "7"), (503, "7"), (500, None), (302, None)):
            with pytest.raises(TargetHTTPError) as info:
                await post_json_limited(client, f"https://a.example.com/{status}", {}, {}, 5, 64)
            assert info.value.status == status
            assert info.value.retry_after == expected


def test_make_client_refuses_an_unknown_transport_layout(monkeypatch: pytest.MonkeyPatch) -> None:
    class OtherTransport(httpx.AsyncHTTPTransport):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self._pool = object()  # type: ignore[assignment]

    monkeypatch.setattr(netguard.httpx, "AsyncHTTPTransport", OtherTransport)
    with pytest.raises(RuntimeError, match="unsupported httpx version"):
        make_client(Settings(environ={}))


def test_secret_value_binding_rules() -> None:
    settings = Settings(
        environ={
            "RUNNER_SECRET_A": "value-a",
            "RUNNER_SECRET_A_HOSTS": "api.example.com, 127.0.0.1",
            "RUNNER_SECRET_EMPTY": "",
            "RUNNER_SECRET_EMPTY_HOSTS": "api.example.com",
        }
    )
    api = url_endpoint("https://api.example.com/")
    assert secret_value(settings, "RUNNER_SECRET_A", api) == "value-a"
    assert (
        secret_value(settings, "RUNNER_SECRET_A", url_endpoint("https://127.0.0.1/")) == "value-a"
    )
    # Local programs need no host binding.
    assert secret_value(settings, "RUNNER_SECRET_A", None) == "value-a"
    assert secret_value(settings, "RUNNER_SECRET_EMPTY", None) == ""
    evil = url_endpoint("https://evil.example.com/")
    with pytest.raises(SecretError, match="not bound to this host") as info:
        secret_value(settings, "RUNNER_SECRET_A", evil)
    assert "value-a" not in str(info.value)
    with pytest.raises(SecretError, match="is empty"):
        secret_value(settings, "RUNNER_SECRET_EMPTY", api)
    with pytest.raises(SecretError, match="is not set"):
        secret_value(settings, "RUNNER_SECRET_NONE", api)
    # A _HOSTS variable is never a secret itself.
    with pytest.raises(SecretError):
        secret_value(settings, "RUNNER_SECRET_A_HOSTS", None)
    with pytest.raises(GuardError, match="not bound"):
        check_secrets_for_submit(["RUNNER_SECRET_A"], settings, evil)
    check_secrets_for_submit(
        ["RUNNER_SECRET_A"], settings, url_endpoint("https://API.example.com./x")
    )


# --- secrets bound to origins -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "allowed"),
    [
        ("https://api.example.com/", True),
        ("https://api.example.com:443/x", True),
        ("https://API.Example.com./", True),
        ("https://api.example.com:8443/", False),  # another service on the bound host
        ("https://svc.example.com:8443/", True),
        ("https://svc.example.com/", False),  # svc is bound on 8443 only
        ("https://[2001:db8::1]:9443/", True),
        ("https://[2001:db8:0::1]:9443/", True),  # same address, other spelling
        ("https://[2001:db8::2]/", True),
        ("https://[2001:db8::2]:8443/", False),
        ("https://other.example.com/", False),
    ],
)
def test_secret_binding_is_per_host_and_port(url: str, allowed: bool) -> None:
    settings = Settings(
        environ={
            "RUNNER_SECRET_A": "value-a",
            "RUNNER_SECRET_A_HOSTS": (
                "api.example.com, svc.example.com:8443, [2001:db8::1]:9443, [2001:db8::2]"
            ),
        }
    )
    if allowed:
        assert secret_value(settings, "RUNNER_SECRET_A", url_endpoint(url)) == "value-a"
    else:
        with pytest.raises(SecretError, match="not bound to this host and port"):
            secret_value(settings, "RUNNER_SECRET_A", url_endpoint(url))


def test_secret_over_http_needs_allow_http_secrets() -> None:
    environ = {
        "RUNNER_SECRET_A": "value-a",
        "RUNNER_SECRET_A_HOSTS": "api.example.com, plain.example.com:80",
    }
    strict = Settings(environ=environ)
    # Bound to the origin, but cleartext.
    with pytest.raises(SecretError, match="only sent over https") as info:
        secret_value(strict, "RUNNER_SECRET_A", url_endpoint("http://plain.example.com/"))
    assert "value-a" not in str(info.value)
    # "api.example.com" means https on 443: http on 80 is another origin.
    with pytest.raises(SecretError, match="not bound"):
        secret_value(strict, "RUNNER_SECRET_A", url_endpoint("http://api.example.com/"))
    with pytest.raises(SecretError, match="only sent over https"):
        secret_value(strict, "RUNNER_SECRET_A", url_endpoint("http://api.example.com:443/"))
    relaxed = Settings(allow_http_secrets=True, environ=environ)
    assert (
        secret_value(relaxed, "RUNNER_SECRET_A", url_endpoint("http://plain.example.com/"))
        == "value-a"
    )
    # Local programs are not affected.
    assert secret_value(strict, "RUNNER_SECRET_A", None) == "value-a"


def test_allow_http_secrets_setting_and_host_list_syntax() -> None:
    assert Settings.from_env({}).allow_http_secrets is False
    assert Settings.from_env({"RUNNER_ALLOW_HTTP_SECRETS": "true"}).allow_http_secrets is True
    with pytest.raises(ConfigError, match="RUNNER_ALLOW_HTTP_SECRETS"):
        Settings.from_env({"RUNNER_ALLOW_HTTP_SECRETS": "maybe"})
    good = "a.example.com, b.example.com:8443, [::1]:9000, [2001:db8::1], 10.0.0.1:80"
    Settings.from_env({"RUNNER_SECRET_A": "value-of-a", "RUNNER_SECRET_A_HOSTS": good})
    for bad in (
        "a.example.com:0",
        "a.example.com:99999",
        "a.example.com:x",
        "[::1",
        "[x]:1",
        "https://a.example.com",
        "a.example.com/x",
    ):
        with pytest.raises(ConfigError, match="RUNNER_SECRET_A_HOSTS") as info:
            Settings.from_env({"RUNNER_SECRET_A": "secret-v", "RUNNER_SECRET_A_HOSTS": bad})
        assert "secret-v" not in str(info.value)


def test_plain_header_checks() -> None:
    check_plain_headers({"X-Tenant": "acme", "Authorization": "Basic x"}, {}, has_bearer=False)
    for headers, from_env, bearer, message in (
        ({"Host": "x"}, {}, False, "may not be set"),
        ({"X-A": "1"}, {"x-a": "RUNNER_SECRET_A"}, False, "both"),
        ({"Authorization": "x"}, {}, True, "not both"),
        ({"X-A": "bad\nvalue"}, {}, False, "not allowed"),
        ({"X-A": " padded"}, {}, False, "not allowed"),
    ):
        with pytest.raises(GuardError, match=message) as info:
            check_plain_headers(headers, from_env, has_bearer=bearer)
        assert "bad" not in str(info.value)


# --- IPv6 site-local and NAT64 local-use addresses -----------------------------------------


@pytest.mark.parametrize("address", ["fec0::1", "fec0:1234::abcd", "feff:ffff::1"])
def test_site_local_blocked_in_public_mode(address: str) -> None:
    # Python reports deprecated site-local fec0::/10 as global.
    assert blocked_reason(ip(address)) is not None
    with pytest.raises(GuardError):
        check_url_shape(f"https://[{address}]/", allow_private=False)


@pytest.mark.parametrize(
    "address", ["64:ff9b:1::1", "64:ff9b:1::a00:1", "64:ff9b:1:ffff:ffff::a9fe:a9fe"]
)
def test_nat64_local_use_prefix_blocked_in_every_mode(address: str) -> None:
    # The embedded IPv4 address of a local-use prefix cannot be decoded without
    # the deployment's actual translation prefix, so the range stays blocked.
    assert blocked_reason(ip(address)) is not None
    assert blocked_reason(ip(address), allow_private=True) is not None
    with pytest.raises(GuardError):
        check_url_shape(f"https://[{address}]/", allow_private=True)


# --- no cookie storage or replay ---------------------------------------------------------------


async def test_cookies_are_never_stored_or_replayed(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    await post(local_client, f"{http_server.base}/cookie")
    await post(local_client, f"{http_server.base}/echo")
    assert "cookie" not in http_server.requests[1].headers
    assert len(local_client.cookies.jar) == 0


async def test_cookies_are_never_replayed_under_concurrency(
    http_server: Any, local_client: httpx.AsyncClient
) -> None:
    paths = ["/cookie", "/echo"] * 10
    for _ in range(2):
        await asyncio.gather(*(post(local_client, f"{http_server.base}{p}") for p in paths))
    assert len(http_server.requests) == 40
    assert all("cookie" not in seen.headers for seen in http_server.requests)
    assert len(local_client.cookies.jar) == 0


# --- redaction ---------------------------------------------------------------------------------


def test_redact_short_secrets() -> None:
    settings = Settings(environ={"RUNNER_SECRET_PIN": "k7q", "RUNNER_SECRET_ONE": "Z"})
    assert settings.redact("pin k7q and Z") == "pin [redacted] and [redacted]"


def test_redact_overlapping_secrets_exposes_no_part_of_either() -> None:
    settings = Settings(
        environ={"RUNNER_SECRET_A": "abcdef", "RUNNER_SECRET_B": "defghi", "RUNNER_SECRET_C": "cd"}
    )
    assert settings.redact("x abcdefghi y") == "x [redacted] y"
    # A shorter value inside a longer one does not split the longer one.
    shorter_first = Settings(environ={"RUNNER_SECRET_S": "abc", "RUNNER_SECRET_L": "abcdefgh"})
    assert shorter_first.redact("<abcdefgh>") == "<[redacted]>"


def test_redact_ignores_empty_values_and_host_lists() -> None:
    settings = Settings(
        environ={
            "RUNNER_SECRET_EMPTY": "",
            "RUNNER_SECRET_K": "key-123",
            "RUNNER_SECRET_K_HOSTS": "agent.example.com",
        }
    )
    assert settings.redact("key-123 at agent.example.com") == "[redacted] at agent.example.com"


# --- a very short secret value is refused at startup ---------------------------------------


def test_short_secret_values_are_refused_by_name_only() -> None:
    for value in ("Q", "Zq7#Zq7"):
        with pytest.raises(ConfigError) as info:
            Settings.from_env({"RUNNER_SECRET_PIN": value})
        message = str(info.value)
        assert "RUNNER_SECRET_PIN" in message
        assert "8 characters" in message
        assert value not in message.replace("RUNNER_SECRET_PIN", "")
    # Eight characters or more, an empty value (unset) and host lists are fine.
    settings = Settings.from_env(
        {
            "RUNNER_SECRET_PIN": "12345678",
            "RUNNER_SECRET_EMPTY": "",
            "RUNNER_SECRET_PIN_HOSTS": "a.example.com",
        }
    )
    assert settings.secret("RUNNER_SECRET_PIN") == "12345678"


# --- redaction: the stored text never holds a secret or a part of one -----------------------

MARKER = "[redacted]"
# Characters of the filler text below; no test secret uses any of them.
FILLER = "y"


def _reference_masked(text: str, values: list[str], limit: int) -> str:
    """The stored text as specified, built the slow and obvious way.

    Every occurrence of every value in the whole text is covered, overlapping
    ones included; only the first ``limit + longest - 1`` characters of the
    text can reach the stored text; each run of covered characters becomes
    one marker; the result is cut to ``limit``.
    """
    longest = max(len(value) for value in values)
    covered = [False] * len(text)
    for value in values:
        for start in range(len(text) - len(value) + 1):
            if text.startswith(value, start):
                for index in range(start, start + len(value)):
                    covered[index] = True
    visible = min(len(text), limit + longest - 1)
    parts: list[str] = []
    index = 0
    while index < visible:
        if covered[index]:
            while index < visible and covered[index]:
                index += 1
            parts.append(MARKER)
        else:
            parts.append(text[index])
            index += 1
    return "".join(parts)[:limit]


def _random_secret_sets(rng: random.Random, alphabet: str) -> list[str]:
    fragments = ["redacted", MARKER, "d]", "[r", "ed]a", "a[red", "acted]", "]", "["]
    values: set[str] = set()
    for _ in range(rng.randint(1, 4)):
        if rng.random() < 0.4:
            values.add(rng.choice(fragments))
        else:
            values.add("".join(rng.choice(alphabet) for _ in range(rng.randint(1, 9))))
    return sorted(values)


def _environ(values: list[str]) -> dict[str, str]:
    return {f"RUNNER_SECRET_V{number}": value for number, value in enumerate(values)}


def test_stored_details_never_hold_a_secret_for_random_texts_and_secrets() -> None:
    rng = random.Random(20261129)
    alphabet = "ab[]redct"
    filler = [*alphabet, MARKER]
    for _ in range(1500):
        values = _random_secret_sets(rng, alphabet)
        settings = Settings(environ=_environ(values))
        # Lengths around the stored limit, so the cut falls at every position
        # relative to a secret near it.
        size = rng.randint(MAX_DETAIL_CHARS - 20, MAX_DETAIL_CHARS + 25)
        pieces: list[str] = []
        while sum(len(piece) for piece in pieces) < size:
            pieces.append(rng.choice(values) if rng.random() < 0.3 else rng.choice(filler))
        text = "".join(pieces)
        stored = stored_detail(settings, text)
        assert stored is not None
        assert len(stored) <= MAX_DETAIL_CHARS
        for value in values:
            assert value not in stored, (values, text, stored)
        expected = _reference_masked(text, values, MAX_DETAIL_CHARS)
        if not any(value in expected for value in values):
            # Nothing of a secret is visible: every covered character is masked.
            assert stored == expected, (values, text)
        # Stored again (a checker reason is redacted by the checker, then by
        # the runner), the text still holds no secret.
        again = stored_detail(settings, stored)
        assert again is not None
        for value in values:
            assert value not in again


def test_redact_with_a_limit_matches_the_specified_text_at_every_cut() -> None:
    rng = random.Random(4242)
    alphabet = "ab[]redct"
    for _ in range(400):
        values = _random_secret_sets(rng, alphabet)
        settings = Settings(environ=_environ(values))
        text = "".join(
            rng.choice(values) if rng.random() < 0.3 else rng.choice(alphabet)
            for _ in range(rng.randint(10, 40))
        )
        for limit in range(0, len(text) + 12):
            out = settings.redact(text, limit=limit)
            assert len(out) <= limit
            for value in values:
                assert value not in out, (values, text, limit, out)
            expected = _reference_masked(text, values, limit)
            if not any(value in expected for value in values):
                assert out == expected, (values, text, limit)
    # The call without a limit still masks the whole text.
    whole = Settings(environ={"RUNNER_SECRET_A": "abcdefgh"})
    assert whole.redact("abcdefgh " * 50) == "[redacted] " * 50


def test_a_secret_equal_to_the_marker_word_is_never_stored() -> None:
    settings = Settings(environ={"RUNNER_SECRET_WORD": "redacted"})
    for text in ("the value was redacted", "already [redacted] here", "plain text"):
        stored = stored_detail(settings, text)
        assert stored is not None
        assert "redacted" not in stored
    marker = Settings(environ={"RUNNER_SECRET_WORD": MARKER})
    stored = stored_detail(marker, f"a {MARKER} b")
    assert stored is not None
    assert MARKER not in stored


def test_a_secret_formed_across_a_marker_boundary_is_never_stored() -> None:
    # Masking the first value next to the following text would print "d]tail-end",
    # the second value, although the text never held it.
    after = Settings(environ={"RUNNER_SECRET_A": "key-AAAA-1", "RUNNER_SECRET_B": "d]tail-end"})
    stored = stored_detail(after, "x key-AAAA-1tail-end y")
    assert stored is not None
    assert "d]tail-end" not in stored
    assert "key-AAAA-1" not in stored
    before = Settings(environ={"RUNNER_SECRET_A": "key-AAAA-1", "RUNNER_SECRET_B": "ab-x[red"})
    stored = stored_detail(before, "ab-xkey-AAAA-1")
    assert stored is not None
    assert "ab-x[red" not in stored
    assert "key-AAAA-1" not in stored


STRADDLING = "QZQZ-7777-QZQZ-7777"


@pytest.mark.parametrize(
    "make",
    [
        lambda text: GuardError(text),
        lambda text: SecretError(text),
        lambda text: httpx.ConnectError(text),
    ],
    ids=["guard", "secret", "connect"],
)
def test_failure_descriptions_are_cut_only_after_redaction(make: Any) -> None:
    settings = Settings(environ={"RUNNER_SECRET_S": STRADDLING})
    for filler in range(MAX_DETAIL_CHARS - 40, MAX_DETAIL_CHARS + 2):
        description = describe_failure(make(FILLER * filler + STRADDLING))
        stored = stored_detail(settings, description)
        assert stored is not None
        # No character of the secret survives, also when it straddles the cut.
        assert "Q" not in stored
        assert "7" not in stored


def test_a_large_text_is_redacted_within_a_bound() -> None:
    # Five million overlapping matches; only what can reach the stored text is scanned.
    settings = Settings(
        environ={
            "RUNNER_SECRET_A": "aaaaaaaa",
            "RUNNER_SECRET_B": "aaaabbbb",
            "RUNNER_SECRET_C": "abababab",
        }
    )
    text = "a" * 5_000_000
    started = time.perf_counter()
    stored = stored_detail(settings, text)
    elapsed = time.perf_counter() - started
    assert stored == MARKER
    assert elapsed < 0.25


# --- secret binding: cleartext needs an entry with an explicit port ---------------------------


@pytest.mark.parametrize(
    ("url", "allowed"),
    [
        ("https://api.example.com/", True),
        ("https://api.example.com:443/", True),
        ("http://api.example.com:443/", False),  # "api.example.com" means https on 443 only
        ("http://api.example.com/", False),
        ("http://pinned.example.com:443/", True),  # "pinned.example.com:443" lists the port
        ("https://pinned.example.com/", True),
        ("http://plain.example.com/", True),
        ("http://both.example.com:443/", True),  # listed bare and with the port
        ("http://[2001:db8::2]:443/", False),
        ("https://[2001:db8::2]/", True),
        ("http://[2001:db8::3]:443/", True),
    ],
)
def test_a_bare_host_entry_never_allows_cleartext_even_with_http_secrets_allowed(
    url: str, allowed: bool
) -> None:
    settings = Settings(
        allow_http_secrets=True,
        environ={
            "RUNNER_SECRET_A": "value-of-a",
            "RUNNER_SECRET_A_HOSTS": (
                "api.example.com, pinned.example.com:443, plain.example.com:80, "
                "both.example.com, both.example.com:443, [2001:db8::2], [2001:db8::3]:443"
            ),
        },
    )
    origin = url_endpoint(url)
    if allowed:
        assert secret_value(settings, "RUNNER_SECRET_A", origin) == "value-of-a"
        return
    with pytest.raises(SecretError, match="RUNNER_SECRET_A") as info:
        secret_value(settings, "RUNNER_SECRET_A", origin)
    assert "value-of-a" not in str(info.value)
    with pytest.raises(GuardError, match="RUNNER_SECRET_A"):
        netguard.check_forwarding(["RUNNER_SECRET_A"], settings, origin)


# --- secret binding: internationalized host names ---------------------------------------------


@pytest.mark.parametrize(
    ("entry", "url", "allowed"),
    [
        ("api.bücher.example", "https://api.bücher.example/", True),
        ("api.bücher.example", "https://API.Bücher.example./", True),
        ("api.bücher.example", "https://api.xn--bcher-kva.example/", True),
        ("api.xn--bcher-kva.example", "https://api.bücher.example/", True),
        ("API.BÜCHER.example", "https://api.bücher.example/", True),
        ("bücher.example", "https://bücher.example/", True),
        ("bücher.example", "https://xn--bcher-kva.example/", True),
        ("xn--bcher-kva.example", "https://bücher.example/", True),
        ("bücher.xn--bcher-kva.example", "https://bücher.bücher.example/", True),
        ("api.bücher.example", "https://api.bucher.example/", False),
        ("api.bücher.example", "https://api.bücher.example.other.example/", False),
        ("api.bücher.example", "https://bücher.example/", False),
        ("bücher.example", "https://bucher.example/", False),
        ("api.bücher.example:8443", "https://api.bücher.example/", False),
    ],
)
def test_internationalized_host_entries_compare_in_one_ascii_form(
    entry: str, url: str, allowed: bool
) -> None:
    environ = {"RUNNER_SECRET_A": "value-of-a", "RUNNER_SECRET_A_HOSTS": entry}
    settings = Settings.from_env(environ)
    origin = url_endpoint(url)
    if allowed:
        assert secret_value(settings, "RUNNER_SECRET_A", origin) == "value-of-a"
        netguard.check_forwarding(["RUNNER_SECRET_A"], settings, origin)
    else:
        with pytest.raises(SecretError, match="not bound to this host and port"):
            secret_value(settings, "RUNNER_SECRET_A", origin)


def test_an_entry_that_is_not_a_valid_international_name_stops_startup() -> None:
    with pytest.raises(ConfigError, match="RUNNER_SECRET_A_HOSTS"):
        Settings.from_env({"RUNNER_SECRET_A": "value-of-a", "RUNNER_SECRET_A_HOSTS": "☃.example"})


def test_a_url_with_an_invalid_punycode_label_is_a_guard_error() -> None:
    with pytest.raises(GuardError, match="invalid URL"):
        url_endpoint("https://xn--a.example/")


INVALID_PUNYCODE_HOSTS = [
    "api.xn--a.example",
    "xn--zz.example",
    "api.XN--A.example",
    "api.example.xn--zz",
    "api.xn--bcher-kva.xn--a.example",
]


@pytest.mark.parametrize("host", INVALID_PUNYCODE_HOSTS)
def test_an_entry_with_an_invalid_punycode_label_in_any_position_stops_startup(
    host: str,
) -> None:
    for entry in (host, f"{host}:8443"):
        with pytest.raises(ConfigError, match="RUNNER_SECRET_A_HOSTS") as info:
            Settings.from_env({"RUNNER_SECRET_A": "value-of-a", "RUNNER_SECRET_A_HOSTS": entry})
        assert "value-of-a" not in str(info.value)


@pytest.mark.parametrize("host", INVALID_PUNYCODE_HOSTS)
def test_a_url_with_an_invalid_punycode_label_in_any_position_is_a_guard_error(
    host: str,
) -> None:
    with pytest.raises(GuardError, match="invalid URL"):
        url_endpoint(f"https://{host}/")
    with pytest.raises(GuardError, match="invalid URL"):
        netguard.check_url_shape(f"http://{host}:8080/run", True)


@pytest.mark.parametrize(
    ("entry", "url"),
    [
        ("xn--bcher-kva.example", "https://xn--bcher-kva.example/"),
        ("xn--bcher-kva.example", "https://bücher.example/"),
        ("api.xn--bcher-kva.example", "https://api.bücher.example/"),
        ("api.XN--BCHER-KVA.example", "https://api.xn--bcher-kva.example/"),
        ("api.bücher.example", "https://api.xn--bcher-kva.example/"),
        ("bücher.xn--bcher-kva.example", "https://xn--bcher-kva.bücher.example/"),
    ],
)
def test_valid_punycode_labels_in_any_position_still_match(entry: str, url: str) -> None:
    environ = {"RUNNER_SECRET_A": "value-of-a", "RUNNER_SECRET_A_HOSTS": entry}
    settings = Settings.from_env(environ)
    assert secret_value(settings, "RUNNER_SECRET_A", url_endpoint(url)) == "value-of-a"


# --- the server API token must be a valid bearer token ---------------------------------------


@pytest.mark.parametrize(
    "token",
    [
        "token-0123456789,abcdef",
        "token-0123456789;abcdef",
        'token-0123456789"abcdef',
        "token-0123456789=abcdef",
        "=token-0123456789abcdef",
        "token-0123456789 abcdef",
    ],
    ids=["comma", "semicolon", "quote", "inner-equals", "leading-equals", "space"],
)
def test_api_token_outside_the_bearer_token_grammar_is_refused_at_load(token: str) -> None:
    with pytest.raises(ConfigError) as info:
        Settings.from_env({"RUNNER_API_TOKEN": token})
    message = str(info.value)
    assert "RUNNER_API_TOKEN" in message
    assert token not in message
    assert "0123456789" not in message


def test_api_token_in_bearer_token_form_still_loads() -> None:
    for token in (
        "dG9rZW4tdmFsdWUtMDEyMzQ1Ng==",
        "dG9rZW4tdmFsdWUtMDEyMzQ1=",
        "AZaz09-._~+/AZaz09-._~+/",
    ):
        assert Settings.from_env({"RUNNER_API_TOKEN": token}).api_token == token
    # The minimum length still applies, and an empty value means unset.
    with pytest.raises(ConfigError, match="at least 16 characters"):
        Settings.from_env({"RUNNER_API_TOKEN": "short"})
    assert Settings.from_env({"RUNNER_API_TOKEN": ""}).api_token is None
