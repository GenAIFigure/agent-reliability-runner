"""Shared fixtures."""

from __future__ import annotations

import gzip
import json
import threading
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
import pytest_asyncio

from reliability_runner.evalpool import EvalPool

# Time limit of the shared evaluation pool. Small, so tests of hostile
# patterns and schemas stay fast; real tasks in these tests take milliseconds.
TEST_EVAL_TIMEOUT_S = 0.5


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def eval_pool() -> AsyncIterator[EvalPool]:
    """One evaluation pool for the session. Tests using it run in the session loop:
    mark the module with ``pytest.mark.asyncio(loop_scope="session")``."""
    async with EvalPool(2, TEST_EVAL_TIMEOUT_S) as pool:
        yield pool


@dataclass
class Recorded:
    path: str
    headers: dict[str, str]
    body: Any


@dataclass
class LocalServer:
    """A plain HTTP server on 127.0.0.1 with a port picked by the OS."""

    base: str
    requests: list[Recorded] = field(default_factory=list)
    port: int = 0


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False
    # Listen backlog for tests that open many connections at once.
    request_queue_size = 64

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.records: list[Recorded] = []
        self.stopping = threading.Event()
        self.counters: dict[str, int] = {}
        self.lock = threading.Lock()

    def handle_error(self, request: Any, client_address: Any) -> None:
        # Clients in these tests abort on purpose (size limits, timeouts).
        return None


class _Handler(BaseHTTPRequestHandler):
    # HTTP/1.0: one request per connection, body ends when the connection closes.
    protocol_version = "HTTP/1.0"
    server: _Server

    def log_message(self, format: str, *args: Any) -> None:
        return None

    def _send(self, status: int, body: bytes, length: bool = True, **headers: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", headers.pop("content_type", "application/json"))
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        if length:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        # Recorded so tests can prove that nothing fetched a URL.
        headers = {name.lower(): value for name, value in self.headers.items()}
        self.server.records.append(Recorded(urlsplit(self.path).path, headers, None))
        self._send(200, b"{}")

    def do_POST(self) -> None:
        size = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(size)
        try:
            body: Any = json.loads(raw) if raw else None
        except ValueError:
            body = raw.decode("utf-8", "replace")
        parts = urlsplit(self.path)
        query = {key: values[0] for key, values in parse_qs(parts.query).items()}
        headers = {name.lower(): value for name, value in self.headers.items()}
        self.server.records.append(Recorded(parts.path, headers, body))
        path = parts.path

        if path == "/echo":
            self._send(200, json.dumps({"received": body, "headers": headers}).encode())
        elif path == "/cookie":
            # Sets a session cookie, as a login endpoint of a target would.
            self._send(
                200,
                json.dumps({"headers": headers}).encode(),
                Set_Cookie="session=trial-session-1; Path=/",
            )
        elif path == "/big":
            self._send(200, b'"' + b"x" * (int(query["n"]) - 2) + b'"')
        elif path == "/big-stream":
            # No Content-Length: the body is only bounded by the connection close.
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'"')
            for _ in range(int(query["n"]) // 4096):
                self.wfile.write(b"x" * 4096)
            self.wfile.write(b'"')
        elif path == "/gzip":
            self._send(200, gzip.compress(b'{"zipped": true}'), Content_Encoding="gzip")
        elif path == "/flaky":
            # Answers ``status`` the first ``fail`` times for ``key``, then echoes.
            # ``after`` (seconds) or ``after_date`` (seconds from now) sets Retry-After.
            # Both are read as numbers before the attempt is counted: a value that is
            # not one gets 400 and counts nothing, and no query text reaches a header.
            key = query.get("key", "default")
            extra: dict[str, str] = {}
            try:
                if "after" in query:
                    extra["Retry_After"] = str(int(query["after"]))
                elif "after_date" in query:
                    extra["Retry_After"] = formatdate(
                        time.time() + float(query["after_date"]), usegmt=True
                    )
            except ValueError:
                self._send(400, b'{"error": "after and after_date must be numbers"}')
                return
            with self.server.lock:
                count = self.server.counters.get(key, 0)
                self.server.counters[key] = count + 1
            if count < int(query.get("fail", "1")):
                self._send(int(query.get("status", "429")), b'{"error": "busy"}', **extra)
            else:
                self._send(200, json.dumps({"attempt": count + 1, "received": body}).encode())
        elif path == "/redirect":
            self._send(302, b"", Location="/echo")
        elif path.startswith("/status/"):
            self._send(int(path.rsplit("/", 1)[1]), b'{"error": "nope"}')
        elif path == "/notjson":
            self._send(200, b"hello", content_type="text/plain")
        elif path == "/slow":
            self.server.stopping.wait(float(query.get("s", "3")))
            self._send(200, b'{"late": true}')
        elif path == "/drip":
            # Each byte arrives well within a read timeout, the whole body does not.
            self.send_response(200)
            self.end_headers()
            for _ in range(int(query.get("n", "40"))):
                if self.server.stopping.is_set():
                    return
                self.wfile.write(b" ")
                self.wfile.flush()
                time.sleep(0.05)
            self.wfile.write(b"1")
        elif path == "/checker":
            output = body.get("output") if isinstance(body, dict) else None
            if output == "good":
                answer: Any = {"pass": True}
            elif output == "bad":
                answer = {"pass": False, "reason": "wrong answer " + "z" * 300}
            elif output == "quiet-bad":
                answer = {"pass": False}
            elif output == "reason-not-string":
                answer = {"pass": False, "reason": 5}
            elif output == "list":
                answer = [True]
            else:
                answer = {"verdict": 1}
            self._send(200, json.dumps(answer).encode())
        else:
            self._send(404, b"{}")


@pytest.fixture
def http_server() -> Iterator[LocalServer]:
    server = _Server()
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
    thread.daemon = True
    thread.start()
    port = server.server_address[1]
    local = LocalServer(base=f"http://127.0.0.1:{port}", requests=server.records, port=port)
    try:
        yield local
    finally:
        server.stopping.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
