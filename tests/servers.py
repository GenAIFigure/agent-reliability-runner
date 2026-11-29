"""Real HTTP servers for end-to-end tests: uvicorn in a thread on 127.0.0.1, OS-picked port."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import threading
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI

from reliability_runner.app import create_app
from reliability_runner.config import Settings
from reliability_runner.stub_agent import create_stub_app


@dataclass
class Served:
    base: str
    server: uvicorn.Server


@contextlib.contextmanager
def serve(app: Any) -> Iterator[Served]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    config = uvicorn.Config(
        app,
        log_level="warning",
        lifespan="on",
        timeout_graceful_shutdown=2,
        server_header=False,
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started:
        if time.monotonic() > deadline or not thread.is_alive():
            raise RuntimeError("server did not start")
        time.sleep(0.02)
    try:
        yield Served(base=f"http://127.0.0.1:{port}", server=server)
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        sock.close()


@contextlib.contextmanager
def stub(**options: Any) -> Iterator[str]:
    """The stub agent; yields its /agent URL."""
    with serve(create_stub_app(**options)) as served:
        yield f"{served.base}/agent"


def make_settings(tmp_path: Any, **overrides: Any) -> Settings:
    """Test settings: no token (anonymous allowed), private networks allowed, and the
    in-process client's host "runner" accepted next to the loopback names."""
    values: dict[str, Any] = {
        "db_path": str(tmp_path / "runner.db"),
        "allow_private_networks": True,
        "allow_anonymous": True,
        "allowed_hosts": ("runner", "localhost", "127.0.0.1", "::1"),
        "environ": {},
    }
    values.update(overrides)
    return Settings(**values)


@contextlib.asynccontextmanager
async def runner_client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """The runner app in process (ASGI transport) with its lifespan running."""
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://runner") as client:
            yield client


@contextlib.asynccontextmanager
async def runner(settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
    async with runner_client(create_app(settings)) as client:
        yield client


def quick_cases() -> list[dict[str, Any]]:
    """The four article cases with an equals checker on the answer status."""
    expected = {
        "check_order_status": "shipped",
        "cancel_order": "cancelled",
        "change_address": "address_updated",
        "refund_damaged_item": "refund_issued",
    }
    return [
        {
            "id": task,
            "input": {"task": task, "order_id": f"A-{index}"},
            "checker": {"type": "equals", "path": "$.status", "value": value},
        }
        for index, (task, value) in enumerate(expected.items())
    ]


def spec_for(url: str, **overrides: Any) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "name": "test",
        "target": {"type": "http", "url": url, "answer_path": "$.answer"},
        "cases": quick_cases(),
        "n": 10,
        "k": [1, 3],
        "parallelism": 4,
        "timeout_s": 10,
    }
    spec.update(overrides)
    return spec


async def wait_status(
    client: httpx.AsyncClient, run_id: str, statuses: set[str], timeout: float = 20.0
) -> dict[str, Any]:

    deadline = time.monotonic() + timeout
    while True:
        response = await client.get(f"/runs/{run_id}")
        assert response.status_code == 200, response.text
        view: dict[str, Any] = response.json()
        if view["status"] in statuses:
            return view
        if time.monotonic() > deadline:
            raise AssertionError(f"run stayed {view['status']}, wanted {statuses}")
        await asyncio.sleep(0.02)
