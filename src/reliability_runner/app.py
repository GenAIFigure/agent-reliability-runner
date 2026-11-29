"""HTTP API of the runner.

Endpoints:

- POST /runs: submit a run spec (202 RunCreated; 422 when invalid; 429 when
  RUNNER_MAX_QUEUED_RUNS runs already wait, checked before the spec's
  patterns and schemas are compiled). A client that disconnects before the
  run is stored gets no run, and its queue slot is free again at once.
- GET /runs?limit=50: the newest runs, newest first (RunSummary list).
- GET /runs/{id}: status and live score (RunView).
- GET /runs/{id}/trials: the recorded trials in case order, then trial order.
- GET /runs/{id}/junit.xml?layout=cases|trials: JUnit report of a finished
  run (409 until then).
- POST /runs/{id}/cancel: cancel a queued or running run (202 RunView; 409 when finished).
- POST /score: score an imported success matrix (ScoreResult; 422 on a bad matrix).
- GET /health: liveness, never needs a token.

Trial details and the run error are redacted again with the current
RUNNER_SECRET_* values each time they are returned (trials, run view,
JUnit), so rows stored by an earlier release are covered too.

Requests pass three checks before any body is read, in this order:

1. Host: the Host header must be in RUNNER_ALLOWED_HOSTS ("*" accepts any)
   or the answer is 400. This blocks DNS rebinding against a local server.
2. Auth: when RUNNER_API_TOKEN is set, every endpoint except /health and the
   OpenAPI pages (they hold no run data) needs "Authorization: Bearer
   <token>", or the answer is 401. Without a token the app refuses to start
   unless RUNNER_ALLOW_ANONYMOUS is true.
3. Size: request bodies are limited to RUNNER_MAX_REQUEST_BYTES (413).

An unexpected error answers 500 with {"detail": "internal error"}.

Start it with ``uvicorn reliability_runner.app:create_app --factory``.
"""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    MutableMapping,
    Sequence,
)
from contextlib import asynccontextmanager
from typing import Annotated, Any

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response

from reliability_runner import __version__
from reliability_runner.config import ConfigError, Settings
from reliability_runner.evalpool import EvalPool
from reliability_runner.matrix import score_request
from reliability_runner.models import (
    RunCreated,
    RunSpec,
    RunSummary,
    RunView,
    ScoreRequest,
    ScoreResult,
    TrialView,
)
from reliability_runner.netguard import make_client
from reliability_runner.runner import (
    JunitLayout,
    NotTerminalError,
    QueueFullError,
    RunManager,
    SpecRejectedError,
    SpecStorageError,
    TerminalError,
    validate_for_submit,
)
from reliability_runner.store import Store, StoreLockedError

__all__ = [
    "AuthMiddleware",
    "BodyLimitMiddleware",
    "HostCheckMiddleware",
    "check_anonymous",
    "create_app",
]

log = logging.getLogger("reliability_runner")

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]


# --- request body limit -------------------------------------------------------------


class BodyLimitMiddleware:
    """Reject request bodies larger than ``max_bytes`` with 413.

    A declared Content-Length is checked before anything is read; the server
    enforces that framing. A body without one (chunked) is read up to the
    limit and refused once it passes it; an accepted body is then replayed to
    the application, so at most ``max_bytes`` are held in memory.
    """

    def __init__(self, app: ASGIApp, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        declared: str | None = None
        for name, value in scope.get("headers", []):
            if name == b"content-length":
                declared = value.decode("latin-1")
        if declared is not None:
            if not declared.strip().isdigit():
                await _plain(send, 400, "invalid Content-Length")
                return
            if int(declared) > self.max_bytes:
                await _plain(send, 413, self._message())
                return
            await self.app(scope, receive, send)
            return

        # No Content-Length (chunked or none): count while reading.
        chunks: list[bytes] = []
        size = 0
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            body = message.get("body", b"")
            size += len(body)
            if size > self.max_bytes:
                await _plain(send, 413, self._message())
                return
            chunks.append(body)
            if not message.get("more_body", False):
                break

        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": b"".join(chunks), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)

    def _message(self) -> str:
        return f"request body larger than {self.max_bytes} bytes"


async def _plain(
    send: Send, status: int, detail: str, extra: Sequence[tuple[bytes, bytes]] = ()
) -> None:
    body = json.dumps({"detail": detail}, separators=(",", ":")).encode()
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
                (b"connection", b"close"),
                *extra,
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})


def _header(scope: Scope, name: bytes) -> str | None:
    for key, value in scope.get("headers", []):
        if key == name:
            text: str = value.decode("latin-1")
            return text
    return None


# --- host check -------------------------------------------------------------------------


def host_of(value: str | None) -> str | None:
    """Host part of a Host header, lower case, without port or IPv6 brackets.

    None when the header is missing or malformed.
    """
    if value is None:
        return None
    value = value.strip().lower()
    if value.startswith("["):
        end = value.find("]")
        if end < 0:
            return None
        host, rest = value[1:end], value[end + 1 :]
        if rest and not (rest.startswith(":") and rest[1:].isdigit()):
            return None
        return host or None
    host, sep, port = value.rpartition(":")
    if not sep:
        host = value
    elif not port.isdigit() or ":" in host:
        return None
    host = host.rstrip(".")
    allowed = set("abcdefghijklmnopqrstuvwxyz0123456789.-_")
    if not host or not set(host) <= allowed:
        return None
    return host


class HostCheckMiddleware:
    """Answer 400 unless the Host header names one of ``allowed_hosts``.

    The port is ignored; "*" in ``allowed_hosts`` turns the check off.
    """

    def __init__(self, app: ASGIApp, allowed_hosts: Sequence[str]) -> None:
        self.app = app
        cleaned = {item.strip().lower().strip("[]").rstrip(".") for item in allowed_hosts}
        self.allow_any = "*" in cleaned
        self.allowed = frozenset(cleaned - {"*", ""})

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.allow_any or scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        host = host_of(_header(scope, b"host"))
        if host is None or host not in self.allowed:
            await _plain(send, 400, "invalid host header (see RUNNER_ALLOWED_HOSTS)")
            return
        await self.app(scope, receive, send)


# --- auth -------------------------------------------------------------------------------


class AuthMiddleware:
    """Require "Authorization: Bearer <token>" on every path except ``open_paths``.

    Runs before the body is read or parsed, so an unauthenticated request
    gets 401 whatever its body holds. ``token`` None turns the check off.
    """

    def __init__(self, app: ASGIApp, token: str | None, open_paths: frozenset[str]) -> None:
        self.app = app
        self.expected = None if token is None else token.encode("utf-8")
        self.open_paths = open_paths

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.expected is None or scope["type"] != "http" or scope["path"] in self.open_paths:
            await self.app(scope, receive, send)
            return
        scheme, _, token = (_header(scope, b"authorization") or "").partition(" ")
        given = token.strip().encode("latin-1")
        if scheme.lower() != "bearer" or not hmac.compare_digest(given, self.expected):
            await _plain(
                send,
                401,
                "missing or invalid bearer token",
                [(b"www-authenticate", b"Bearer")],
            )
            return
        await self.app(scope, receive, send)


# --- client disconnect ------------------------------------------------------------------


class _ClientGone(Exception):
    """The client closed its connection before the run was created."""


async def _until_disconnect(receive: Receive) -> bool:
    """True once the client has closed its connection; False when receive() fails.

    Only for a request whose body has been read: from then on an ASGI server
    answers receive() with "http.disconnect" alone, when the client goes or
    the response is complete. Under Uvicorn the waiting receive() is also
    what makes the server read the socket again and notice the close.
    """
    try:
        while (await receive())["type"] != "http.disconnect":
            pass
    except Exception:
        return False
    return True


async def _unless_disconnected[T](receive: Receive, work: Coroutine[Any, Any, T]) -> T:
    """Await ``work``; cancel it and raise _ClientGone when the client goes first.

    Starlette does not cancel a handler whose client disconnects, so the
    receive channel is watched in a second task while ``work`` runs in its
    own. Neither task outlives this call, also when the request is cancelled.
    """
    job = asyncio.create_task(work)
    watch = asyncio.create_task(_until_disconnect(receive))
    try:
        await asyncio.wait({job, watch}, return_when=asyncio.FIRST_COMPLETED)
        if watch.done() and not watch.result():
            await asyncio.wait({job})  # receive() failed: nothing left to watch
    finally:
        job.cancel()
        watch.cancel()
        await asyncio.wait({job, watch})
    if not watch.cancelled() and watch.result():
        if not job.cancelled():
            job.exception()  # retrieved: the outcome of the work no longer matters
        raise _ClientGone
    return job.result()


# --- helpers ---------------------------------------------------------------------------


def _validation_detail(errors: Sequence[Any]) -> str:
    parts = []
    for error in errors[:5]:
        location = ".".join(str(item) for item in error.get("loc", ()) if item != "body")
        message = str(error.get("msg", "invalid"))
        parts.append(f"{location}: {message}" if location else message)
    more = len(errors) - len(parts)
    if more > 0:
        parts.append(f"and {more} more")
    return "; ".join(parts) or "invalid request"


def check_anonymous(settings: Settings) -> None:
    """Raise ConfigError when the server would run without a token by accident."""
    if settings.api_token is None and not settings.allow_anonymous:
        raise ConfigError(
            "RUNNER_API_TOKEN is not set: set a token of at least 16 characters, or set "
            "RUNNER_ALLOW_ANONYMOUS=true to run without one (local use only)"
        )


def _configure_logging() -> None:
    # httpx logs every outbound request URL at INFO; trial traffic stays out
    # of the log.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    # uvicorn configures its own loggers only. Give the runner's logger a
    # handler when nothing else has, so run events reach the container log.
    if log.handlers or logging.getLogger().handlers:
        return
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    log.addHandler(handler)
    log.setLevel(logging.INFO)


# --- application ---------------------------------------------------------------------


def create_app(
    settings: Settings | None = None,
    *,
    client_factory: Callable[[Settings], httpx.AsyncClient] | None = None,
) -> FastAPI:
    """Build the API. Settings come from the environment unless given.

    Raises ConfigError when RUNNER_API_TOKEN is unset and
    RUNNER_ALLOW_ANONYMOUS is not true. ``client_factory`` builds the
    outbound client; it defaults to netguard.make_client and exists for tests.
    """
    settings = Settings.from_env() if settings is None else settings
    check_anonymous(settings)
    make = make_client if client_factory is None else client_factory
    _configure_logging()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if settings.api_token is None:
            log.warning(
                "RUNNER_API_TOKEN is not set: every endpoint is open to anyone who can reach "
                "this server (RUNNER_ALLOW_ANONYMOUS)"
            )
        store = Store(settings.db_path)
        try:
            recovered = await asyncio.to_thread(store.open)
        except StoreLockedError as exc:
            log.error("%s", exc)
            raise
        if recovered:
            log.warning("marked %d interrupted runs as failed", recovered)
        try:
            pool = EvalPool.from_settings(settings)
            await pool.start()
        except BaseException:
            store.close()
            raise
        client = make(settings)
        manager = RunManager(settings, store, client, pool)
        app.state.manager = manager
        app.state.pool = pool
        try:
            yield
        finally:
            await manager.shutdown()
            await client.aclose()
            await pool.close()
            store.close()

    app = FastAPI(
        title="Agent reliability runner",
        version=__version__,
        summary="Run an agent task n times and report pass@k and pass^k.",
        lifespan=lifespan,
    )
    open_paths = frozenset(
        path
        for path in (
            "/health",
            app.openapi_url,
            app.docs_url,
            app.redoc_url,
            app.swagger_ui_oauth2_redirect_url,
        )
        if path
    )
    # The last one added runs first: host check, then auth, then the size limit.
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_request_bytes)
    app.add_middleware(AuthMiddleware, token=settings.api_token, open_paths=open_paths)
    app.add_middleware(HostCheckMiddleware, allowed_hosts=settings.allowed_hosts)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        # The default handler echoes the submitted input; this one gives the
        # location and message of each problem only.
        return JSONResponse(status_code=422, content={"detail": _validation_detail(exc.errors())})

    @app.exception_handler(Exception)
    async def internal_error(request: Request, exc: Exception) -> JSONResponse:
        # Never a traceback or exception text in the answer; the server logs it.
        log.error("unhandled %s on %s %s", type(exc).__name__, request.method, request.url.path)
        return JSONResponse(status_code=500, content={"detail": "internal error"})

    def manager_of(request: Request) -> RunManager:
        manager: RunManager = request.app.state.manager
        return manager

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    queue_full = "the run queue is full (RUNNER_MAX_QUEUED_RUNS); try again later"

    @app.post("/runs", status_code=202)
    async def submit_run(spec: RunSpec, request: Request) -> RunCreated:
        manager = manager_of(request)
        # The queue slot comes first: a full queue answers 429 before the
        # spec's patterns and schemas are compiled in the evaluation pool.
        try:
            reservation = manager.reserve()
        except QueueFullError:
            raise HTTPException(429, queue_full) from None
        try:
            try:
                # A client that disconnects during validation ends it there.
                await _unless_disconnected(
                    request.receive,
                    validate_for_submit(spec, settings, request.app.state.pool),
                )
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None
            # Checked once more with no await between this check and the start
            # of the store write in submit: a client the server already saw go
            # gets no run. One that goes later has its run created and queued.
            if await request.is_disconnected():
                raise _ClientGone
            try:
                return await manager.submit(spec, reservation)
            except (SpecRejectedError, SpecStorageError) as exc:
                # The body was validated with the admission rule already, so
                # SpecRejectedError is not expected here; it answers 422 anyway.
                raise HTTPException(422, str(exc)) from None
            except QueueFullError:
                raise HTTPException(429, queue_full) from None
        except _ClientGone:
            log.info("run submission dropped: the client disconnected before the run was created")
            # Nobody reads this answer; 499 is the usual "client closed request" code.
            raise HTTPException(499, "client closed the request") from None
        finally:
            # Gives the slot back on a rejection or a cancelled request; does
            # nothing once the run is queued.
            reservation.release()

    @app.get("/runs")
    async def list_runs(
        request: Request, limit: Annotated[int, Query(ge=1, le=500)] = 50
    ) -> list[RunSummary]:
        return await manager_of(request).list_runs(limit)

    @app.get("/runs/{run_id}")
    async def get_run(run_id: str, request: Request) -> RunView:
        view = await manager_of(request).view(run_id)
        if view is None:
            raise HTTPException(404, "run not found")
        return view

    @app.get("/runs/{run_id}/trials")
    async def get_trials(run_id: str, request: Request) -> list[TrialView]:
        trials = await manager_of(request).trials(run_id)
        if trials is None:
            raise HTTPException(404, "run not found")
        return trials

    @app.get(
        "/runs/{run_id}/junit.xml",
        response_class=Response,
        responses={200: {"content": {"application/xml": {}}}},
    )
    async def get_junit(run_id: str, request: Request, layout: JunitLayout = "cases") -> Response:
        try:
            data = await manager_of(request).junit(run_id, layout)
        except NotTerminalError:
            raise HTTPException(409, "the run has not finished yet") from None
        if data is None:
            raise HTTPException(404, "run not found")
        return Response(content=data, media_type="application/xml")

    @app.post("/runs/{run_id}/cancel", status_code=202)
    async def cancel_run(run_id: str, request: Request) -> RunView:
        try:
            view = await manager_of(request).cancel(run_id)
        except TerminalError:
            raise HTTPException(409, "the run has already finished") from None
        if view is None:
            raise HTTPException(404, "run not found")
        return view

    @app.post("/score")
    async def score(req: ScoreRequest) -> ScoreResult:
        try:
            return await asyncio.to_thread(score_request, req)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None

    return app
