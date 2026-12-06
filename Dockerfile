# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

FROM python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.0@sha256:cdc6093146eb3ff6a40107b38f008b789e050e77ad87865e381d9917da55a168 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
# The project build uses hatchling and its dependencies at the exact versions in
# pyproject.toml ([tool.uv] build-constraint-dependencies, recorded in uv.lock).
RUN uv sync --frozen --no-dev --no-editable

FROM python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e
# The pinned base can lag Debian security fixes, so the build applies them here. The
# trade-off: two builds at different times are no longer identical, because each takes
# the Debian packages current at its build time. Only the runtime stage needs this; the
# build stage contributes nothing but /app/.venv.
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd --gid 10001 runner \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin runner \
    && mkdir /data \
    && chown 10001:10001 /data
COPY --from=build /app/.venv /app/.venv
# The example specs, so the quickstart can run the CLI inside the container.
COPY examples /app/examples
WORKDIR /app
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    RUNNER_DB_PATH=/data/runner.db \
    RUNNER_ALLOW_COMMAND_TARGETS=false
USER 10001
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=3).status == 200 else 1)"]
# The server refuses to start without RUNNER_API_TOKEN (16+ characters) unless
# RUNNER_ALLOW_ANONYMOUS=true. The Host header must be in RUNNER_ALLOWED_HOSTS
# (default localhost, 127.0.0.1, ::1). Evaluation workers need no writable path.
CMD ["uvicorn", "reliability_runner.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080", "--no-server-header"]
