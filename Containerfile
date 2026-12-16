# polybot: the bot and its web console in one container.
#   podman build --format docker -t localhost/polymarket-bot:latest -f Containerfile .
# (--format docker keeps the HEALTHCHECK, which the OCI format drops.)

FROM docker.io/library/python:3.12-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.5 /uv /uvx /bin/
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

FROM docker.io/library/python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl tar gzip \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 1000 --user-group --home-dir /app/data/home --no-create-home --shell /usr/sbin/nologin polybot \
 && install -d -m 0700 -o 1000 -g 1000 /app/data /app/data/home
COPY --from=build /app/.venv /app/.venv
# Settings come from /app/.env (mounted read-only) and the environment; these fix the
# in-container address and paths. TRADING_MODE is deliberately not set here.
ENV HOME=/app/data/home \
    PATH="/app/.venv/bin:/app/data/home/.local/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    PORT=8080 \
    DATA_DIR=/app/data
WORKDIR /app
USER 1000:1000
VOLUME ["/app/data"]
EXPOSE 8080
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD ["python", "-c", "import sys, urllib.request; sys.exit(urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=4).status != 200)"]
CMD ["polybot", "run"]
