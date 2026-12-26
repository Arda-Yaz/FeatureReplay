FROM ghcr.io/astral-sh/uv:0.13.15 AS uv
FROM python:3.12-slim
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV PYTHONUNBUFFERED=1 UV_LINK_MODE=copy PATH="/app/.venv/bin:$PATH"
ENV FEATURE_REPLAY_LOCKFILE=/app/uv.lock
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN uv sync --locked --no-dev
CMD ["python", "-m", "feature_replay.demo"]
