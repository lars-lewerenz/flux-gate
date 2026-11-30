FROM ghcr.io/astral-sh/uv:python3.15-trixie-slim AS builder

WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src ./src
RUN uv sync --frozen --no-dev

FROM python:3.15-slim-trixie

WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
COPY --from=builder /app/src /app/src
ENV PATH="/app/.venv/bin:$PATH"
ENV DUCKDB_PATH=/data/fluxgate.duckdb
EXPOSE 8080
CMD ["flux-gate"]
