# Host-agnostic multi-stage container image for tg-cadence.
# Runtime topology, secrets, and bind mounts are owned by the deployment repo.

FROM python:3.12-slim-bookworm AS builder

WORKDIR /build

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir .


FROM python:3.12-slim-bookworm AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH" \
    MCP_HOST="0.0.0.0" \
    MCP_PORT="8765"

COPY --from=builder /opt/venv /opt/venv

RUN groupadd --gid 10001 tg-cadence \
    && useradd --uid 10001 --gid 10001 --home-dir /app --shell /usr/sbin/nologin tg-cadence \
    && mkdir -p /app/data \
    && chown -R 10001:10001 /app

# Verify package import and SQLite FTS5 trigram tokenizer availability at build time.
RUN python -c "import sqlite3, tg_cadence; c = sqlite3.connect(':memory:'); c.execute('CREATE VIRTUAL TABLE t USING fts5(x, tokenize=trigram)'); c.close(); print(f'tg-cadence {tg_cadence.__version__} (SQLite {sqlite3.sqlite_version})')"

WORKDIR /app
USER 10001:10001

EXPOSE 8765

ENTRYPOINT ["tg-cadence"]
CMD ["serve"]
