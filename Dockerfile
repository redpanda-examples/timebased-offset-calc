# syntax=docker/dockerfile:1

# --- build: wheels for the exporter and its dependencies (incl. the kafka extra) ---
FROM python:3.12-slim AS build
WORKDIR /src
COPY pyproject.toml LICENSE ./
COPY timelag ./timelag
RUN pip wheel --no-cache-dir --wheel-dir /wheels '.[kafka]'

# --- runtime -------------------------------------------------------------------------
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN useradd --system --uid 10001 --user-group --no-create-home \
        --shell /usr/sbin/nologin timelag
COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir --no-index /wheels/*.whl && rm -rf /wheels
COPY config.example.yaml /etc/timelag/config.example.yaml
COPY LICENSE /usr/share/doc/timelag/LICENSE

# Numeric UID so Kubernetes `runAsNonRoot: true` can verify it.
USER 10001:10001
EXPOSE 9308

# 200 only if a collection cycle succeeded within the last 3 sample intervals.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD ["python", "-c", "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ.get('TIMELAG_LISTEN_PORT', '9308') + '/healthz', timeout=3)"]

# No config file by default: defaults + TIMELAG_* env vars apply.
# Mount one and pass `--config /etc/timelag/config.yaml` to use a file.
ENTRYPOINT ["python", "-m", "timelag"]
