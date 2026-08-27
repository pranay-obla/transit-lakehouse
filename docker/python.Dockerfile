# Slim runtime for the producer, the static-GTFS loader, quality checks,
# orchestration and the dashboard. No JVM needed.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY requirements/app.txt /tmp/requirements-app.txt
RUN pip install --no-cache-dir -r /tmp/requirements-app.txt

RUN mkdir -p /opt/gtfs_cache && chmod 777 /opt/gtfs_cache
ENV PYTHONPATH=/opt/app
WORKDIR /opt/app
