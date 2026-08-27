# dbt + Soda, both pointed at Trino.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 \
    DBT_PROFILES_DIR=/opt/app/dbt

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates git \
 && rm -rf /var/lib/apt/lists/*

COPY requirements/transform.txt /tmp/requirements-transform.txt
RUN pip install --no-cache-dir -r /tmp/requirements-transform.txt

ENV PYTHONPATH=/opt/app
WORKDIR /opt/app/dbt
