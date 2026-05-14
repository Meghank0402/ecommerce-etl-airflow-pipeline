# syntax=docker/dockerfile:1.6
# ---------------------------------------------------------------------------
# Custom Airflow image — pre-installs project dependencies so the dev stack
# starts faster and remains reproducible across machines.
# ---------------------------------------------------------------------------
FROM apache/airflow:2.8.1-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        libpq-dev \
        curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

COPY --chown=airflow:root requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

ENV PYTHONPATH=/opt/airflow:/opt/airflow/src:/opt/airflow/plugins
