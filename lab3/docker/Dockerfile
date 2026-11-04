FROM python:3.11-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends gcc libev-dev \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir cassandra-driver==3.29.2 matplotlib==3.9.2

ENV PYTHONUNBUFFERED=1
