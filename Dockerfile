FROM python:3.12-slim

WORKDIR /app

COPY requirements-workers.txt ./
RUN python -m pip install --no-cache-dir -r requirements-workers.txt

COPY worker.py outbox_sender.py clickhouse_worker.py ./
