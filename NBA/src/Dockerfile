# Build: docker build -f nba/src/Dockerfile -t nba-stats-extract:latest nba/
FROM python:3.12-slim AS base

RUN groupadd -r appuser && useradd -r -g appuser appuser

WORKDIR /app

COPY src/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ .

USER appuser

ENTRYPOINT ["python", "main.py"]