FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir marimo==0.25.1 altair==6.3.0 pandas==3.1.2 "psycopg[binary]==3.3.11" confluent-kafka==2.16.2
WORKDIR /app
