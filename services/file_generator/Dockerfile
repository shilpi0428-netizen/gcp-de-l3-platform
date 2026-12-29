# file-generator — simulated file drops (Cloud Run job + Cloud Scheduler)
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN pip install --no-cache-dir \
    "google-cloud-storage>=2.16" "faker>=25"

COPY app ./app

# Cloud Run job runs the module; args come from the job definition.
ENTRYPOINT ["python", "-m", "app.generator"]
