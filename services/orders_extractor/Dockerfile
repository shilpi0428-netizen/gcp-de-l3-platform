# orders-extractor — resilient API extractor (Cloud Run job, triggered by Airflow)
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN pip install --no-cache-dir \
    "httpx>=0.27" "google-cloud-storage>=2.16" "google-cloud-secret-manager>=2.20" \
    "google-auth>=2.35"

COPY app ./app

ENTRYPOINT ["python", "-m", "app.main"]
