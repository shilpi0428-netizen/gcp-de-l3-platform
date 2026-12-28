# orders-api — simulated upstream Orders API (Cloud Run service)
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN pip install --no-cache-dir \
    "fastapi>=0.115" "uvicorn[standard]>=0.30" "pydantic>=2.7" \
    "google-cloud-secret-manager>=2.20" "faker>=25"

COPY app ./app
COPY pytest.ini ./pytest.ini 2>/dev/null || true

# Cloud Run injects PORT (default 8080)
ENV PORT=8080
EXPOSE 8080

# Structured JSON logs go to stdout (Cloud Logging picks them up).
CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port ${PORT}"]
