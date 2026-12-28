"""orders-api — simulated upstream Orders API (Cloud Run service)."""

from __future__ import annotations

import json
import logging
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from .chaos import ChaosEngine
from .config import Settings, get_settings
from .store import OrderStore, parse_ts

log = logging.getLogger("orders-api")


def _configure_logging() -> None:
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not root.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        root.addHandler(handler)


class JsonFormatter(logging.Formatter):
    """Minimal structured JSON log formatter."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "severity": record.levelname,
            "message": record.getMessage(),
            "logger": record.name,
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        for attr in ("run_id", "request_id", "status", "page_token", "rows"):
            value = getattr(record, attr, None)
            if value is not None:
                payload[attr] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def _resolve_token(settings: Settings) -> str:
    if settings.secret_resource:
        try:
            from google.cloud import secretmanager

            client = secretmanager.SecretManagerServiceClient()
            response = client.access_secret_version(
                name=f"{settings.secret_resource}/versions/latest"
            )
            return response.payload.data.decode("utf-8").strip()
        except Exception:  # pragma: no cover - depends on live GCP
            log.exception("secret_manager_lookup_failed; falling back to env token")
    return settings.auth_token


class AppState:
    def __init__(self) -> None:
        self.settings = get_settings()
        self.store = OrderStore(
            dataset_path=self.settings.dataset_path or None,
            dataset_bucket=self.settings.dataset_bucket or None,
        )
        self.chaos = ChaosEngine(self.settings.chaos)
        self.token = _resolve_token(self.settings)
        self._stop = threading.Event()
        self._mutator: threading.Thread | None = None

    def start_mutator(self) -> None:
        if self.settings.mutation_interval_seconds <= 0:
            return
        self._mutator = threading.Thread(target=self._mutate_loop, daemon=True)
        self._mutator.start()

    def stop_mutator(self) -> None:
        self._stop.set()
        if self._mutator is not None:
            self._mutator.join(timeout=5)

    def _mutate_loop(self) -> None:
        while not self._stop.wait(self.settings.mutation_interval_seconds):
            try:
                changed = self.store.mutate_batch(self.settings.mutation_batch_size)
                created = self.store.create_batch(self.settings.create_batch_size)
                log.info(
                    "background_mutation",
                    extra={
                        "run_id": "mutator",
                        "rows": changed,
                        "created_count": created,
                    },
                )
            except Exception:  # pragma: no cover - defensive
                log.exception("background_mutation_failed")


def create_app(state: AppState | None = None) -> FastAPI:
    _configure_logging()
    app_state = state or AppState()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app_state.store.load()
        app_state.start_mutator()
        log.info("orders_api_started", extra={"status": "started"})
        try:
            yield
        finally:
            app_state.stop_mutator()

    app = FastAPI(title="orders-api", version="1.0.0", lifespan=lifespan)
    app.state = app_state

    def _auth(authorization: str | None) -> str:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="missing bearer token")
        token = authorization.split(" ", 1)[1].strip()
        if token != app_state.token:
            raise HTTPException(status_code=401, detail="invalid token")
        return token

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok", "orders": app_state.store.count()}

    @app.get("/v1/orders")
    def get_orders(
        request: Request,
        authorization: str | None = Header(default=None),
        updated_after: str = Query(
            ..., description="ISO-8601 UTC lower bound (inclusive)"
        ),
        updated_before: str = Query(
            ..., description="ISO-8601 UTC upper bound (inclusive)"
        ),
        page_size: int = Query(500, ge=1, le=5000),
        page_token: str | None = Query(None),
    ) -> JSONResponse:
        token = _auth(authorization)
        try:
            after = parse_ts(updated_after)
            before = parse_ts(updated_before)
        except ValueError:
            raise HTTPException(status_code=400, detail="invalid timestamp")
        if before <= after:
            raise HTTPException(
                status_code=400, detail="updated_before must be after updated_after"
            )

        request_id = request.headers.get(
            "x-request-id", f"req-{int(time.time() * 1000)}"
        )
        decision = app_state.chaos.decide(token, page_token)
        if decision.status == 429:
            log.warning(
                "rate_limited",
                extra={
                    "request_id": request_id,
                    "status": 429,
                    "page_token": page_token,
                },
            )
            return JSONResponse(
                status_code=429,
                content={"error": "rate_limited", "message": "too many requests"},
                headers={"Retry-After": str(decision.retry_after or 1)},
            )
        if decision.status in (500, 503):
            log.error(
                "injected_5xx",
                extra={"request_id": request_id, "status": decision.status},
            )
            return JSONResponse(
                status_code=decision.status,
                content={"error": "server_error", "message": "injected failure"},
            )
        if decision.delay_seconds > 0:
            time.sleep(decision.delay_seconds)

        orders, next_token = app_state.store.query(
            after, before, order_id_after=page_token, limit=page_size
        )

        # Duplicate overlap: repeat the last record of the *previous* page at
        # the head of this page (the caller deduplicates by order_id).
        if decision.duplicate_overlap and page_token and orders:
            previous = app_state.store.previous_before(page_token)
            if previous is not None:
                orders = [previous, *orders]

        body = {
            "data": [order.as_row() for order in orders],
            "next_page_token": next_token,
        }
        log.info(
            "orders_page",
            extra={
                "request_id": request_id,
                "status": 200,
                "page_token": page_token,
                "rows": len(orders),
            },
        )
        return JSONResponse(status_code=200, content=body)

    return app


app = create_app()
