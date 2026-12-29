"""Resilient incremental orders extraction (brief §4.1).

* window derived from the Airflow logical date
* bounded retries with backoff + jitter, Retry-After honoured
* client-side rate limiter so parallel backfills never exceed the API limit
* atomic publish (``_MANIFEST`` + ``_SUCCESS`` only after *every* page)
* content-addressed pages + checkpointed cursor -> kill/rerun is identical to
  a clean run (no duplicates, no gaps)
* dedupe by ``order_id`` keeping the latest ``updated_at``
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import httpx

from .config import ExtractorConfig, fmt_ts, logical_window
from .gcs import GcsObjectStore, GcsTokenBucket, LocalObjectStore, ObjectStore
from .resilience import RetryPolicy, RetryableError, TokenBucket, call_with_retry

log = logging.getLogger("orders-extractor")


def run_id_for(api: str, window_start: datetime, window_end: datetime) -> str:
    """Deterministic run id for a source window (a rerun == the same run)."""
    raw = f"{api}|{fmt_ts(window_start)}|{fmt_ts(window_end)}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def safe_token_name(token: str | None) -> str:
    if not token:
        return "page-000000"
    return "page-" + hashlib.sha256(token.encode("utf-8")).hexdigest()[:24]


def dedupe_orders(orders: list[dict]) -> list[dict]:
    """Deduplicate by ``order_id`` keeping the latest ``updated_at``."""
    best: dict[str, dict] = {}
    for order in orders:
        oid = order["order_id"]
        current = best.get(oid)
        if current is None or order.get("updated_at", "") >= current.get(
            "updated_at", ""
        ):
            best[oid] = order
    return [best[k] for k in sorted(best)]


@dataclass
class RunResult:
    run_id: str
    status: str  # SUCCESS | FAILED
    pages: int
    records: int
    duplicates_removed: int
    manifest_uri: str
    manifest_checksum: str
    resumed_from: str | None = None
    error: str | None = None
    retries: int = 0
    extra: dict[str, Any] = field(default_factory=dict)


class OrdersExtractor:
    def __init__(
        self,
        cfg: ExtractorConfig,
        store: ObjectStore | None = None,
        state_store: ObjectStore | None = None,
        client: httpx.Client | None = None,
        sleep=time.sleep,
        rng: random.Random | None = None,
    ):
        self.cfg = cfg
        if store is None:
            store = (
                LocalObjectStore(cfg.local_root)
                if cfg.local_root
                else GcsObjectStore(cfg.project_id, cfg.raw_bucket)
            )
        if state_store is None:
            state_store = (
                LocalObjectStore(os.path.join(cfg.local_root, "state"))
                if cfg.local_root
                else GcsObjectStore(cfg.project_id, cfg.state_bucket)
            )
        self.store = store
        self.state_store = state_store
        self._client = client
        self._sleep = sleep
        self._rng = rng or random.Random()
        self._bucket = TokenBucket(
            rate=cfg.client_rate_limit_rps,
            capacity=max(1.0, cfg.client_rate_limit_rps),
            sleep=sleep,
        )

    # ------------------------------------------------------------------ helpers
    def _client_or_default(self) -> httpx.Client:
        if self._client is not None:
            return self._client
        return httpx.Client(timeout=self.cfg.request_timeout_seconds)

    def _prefix(self, run_id: str) -> str:
        return f"{self.cfg.raw_prefix.strip('/')}/{run_id}"

    def _resolve_identity_token(self) -> str:
        """Return a Google OIDC identity token for the Cloud Run gateway.

        The token audience must be the target Cloud Run service URL. This is
        used in ``X-Serverless-Authorization`` so Cloud Run IAM authenticates
        the caller while the shared API token stays in ``Authorization`` for
        the FastAPI application.
        """
        if not self.cfg.api_base_url.startswith("https://"):
            return ""
        try:
            import google.auth.transport.requests
            from google.oauth2 import id_token

            return id_token.fetch_id_token(
                google.auth.transport.requests.Request(),
                audience=self.cfg.api_base_url.rstrip("/"),
            )
        except Exception:  # pragma: no cover - locally/no metadata server
            log.debug("identity_token_unavailable", exc_info=True)
        return ""

    def _resolve_token(self) -> str:
        """Bearer token: Secret Manager in GCP, env var locally."""
        if self.cfg.api_token_secret:
            try:
                from google.cloud import secretmanager

                client = secretmanager.SecretManagerServiceClient()
                response = client.access_secret_version(
                    name=f"{self.cfg.api_token_secret}/versions/latest"
                )
                return response.payload.data.decode("utf-8").strip()
            except Exception:  # pragma: no cover - depends on live GCP
                log.exception("secret_lookup_failed; falling back to env token")
        return self.cfg.api_token

    @staticmethod
    def list_committed_runs(store: ObjectStore, raw_prefix: str) -> list[str]:
        """Run ids whose ``_SUCCESS`` marker exists (visible runs only)."""
        prefix = raw_prefix.strip("/") + "/"
        runs = {
            key[len(prefix) :].split("/", 1)[0]
            for key in store.list_prefix(prefix)
            if key.endswith("/_SUCCESS")
        }
        return sorted(runs)

    def _write_marker(
        self, prefix: str, run_id: str, records: int, checksum: str
    ) -> str:
        checksum_key = f"{prefix}/_SUCCESS"
        self.store.write_json(
            checksum_key, {"run_id": run_id, "records": records, "checksum": checksum}
        )
        return checksum_key

    # ------------------------------------------------------------------ extract
    def run(self, logical_date: datetime, window_hours: int | None = None) -> RunResult:
        hours = window_hours or self.cfg.window_hours
        start, end = logical_window(logical_date, hours)
        run_id = run_id_for(self.cfg.api_base_url, start, end)
        prefix = self._prefix(run_id)
        manifest_key = f"{prefix}/_MANIFEST.json"
        success_key = f"{prefix}/_SUCCESS"

        existing_manifest = self.store.read_json(manifest_key)
        if (
            existing_manifest is not None
            and self.store.exists(success_key)
            and self.cfg.resume
        ):
            log.info("run_already_complete", extra={"run_id": run_id})
            return RunResult(
                run_id=run_id,
                status="SUCCESS",
                pages=existing_manifest.get("pages", 0),
                records=existing_manifest.get("records", 0),
                duplicates_removed=existing_manifest.get("duplicates_removed", 0),
                manifest_uri=manifest_key,
                manifest_checksum=existing_manifest.get("checksum", ""),
            )

        state_key = f"{prefix}/_STATE.json"
        state = (
            self.state_store.read_json(state_key) if self.cfg.resume else None
        ) or {}
        page_token: str | None = state.get("page_token")
        resumed_from = state.get("last_page_token") if self.cfg.resume else None
        pages_done: int = state.get("pages_done", 0) if self.cfg.resume else 0
        page_keys: list[str] = (
            list(state.get("page_keys", [])) if self.cfg.resume else []
        )
        retries = 0

        policy = RetryPolicy(
            max_attempts=self.cfg.max_attempts,
            base_seconds=self.cfg.base_backoff_seconds,
            max_seconds=self.cfg.max_backoff_seconds,
            max_retry_after=self.cfg.max_retry_after_seconds,
            sleep=self._sleep,
            rng=self._rng,
        )
        client = self._client_or_default()
        token = self._resolve_token()
        if isinstance(self.state_store, LocalObjectStore):
            self._bucket = TokenBucket(
                rate=self.cfg.client_rate_limit_rps,
                capacity=max(1.0, self.cfg.client_rate_limit_rps),
                sleep=self._sleep,
            )
        else:
            token_key = hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]
            self._bucket = GcsTokenBucket(
                project_id=self.cfg.project_id,
                bucket_name=self.cfg.state_bucket,
                key=token_key,
                rate=self.cfg.client_rate_limit_rps,
                capacity=max(1.0, self.cfg.client_rate_limit_rps),
                sleep=self._sleep,
            )
        # In GCP the Cloud Run gateway authenticates the caller with an OIDC
        # identity token (attached identity), while the orders-api contract
        # also requires the shared API token as Authorization: Bearer <token>.
        # Send the API token in Authorization and the identity token in
        # X-Serverless-Authorization; locally both are the same env token.
        identity_token = self._resolve_identity_token()
        headers = {
            "Authorization": f"Bearer {token}",
            "X-Correlation-Id": run_id,
        }
        if identity_token:
            headers["X-Serverless-Authorization"] = f"Bearer {identity_token}"

        def on_retry(attempt: int, delay: float, error: str) -> None:
            nonlocal retries
            retries += 1
            log.warning(
                "retrying_page",
                extra={
                    "run_id": run_id,
                    "attempt": attempt,
                    "delay_s": round(delay, 3),
                    "error": error,
                },
            )

        try:
            while True:
                if self.cfg.max_pages and pages_done >= self.cfg.max_pages:
                    raise RuntimeError(
                        f"max_pages={self.cfg.max_pages} reached; run left incomplete"
                    )

                params: dict[str, Any] = {
                    "updated_after": fmt_ts(start),
                    "updated_before": fmt_ts(end),
                    "page_size": self.cfg.page_size,
                }
                if page_token:
                    params["page_token"] = page_token
                page_number = pages_done + 1

                def fetch(params=params) -> httpx.Response:
                    self._bucket.acquire()
                    return client.get(
                        f"{self.cfg.api_base_url.rstrip('/')}/v1/orders",
                        params=params,
                        headers=headers,
                    )

                response = call_with_retry(fetch, policy, on_retry=on_retry)
                if response.status_code != 200:
                    raise RuntimeError(
                        f"non-retryable HTTP {response.status_code}: {response.text[:200]}"
                    )
                payload = response.json()
                data = payload.get("data", [])
                next_token = payload.get("next_page_token")

                key = f"{prefix}/{safe_token_name(page_token)}.json"
                self.store.write_json(
                    key,
                    {
                        "run_id": run_id,
                        "page_number": page_number,
                        "page_token": page_token,
                        "next_page_token": next_token,
                        "updated_after": fmt_ts(start),
                        "updated_before": fmt_ts(end),
                        "record_count": len(data),
                        "data": data,
                    },
                )
                page_keys.append(key)
                pages_done = page_number
                self.state_store.write_json(
                    state_key,
                    {
                        "page_token": next_token,
                        "last_page_token": page_token,
                        "pages_done": pages_done,
                        "page_keys": page_keys,
                        "incomplete": True,
                    },
                )

                if (
                    self.cfg.simulate_kill_after_page
                    and pages_done >= self.cfg.simulate_kill_after_page
                ):
                    raise SystemExit(137)  # simulated SIGKILL after N pages

                if not next_token:
                    break
                page_token = next_token

            # every page succeeded -> build manifest + marker atomically.
            all_records: list[dict] = []
            for key in page_keys:
                page = self.store.read_json(key) or {}
                all_records.extend(page.get("data", []))
            deduped = dedupe_orders(all_records)
            checksum = hashlib.sha256(
                json.dumps(deduped, sort_keys=True, separators=(",", ":")).encode(
                    "utf-8"
                )
            ).hexdigest()
            manifest = {
                "run_id": run_id,
                "api": self.cfg.api_base_url,
                "updated_after": fmt_ts(start),
                "updated_before": fmt_ts(end),
                "pages": len(page_keys),
                "records": len(deduped),
                "raw_records": len(all_records),
                "duplicates_removed": len(all_records) - len(deduped),
                "checksum": f"sha256:{checksum}",
                "page_files": page_keys,
                "completed_at": datetime.now(timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
            }
            self.store.write_json(manifest_key, manifest)
            self._write_marker(prefix, run_id, len(deduped), manifest["checksum"])
            log.info(
                "extraction_complete",
                extra={
                    "run_id": run_id,
                    "pages": len(page_keys),
                    "records": len(deduped),
                },
            )
            return RunResult(
                run_id=run_id,
                status="SUCCESS",
                pages=len(page_keys),
                records=len(deduped),
                duplicates_removed=manifest["duplicates_removed"],
                manifest_uri=manifest_key,
                manifest_checksum=manifest["checksum"],
                resumed_from=resumed_from,
                retries=retries,
            )

        except SystemExit:
            raise
        except (RetryableError, RuntimeError, Exception) as exc:  # noqa: BLE001
            log.error("extraction_failed", extra={"run_id": run_id, "error": str(exc)})
            # A partial run must never be visible downstream: no _SUCCESS.
            if self.store.exists(success_key):
                self.store.delete(success_key)
            self.state_store.write_json(
                state_key,
                {
                    "page_token": page_token,
                    "last_page_token": page_token,
                    "pages_done": pages_done,
                    "page_keys": page_keys,
                    "incomplete": True,
                    "error": str(exc),
                },
            )
            return RunResult(
                run_id=run_id,
                status="FAILED",
                pages=pages_done,
                records=0,
                duplicates_removed=0,
                manifest_uri=manifest_key,
                manifest_checksum="",
                resumed_from=resumed_from,
                error=str(exc),
                retries=retries,
            )
        finally:
            if self._client is None:
                client.close()
