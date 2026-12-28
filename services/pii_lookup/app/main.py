"""pii-lookup — audited support access to one customer's contact details.

Auth is IAM-based (the service requires ``roles/run.invoker``, granted only to
the support group) plus Google-signed ID token verification.  Every attempt —
success or denial — writes an audit record to ``audit.pii_access``: who, when,
which customer, outcome.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime, timezone

from fastapi import FastAPI, Header, HTTPException, Request

log = logging.getLogger("pii-lookup")


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(
        logging.Formatter(
            '{"severity":"%(levelname)s","logger":"pii-lookup","message":"%(message)s"}'
        )
    )
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(logging.INFO)


@dataclass
class CallerIdentity:
    email: str
    subject: str

    def in_group(self, group: set[str]) -> bool:
        return self.email.lower() in {g.lower() for g in group}


class TokenVerifier:
    """Verifies the Google-signed ID token attached by the caller."""

    def verify(self, token: str, audience: str) -> CallerIdentity:
        from google.auth.transport import requests as google_requests
        from google.oauth2 import id_token

        claims = id_token.verify_oauth2_token(
            token, google_requests.Request(), audience=audience
        )
        return CallerIdentity(
            email=claims.get("email", ""), subject=claims.get("sub", "")
        )


class AuditRepository:
    """Appends one row per lookup to ``audit.pii_access``."""

    def __init__(self, project_id: str):
        self.project_id = project_id
        self._client = None

    def _bq(self):
        if self._client is None:
            from google.cloud import bigquery

            self._client = bigquery.Client(project=self.project_id)
        return self._client

    def write(self, record: dict) -> None:
        errors = self._bq().insert_rows_json(
            f"{self.project_id}.ops_audit.pii_access",
            [
                {
                    "logged_at": record["logged_at"],
                    "caller_email": record["caller_email"],
                    "caller_subject": record["caller_subject"],
                    "customer_id": record["customer_id"],
                    "outcome": record["outcome"],
                    "reason": record.get("reason", ""),
                    "request_id": record.get("request_id", ""),
                }
            ],
        )
        if errors:
            log.error("audit_write_failed: %s", errors)


class PiiVaultRepository:
    """Reads contact details for a single customer from ``pii_vault.customer_pii``."""

    def __init__(self, project_id: str):
        self.project_id = project_id
        self._client = None

    def _bq(self):
        if self._client is None:
            from google.cloud import bigquery

            self._client = bigquery.Client(project=self.project_id)
        return self._client

    def get_contact(self, customer_id: str) -> dict | None:
        from google.cloud import bigquery

        query = f"""
            SELECT customer_id, name, email, phone, address
            FROM `{self.project_id}.pii_vault.customer_pii`
            WHERE customer_id = @customer_id AND deleted_at IS NULL
            LIMIT 1
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("customer_id", "STRING", customer_id)
            ]
        )
        rows = list(self._bq().query(query, job_config=job_config).result())
        return dict(rows[0]) if rows else None


def create_app(verifier=None, audit=None, vault=None, support_emails=None) -> FastAPI:
    _configure_logging()
    app = FastAPI(title="pii-lookup", version="1.0.0")
    project_id = os.environ.get("PROJECT_ID", "local-project")
    support_group = set(
        support_emails
        if support_emails is not None
        else [
            e.strip().lower()
            for e in os.environ.get("SUPPORT_GROUP_EMAILS", "").split(",")
            if e.strip()
        ]
    )
    audience = os.environ.get("PII_LOOKUP_AUDIENCE", "")
    verifier = verifier or TokenVerifier()
    audit = audit or AuditRepository(project_id)
    vault = vault or PiiVaultRepository(project_id)

    def _caller(authorization: str | None) -> CallerIdentity:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="missing identity token")
        token = authorization.split(" ", 1)[1].strip()
        try:
            identity = verifier.verify(token, audience or "pii-lookup")
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(
                status_code=401, detail=f"invalid identity token: {exc}"
            )
        if not identity.in_group(support_group):
            raise HTTPException(
                status_code=403, detail="caller is not in the support group"
            )
        return identity

    def _audit(
        identity, customer_id: str, outcome: str, reason: str, request_id: str
    ) -> None:
        audit.write(
            {
                "logged_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "caller_email": identity.email if identity else "anonymous",
                "caller_subject": identity.subject if identity else "",
                "customer_id": customer_id,
                "outcome": outcome,
                "reason": reason,
                "request_id": request_id,
            }
        )

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/v1/customers/{customer_id}/contact")
    def get_contact(
        customer_id: str,
        request: Request,
        authorization: str | None = Header(default=None),
    ) -> dict:
        request_id = request.headers.get("x-request-id", "")
        try:
            identity = _caller(authorization)
        except HTTPException as exc:
            _audit(None, customer_id, "DENIED", str(exc.detail), request_id)
            raise
        try:
            contact = vault.get_contact(customer_id)
        except Exception as exc:  # noqa: BLE001
            _audit(identity, customer_id, "ERROR", str(exc), request_id)
            log.exception("vault_lookup_failed")
            raise HTTPException(status_code=500, detail="lookup failed")
        if contact is None:
            _audit(identity, customer_id, "NOT_FOUND", "no active record", request_id)
            raise HTTPException(status_code=404, detail="customer not found")
        _audit(identity, customer_id, "SUCCESS", "", request_id)
        return {
            k: contact[k] for k in ("customer_id", "name", "email", "phone", "address")
        }

    return app


app = create_app()
