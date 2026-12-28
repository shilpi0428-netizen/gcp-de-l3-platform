"""Unit tests for pii-lookup: IAM-only identity, group check, audit trail."""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.main import CallerIdentity, create_app


class FakeVerifier:
    def __init__(self, mapping):
        self.mapping = mapping  # token -> CallerIdentity or Exception

    def verify(self, token, audience):
        value = self.mapping.get(token)
        if isinstance(value, Exception):
            raise value
        if value is None:
            raise ValueError("unknown token")
        return value


class FakeAudit:
    def __init__(self):
        self.records = []

    def write(self, record):
        self.records.append(record)


class FakeVault:
    def __init__(self, contacts):
        self.contacts = contacts

    def get_contact(self, customer_id):
        return self.contacts.get(customer_id)


def _client(verifier, audit, vault):
    return TestClient(
        create_app(
            verifier=verifier,
            audit=audit,
            vault=vault,
            support_emails={"support@example.com"},
        )
    )


SUPPORT = CallerIdentity(email="support@example.com", subject="sub-support")
ANALYST = CallerIdentity(email="analyst@example.com", subject="sub-analyst")
CONTACT = {
    "customer_id": "CUST-1",
    "name": "Alex Doe",
    "email": "a@x.com",
    "phone": "+1",
    "address": "1 St",
}


def test_support_caller_gets_contact_and_is_audited():
    audit = FakeAudit()
    client = _client(
        FakeVerifier({"tok-s": SUPPORT}), audit, FakeVault({"CUST-1": CONTACT})
    )
    r = client.get(
        "/v1/customers/CUST-1/contact", headers={"Authorization": "Bearer tok-s"}
    )
    assert r.status_code == 200
    assert r.json()["email"] == "a@x.com"
    assert len(audit.records) == 1
    rec = audit.records[0]
    assert rec["caller_email"] == "support@example.com"
    assert rec["customer_id"] == "CUST-1"
    assert rec["outcome"] == "SUCCESS"


def test_analyst_is_denied_and_denial_is_audited():
    audit = FakeAudit()
    client = _client(
        FakeVerifier({"tok-a": ANALYST}), audit, FakeVault({"CUST-1": CONTACT})
    )
    r = client.get(
        "/v1/customers/CUST-1/contact", headers={"Authorization": "Bearer tok-a"}
    )
    assert r.status_code == 403
    assert audit.records[0]["outcome"] == "DENIED"


def test_missing_token_is_401_and_audited():
    audit = FakeAudit()
    client = _client(FakeVerifier({}), audit, FakeVault({}))
    r = client.get("/v1/customers/CUST-1/contact")
    assert r.status_code == 401
    assert audit.records[0]["outcome"] == "DENIED"


def test_invalid_token_is_401():
    audit = FakeAudit()
    client = _client(FakeVerifier({"bad": ValueError("expired")}), audit, FakeVault({}))
    r = client.get(
        "/v1/customers/CUST-1/contact", headers={"Authorization": "Bearer bad"}
    )
    assert r.status_code == 401


def test_unknown_customer_is_404_and_audited():
    audit = FakeAudit()
    client = _client(FakeVerifier({"tok-s": SUPPORT}), audit, FakeVault({}))
    r = client.get(
        "/v1/customers/CUST-9/contact", headers={"Authorization": "Bearer tok-s"}
    )
    assert r.status_code == 404
    assert audit.records[0]["outcome"] == "NOT_FOUND"
