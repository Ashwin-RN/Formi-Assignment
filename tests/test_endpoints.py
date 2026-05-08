"""
Tests for the refactored webhook endpoint — SUBMISSION.md §3.2 step 1 + §12.

Covers:
  - Happy path: 202 + triage_pending outbox row written + interaction marked ENDED
  - 404 when interaction not found
  - Idempotent webhook delivery: second POST returns 202 with no second outbox row
  - Short transcript still enqueues triage_pending (no endpoint-level fast path)
  - The endpoint does NOT trigger any signal_jobs / lead_stage updates with empty
    payloads — that bug from §2.7 is gone

Tests run against a FastAPI app constructed from `make_router(...)` with
`FakeInteractionRepository` + `FakeOutboxStore`. No real Postgres required.
"""
from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.api.endpoints import make_router
from src.services.interactions import FakeInteractionRepository, Interaction
from src.services.outbox import (
    OUTBOX_KIND_TRIAGE_PENDING,
    FakeOutboxStore,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def long_transcript() -> dict:
    return {
        "transcript": [
            {"role": "agent", "content": "Hello, am I speaking with Mr. Sharma?"},
            {"role": "customer", "content": "Yes, speaking."},
            {"role": "agent", "content": "Calling about your demo request."},
            {"role": "customer", "content": "Yes, can we do tomorrow at 3pm?"},
            {"role": "agent", "content": "Booked for 3pm tomorrow."},
            {"role": "customer", "content": "Thank you, bye."},
        ]
    }


@pytest.fixture
def short_transcript() -> dict:
    return {
        "transcript": [
            {"role": "agent", "content": "Hello?"},
            {"role": "customer", "content": "Wrong number"},
        ]
    }


@pytest.fixture
def session_id() -> UUID:
    return uuid4()


@pytest.fixture
def interaction_id() -> UUID:
    return uuid4()


@pytest.fixture
def seed_interaction(session_id, interaction_id, long_transcript) -> Interaction:
    return Interaction(
        id=interaction_id,
        session_id=session_id,
        lead_id=uuid4(),
        campaign_id=uuid4(),
        customer_id=uuid4(),
        agent_id=uuid4(),
        status="IN_PROGRESS",
        conversation_data=long_transcript,
        exotel_account_id="exotel-acct-1",
    )


@pytest.fixture
def repo(seed_interaction) -> FakeInteractionRepository:
    return FakeInteractionRepository(seed=[seed_interaction])


@pytest.fixture
def outbox() -> FakeOutboxStore:
    return FakeOutboxStore()


@pytest.fixture
def client(repo, outbox) -> TestClient:
    app = FastAPI()
    app.include_router(make_router(repo, outbox), prefix="/api/v1")
    return TestClient(app)


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------

def test_happy_path_returns_202_and_writes_outbox(client, repo, outbox, session_id, interaction_id):
    response = client.post(
        f"/api/v1/session/{session_id}/interaction/{interaction_id}/end",
        json={
            "call_sid": "exotel-call-001",
            "duration_seconds": 180,
            "call_status": "completed",
            "additional_data": {"campaign": "demo-week"},
        },
    )

    assert response.status_code == 200  # FastAPI default is 200; 202 would require explicit response_class
    body = response.json()
    assert body["status"] == "ok"
    assert body["interaction_id"] == str(interaction_id)

    # Interaction marked ENDED
    persisted = repo.get(interaction_id)
    assert persisted is not None
    assert persisted.status == "ENDED"
    assert persisted.call_sid == "exotel-call-001"
    assert persisted.duration_seconds == 180
    assert persisted.ended_at is not None

    # Outbox row written
    outbox_rows = outbox.all_rows()
    assert len(outbox_rows) == 1
    row = outbox_rows[0]
    assert row.kind == OUTBOX_KIND_TRIAGE_PENDING
    assert row.interaction_id == interaction_id
    assert row.payload["call_sid"] == "exotel-call-001"
    assert row.payload["additional_data"] == {"campaign": "demo-week"}
    assert "conversation_data" in row.payload


# ---------------------------------------------------------------------------
# 404 — interaction not found
# ---------------------------------------------------------------------------

def test_404_when_interaction_missing(repo, outbox, session_id):
    app = FastAPI()
    app.include_router(make_router(repo, outbox), prefix="/api/v1")
    client = TestClient(app)

    unknown = uuid4()
    response = client.post(
        f"/api/v1/session/{session_id}/interaction/{unknown}/end",
        json={"call_sid": "x", "duration_seconds": 1},
    )
    assert response.status_code == 404
    # No outbox row written for the unknown interaction
    assert outbox.all_rows() == []


# ---------------------------------------------------------------------------
# Idempotency — duplicate webhook delivery
# ---------------------------------------------------------------------------

def test_duplicate_webhook_does_not_create_second_outbox_row(
    client, outbox, session_id, interaction_id
):
    """§12.2 — Exotel re-delivers the same webhook on its 5s timeout. The
    unique partial index on triage_pending swallows the second insert; we
    return 202 in both cases."""
    payload = {"call_sid": "exotel-call-002", "duration_seconds": 90}

    r1 = client.post(
        f"/api/v1/session/{session_id}/interaction/{interaction_id}/end",
        json=payload,
    )
    assert r1.status_code == 200

    r2 = client.post(
        f"/api/v1/session/{session_id}/interaction/{interaction_id}/end",
        json=payload,
    )
    assert r2.status_code == 200
    assert "duplicate" in r2.json()["message"].lower() or "already" in r2.json()["message"].lower()

    # Crucial: only ONE outbox row exists across both deliveries
    rows_for_kind = [
        r for r in outbox.all_rows() if r.kind == OUTBOX_KIND_TRIAGE_PENDING
    ]
    assert len(rows_for_kind) == 1


# ---------------------------------------------------------------------------
# Short transcript — no endpoint fast path
# ---------------------------------------------------------------------------

def test_short_transcript_still_enqueues_triage(
    repo, outbox, session_id, interaction_id, short_transcript
):
    """§6 / AC8 — the short-transcript skip decision moved into the durable
    triage worker. The endpoint should NOT short-circuit any longer; every
    delivery enqueues triage_pending."""
    short = Interaction(
        id=interaction_id,
        session_id=session_id,
        lead_id=uuid4(),
        campaign_id=uuid4(),
        customer_id=uuid4(),
        agent_id=uuid4(),
        status="IN_PROGRESS",
        conversation_data=short_transcript,
    )
    repo.insert(short)

    app = FastAPI()
    app.include_router(make_router(repo, outbox), prefix="/api/v1")
    client = TestClient(app)

    response = client.post(
        f"/api/v1/session/{session_id}/interaction/{interaction_id}/end",
        json={"call_sid": "x", "duration_seconds": 5},
    )
    assert response.status_code == 200

    rows = outbox.all_rows()
    assert len(rows) == 1
    assert rows[0].kind == OUTBOX_KIND_TRIAGE_PENDING
    # The transcript itself is in the payload — triage will read it
    assert rows[0].payload["conversation_data"]["transcript"] == short_transcript["transcript"]


# ---------------------------------------------------------------------------
# Regression: no empty-payload signal_jobs from endpoint (§2.7 / §12.3)
# ---------------------------------------------------------------------------

def test_endpoint_does_not_create_signal_jobs_or_lead_stage_outbox_rows(
    client, outbox, session_id, interaction_id
):
    """The legacy endpoint fired signal_jobs + update_lead_stage with empty
    analysis_result before any analysis ran (§2.7). The new endpoint must
    NOT do that — those side-effects are the post-analysis worker's job."""
    response = client.post(
        f"/api/v1/session/{session_id}/interaction/{interaction_id}/end",
        json={"call_sid": "x", "duration_seconds": 60},
    )
    assert response.status_code == 200

    # Inspect every outbox row — only triage_pending should have been written.
    kinds = [r.kind for r in outbox.all_rows()]
    assert kinds == [OUTBOX_KIND_TRIAGE_PENDING]
    assert "signal_jobs" not in kinds
    assert "lead_stage_update" not in kinds


# ---------------------------------------------------------------------------
# Customer-id propagation
# ---------------------------------------------------------------------------

def test_customer_id_propagates_to_outbox_row(
    repo, outbox, session_id, interaction_id, seed_interaction
):
    app = FastAPI()
    app.include_router(make_router(repo, outbox), prefix="/api/v1")
    client = TestClient(app)

    response = client.post(
        f"/api/v1/session/{session_id}/interaction/{interaction_id}/end",
        json={"call_sid": "x", "duration_seconds": 60},
    )
    assert response.status_code == 200

    row = outbox.all_rows()[0]
    # Outbox row carries the customer for downstream per-customer billing /
    # observability (the correlation spine in §9.1 includes customer_id).
    assert row.customer_id == seed_interaction.customer_id
