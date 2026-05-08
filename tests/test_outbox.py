"""
Tests for the outbox + drainer — SUBMISSION.md §8.

Covers:
  - enqueue happy path; uniqueness for triage_pending (§12.2 ON CONFLICT DO NOTHING)
  - claim_pending returns nothing when queue empty; honours next_attempt_at
  - drainer happy path: claim → handler → mark_completed
  - handler raises → schedule_retry with backoff; eventually dead-letter
  - dead-letter when no handler registered
  - reaper resets stuck in_progress rows (§8.5)
  - backoff: exponential with cap

Uses FakeOutboxStore — no DB required. The PostgresOutboxStore implementation
is reviewable in source but unexercised here (per the design choice in this
code phase).
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from src.services.outbox import (
    DEFAULT_BACKOFF_BASE_SECONDS,
    DEFAULT_BACKOFF_MAX_SECONDS,
    OUTBOX_KIND_SIGNAL_JOBS,
    OUTBOX_KIND_TRIAGE_PENDING,
    OUTBOX_STATUS_COMPLETED,
    OUTBOX_STATUS_FAILED,
    OUTBOX_STATUS_IN_PROGRESS,
    OUTBOX_STATUS_PENDING,
    FakeOutboxStore,
    OutboxDrainer,
    OutboxRow,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def store():
    return FakeOutboxStore()


def make_payload(**overrides):
    base = {
        "interaction_id": uuid4(),
        "customer_id": uuid4(),
        "kind": OUTBOX_KIND_SIGNAL_JOBS,
        "payload": {"hello": "world"},
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# enqueue
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_enqueue_creates_pending_row(store):
    p = make_payload()
    row = await store.enqueue(**p)
    assert row is not None
    assert row.status == OUTBOX_STATUS_PENDING
    assert row.attempts == 0
    assert row.kind == OUTBOX_KIND_SIGNAL_JOBS
    assert row.payload == {"hello": "world"}


@pytest.mark.asyncio
async def test_triage_pending_is_unique_per_interaction(store):
    """ON CONFLICT DO NOTHING — second enqueue for same interaction returns None."""
    interaction_id = uuid4()
    customer_id = uuid4()

    first = await store.enqueue(
        kind=OUTBOX_KIND_TRIAGE_PENDING,
        interaction_id=interaction_id,
        customer_id=customer_id,
        payload={},
    )
    second = await store.enqueue(
        kind=OUTBOX_KIND_TRIAGE_PENDING,
        interaction_id=interaction_id,
        customer_id=customer_id,
        payload={},
    )

    assert first is not None
    assert second is None
    assert len(store.all_rows()) == 1


@pytest.mark.asyncio
async def test_non_unique_kinds_can_have_multiple_rows_per_interaction(store):
    """signal_jobs is not in UNIQUE_PER_INTERACTION_KINDS — duplicates allowed."""
    interaction_id = uuid4()
    customer_id = uuid4()

    r1 = await store.enqueue(
        kind=OUTBOX_KIND_SIGNAL_JOBS,
        interaction_id=interaction_id,
        customer_id=customer_id,
        payload={"action": "whatsapp"},
    )
    r2 = await store.enqueue(
        kind=OUTBOX_KIND_SIGNAL_JOBS,
        interaction_id=interaction_id,
        customer_id=customer_id,
        payload={"action": "crm_push"},
    )

    assert r1 is not None and r2 is not None
    assert r1.id != r2.id
    assert len(store.all_rows()) == 2


# ---------------------------------------------------------------------------
# claim_pending
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_claim_pending_returns_none_when_empty(store):
    row = await store.claim_pending(OUTBOX_KIND_SIGNAL_JOBS, worker_id="w1")
    assert row is None


@pytest.mark.asyncio
async def test_claim_pending_marks_in_progress(store):
    enqueued = await store.enqueue(**make_payload())
    claimed = await store.claim_pending(OUTBOX_KIND_SIGNAL_JOBS, worker_id="w1")
    assert claimed is not None
    assert claimed.id == enqueued.id
    assert claimed.status == OUTBOX_STATUS_IN_PROGRESS
    assert claimed.claimed_by == "w1"
    # A second claim returns None — same row already in_progress
    second = await store.claim_pending(OUTBOX_KIND_SIGNAL_JOBS, worker_id="w2")
    assert second is None


@pytest.mark.asyncio
async def test_claim_respects_next_attempt_at(store):
    """A row scheduled for the future is not claimable yet."""
    future = datetime.now(timezone.utc) + timedelta(minutes=5)
    await store.enqueue(**make_payload(), next_attempt_at=future)
    claimed = await store.claim_pending(OUTBOX_KIND_SIGNAL_JOBS, worker_id="w1")
    assert claimed is None


@pytest.mark.asyncio
async def test_claim_returns_oldest_first(store):
    """When multiple rows are ready, the oldest by created_at is claimed first."""
    p1 = make_payload(payload={"tag": "first"})
    p2 = make_payload(payload={"tag": "second"})
    r1 = await store.enqueue(**p1)
    # Tiny delay to ensure deterministic created_at ordering
    await asyncio.sleep(0.001)
    r2 = await store.enqueue(**p2)

    claimed = await store.claim_pending(OUTBOX_KIND_SIGNAL_JOBS, worker_id="w1")
    assert claimed.id == r1.id


# ---------------------------------------------------------------------------
# Drainer happy path
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_drainer_runs_handler_and_marks_completed(store):
    handled: list[OutboxRow] = []

    async def handler(row: OutboxRow) -> None:
        handled.append(row)

    drainer = OutboxDrainer(store, handlers={OUTBOX_KIND_SIGNAL_JOBS: handler})
    enqueued = await store.enqueue(**make_payload())

    did_work = await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS)
    assert did_work is True
    assert len(handled) == 1
    assert handled[0].id == enqueued.id

    persisted = store.by_id(enqueued.id)
    assert persisted.status == OUTBOX_STATUS_COMPLETED
    assert persisted.completed_at is not None


@pytest.mark.asyncio
async def test_drainer_returns_false_when_no_work(store):
    async def handler(row): pass
    drainer = OutboxDrainer(store, handlers={OUTBOX_KIND_SIGNAL_JOBS: handler})
    assert await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS) is False


# ---------------------------------------------------------------------------
# Drainer failure paths — retry + DLQ
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_drainer_schedules_retry_on_handler_failure(store):
    async def failing_handler(row): raise RuntimeError("boom")

    drainer = OutboxDrainer(
        store,
        handlers={OUTBOX_KIND_SIGNAL_JOBS: failing_handler},
    )
    enqueued = await store.enqueue(**make_payload(), max_attempts=3)

    await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS)

    persisted = store.by_id(enqueued.id)
    assert persisted.status == OUTBOX_STATUS_PENDING  # back to pending for retry
    assert persisted.attempts == 1
    assert "boom" in (persisted.last_error or "")
    # Next attempt is in the future
    assert persisted.next_attempt_at > datetime.now(timezone.utc)
    # DLQ is empty — we have not exhausted retries yet
    assert store.dlq == []


@pytest.mark.asyncio
async def test_drainer_dead_letters_after_max_attempts(store):
    """A handler that fails on every attempt eventually lands in the DLQ."""
    async def failing_handler(row): raise RuntimeError("permanent")

    drainer = OutboxDrainer(
        store,
        handlers={OUTBOX_KIND_SIGNAL_JOBS: failing_handler},
        backoff_base_seconds=0,  # zero backoff so we don't have to wait
    )
    enqueued = await store.enqueue(**make_payload(), max_attempts=3)

    # Run drainer up to max_attempts times. Each run claims and fails.
    for _ in range(3):
        # After the row fails, next_attempt_at = now (zero backoff) so it's
        # immediately claimable again.
        worked = await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS)
        assert worked is True

    # Row is dead-lettered
    assert len(store.dlq) == 1
    dl_row, dl_error = store.dlq[0]
    assert dl_row.id == enqueued.id
    assert "permanent" in dl_error

    persisted = store.by_id(enqueued.id)
    assert persisted.status == OUTBOX_STATUS_FAILED
    assert persisted.attempts == 3


@pytest.mark.asyncio
async def test_drainer_dead_letters_when_no_handler_registered(store):
    drainer = OutboxDrainer(store, handlers={})  # no handlers
    enqueued = await store.enqueue(**make_payload())

    await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS)

    assert len(store.dlq) == 1
    persisted = store.by_id(enqueued.id)
    assert persisted.status == OUTBOX_STATUS_FAILED


@pytest.mark.asyncio
async def test_drainer_emits_dead_letter_log(store, caplog):
    async def failing_handler(row): raise ValueError("nope")

    drainer = OutboxDrainer(
        store,
        handlers={OUTBOX_KIND_SIGNAL_JOBS: failing_handler},
        backoff_base_seconds=0,
    )
    enqueued = await store.enqueue(**make_payload(), max_attempts=2)

    with caplog.at_level(logging.ERROR, logger="src.services.outbox"):
        for _ in range(2):
            await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS)

    dl_logs = [r for r in caplog.records if r.message == "outbox_dead_letter"]
    assert len(dl_logs) == 1
    assert dl_logs[0].interaction_id == str(enqueued.interaction_id)
    assert dl_logs[0].outbox_id == str(enqueued.id)


# ---------------------------------------------------------------------------
# Reaper — stuck in_progress rows
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_reaper_resets_stale_in_progress_rows(store):
    """A worker that crashed mid-task leaves a row in_progress; reaper rescues it."""
    enqueued = await store.enqueue(**make_payload())
    claimed = await store.claim_pending(OUTBOX_KIND_SIGNAL_JOBS, worker_id="w-crashed")
    assert claimed.status == OUTBOX_STATUS_IN_PROGRESS

    # Force the claim to look stale by rewinding claimed_at
    import dataclasses
    stale = dataclasses.replace(
        store.by_id(enqueued.id),
        claimed_at=datetime.now(timezone.utc) - timedelta(seconds=1000),
    )
    store._rows[enqueued.id] = stale

    reaped = await store.reap_stale(claim_ttl_seconds=300)
    assert reaped == 1

    after = store.by_id(enqueued.id)
    assert after.status == OUTBOX_STATUS_PENDING
    assert after.claimed_by is None
    assert after.last_error == "claim_expired_reaped"


@pytest.mark.asyncio
async def test_reaper_does_not_touch_fresh_claims(store):
    """A claim younger than claim_ttl is left alone."""
    await store.enqueue(**make_payload())
    await store.claim_pending(OUTBOX_KIND_SIGNAL_JOBS, worker_id="w-active")

    reaped = await store.reap_stale(claim_ttl_seconds=300)
    assert reaped == 0


# ---------------------------------------------------------------------------
# Backoff math
# ---------------------------------------------------------------------------

def test_backoff_grows_exponentially_then_caps():
    drainer = OutboxDrainer(
        store=FakeOutboxStore(),
        handlers={},
        backoff_base_seconds=10,
        backoff_max_seconds=60,
    )
    # attempt 1 → 10, 2 → 20, 3 → 40, 4 → 80 capped to 60, 5 → 160 capped to 60
    assert drainer._backoff_for(1) == 10
    assert drainer._backoff_for(2) == 20
    assert drainer._backoff_for(3) == 40
    assert drainer._backoff_for(4) == 60
    assert drainer._backoff_for(5) == 60


# ---------------------------------------------------------------------------
# Idempotency on retry
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_handler_runs_once_per_attempt_not_duplicated(store):
    """Verifies that mark_completed is only called on success, not preemptively."""
    call_count = 0

    async def flaky_handler(row):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("first time fails")

    drainer = OutboxDrainer(
        store,
        handlers={OUTBOX_KIND_SIGNAL_JOBS: flaky_handler},
        backoff_base_seconds=0,
    )
    enqueued = await store.enqueue(**make_payload(), max_attempts=3)

    # First run fails, second succeeds
    await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS)
    await drainer.run_once(OUTBOX_KIND_SIGNAL_JOBS)

    assert call_count == 2
    persisted = store.by_id(enqueued.id)
    assert persisted.status == OUTBOX_STATUS_COMPLETED
    assert persisted.attempts == 1  # one failure, then a successful run; attempts counts failures
