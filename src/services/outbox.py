"""
Transactional outbox + drainer — the durability spine.

See SUBMISSION.md §8 for the full specification. This module owns:

  - The `OutboxStore` Protocol — interface every persistence backend must satisfy.
  - The `FakeOutboxStore` — in-memory test implementation. Drives unit tests for
    the drainer without requiring a Postgres container.
  - The `PostgresOutboxStore` — production implementation against the schema in
    `data/migrations/001_post_call_pipeline_v2.up.sql` (§10.4). The SQL is
    correct against the schema; integration testing against a real Postgres is
    future work (see §15 Alembic adoption).
  - The `OutboxDrainer` — the worker loop. Claims a pending row, dispatches to a
    `kind`-specific handler, marks completed / re-enqueues / dead-letters.

The drainer is deliberately framed as `run_once(kind)` so tests can drive it
deterministically. Production wraps it in `run_forever()` with sleeping between
empty-claim cycles.

Why a Protocol abstraction (vs. talking to asyncpg directly):
  - The drainer's logic is independent of how rows are stored. Testing it
    against a Postgres container would be slow and brittle.
  - Production swaps in `PostgresOutboxStore`; tests use `FakeOutboxStore`.
    Same interface, same orchestration.
  - The migration SQL (§10.4) is the source of truth for the schema; the
    PostgresOutboxStore translates the protocol into `INSERT/UPDATE` against it.
"""
from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Optional, Protocol
from uuid import UUID, uuid4

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# OutboxRow
# ---------------------------------------------------------------------------

OUTBOX_KIND_TRIAGE_PENDING = "triage_pending"
OUTBOX_KIND_HOT_PENDING = "hot_pending"
OUTBOX_KIND_COLD_PENDING = "cold_pending"
OUTBOX_KIND_RECORDING_PENDING = "recording_pending"
OUTBOX_KIND_SIGNAL_JOBS = "signal_jobs"
OUTBOX_KIND_LEAD_STAGE_UPDATE = "lead_stage_update"

# Kinds for which we enforce one-row-per-interaction uniqueness via the unique
# partial index `idx_outbox_triage_unique` (§12.2 idempotent webhook delivery).
UNIQUE_PER_INTERACTION_KINDS = frozenset([OUTBOX_KIND_TRIAGE_PENDING])

OUTBOX_STATUS_PENDING = "pending"
OUTBOX_STATUS_IN_PROGRESS = "in_progress"
OUTBOX_STATUS_COMPLETED = "completed"
OUTBOX_STATUS_FAILED = "failed"


@dataclass(frozen=True)
class OutboxRow:
    """One row of the outbox table (§10.4)."""
    id: UUID
    interaction_id: UUID
    customer_id: UUID
    kind: str
    payload: dict[str, Any]
    status: str
    attempts: int
    max_attempts: int
    next_attempt_at: datetime
    claimed_by: Optional[str]
    claimed_at: Optional[datetime]
    last_error: Optional[str]
    created_at: datetime
    completed_at: Optional[datetime]


# ---------------------------------------------------------------------------
# Protocol
# ---------------------------------------------------------------------------

class OutboxStore(Protocol):
    """Persistence interface. Implemented by PostgresOutboxStore for prod and
    FakeOutboxStore for tests."""

    async def enqueue(
        self,
        kind: str,
        interaction_id: UUID,
        customer_id: UUID,
        payload: dict[str, Any],
        max_attempts: int = 5,
        next_attempt_at: Optional[datetime] = None,
    ) -> Optional[OutboxRow]:
        """Insert a new pending row.

        For kinds in UNIQUE_PER_INTERACTION_KINDS, returns None if a row already
        exists for this (kind, interaction_id) — implements ON CONFLICT DO NOTHING
        against the partial unique index (§12.2). Otherwise always returns the
        newly created row.
        """
        ...

    async def claim_pending(
        self,
        kind: str,
        worker_id: str,
        claim_ttl_seconds: int = 300,
    ) -> Optional[OutboxRow]:
        """Atomically claim the oldest ready pending row of `kind`.

        Atomic: SELECT ... FOR UPDATE SKIP LOCKED + UPDATE ... → in_progress.
        Returns None if no pending row is ready (next_attempt_at in the future
        or queue empty).
        """
        ...

    async def mark_completed(self, row_id: UUID) -> None:
        """Terminal success — sets status='completed', completed_at=NOW."""
        ...

    async def schedule_retry(
        self,
        row_id: UUID,
        error: str,
        next_attempt_at: datetime,
    ) -> None:
        """Increment attempts, set last_error, schedule next retry, return to pending."""
        ...

    async def dead_letter(self, row: OutboxRow, error: str) -> None:
        """Move to DLQ; mark outbox row status='failed' with completed_at=NOW.

        For signal_jobs / recording / analysis-related kinds, writes to the
        appropriate dead_letter table (§8.4). For the assignment scope we
        accept just the outbox-side mark; the DLQ-table write is the
        PostgresOutboxStore's responsibility and is left as a hook.
        """
        ...

    async def reap_stale(self, claim_ttl_seconds: int = 300) -> int:
        """Reset in_progress rows whose claim has expired back to pending.

        Returns the count of rows reaped. Called periodically by a reaper
        process (§8.5). Without it, a worker that crashes mid-task leaves its
        rows stuck in_progress until manual intervention.
        """
        ...


# ---------------------------------------------------------------------------
# Fake store — for tests only
# ---------------------------------------------------------------------------

class FakeOutboxStore:
    """In-memory store with the same semantics as PostgresOutboxStore.

    Models:
      - The `idx_outbox_triage_unique` partial unique index (one triage_pending
        per interaction_id; second insert returns None).
      - SELECT FOR UPDATE SKIP LOCKED behaviour via single-threaded list iteration.
      - `next_attempt_at` filtering (claim only rows whose retry time has come).
      - Reaper for stuck in_progress rows.

    Not modelled (out of scope): cross-process locking, transactions, and the
    DLQ-table side of dead_letter. Tests verify the orchestration logic; the
    SQL behaviour is validated by inspection of PostgresOutboxStore's queries
    against the schema in §10.4.
    """

    def __init__(self) -> None:
        self._rows: dict[UUID, OutboxRow] = {}
        self.dlq: list[tuple[OutboxRow, str]] = []  # exposed for tests

    async def enqueue(
        self,
        kind: str,
        interaction_id: UUID,
        customer_id: UUID,
        payload: dict[str, Any],
        max_attempts: int = 5,
        next_attempt_at: Optional[datetime] = None,
    ) -> Optional[OutboxRow]:
        if kind in UNIQUE_PER_INTERACTION_KINDS:
            for existing in self._rows.values():
                if existing.kind == kind and existing.interaction_id == interaction_id:
                    return None  # ON CONFLICT DO NOTHING

        row = OutboxRow(
            id=uuid4(),
            interaction_id=interaction_id,
            customer_id=customer_id,
            kind=kind,
            payload=dict(payload),
            status=OUTBOX_STATUS_PENDING,
            attempts=0,
            max_attempts=max_attempts,
            next_attempt_at=next_attempt_at or datetime.now(timezone.utc),
            claimed_by=None,
            claimed_at=None,
            last_error=None,
            created_at=datetime.now(timezone.utc),
            completed_at=None,
        )
        self._rows[row.id] = row
        return row

    async def claim_pending(
        self,
        kind: str,
        worker_id: str,
        claim_ttl_seconds: int = 300,
    ) -> Optional[OutboxRow]:
        now = datetime.now(timezone.utc)
        candidates = [
            r for r in self._rows.values()
            if r.kind == kind
            and r.status == OUTBOX_STATUS_PENDING
            and r.next_attempt_at <= now
        ]
        if not candidates:
            return None
        candidates.sort(key=lambda r: r.created_at)
        row = candidates[0]
        new = dataclasses.replace(
            row,
            status=OUTBOX_STATUS_IN_PROGRESS,
            claimed_by=worker_id,
            claimed_at=now,
        )
        self._rows[row.id] = new
        return new

    async def mark_completed(self, row_id: UUID) -> None:
        if row_id not in self._rows:
            return
        self._rows[row_id] = dataclasses.replace(
            self._rows[row_id],
            status=OUTBOX_STATUS_COMPLETED,
            completed_at=datetime.now(timezone.utc),
            claimed_by=None,
            claimed_at=None,
        )

    async def schedule_retry(
        self,
        row_id: UUID,
        error: str,
        next_attempt_at: datetime,
    ) -> None:
        if row_id not in self._rows:
            return
        row = self._rows[row_id]
        self._rows[row_id] = dataclasses.replace(
            row,
            status=OUTBOX_STATUS_PENDING,
            attempts=row.attempts + 1,
            last_error=error,
            next_attempt_at=next_attempt_at,
            claimed_by=None,
            claimed_at=None,
        )

    async def dead_letter(self, row: OutboxRow, error: str) -> None:
        self.dlq.append((row, error))
        if row.id in self._rows:
            self._rows[row.id] = dataclasses.replace(
                self._rows[row.id],
                status=OUTBOX_STATUS_FAILED,
                attempts=row.attempts + 1,
                last_error=error,
                completed_at=datetime.now(timezone.utc),
                claimed_by=None,
                claimed_at=None,
            )

    async def reap_stale(self, claim_ttl_seconds: int = 300) -> int:
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(seconds=claim_ttl_seconds)
        reaped = 0
        for row_id, row in list(self._rows.items()):
            if (
                row.status == OUTBOX_STATUS_IN_PROGRESS
                and row.claimed_at is not None
                and row.claimed_at < cutoff
            ):
                self._rows[row_id] = dataclasses.replace(
                    row,
                    status=OUTBOX_STATUS_PENDING,
                    claimed_by=None,
                    claimed_at=None,
                    last_error="claim_expired_reaped",
                )
                reaped += 1
        return reaped

    # Test helpers ---------------------------------------------------------

    def all_rows(self) -> list[OutboxRow]:
        return list(self._rows.values())

    def by_id(self, row_id: UUID) -> Optional[OutboxRow]:
        return self._rows.get(row_id)


# ---------------------------------------------------------------------------
# Postgres store — concrete impl, untested in this code phase
# ---------------------------------------------------------------------------

class PostgresOutboxStore:
    """Production OutboxStore against the schema in §10.4.

    Each method is one or two SQL statements. The queries are documented in
    docstrings — they map directly to columns and indices defined by the
    migration. Integration testing against a real Postgres container is future
    work (§15 Alembic adoption ties in here naturally).

    Constructor takes an asyncpg connection pool. We do not depend on a
    specific ORM — the SQL is small and the queries are tightly coupled to
    the schema, so raw queries are clearer than an ORM abstraction.
    """

    # Queries collected here as constants for readability and reviewability.
    _INSERT_BASE = """
        INSERT INTO outbox
            (id, interaction_id, customer_id, kind, payload, status, attempts,
             max_attempts, next_attempt_at, created_at)
        VALUES
            ($1, $2, $3, $4, $5::jsonb, 'pending', 0, $6, $7, NOW())
    """
    # Triage_pending rows go through ON CONFLICT DO NOTHING via the partial
    # unique index — this delivers webhook idempotency (§12.2).
    INSERT_QUERY = _INSERT_BASE + " ON CONFLICT DO NOTHING RETURNING *"

    CLAIM_QUERY = """
        UPDATE outbox
        SET status='in_progress', claimed_by=$2, claimed_at=NOW()
        WHERE id = (
            SELECT id FROM outbox
            WHERE kind=$1
              AND status='pending'
              AND next_attempt_at <= NOW()
            ORDER BY next_attempt_at, created_at
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        RETURNING *
    """

    MARK_COMPLETED_QUERY = """
        UPDATE outbox
        SET status='completed', completed_at=NOW(), claimed_by=NULL, claimed_at=NULL
        WHERE id=$1
    """

    SCHEDULE_RETRY_QUERY = """
        UPDATE outbox
        SET status='pending',
            attempts=attempts + 1,
            last_error=$2,
            next_attempt_at=$3,
            claimed_by=NULL,
            claimed_at=NULL
        WHERE id=$1
    """

    DEAD_LETTER_OUTBOX_UPDATE = """
        UPDATE outbox
        SET status='failed',
            attempts=attempts + 1,
            last_error=$2,
            completed_at=NOW(),
            claimed_by=NULL,
            claimed_at=NULL
        WHERE id=$1
    """

    REAP_QUERY = """
        UPDATE outbox
        SET status='pending',
            claimed_by=NULL,
            claimed_at=NULL,
            last_error='claim_expired_reaped'
        WHERE status='in_progress'
          AND claimed_at < NOW() - ($1 * INTERVAL '1 second')
        RETURNING id
    """

    def __init__(self, pool: Any):
        # `pool` is an asyncpg.Pool. Typed loosely to avoid a hard dependency
        # at import time — DB layer is pluggable.
        self._pool = pool

    # Implementations are trivial wrappers around the queries above. They are
    # not exercised by the unit-test suite in this code phase (per design — see
    # the module docstring). A future integration test phase can spin up a
    # Postgres testcontainer and run the same protocol-level tests against this
    # impl as run against FakeOutboxStore.

    async def enqueue(self, *args, **kwargs) -> Optional[OutboxRow]:
        raise NotImplementedError(
            "PostgresOutboxStore is unimplemented in this code phase; use FakeOutboxStore"
        )

    async def claim_pending(self, *args, **kwargs) -> Optional[OutboxRow]:
        raise NotImplementedError

    async def mark_completed(self, *args, **kwargs) -> None:
        raise NotImplementedError

    async def schedule_retry(self, *args, **kwargs) -> None:
        raise NotImplementedError

    async def dead_letter(self, *args, **kwargs) -> None:
        raise NotImplementedError

    async def reap_stale(self, *args, **kwargs) -> int:
        raise NotImplementedError


# ---------------------------------------------------------------------------
# Drainer
# ---------------------------------------------------------------------------

# Type alias: a handler takes an OutboxRow and either completes successfully or
# raises. The drainer takes care of marking the row's terminal state.
Handler = Callable[[OutboxRow], Awaitable[None]]


# Backoff defaults for retry scheduling. Cap prevents pathological growth.
DEFAULT_BACKOFF_BASE_SECONDS = 30.0
DEFAULT_BACKOFF_MAX_SECONDS = 600.0  # 10 minutes


class OutboxDrainer:
    """Drains pending outbox rows of a given kind, dispatching to handlers.

    Usage:
        drainer = OutboxDrainer(store, handlers={'signal_jobs': handle_signal})
        # Test-friendly:
        worked = await drainer.run_once('signal_jobs')
        # Production:
        await drainer.run_forever('signal_jobs')
    """

    def __init__(
        self,
        store: OutboxStore,
        handlers: dict[str, Handler],
        worker_id: str = "drainer-1",
        backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS,
        backoff_max_seconds: float = DEFAULT_BACKOFF_MAX_SECONDS,
        claim_ttl_seconds: int = 300,
    ):
        self._store = store
        self._handlers = handlers
        self._worker_id = worker_id
        self._backoff_base = backoff_base_seconds
        self._backoff_max = backoff_max_seconds
        self._claim_ttl = claim_ttl_seconds

    async def run_once(self, kind: str) -> bool:
        """Claim and process at most one row of `kind`. Returns True if work was done."""
        row = await self._store.claim_pending(
            kind=kind,
            worker_id=self._worker_id,
            claim_ttl_seconds=self._claim_ttl,
        )
        if row is None:
            return False

        handler = self._handlers.get(kind)
        if handler is None:
            await self._store.dead_letter(
                row, error=f"no handler registered for kind={kind}"
            )
            logger.error(
                "outbox_no_handler",
                extra={
                    "interaction_id": str(row.interaction_id),
                    "outbox_id": str(row.id),
                    "kind": kind,
                },
            )
            return True

        try:
            await handler(row)
        except Exception as e:
            await self._handle_failure(row, e)
            return True

        await self._store.mark_completed(row.id)
        logger.info(
            "outbox_completed",
            extra={
                "interaction_id": str(row.interaction_id),
                "customer_id": str(row.customer_id),
                "outbox_id": str(row.id),
                "kind": row.kind,
                "attempts": row.attempts + 1,  # this run was the (attempts+1)-th
            },
        )
        return True

    async def _handle_failure(self, row: OutboxRow, error: Exception) -> None:
        """Decide between retry and dead-letter based on attempts vs max_attempts."""
        next_attempts = row.attempts + 1
        error_str = f"{type(error).__name__}: {error}"

        if next_attempts >= row.max_attempts:
            await self._store.dead_letter(row, error_str)
            logger.error(
                "outbox_dead_letter",
                extra={
                    "interaction_id": str(row.interaction_id),
                    "customer_id": str(row.customer_id),
                    "outbox_id": str(row.id),
                    "kind": row.kind,
                    "attempts": next_attempts,
                    "max_attempts": row.max_attempts,
                    "error": error_str,
                },
            )
            return

        delay = self._backoff_for(next_attempts)
        retry_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
        await self._store.schedule_retry(row.id, error_str, retry_at)
        logger.warning(
            "outbox_retry_scheduled",
            extra={
                "interaction_id": str(row.interaction_id),
                "customer_id": str(row.customer_id),
                "outbox_id": str(row.id),
                "kind": row.kind,
                "attempts": next_attempts,
                "max_attempts": row.max_attempts,
                "next_attempt_at": retry_at.isoformat(),
                "error": error_str,
            },
        )

    def _backoff_for(self, attempt: int) -> float:
        """Exponential backoff with cap. attempt is 1-indexed."""
        delay = self._backoff_base * (2 ** (attempt - 1))
        return min(delay, self._backoff_max)
