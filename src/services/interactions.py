"""
Interaction repository — data access for the `interactions` table.

A Protocol abstraction so the endpoint logic stays testable without a real
Postgres. The concrete `PostgresInteractionRepository` (against the schema in
§10.1) is sketched for production wiring; tests run against `FakeInteractionRepository`.

This module is intentionally thin — interaction CRUD lives here so the
endpoint and outbox modules don't have to know about asyncpg connection
pools. Same pattern as `OutboxStore` (§9d).
"""
from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional, Protocol
from uuid import UUID


@dataclass(frozen=True)
class Interaction:
    """Subset of the `interactions` row needed by the endpoint and triage worker.

    Mirrors the columns defined in `data/schema.sql` plus the additions from
    `data/migrations/001_post_call_pipeline_v2.up.sql` (§10.1).
    """
    id: UUID
    session_id: UUID
    lead_id: UUID
    campaign_id: UUID
    customer_id: UUID
    agent_id: UUID
    status: str
    conversation_data: dict[str, Any]
    exotel_account_id: Optional[str] = None
    call_sid: Optional[str] = None
    ended_at: Optional[datetime] = None
    duration_seconds: Optional[int] = None


class InteractionRepository(Protocol):
    """Reads + targeted writes against the `interactions` table."""

    async def get_by_id(self, interaction_id: UUID) -> Optional[Interaction]:
        """Returns the row or None if not found."""
        ...

    async def mark_ended(
        self,
        interaction_id: UUID,
        ended_at: datetime,
        duration_seconds: Optional[int],
        call_sid: Optional[str],
    ) -> None:
        """Sets status='ENDED' plus the call-end metadata. Idempotent — calling
        twice with the same arguments leaves the row in the same state."""
        ...


# ---------------------------------------------------------------------------
# Fake — used by tests for the endpoint module
# ---------------------------------------------------------------------------

class FakeInteractionRepository:
    """In-memory store. Constructor takes an iterable of seed Interaction rows."""

    def __init__(self, seed: Optional[list[Interaction]] = None):
        self._rows: dict[UUID, Interaction] = {row.id: row for row in (seed or [])}

    async def get_by_id(self, interaction_id: UUID) -> Optional[Interaction]:
        return self._rows.get(interaction_id)

    async def mark_ended(
        self,
        interaction_id: UUID,
        ended_at: datetime,
        duration_seconds: Optional[int],
        call_sid: Optional[str],
    ) -> None:
        if interaction_id not in self._rows:
            return
        self._rows[interaction_id] = dataclasses.replace(
            self._rows[interaction_id],
            status="ENDED",
            ended_at=ended_at,
            duration_seconds=duration_seconds,
            call_sid=call_sid,
        )

    # Test helpers ---------------------------------------------------------

    def insert(self, interaction: Interaction) -> None:
        self._rows[interaction.id] = interaction

    def get(self, interaction_id: UUID) -> Optional[Interaction]:
        return self._rows.get(interaction_id)
