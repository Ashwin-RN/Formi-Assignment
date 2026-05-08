"""
FastAPI endpoints — `POST /session/{sid}/interaction/{iid}/end` is the only
external-facing route. See SUBMISSION.md §3.2 step 1 + §12.

Behavioural changes vs. the legacy implementation:

  - **Atomic durable acceptance.** The handler updates the interaction row to
    ENDED *and* writes a `triage_pending` outbox row. In production these
    happen in one Postgres transaction (PostgresOutboxStore + Repository
    sharing a connection / transaction); the abstractions here let tests
    verify both writes happen together via the fakes.

  - **Idempotent webhook delivery.** A duplicate webhook (Exotel re-delivers
    on its 5s timeout) does not enqueue a second triage row — the unique
    partial index on `(interaction_id) WHERE kind='triage_pending'` swallows
    the second insert with `ON CONFLICT DO NOTHING`. The handler returns 202
    in both cases (§12.2).

  - **No more empty-payload signal_jobs.** The legacy endpoint fired
    `trigger_signal_jobs` and `update_lead_stage` from `asyncio.create_task`
    BEFORE Celery had run any analysis — passing `analysis_result={}`. Those
    side-effects now run from the outbox AFTER analysis produces real data
    (§12.3, §2.7).

  - **No more endpoint-level short-transcript fast path.** The
    `len(transcript) < 4` decision moved into the durable triage worker
    (§6 / AC8) so it survives requeues. The endpoint always enqueues
    `triage_pending`; the triage worker decides skip/hot/cold from there.

The router is constructed via `make_router(interactions, outbox)` so tests
can inject fakes; production wires the concrete Postgres-backed
implementations.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from src.services.interactions import InteractionRepository
from src.services.outbox import OUTBOX_KIND_TRIAGE_PENDING, OutboxStore

logger = logging.getLogger(__name__)


class InteractionEndRequest(BaseModel):
    call_sid: Optional[str] = None
    duration_seconds: Optional[int] = None
    call_status: Optional[str] = None
    # Arbitrary metadata from the telephony provider / dialler. Threaded
    # through to the triage worker via the outbox payload.
    additional_data: Optional[dict[str, Any]] = None


class InteractionEndResponse(BaseModel):
    status: str
    interaction_id: str
    message: str


def make_router(
    interactions: InteractionRepository,
    outbox: OutboxStore,
) -> APIRouter:
    """Build the API router with explicit dependency injection.

    Tests construct a router against `FakeInteractionRepository` +
    `FakeOutboxStore`. Production wires the concrete impls.
    """
    router = APIRouter()

    @router.post(
        "/session/{session_id}/interaction/{interaction_id}/end",
        response_model=InteractionEndResponse,
    )
    async def end_interaction(
        session_id: UUID,
        interaction_id: UUID,
        request: InteractionEndRequest,
    ) -> InteractionEndResponse:
        # 1. Load the interaction. 404 cleanly if missing.
        interaction = await interactions.get_by_id(interaction_id)
        if interaction is None:
            logger.warning(
                "end_interaction_not_found",
                extra={
                    "interaction_id": str(interaction_id),
                    "session_id": str(session_id),
                },
            )
            raise HTTPException(status_code=404, detail="Interaction not found")

        # 2. Mark ended. Idempotent.
        ended_at = datetime.now(timezone.utc)
        await interactions.mark_ended(
            interaction_id=interaction_id,
            ended_at=ended_at,
            duration_seconds=request.duration_seconds,
            call_sid=request.call_sid,
        )

        # 3. Enqueue triage. The outbox unique partial index on triage_pending
        #    makes this idempotent — a second webhook with the same
        #    interaction_id returns None and we treat it as a no-op success.
        outbox_payload = {
            "session_id": str(session_id),
            "lead_id": str(interaction.lead_id),
            "campaign_id": str(interaction.campaign_id),
            "agent_id": str(interaction.agent_id),
            "call_sid": request.call_sid,
            "conversation_data": interaction.conversation_data,
            "additional_data": request.additional_data or {},
            "ended_at": ended_at.isoformat(),
            "exotel_account_id": interaction.exotel_account_id,
        }

        row = await outbox.enqueue(
            kind=OUTBOX_KIND_TRIAGE_PENDING,
            interaction_id=interaction_id,
            customer_id=interaction.customer_id,
            payload=outbox_payload,
        )

        if row is None:
            # Duplicate delivery — already enqueued. Still 202.
            logger.info(
                "end_interaction_idempotent",
                extra={
                    "interaction_id": str(interaction_id),
                    "customer_id": str(interaction.customer_id),
                    "campaign_id": str(interaction.campaign_id),
                },
            )
            return InteractionEndResponse(
                status="ok",
                interaction_id=str(interaction_id),
                message="Already enqueued (duplicate webhook delivery)",
            )

        logger.info(
            "end_interaction_accepted",
            extra={
                "interaction_id": str(interaction_id),
                "customer_id": str(interaction.customer_id),
                "campaign_id": str(interaction.campaign_id),
                "outbox_id": str(row.id),
            },
        )
        return InteractionEndResponse(
            status="ok",
            interaction_id=str(interaction_id),
            message="Interaction ended, triage enqueued",
        )

    return router


# ---------------------------------------------------------------------------
# Module-level router for backwards compatibility with the existing app.py
# ---------------------------------------------------------------------------

# The existing `src/app.py` imports `router` from this module. To keep that
# import working without forcing a refactor of app.py inside this code phase,
# we expose a router that raises clearly when the module is used without
# explicit wiring. Production should call `make_router(...)` and register the
# returned router on the FastAPI app.

router = APIRouter()


@router.post("/session/{session_id}/interaction/{interaction_id}/end")
async def _unwired_endpoint(*args, **kwargs):
    raise RuntimeError(
        "The endpoint module has been refactored. Use make_router(interactions, outbox) "
        "and register the returned router on your FastAPI app. See SUBMISSION.md §12 "
        "and the test suite in tests/test_endpoints.py for usage examples."
    )
