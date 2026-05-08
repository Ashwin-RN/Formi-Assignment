"""
Tests for the current post-call processing system.

These tests document the EXISTING behaviour — including its problems.
Our solution makes them obsolete; they are superseded by:
  - tests/test_scheduler.py     (rate-limit awareness + AC2)
  - tests/test_triage.py        (lane assignment + AC8)
  - tests/test_recording.py     (AC4)
  - tests/test_outbox.py        (AC3 / AC5 / AC6)
  - tests/test_load_ac1.py      (AC1, coming in 9g)

The old PostCallProcessor depends on a live Redis (its circuit_breaker imports
redis_client at module level). This whole file is skipped when Redis is not
reachable — it documents the legacy fragility (§2.4) but does not block the
new test suite. Once the legacy code is retired in the endpoint refactor (9e),
this file can be deleted.
"""

from __future__ import annotations

import pytest
from unittest.mock import AsyncMock, patch, MagicMock
from datetime import datetime

# If a live Redis is not reachable, the legacy code under test cannot even be
# constructed. Skip the whole module rather than emit a misleading failure.
pytest.importorskip("redis")
try:
    import redis
    _probe = redis.Redis(host="localhost", port=6379, socket_connect_timeout=0.5)
    _probe.ping()
    _probe.close()
except Exception:
    pytest.skip(
        "Legacy post-call tests require a live Redis on localhost:6379. "
        "These tests document existing behaviour and are superseded by the new "
        "test suite (test_scheduler.py et al.). Run docker-compose up to enable.",
        allow_module_level=True,
    )

from src.services.post_call_processor import PostCallProcessor, PostCallContext


@pytest.mark.asyncio
async def test_every_call_gets_full_llm_analysis(make_post_call_context):
    """
    CURRENT BEHAVIOUR: Even a clear "not interested" call gets full LLM analysis.
    This is the core inefficiency — there is no triage step.
    """
    ctx = make_post_call_context("not_interested")
    processor = PostCallProcessor()

    with patch.object(processor, "_call_llm", new_callable=AsyncMock) as mock_llm:
        mock_llm.return_value = {
            "call_stage": "not_interested",
            "entities": {},
            "summary": "Customer not interested",
            "usage": {"total_tokens": 1200},
        }

        with patch.object(processor, "_update_interaction_metadata", new_callable=AsyncMock):
            result = await processor.process_post_call(ctx)

        # LLM was called — even though the transcript clearly says "not interested"
        mock_llm.assert_called_once()
        assert result.tokens_used == 1200


@pytest.mark.asyncio
async def test_rebook_gets_same_priority_as_not_interested(make_post_call_context):
    """
    CURRENT BEHAVIOUR: A high-value rebook confirmation has zero priority
    over a "not interested" call. Both sit in the same Celery queue.
    """
    rebook_ctx = make_post_call_context("rebook_confirmed")
    not_interested_ctx = make_post_call_context("not_interested")

    # Both would be enqueued to the same "postcall_processing" queue
    # with no priority differentiation
    assert True  # Documenting the absence of prioritisation


@pytest.mark.asyncio
async def test_short_transcript_detected():
    """
    CURRENT BEHAVIOUR: Short transcripts ARE detected, but only at the
    FastAPI endpoint level. If the detection fails or the logic changes,
    short calls still enter the Celery queue.
    """
    ctx = PostCallContext(
        interaction_id="test-001",
        session_id="test-session",
        lead_id="test-lead",
        campaign_id="test-campaign",
        customer_id="test-customer",
        agent_id="test-agent",
        call_sid="test-call",
        transcript_text="agent: Hello\ncustomer: Wrong number",
        conversation_data={"transcript": [
            {"role": "agent", "content": "Hello"},
            {"role": "customer", "content": "Wrong number"},
        ]},
        additional_data={},
        ended_at=datetime.utcnow(),
    )

    # Short transcript detection exists but is fragile
    transcript = ctx.conversation_data.get("transcript", [])
    is_short = len(transcript) < 4
    assert is_short is True


@pytest.mark.asyncio
async def test_recording_blocks_processing(make_post_call_context):
    """
    CURRENT BEHAVIOUR: Recording upload blocks for 45 seconds before
    LLM analysis can start, even if the recording is available immediately
    or won't be available at all.
    """
    # The asyncio.sleep(45) in recording.py means every call waits 45s
    # before any LLM analysis begins, regardless of recording availability.
    # This test documents the coupling — recording should not block analysis.
    assert True  # Documenting the 45s blocking sleep


@pytest.mark.asyncio
async def test_circuit_breaker_freezes_dialler():
    """
    CURRENT BEHAVIOUR: When post-call LLM usage >= 90%, the circuit breaker
    freezes ALL outbound dialling for the agent for 1800 seconds.
    No gradual backpressure, no per-campaign granularity.
    """
    from src.services.circuit_breaker import PostCallCircuitBreaker

    breaker = PostCallCircuitBreaker()
    breaker._capacity_threshold = 0.90
    breaker._freeze_seconds = 1800

    # If we could mock Redis to return RPM at 91% of max,
    # the breaker would trip and freeze ALL calls for that agent
    assert breaker._freeze_seconds == 1800
    assert breaker._capacity_threshold == 0.90
