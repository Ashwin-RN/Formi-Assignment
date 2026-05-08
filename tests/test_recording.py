"""
Tests for the recording poller — SUBMISSION.md §7.

Covers:
  - Success on first attempt (instant case)
  - Success after one or more retries (Exotel slow case)
  - 404 + call_not_connected → no_recording, exits immediately (§7.3)
  - 5xx errors retry; 3 consecutive fires `provider_unhealthy` log
  - All 7 attempts exhausted → RecordingDeadLetter with full attempt history
  - Transport errors retry like 5xx
  - Malformed 200 response retries
  - S3 upload failure → recorded as transport_error and the loop continues
  - Each attempt logs structured `recording_attempt`
  - Jitter is bounded ±20%

We inject a fake provider, fake S3 uploader, and a no-op sleeper so the suite
runs in milliseconds — no actual 10-minute waits.
"""
from __future__ import annotations

import asyncio
import logging
import random
from collections import deque
from typing import Optional

import pytest

from src.services.recording import (
    BACKOFF_SCHEDULE,
    JITTER,
    PROVIDER_UNHEALTHY_THRESHOLD,
    NO_RECORDING_REASON,
    ProviderResponse,
    RecordingDeadLetter,
    RecordingNoRecording,
    RecordingPoller,
    RecordingSuccess,
)


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------

class FakeProvider:
    """Returns scripted responses in order. Raises if asked for more than queued."""

    def __init__(self, responses: list[ProviderResponse]):
        self._q = deque(responses)
        self.calls = 0

    async def fetch_recording_url(self, call_sid, exotel_account_id):
        self.calls += 1
        if not self._q:
            raise AssertionError("FakeProvider exhausted — test queued too few responses")
        return self._q.popleft()


class ExceptionRaisingProvider:
    """Raises a transport-style exception every time. Simulates network errors."""

    def __init__(self, exc: Exception, max_calls: int = 100):
        self._exc = exc
        self._max = max_calls
        self.calls = 0

    async def fetch_recording_url(self, call_sid, exotel_account_id):
        self.calls += 1
        if self.calls > self._max:
            raise AssertionError("Exceeded expected call count")
        raise self._exc


class FakeS3:
    """Records uploads and returns deterministic keys."""

    def __init__(self, fail_first_n: int = 0):
        self.uploads: list[tuple[str, str]] = []
        self._fails_remaining = fail_first_n

    async def upload(self, recording_url: str, interaction_id: str) -> str:
        if self._fails_remaining > 0:
            self._fails_remaining -= 1
            raise RuntimeError("S3 upload simulated failure")
        s3_key = f"recordings/{interaction_id}.mp3"
        self.uploads.append((recording_url, s3_key))
        return s3_key


# Instant sleeper — drains backoffs in zero wall-time.
async def no_sleep(_seconds: float) -> None:
    return None


# Deterministic jitter — fixed seed.
def fixed_rng() -> random.Random:
    return random.Random(42)


# ---------------------------------------------------------------------------
# Happy-path tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_success_on_first_attempt():
    provider = FakeProvider([
        ProviderResponse(status_code=200, recording_url="https://exotel/rec/abc.mp3"),
    ])
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry(
        interaction_id="i-001",
        call_sid="call-1",
        exotel_account_id="acct-1",
    )

    assert isinstance(result, RecordingSuccess)
    assert result.s3_key == "recordings/i-001.mp3"
    assert len(result.attempts) == 1
    assert result.attempts[0].result == "success"
    assert result.attempts[0].provider_status_code == 200
    assert provider.calls == 1
    assert len(s3.uploads) == 1


@pytest.mark.asyncio
async def test_success_after_two_404s():
    """Two 'not yet ready' 404s, then 200."""
    provider = FakeProvider([
        ProviderResponse(status_code=404),
        ProviderResponse(status_code=404),
        ProviderResponse(status_code=200, recording_url="https://exotel/rec/xyz.mp3"),
    ])
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry("i-002", "call-2", "acct-1")

    assert isinstance(result, RecordingSuccess)
    assert len(result.attempts) == 3
    assert [a.result for a in result.attempts] == ["retry", "retry", "success"]


# ---------------------------------------------------------------------------
# No-recording terminal case (§7.3)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_no_recording_when_call_not_connected():
    """404 + reason=call_not_connected exits immediately without retry."""
    provider = FakeProvider([
        ProviderResponse(status_code=404, reason=NO_RECORDING_REASON),
    ])
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry("i-003", "call-3", "acct-1")

    assert isinstance(result, RecordingNoRecording)
    assert len(result.attempts) == 1
    assert result.attempts[0].result == "no_recording"
    # Crucially — no S3 upload happened
    assert len(s3.uploads) == 0


# ---------------------------------------------------------------------------
# Exhaustion (DLQ) cases
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_all_attempts_exhausted_returns_dead_letter():
    """All 7 attempts return 404 — final result is RecordingDeadLetter."""
    provider = FakeProvider(
        [ProviderResponse(status_code=404)] * len(BACKOFF_SCHEDULE)
    )
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry("i-004", "call-4", "acct-1")

    assert isinstance(result, RecordingDeadLetter)
    assert len(result.attempts) == len(BACKOFF_SCHEDULE)
    assert all(a.result == "retry" for a in result.attempts)
    assert "exhausted" in result.final_error.lower()
    assert len(s3.uploads) == 0


@pytest.mark.asyncio
async def test_transport_errors_dlq_after_all_retries():
    """Pure network errors all the way through → dead letter."""
    provider = ExceptionRaisingProvider(
        ConnectionError("boom"), max_calls=len(BACKOFF_SCHEDULE),
    )
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry("i-005", "call-5", "acct-1")

    assert isinstance(result, RecordingDeadLetter)
    assert all(a.result == "transport_error" for a in result.attempts)
    assert all(a.error == "boom" for a in result.attempts)


# ---------------------------------------------------------------------------
# 5xx + provider_unhealthy alert
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_provider_unhealthy_alert_after_three_consecutive_5xx(caplog):
    """3 consecutive 5xx → `recording_provider_unhealthy` ERROR log."""
    provider = FakeProvider(
        [ProviderResponse(status_code=503)] * len(BACKOFF_SCHEDULE)
    )
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    with caplog.at_level(logging.ERROR, logger="src.services.recording"):
        await poller.fetch_with_retry("i-006", "call-6", "acct-1")

    unhealthy_messages = [
        r for r in caplog.records if r.message == "recording_provider_unhealthy"
    ]
    # Fires on the 3rd, 4th, 5th, 6th, 7th attempts (every 5xx after threshold)
    assert len(unhealthy_messages) >= 1
    # On the very first occurrence, consecutive_5xx should equal threshold
    assert unhealthy_messages[0].consecutive_5xx == PROVIDER_UNHEALTHY_THRESHOLD


@pytest.mark.asyncio
async def test_5xx_then_recovery():
    """A 5xx run that recovers to a 200 should still succeed."""
    provider = FakeProvider([
        ProviderResponse(status_code=502),
        ProviderResponse(status_code=502),
        ProviderResponse(status_code=200, recording_url="https://exotel/rec/y.mp3"),
    ])
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry("i-007", "call-7", "acct-1")

    assert isinstance(result, RecordingSuccess)
    assert [a.result for a in result.attempts] == ["error_5xx", "error_5xx", "success"]


# ---------------------------------------------------------------------------
# Malformed 200 response (§7.3 last bullet)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_malformed_200_retries():
    """A 200 with no recording_url is malformed → retry, then succeed."""
    provider = FakeProvider([
        ProviderResponse(status_code=200, recording_url=None),
        ProviderResponse(status_code=200, recording_url="https://exotel/rec/m.mp3"),
    ])
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry("i-008", "call-8", "acct-1")

    assert isinstance(result, RecordingSuccess)
    assert result.attempts[0].result == "malformed"
    assert result.attempts[1].result == "success"


# ---------------------------------------------------------------------------
# S3 upload failure recovery
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_s3_failure_then_success_on_next_attempt():
    """Provider returns 200 twice; S3 fails the first upload; second succeeds."""
    provider = FakeProvider([
        ProviderResponse(status_code=200, recording_url="https://exotel/rec/a.mp3"),
        ProviderResponse(status_code=200, recording_url="https://exotel/rec/a.mp3"),
    ])
    s3 = FakeS3(fail_first_n=1)
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    result = await poller.fetch_with_retry("i-009", "call-9", "acct-1")

    assert isinstance(result, RecordingSuccess)
    # First attempt was overwritten to transport_error after S3 failed
    assert result.attempts[0].result == "transport_error"
    assert "s3_upload" in (result.attempts[0].error or "")
    assert result.attempts[1].result == "success"
    assert len(s3.uploads) == 1


# ---------------------------------------------------------------------------
# Structured logging
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_each_attempt_emits_recording_attempt_log(caplog):
    provider = FakeProvider([
        ProviderResponse(status_code=404),
        ProviderResponse(status_code=200, recording_url="https://exotel/rec/x.mp3"),
    ])
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    with caplog.at_level(logging.INFO, logger="src.services.recording"):
        await poller.fetch_with_retry("i-010", "call-10", "acct-1")

    attempt_logs = [r for r in caplog.records if r.message == "recording_attempt"]
    assert len(attempt_logs) == 2
    # Every attempt log must carry interaction_id
    for r in attempt_logs:
        assert r.interaction_id == "i-010"
        assert hasattr(r, "attempt")
        assert hasattr(r, "delay_ms")
        assert hasattr(r, "result")


@pytest.mark.asyncio
async def test_dead_letter_log_emitted_on_exhaustion(caplog):
    provider = FakeProvider(
        [ProviderResponse(status_code=404)] * len(BACKOFF_SCHEDULE)
    )
    s3 = FakeS3()
    poller = RecordingPoller(provider, s3, sleeper=no_sleep, jitter_rng=fixed_rng())

    with caplog.at_level(logging.ERROR, logger="src.services.recording"):
        await poller.fetch_with_retry("i-011", "call-11", "acct-1")

    dl_logs = [r for r in caplog.records if r.message == "recording_dead_letter"]
    assert len(dl_logs) == 1
    assert dl_logs[0].interaction_id == "i-011"
    assert dl_logs[0].attempts == len(BACKOFF_SCHEDULE)


# ---------------------------------------------------------------------------
# Jitter boundedness
# ---------------------------------------------------------------------------

def test_jitter_is_within_bounds():
    """Across many samples, jittered delay stays in [base × (1-J), base × (1+J)]."""
    poller = RecordingPoller(
        provider=FakeProvider([]),
        s3=FakeS3(),
        sleeper=no_sleep,
        jitter_rng=random.Random(0),
    )
    base = 60.0
    samples = [poller._jittered_delay(base) for _ in range(2000)]
    lower = base * (1 - JITTER)
    upper = base * (1 + JITTER)
    assert all(lower <= s <= upper for s in samples)
    # Mean should be ≈ base
    mean = sum(samples) / len(samples)
    assert abs(mean - base) < 1.0  # well within tolerance for 2000 samples


def test_jitter_floor_at_one_second():
    """Even with full negative jitter on tiny base values, we never sleep < 1s."""
    poller = RecordingPoller(
        provider=FakeProvider([]),
        s3=FakeS3(),
        sleeper=no_sleep,
        jitter_rng=random.Random(0),
    )
    # Base of 0.5s with -20% jitter would give 0.4s — should be clamped to 1.0
    samples = [poller._jittered_delay(0.5) for _ in range(100)]
    assert all(s >= 1.0 for s in samples)
