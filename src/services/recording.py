"""
Recording poller — replaces the `asyncio.sleep(45)` blunt-wait with a proper
retry loop. See SUBMISSION.md §7.

Design summary:
  - Decoupled from LLM analysis (§7.1). Owned by an outbox-driven worker; the
    main pipeline does not block on it.
  - 7 attempts, exponential backoff with ±20% jitter (§7.2):
        5s, 15s, 30s, 60s, 120s, 240s, 480s   (max ~10 minutes total)
  - Distinguishes "not yet ready" from "never coming" (§7.3) — a 404 with a
    `call_not_connected` reason terminates immediately as `no_recording`,
    not a failure.
  - 5xx triggers a `provider_unhealthy` alert after 3 consecutive (§7.5).
  - Exhaustion writes a structured `RecordingDeadLetter` result for the caller
    to persist into `recording_dead_letter` (§8.4). Never silently skipped.

The poller is a pure function over (interaction_id, call_sid, exotel_account_id)
returning a tagged result. The DB write (s3_key on success, DLQ row on failure)
is the caller's responsibility — keeps this module testable in isolation.
"""
from __future__ import annotations

import asyncio
import logging
import random
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional, Protocol, Union

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration  (§7.2)
# ---------------------------------------------------------------------------

# Delays in seconds. attempt N waits BACKOFF_SCHEDULE[N-1] before its HTTP call.
BACKOFF_SCHEDULE: tuple[int, ...] = (5, 15, 30, 60, 120, 240, 480)

# ±JITTER fraction applied to each delay. Prevents thundering-herd retries.
JITTER = 0.20

# After 3 consecutive 5xx responses, fire `provider_unhealthy` alert (§7.3).
PROVIDER_UNHEALTHY_THRESHOLD = 3

# Provider-specific reason that means "this call had no recording, never will".
# Distinguished from generic 404 ("not ready yet, retry").
NO_RECORDING_REASON = "call_not_connected"

# Per-attempt HTTP timeout. Short — slow Exotel = retry, not block.
HTTP_TIMEOUT_SECONDS = 10


# ---------------------------------------------------------------------------
# Provider protocol — concrete impl wraps httpx; tests inject a fake
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ProviderResponse:
    """One HTTP attempt to the provider's recording endpoint."""
    status_code: int
    recording_url: Optional[str] = None
    reason: Optional[str] = None  # provider-supplied disposition for 4xx
    error: Optional[str] = None   # network / timeout / parse errors


class RecordingProvider(Protocol):
    """The Exotel-recording HTTP client. Real impl lives in HttpxRecordingProvider."""
    async def fetch_recording_url(
        self, call_sid: str, exotel_account_id: str
    ) -> ProviderResponse: ...


class S3Uploader(Protocol):
    async def upload(self, recording_url: str, interaction_id: str) -> str:
        """Return the S3 key on success. Raise on failure."""


# ---------------------------------------------------------------------------
# Result types
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RecordingAttempt:
    """One trip around the retry loop. Logged + persisted in DLQ history."""
    attempt: int
    delay_ms: int
    started_at: datetime
    completed_at: datetime
    provider_status_code: Optional[int]
    result: str  # 'success' | 'retry' | 'no_recording' | 'error_5xx' | 'malformed' | 'transport_error'
    error: Optional[str] = None


@dataclass(frozen=True)
class RecordingSuccess:
    s3_key: str
    attempts: list[RecordingAttempt]


@dataclass(frozen=True)
class RecordingNoRecording:
    """Call genuinely had no recording (e.g., never connected). Not a failure."""
    attempts: list[RecordingAttempt]


@dataclass(frozen=True)
class RecordingDeadLetter:
    """All attempts exhausted. Caller persists to `recording_dead_letter`."""
    attempts: list[RecordingAttempt]
    final_error: str


RecordingResult = Union[RecordingSuccess, RecordingNoRecording, RecordingDeadLetter]


# ---------------------------------------------------------------------------
# The poller
# ---------------------------------------------------------------------------

class RecordingPoller:
    """7-attempt exponential-backoff fetch with structured per-attempt logging.

    Construct with:
      provider — concrete HTTP client (or fake in tests)
      s3       — S3 uploader (or fake in tests)
      sleeper  — defaults to asyncio.sleep; tests override with a no-op or
                 a multiplier so the suite doesn't actually wait 10 minutes
      jitter_rng — defaults to random.Random(); tests pin a seed for determinism
    """

    def __init__(
        self,
        provider: RecordingProvider,
        s3: S3Uploader,
        sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep,
        jitter_rng: Optional[random.Random] = None,
    ):
        self._provider = provider
        self._s3 = s3
        self._sleep = sleeper
        self._rng = jitter_rng or random.Random()

    async def fetch_with_retry(
        self,
        interaction_id: str,
        call_sid: str,
        exotel_account_id: str,
    ) -> RecordingResult:
        attempts: list[RecordingAttempt] = []
        consecutive_5xx = 0

        for i, base_delay in enumerate(BACKOFF_SCHEDULE, start=1):
            delay_s = self._jittered_delay(base_delay)
            await self._sleep(delay_s)

            attempt, response = await self._one_attempt(
                attempt_number=i,
                delay_ms=int(delay_s * 1000),
                call_sid=call_sid,
                exotel_account_id=exotel_account_id,
                interaction_id=interaction_id,
            )
            attempts.append(attempt)

            if attempt.result == "success" and response is not None and response.recording_url:
                # Upload happens after the successful fetch. S3 errors are
                # treated as a transport error and trigger one more retry.
                try:
                    s3_key = await self._s3.upload(
                        recording_url=response.recording_url,
                        interaction_id=interaction_id,
                    )
                except Exception as e:
                    logger.exception(
                        "recording_s3_upload_failed",
                        extra={
                            "interaction_id": interaction_id,
                            "attempt": i,
                            "error": str(e),
                        },
                    )
                    attempts[-1] = RecordingAttempt(
                        attempt=attempt.attempt,
                        delay_ms=attempt.delay_ms,
                        started_at=attempt.started_at,
                        completed_at=attempt.completed_at,
                        provider_status_code=attempt.provider_status_code,
                        result="transport_error",
                        error=f"s3_upload: {e}",
                    )
                    continue

                logger.info(
                    "recording_uploaded",
                    extra={
                        "interaction_id": interaction_id,
                        "attempt": i,
                        "s3_key": s3_key,
                    },
                )
                return RecordingSuccess(s3_key=s3_key, attempts=attempts)

            if attempt.result == "no_recording":
                logger.info(
                    "recording_no_recording",
                    extra={
                        "interaction_id": interaction_id,
                        "attempt": i,
                        "reason": NO_RECORDING_REASON,
                    },
                )
                return RecordingNoRecording(attempts=attempts)

            if attempt.result == "error_5xx":
                consecutive_5xx += 1
                if consecutive_5xx >= PROVIDER_UNHEALTHY_THRESHOLD:
                    logger.error(
                        "recording_provider_unhealthy",
                        extra={
                            "interaction_id": interaction_id,
                            "consecutive_5xx": consecutive_5xx,
                            "last_status": attempt.provider_status_code,
                        },
                    )
            else:
                consecutive_5xx = 0

        # Exhausted — dead-letter
        last = attempts[-1]
        final_error = last.error or f"all {len(BACKOFF_SCHEDULE)} attempts exhausted (last status {last.provider_status_code})"
        logger.error(
            "recording_dead_letter",
            extra={
                "interaction_id": interaction_id,
                "attempts": len(attempts),
                "final_error": final_error,
                "last_status": last.provider_status_code,
            },
        )
        return RecordingDeadLetter(attempts=attempts, final_error=final_error)

    # --- internal helpers --------------------------------------------------

    async def _one_attempt(
        self,
        attempt_number: int,
        delay_ms: int,
        call_sid: str,
        exotel_account_id: str,
        interaction_id: str,
    ) -> tuple[RecordingAttempt, Optional[ProviderResponse]]:
        """Returns (attempt_record, response). Response is None on transport error."""
        started = datetime.now(timezone.utc)

        try:
            resp = await self._provider.fetch_recording_url(call_sid, exotel_account_id)
        except Exception as e:
            completed = datetime.now(timezone.utc)
            attempt = RecordingAttempt(
                attempt=attempt_number,
                delay_ms=delay_ms,
                started_at=started,
                completed_at=completed,
                provider_status_code=None,
                result="transport_error",
                error=str(e),
            )
            self._log_attempt(interaction_id, attempt)
            return attempt, None

        completed = datetime.now(timezone.utc)
        result, error = self._classify(resp)

        attempt = RecordingAttempt(
            attempt=attempt_number,
            delay_ms=delay_ms,
            started_at=started,
            completed_at=completed,
            provider_status_code=resp.status_code,
            result=result,
            error=error,
        )
        self._log_attempt(interaction_id, attempt)
        return attempt, resp

    @staticmethod
    def _classify(resp: ProviderResponse) -> tuple[str, Optional[str]]:
        """Map a provider response to one of our result tags."""
        if resp.error is not None:
            return ("transport_error", resp.error)

        sc = resp.status_code
        if sc == 200:
            if resp.recording_url:
                return ("success", None)
            return ("malformed", "200 response with no recording_url")

        if sc == 404:
            if resp.reason == NO_RECORDING_REASON:
                return ("no_recording", None)
            return ("retry", None)

        if 500 <= sc < 600:
            return ("error_5xx", f"provider returned {sc}")

        return ("retry", f"unexpected status {sc}")

    def _jittered_delay(self, base_seconds: float) -> float:
        """Apply ±JITTER fraction. Never returns a value below 1 second."""
        factor = 1.0 + self._rng.uniform(-JITTER, JITTER)
        return max(1.0, base_seconds * factor)

    @staticmethod
    def _log_attempt(interaction_id: str, attempt: RecordingAttempt) -> None:
        logger.info(
            "recording_attempt",
            extra={
                "interaction_id": interaction_id,
                "attempt": attempt.attempt,
                "delay_ms": attempt.delay_ms,
                "provider_status_code": attempt.provider_status_code,
                "result": attempt.result,
                "error": attempt.error,
            },
        )
