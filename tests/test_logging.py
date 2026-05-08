"""
Tests for the structured logging module — SUBMISSION.md §9 + §11.2.

Two surfaces:
  - JSONFormatter: structured output is valid JSON with the expected shape and
    every `extra` field is preserved.
  - PIIRedactionFilter: phone numbers, emails, and known-PII keys are stripped
    before formatting.
"""
from __future__ import annotations

import io
import json
import logging
from uuid import uuid4

import pytest

from src.utils.logging import (
    JSONFormatter,
    PIIRedactionFilter,
    configure_logging,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_logger(name: str, *, redact: bool = True) -> tuple[logging.Logger, io.StringIO]:
    """Builds a logger that writes JSON output into an in-memory buffer."""
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(JSONFormatter())
    if redact:
        handler.addFilter(PIIRedactionFilter())

    logger = logging.getLogger(f"test.{name}.{uuid4()}")
    logger.handlers.clear()
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    return logger, buf


def _captured_records(buf: io.StringIO) -> list[dict]:
    return [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]


# ---------------------------------------------------------------------------
# JSON formatter
# ---------------------------------------------------------------------------

def test_emits_valid_json():
    logger, buf = _make_logger("formatter")
    logger.info("scheduler_granted", extra={"interaction_id": "i-001"})
    [record] = _captured_records(buf)
    assert isinstance(record, dict)


def test_payload_has_expected_top_level_fields():
    logger, buf = _make_logger("formatter")
    logger.info("scheduler_granted", extra={"interaction_id": "i-001"})
    [record] = _captured_records(buf)
    assert set(record.keys()) >= {"timestamp", "level", "event", "logger"}
    assert record["level"] == "INFO"
    assert record["event"] == "scheduler_granted"


def test_extra_fields_appear_in_output():
    logger, buf = _make_logger("formatter")
    logger.info(
        "scheduler_granted",
        extra={
            "interaction_id": "i-001",
            "customer_id": "cust-a",
            "campaign_id": "camp-1",
            "lane": "hot",
            "attempt": 1,
            "post_acquire_tpm": 4500,
        },
    )
    [record] = _captured_records(buf)
    assert record["interaction_id"] == "i-001"
    assert record["customer_id"] == "cust-a"
    assert record["campaign_id"] == "camp-1"
    assert record["lane"] == "hot"
    assert record["attempt"] == 1
    assert record["post_acquire_tpm"] == 4500


def test_exception_info_captured():
    logger, buf = _make_logger("formatter")
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        logger.exception("scheduler_unavailable", extra={"interaction_id": "i-002"})
    [record] = _captured_records(buf)
    assert "exception" in record
    assert "RuntimeError: boom" in record["exception"]


def test_non_serializable_value_falls_back_to_str():
    """An object without a JSON encoding shouldn't crash the formatter."""
    logger, buf = _make_logger("formatter")

    class Custom:
        def __repr__(self) -> str:
            return "Custom()"

    logger.info("event", extra={"interaction_id": "i-003", "custom": Custom()})
    [record] = _captured_records(buf)
    assert record["custom"] == "Custom()"


def test_internal_logrecord_attrs_not_leaked():
    """Internal LogRecord attributes should not appear as JSON fields."""
    logger, buf = _make_logger("formatter")
    logger.info("event", extra={"interaction_id": "i-004"})
    [record] = _captured_records(buf)
    # These are LogRecord internals that should NOT be in the output
    for forbidden in ("name", "msg", "args", "levelno", "pathname", "filename",
                      "module", "lineno", "funcName", "created", "msecs",
                      "process", "processName", "thread", "threadName"):
        assert forbidden not in record, (
            f"{forbidden} leaked into JSON output: {record}"
        )


# ---------------------------------------------------------------------------
# PII redaction
# ---------------------------------------------------------------------------

def test_phone_number_in_string_field_redacted():
    logger, buf = _make_logger("redact")
    logger.info(
        "interaction_received",
        extra={
            "interaction_id": "i-100",
            "raw_payload": "Customer phone: +919876543210, please call back",
        },
    )
    [record] = _captured_records(buf)
    assert "+919876543210" not in record["raw_payload"]
    assert "[REDACTED-PHONE]" in record["raw_payload"]


def test_email_in_string_field_redacted():
    logger, buf = _make_logger("redact")
    logger.info(
        "crm_push",
        extra={
            "interaction_id": "i-101",
            "destination": "Send to priya@company.com per request",
        },
    )
    [record] = _captured_records(buf)
    assert "priya@company.com" not in record["destination"]
    assert "[REDACTED-EMAIL]" in record["destination"]


def test_always_redact_keys_replaced_wholesale():
    """`transcript`, `phone`, `email`, etc. are replaced with [REDACTED]."""
    logger, buf = _make_logger("redact")
    logger.info(
        "interaction_loaded",
        extra={
            "interaction_id": "i-102",
            "transcript": [
                {"role": "agent", "content": "Hello"},
                {"role": "customer", "content": "Hi"},
            ],
            "phone": "+919876543210",
            "email": "test@example.com",
            "recording_url": "https://exotel/rec/abc?token=secret",
        },
    )
    [record] = _captured_records(buf)
    assert record["transcript"] == "[REDACTED]"
    assert record["phone"] == "[REDACTED]"
    assert record["email"] == "[REDACTED]"
    assert record["recording_url"] == "[REDACTED]"


def test_redact_filter_does_not_drop_records():
    """The filter must NEVER suppress a log record."""
    logger, buf = _make_logger("redact")
    logger.info("event_with_pii", extra={"phone": "+1234567890"})
    logger.info("event_without_pii", extra={"interaction_id": "i-103"})
    records = _captured_records(buf)
    assert len(records) == 2


def test_uuid_like_strings_not_falsely_redacted():
    """interaction_id UUIDs and large numeric IDs should not be redacted."""
    logger, buf = _make_logger("redact")
    interaction_id = "f0000000-0000-0000-0000-000000000001"
    logger.info(
        "scheduler_granted",
        extra={
            "interaction_id": interaction_id,
            "customer_id": "cust-a",
            "post_acquire_tpm": 89500,
            "attempt": 1,
        },
    )
    [record] = _captured_records(buf)
    assert record["interaction_id"] == interaction_id
    assert record["post_acquire_tpm"] == 89500


def test_non_string_fields_pass_through_redaction_unchanged():
    logger, buf = _make_logger("redact")
    logger.info(
        "event",
        extra={
            "interaction_id": "i-104",
            "tokens_used": 1500,
            "latency_ms": 432.5,
            "is_hot": True,
            "metadata": {"foo": "bar"},
        },
    )
    [record] = _captured_records(buf)
    assert record["tokens_used"] == 1500
    assert record["latency_ms"] == 432.5
    assert record["is_hot"] is True
    assert record["metadata"] == {"foo": "bar"}


def test_phone_redaction_in_message_itself():
    """PII in the log message string (not just `extra`) is also redacted."""
    logger, buf = _make_logger("redact")
    logger.info(
        "Calling customer at +919876543210 now",
        extra={"interaction_id": "i-105"},
    )
    [record] = _captured_records(buf)
    assert "+919876543210" not in record["event"]
    assert "[REDACTED-PHONE]" in record["event"]


# ---------------------------------------------------------------------------
# configure_logging() one-call setup
# ---------------------------------------------------------------------------

def test_configure_logging_replaces_root_handlers():
    buf = io.StringIO()
    configure_logging(handler=logging.StreamHandler(buf))

    logger = logging.getLogger("test.configure")
    logger.info("ready", extra={"interaction_id": "i-200"})

    [record] = [
        json.loads(line) for line in buf.getvalue().splitlines() if line.strip()
    ]
    assert record["event"] == "ready"
    assert record["interaction_id"] == "i-200"

    # Cleanup — leave the root logger in a clean state for other tests
    logging.getLogger().handlers.clear()


def test_configure_logging_redact_off_skips_filter():
    buf = io.StringIO()
    configure_logging(redact_pii=False, handler=logging.StreamHandler(buf))

    logger = logging.getLogger("test.no_redact")
    logger.info("call", extra={"phone": "+919876543210"})

    [record] = [
        json.loads(line) for line in buf.getvalue().splitlines() if line.strip()
    ]
    # With redact_pii=False, the value is NOT replaced
    assert record["phone"] == "+919876543210"

    logging.getLogger().handlers.clear()
