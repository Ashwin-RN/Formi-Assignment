"""
Structured logging — the correlation spine.

See SUBMISSION.md §9. Every log event in the pipeline carries the same five
fields whenever they apply:

    interaction_id  — primary correlation
    customer_id     — for per-customer queries
    campaign_id     — for per-campaign queries
    lane            — skip / hot / cold
    attempt         — for retries

Plus event-specific fields. This module provides:

  - `JSONFormatter` — emits one JSON object per log record. Suitable for
    aggregators (Datadog, Loki, CloudWatch) that parse JSON natively.
  - `PIIRedactionFilter` — strips known PII shapes (phone numbers, emails,
    raw transcript content) from log records before they're emitted (§11.2).
  - `configure_logging()` — one-call setup for the typical worker / FastAPI
    process.

The PII redaction is a *defence-in-depth* mechanism — workers should not pass
raw transcript content via `extra={}` in the first place. The filter catches
the cases where they do anyway.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from typing import Any


# ---------------------------------------------------------------------------
# JSON formatter
# ---------------------------------------------------------------------------

# Keys that LogRecord sets internally — we copy the rest into the JSON payload
# as event-specific fields. New Python versions occasionally add attributes;
# this list is conservative and may need a refresh.
_STANDARD_LOGRECORD_ATTRS = frozenset({
    "name", "msg", "args", "levelname", "levelno", "pathname", "filename",
    "module", "exc_info", "exc_text", "stack_info", "lineno", "funcName",
    "created", "msecs", "relativeCreated", "thread", "threadName",
    "processName", "process", "getMessage", "message", "asctime",
    "taskName",  # Python 3.12+
})


class JSONFormatter(logging.Formatter):
    """Emits one JSON object per log record.

    The shape is:

        {
          "timestamp": "2026-05-08T14:32:11.123+00:00",
          "level":     "INFO",
          "event":     "scheduler_granted",
          "logger":    "src.services.scheduler",
          "interaction_id": "...",
          "customer_id":    "...",
          ...other fields from extra...
        }

    Any non-JSON-safe values are passed through `str()` as a fallback.
    """

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(),
            "level": record.levelname,
            "event": record.getMessage(),
            "logger": record.name,
        }

        # Pull every extra field through to the output. Standard LogRecord
        # attributes are filtered out so the payload is just the structured
        # event data.
        for key, value in record.__dict__.items():
            if key in _STANDARD_LOGRECORD_ATTRS:
                continue
            if key.startswith("_"):
                continue
            payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str, ensure_ascii=False)


# ---------------------------------------------------------------------------
# PII redaction filter (§11.2)
# ---------------------------------------------------------------------------

# Phone numbers — international, optional + prefix, 10–15 digits, NOT preceded
# or followed by a hyphen or word character. The negative lookbehind prevents
# false positives on UUID segments (`...0000-000000000001`) and other identifiers
# that happen to contain a 10-12 digit run inside a hyphen-separated structure.
_PHONE_RE = re.compile(r"(?<![-\w])\+?\d{10,15}(?![\w-])")

# Email addresses
_EMAIL_RE = re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b")

# Keys whose VALUES are always redacted regardless of content. Catches the
# defence-in-depth case where a worker passes raw PII via `extra={}`.
_ALWAYS_REDACT_KEYS = frozenset({
    "transcript", "transcript_text", "conversation_data",
    "phone", "phone_number", "customer_phone", "lead_phone",
    "email", "email_address",
    "recording_url",  # may include short-lived signed URL with credentials
})

_REDACTED_VALUE = "[REDACTED]"


class PIIRedactionFilter(logging.Filter):
    """Mutates the LogRecord in place to strip known PII before formatting.

    Applied to records *before* the formatter runs. The filter never drops a
    record (returns True unconditionally) — it only redacts.

    What it does:
      1. Replace the value of any `extra` key in `_ALWAYS_REDACT_KEYS` with
         `[REDACTED]`. Catches workers that accidentally pass raw transcript
         or PII via `extra={'transcript': ...}`.
      2. Run regex redaction on every string-valued `extra` field, replacing
         phone numbers and emails with redaction tokens. Catches PII embedded
         inside larger string payloads (error messages, webhook bodies).
    """

    def filter(self, record: logging.LogRecord) -> bool:
        for key in list(record.__dict__.keys()):
            if key in _STANDARD_LOGRECORD_ATTRS or key.startswith("_"):
                continue

            if key in _ALWAYS_REDACT_KEYS:
                record.__dict__[key] = _REDACTED_VALUE
                continue

            value = record.__dict__[key]
            if isinstance(value, str):
                redacted = _PHONE_RE.sub("[REDACTED-PHONE]", value)
                redacted = _EMAIL_RE.sub("[REDACTED-EMAIL]", redacted)
                if redacted != value:
                    record.__dict__[key] = redacted

        # Also clean up the formatted message itself (the `event` string)
        if isinstance(record.msg, str):
            redacted_msg = _PHONE_RE.sub("[REDACTED-PHONE]", record.msg)
            redacted_msg = _EMAIL_RE.sub("[REDACTED-EMAIL]", redacted_msg)
            if redacted_msg != record.msg:
                record.msg = redacted_msg

        return True


# ---------------------------------------------------------------------------
# One-call setup
# ---------------------------------------------------------------------------

def configure_logging(
    level: int = logging.INFO,
    redact_pii: bool = True,
    handler: logging.Handler | None = None,
) -> None:
    """Configure the root logger for structured JSON output with PII redaction.

    Idempotent: replaces existing handlers on the root logger. Tests can pass
    a custom handler (e.g., a list-backed `MemoryHandler`) to capture output.
    """
    if handler is None:
        handler = logging.StreamHandler()

    handler.setFormatter(JSONFormatter())
    if redact_pii:
        handler.addFilter(PIIRedactionFilter())

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
