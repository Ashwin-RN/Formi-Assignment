"""
Tests for the triage worker — SUBMISSION.md §6.

Two test layers:

  1. Deterministic logic tests using a stub classifier. These verify that the
     two-stage cascade, lane-assignment rules, and §6.3 lane-upgrade rule are
     correct given a known classifier prediction. Fast and reliable — should
     never flake.

  2. End-to-end fixture tests using the real ZeroShotClassifier. These prove the
     classifier loads, runs, and produces sensible lanes for the documented
     fixtures. They are slower (model load ~5s) and the *cold* fixtures' exact
     classifier output is allowed to vary — what matters is that the *lane*
     decision is correct.

For v1 (zero-shot) the classifier's accuracy on our specific transcripts is
unmeasured (§14.1). The §6.3 safety net is what makes v1 acceptable, so we
test that the safety net works rather than asserting any specific accuracy
number on the classifier itself.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import pytest

from src.services.scheduler import Lane
from src.services.triage import (
    DISPOSITIONS,
    DEFAULT_HOT_DISPOSITIONS,
    HOT_CONFIDENCE_THRESHOLD,
    LANE_UPGRADE_THRESHOLD,
    SKIPPABLE_DISPOSITIONS,
    SKIP_CONFIDENCE_THRESHOLD,
    TriageResult,
    TriageWorker,
    ZeroShotClassifier,
)


FIXTURES_PATH = Path(__file__).parent / "fixtures" / "sample_transcripts.json"


# ---------------------------------------------------------------------------
# Stub classifier — for fast deterministic tests of the assignment logic
# ---------------------------------------------------------------------------

class StubClassifier:
    """Returns a fixed prediction so we can test the lane-assignment logic in isolation."""

    def __init__(self, label: str, confidence: float):
        self.label = label
        self.confidence = confidence

    def classify(self, text: str) -> tuple[str, float, dict[str, float]]:
        return (self.label, self.confidence, {self.label: self.confidence})


# ---------------------------------------------------------------------------
# Stage A — heuristics
# ---------------------------------------------------------------------------

def test_short_transcript_skips_llm():
    """AC8: transcripts under 4 turns never reach the LLM."""
    worker = TriageWorker(StubClassifier("not_interested", 0.9))
    transcript = [
        {"role": "agent", "content": "Hello"},
        {"role": "customer", "content": "Wrong number"},
    ]
    result = worker.triage(transcript)
    assert result.lane == Lane.SKIP
    assert result.source == "heuristic_short"


def test_wrong_number_phrase_routes_to_skip():
    """The 'wrong number' regex catches a 4+ turn transcript."""
    worker = TriageWorker(StubClassifier("considering", 0.9))
    transcript = [
        {"role": "agent", "content": "Hello, am I speaking with Mr. Sharma?"},
        {"role": "customer", "content": "This is the wrong number, please don't call here."},
        {"role": "agent", "content": "I apologise for the disturbance."},
        {"role": "customer", "content": "Goodbye."},
    ]
    result = worker.triage(transcript)
    assert result.lane == Lane.SKIP
    assert result.source == "heuristic_skip"


def test_explicit_do_not_call_routes_to_skip():
    """'not interested ... don't call again' regex hits."""
    worker = TriageWorker(StubClassifier("considering", 0.9))
    transcript = [
        {"role": "agent", "content": "Hello, this is XYZ Insurance."},
        {"role": "customer", "content": "I am not interested. Please don't call again."},
        {"role": "agent", "content": "Sorry to disturb you, ma'am."},
        {"role": "customer", "content": "Thanks bye."},
    ]
    result = worker.triage(transcript)
    assert result.lane == Lane.SKIP
    assert result.source == "heuristic_skip"


# ---------------------------------------------------------------------------
# Stage B — lane-assignment rules with a stubbed classifier
# ---------------------------------------------------------------------------

def test_high_confidence_hot_disposition_routes_to_hot():
    worker = TriageWorker(StubClassifier("rebook_confirmed", 0.85))
    transcript = _long_transcript("agent: foo\ncustomer: bar")
    result = worker.triage(transcript)
    assert result.lane == Lane.HOT
    assert result.source == "classifier"
    assert result.tentative_call_stage == "rebook_confirmed"


def test_low_confidence_hot_disposition_routes_to_cold():
    """A hot label below HOT_CONFIDENCE_THRESHOLD does not get the hot lane."""
    very_low = HOT_CONFIDENCE_THRESHOLD * 0.5
    worker = TriageWorker(StubClassifier("rebook_confirmed", very_low))
    transcript = _long_transcript("agent: foo\ncustomer: bar")
    result = worker.triage(transcript)
    assert result.lane == Lane.COLD


def test_high_confidence_cold_disposition_routes_to_cold():
    worker = TriageWorker(StubClassifier("considering", 0.8))
    transcript = _long_transcript("agent: foo\ncustomer: bar")
    result = worker.triage(transcript)
    assert result.lane == Lane.COLD


# ---------------------------------------------------------------------------
# §6.3 — lane upgrade safety net
# ---------------------------------------------------------------------------

def test_lane_upgrade_low_confidence_with_hot_keyword():
    """A cold prediction at low confidence + a hot keyword → upgraded to hot."""
    just_under = LANE_UPGRADE_THRESHOLD - 0.05
    worker = TriageWorker(StubClassifier("considering", just_under))
    transcript = [
        {"role": "agent", "content": "Would you like to book a demo this week?"},
        {"role": "customer", "content": "Maybe... I have to check my calendar."},
        {"role": "agent", "content": "Sure, when works?"},
        {"role": "customer", "content": "Let me think and get back."},
    ]
    result = worker.triage(transcript)
    assert result.lane == Lane.HOT
    assert result.source == "lane_upgrade"


def test_no_lane_upgrade_when_no_hot_keyword():
    """Same low confidence, but no hot keyword → stays cold."""
    just_under = LANE_UPGRADE_THRESHOLD - 0.05
    worker = TriageWorker(StubClassifier("considering", just_under))
    transcript = [
        {"role": "agent", "content": "How is your day going?"},
        {"role": "customer", "content": "Fine, fine."},
        {"role": "agent", "content": "Anything we can help with?"},
        {"role": "customer", "content": "Not really."},
    ]
    result = worker.triage(transcript)
    assert result.lane == Lane.COLD


def test_no_lane_upgrade_when_confidence_above_threshold():
    """Confidence at or above threshold does not trigger the upgrade rule."""
    above = LANE_UPGRADE_THRESHOLD + 0.05
    worker = TriageWorker(StubClassifier("considering", above))
    transcript = [
        {"role": "agent", "content": "Would you like to book a demo?"},
        {"role": "customer", "content": "I'm thinking about it."},
        {"role": "agent", "content": "OK."},
        {"role": "customer", "content": "Bye."},
    ]
    result = worker.triage(transcript)
    assert result.lane == Lane.COLD


def test_skip_via_classifier_high_confidence_skippable():
    """§6.2: Stage B confidence ≥ 0.95 on a skippable label → skip lane."""
    worker = TriageWorker(StubClassifier("not_interested", SKIP_CONFIDENCE_THRESHOLD + 0.01))
    transcript = _long_transcript(
        "agent: hi\ncustomer: not into it\nagent: ok\ncustomer: bye"
    )
    result = worker.triage(transcript)
    assert result.lane == Lane.SKIP
    assert result.source == "classifier"


# ---------------------------------------------------------------------------
# End-to-end with the real classifier
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def real_classifier():
    """Module-scoped — load the model once for all e2e tests."""
    return ZeroShotClassifier()


@pytest.fixture(scope="module")
def real_worker(real_classifier):
    return TriageWorker(real_classifier)


@pytest.fixture(scope="module")
def fixtures():
    with open(FIXTURES_PATH) as f:
        return json.load(f)["transcripts"]


def test_classifier_loads_and_runs(real_classifier):
    """Smoke test: the model loads and produces a valid label + confidence."""
    label, confidence, all_scores = real_classifier.classify(
        "agent: Hi\ncustomer: I want to book a demo for tomorrow."
    )
    assert label in DISPOSITIONS
    assert 0.0 <= confidence <= 1.0
    assert sum(all_scores.values()) == pytest.approx(1.0, abs=1e-3)


# Hot fixtures — must end up in the hot lane. Misclassification is a real bug.
HOT_FIXTURE_KEYS = ["rebook_confirmed", "demo_booked", "escalation_needed"]

@pytest.mark.parametrize("fixture_key", HOT_FIXTURE_KEYS)
def test_hot_fixtures_routed_to_hot_lane(real_worker, fixtures, fixture_key):
    transcript = fixtures[fixture_key]["transcript"]
    result = real_worker.triage(transcript)
    assert result.lane == Lane.HOT, (
        f"{fixture_key} should be hot; got lane={result.lane.value}, "
        f"label={result.tentative_call_stage}, confidence={result.confidence:.2f}, "
        f"source={result.source}"
    )


# Skip fixtures — heuristic-handled. Must hit the heuristic, not the classifier.
def test_short_call_hangup_routed_to_skip(real_worker, fixtures):
    transcript = fixtures["short_call_hangup"]["transcript"]
    result = real_worker.triage(transcript)
    assert result.lane == Lane.SKIP
    assert result.source == "heuristic_short"


# Cold fixtures — best-effort. We document the lane each one *should* receive,
# but classifier accuracy on cold cases is allowed to vary in v1 (§14.1). What
# matters is that they don't get falsely promoted to hot — that would be
# overconsumption of LLM quota.
COLD_FIXTURE_KEYS = ["not_interested", "callback_requested", "already_purchased", "hinglish_ambiguous"]

@pytest.mark.parametrize("fixture_key", COLD_FIXTURE_KEYS)
def test_cold_fixtures_not_falsely_promoted_to_hot(real_worker, fixtures, fixture_key):
    """Cold fixtures should land in skip or cold — never hot purely from classifier.

    The §6.3 lane upgrade can route some to hot if a hot keyword is present and
    confidence is low; that's by design and is acceptable for a few percent of
    traffic. We just verify that confident hot-disposition predictions don't
    happen on these fixtures (which would indicate classifier confusion).
    """
    transcript = fixtures[fixture_key]["transcript"]
    result = real_worker.triage(transcript)
    if result.lane == Lane.HOT:
        # Allowed only via lane_upgrade (low-confidence safety net), not via the
        # classifier itself confidently picking a hot disposition.
        assert result.source == "lane_upgrade", (
            f"{fixture_key} unexpectedly routed to hot via {result.source}; "
            f"label={result.tentative_call_stage}, confidence={result.confidence:.2f}"
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _long_transcript(text: str) -> list[dict]:
    """Return a 4-turn transcript so length-gate doesn't apply.

    Used by Stage B tests where we don't care about transcript content (the
    classifier is stubbed). The actual `text` argument is ignored.
    """
    return [
        {"role": "agent", "content": "Hello, this is the agent."},
        {"role": "customer", "content": "Hi."},
        {"role": "agent", "content": "How can I help?"},
        {"role": "customer", "content": "Just looking around for now."},
    ]
