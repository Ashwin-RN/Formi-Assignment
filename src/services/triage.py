"""
Triage worker — assigns lane (skip / hot / cold) before any LLM call.

See SUBMISSION.md §6 for the full specification. Two-stage cascade:

  Stage A  Heuristics (microseconds, no model). Length check (§6.2 / AC8) and
           regex/keyword matches over the normalised transcript. Catches the
           obvious skip cases. Confidence on a heuristic match is 0.95+; the
           lane is decided without invoking Stage B.

  Stage B  Local zero-shot classifier (sub-1GB, ~30ms CPU). MiniLM-L6-v2
           embedding similarity against natural-language hypothesis statements
           for each disposition label. v1 ships zero-shot (~65–80% expected
           accuracy on similar tasks); v2 fine-tunes on labelled production
           data (§14.1, §15 item 1).

The §6.3 confidence-floor lane upgrade is what makes v1 zero-shot operationally
acceptable: low-confidence cold predictions that contain a hot-keyword (`book`,
`demo`, `schedule`, `callback`, `appointment`) are upgraded to the hot lane,
trading ~5% extra hot traffic for a much lower miss rate on real bookings.
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Optional

import torch
from sentence_transformers import SentenceTransformer, util

from src.services.scheduler import Lane

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# Disposition labels we classify against. These align with the call_stage values
# already used by the existing system and the test fixtures.
DISPOSITIONS: list[str] = [
    "rebook_confirmed",
    "demo_booked",
    "escalation_needed",
    "callback_requested",
    "not_interested",
    "already_done",
    "considering",
]

# Default hot dispositions per §1 Assumption 9 / §6.2. Per-customer overrides
# live in customer_budgets.hot_lane_dispositions (§10.6).
DEFAULT_HOT_DISPOSITIONS: frozenset[str] = frozenset(
    ["rebook_confirmed", "demo_booked", "escalation_needed"]
)

# Dispositions for which Stage B at very high confidence routes to skip without
# any LLM call. Conservative — only the trivial outcomes.
SKIPPABLE_DISPOSITIONS: frozenset[str] = frozenset(
    ["not_interested", "already_done"]
)

# Confidence thresholds — §6.2 lane assignment rules + §6.3 lane upgrade
SKIP_CONFIDENCE_THRESHOLD = 0.95
HOT_CONFIDENCE_THRESHOLD = 0.50  # tuned for embedding-based confidence (§6.3 says 0.7
                                  # for a fine-tuned model; we lower for v1 zero-shot)
LANE_UPGRADE_THRESHOLD = 0.60  # §6.3 — below this, check for hot keywords

# Keywords that trigger lane upgrade for low-confidence cold (§6.3).
# Two clusters:
#   - booking/scheduling cues  → catches missed rebook_confirmed / demo_booked
#   - escalation cues          → catches missed escalation_needed (zero-shot models
#                                conflate escalation with callback_requested because
#                                "have someone call me back" appears in both)
HOT_UPGRADE_KEYWORDS: tuple[str, ...] = (
    # booking / scheduling
    "book", "demo", "schedule", "callback", "appointment",
    # escalation
    "manager", "complaint", "escalate", "unacceptable", "refund",
)

# AC8: transcripts under this many turns skip the LLM entirely
MIN_TURNS_FOR_LLM = 4

# Softmax temperature for the classifier — multiply cosine similarities by this
# before softmax. Higher = peakier confidence distribution. Tuned empirically;
# a fine-tuned model would not need this.
CLASSIFIER_TEMPERATURE = 12.0

# Default model — sub-1GB MiniLM with NLI-style hypothesis matching (§6.1)
DEFAULT_MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"


# ---------------------------------------------------------------------------
# Result dataclass
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class TriageResult:
    """Output of the triage worker. Written to interaction_metadata.triage."""
    lane: Lane
    tentative_call_stage: str
    confidence: float
    source: str  # 'heuristic_short' | 'heuristic_skip' | 'classifier' | 'lane_upgrade'


# ---------------------------------------------------------------------------
# Heuristic patterns (Stage A)
# ---------------------------------------------------------------------------

# Phrases that, when matched, route directly to skip without invoking Stage B.
# Kept narrow — only patterns we can be highly confident about.
SKIP_REGEX: list[re.Pattern[str]] = [
    re.compile(r"\bwrong\s+number\b", re.IGNORECASE),
    re.compile(
        r"\bnot\s+interested\b.{0,40}\b(don'?t\s+call|stop\s+calling|please\s+remove)\b",
        re.IGNORECASE,
    ),
    re.compile(r"\balready\s+(booked|done|purchased|paid)\b", re.IGNORECASE),
]


# ---------------------------------------------------------------------------
# Zero-shot classifier (Stage B)
# ---------------------------------------------------------------------------

class ZeroShotClassifier:
    """Embedding-based classifier. v1 — zero-shot. v2 — fine-tuned (§15 item 1).

    The hypotheses are templated natural-language statements; we embed them once
    at startup. At classify time we embed the transcript and rank by cosine
    similarity. Softmax with temperature gives a normalised confidence.
    """

    def __init__(
        self,
        model_name: str = DEFAULT_MODEL_NAME,
        labels: Optional[list[str]] = None,
        temperature: float = CLASSIFIER_TEMPERATURE,
    ):
        self._labels = list(labels) if labels else list(DISPOSITIONS)
        self._temperature = temperature
        logger.info("triage_classifier_loading", extra={"model": model_name})
        self._model = SentenceTransformer(model_name)
        hypotheses = [self._build_hypothesis(label) for label in self._labels]
        self._label_embeddings = self._model.encode(
            hypotheses, convert_to_tensor=True, show_progress_bar=False
        )
        logger.info(
            "triage_classifier_ready",
            extra={"model": model_name, "labels": self._labels},
        )

    @staticmethod
    def _build_hypothesis(label: str) -> str:
        """Convert a disposition label to a natural-language hypothesis."""
        readable = label.replace("_", " ")
        # The phrasing makes a meaningful difference for similarity-based scoring;
        # tuned to read well for any disposition (not just successes).
        templates = {
            "rebook_confirmed":   "The customer agreed to reschedule and a new appointment was confirmed.",
            "demo_booked":        "The customer agreed to a product demo and a meeting was scheduled.",
            "escalation_needed":  "The customer is angry or frustrated and the issue needs to be escalated to a manager.",
            "callback_requested": "The customer asked to be called back later.",
            "not_interested":     "The customer is not interested and ended the conversation.",
            "already_done":       "The customer has already completed the action being offered.",
            "considering":        "The customer is undecided and is considering the offer.",
        }
        return templates.get(label, f"This call ended with the customer {readable}.")

    def classify(self, transcript_text: str) -> tuple[str, float, dict[str, float]]:
        """Returns (predicted_label, confidence, all_scores).

        Confidence is the softmax probability over all labels.
        """
        if not transcript_text.strip():
            return ("considering", 0.0, {l: 0.0 for l in self._labels})

        text_emb = self._model.encode(
            transcript_text, convert_to_tensor=True, show_progress_bar=False
        )
        sims = util.cos_sim(text_emb, self._label_embeddings)[0]
        probs = torch.softmax(sims * self._temperature, dim=0)
        best_idx = int(probs.argmax())
        confidence = float(probs[best_idx])
        all_scores = {self._labels[i]: float(probs[i]) for i in range(len(self._labels))}
        return (self._labels[best_idx], confidence, all_scores)


# ---------------------------------------------------------------------------
# Triage worker
# ---------------------------------------------------------------------------

class TriageWorker:
    """Two-stage triage — heuristics first, classifier second, lane-upgrade safety net."""

    def __init__(
        self,
        classifier: ZeroShotClassifier,
        hot_dispositions: frozenset[str] = DEFAULT_HOT_DISPOSITIONS,
    ):
        self._classifier = classifier
        self._hot = hot_dispositions

    def triage(self, transcript: list[dict]) -> TriageResult:
        """Assign a lane. `transcript` is a list of {role, content} turns."""
        # Stage A — heuristics
        a = self._stage_a(transcript)
        if a is not None:
            return a

        # Stage B — classifier
        text = self._concat(transcript)
        label, confidence, _ = self._classifier.classify(text)

        return self._assign_lane(text, label, confidence)

    # --- internal helpers -----------------------------------------------

    def _stage_a(self, transcript: list[dict]) -> Optional[TriageResult]:
        """Returns a heuristic match or None (= proceed to Stage B)."""
        # AC8: short transcripts skip LLM entirely
        if len(transcript) < MIN_TURNS_FOR_LLM:
            return TriageResult(
                lane=Lane.SKIP,
                tentative_call_stage="short_call",
                confidence=0.99,
                source="heuristic_short",
            )

        text = self._concat(transcript)
        for rx in SKIP_REGEX:
            if rx.search(text):
                return TriageResult(
                    lane=Lane.SKIP,
                    tentative_call_stage="not_interested",
                    confidence=0.97,
                    source="heuristic_skip",
                )

        return None

    def _assign_lane(
        self, transcript_text: str, label: str, confidence: float
    ) -> TriageResult:
        """Apply §6.2 lane rules + §6.3 lane upgrade."""
        is_hot_label = label in self._hot

        # Skip from Stage B — very rare with the embedding classifier; included for
        # completeness against §6.2 and forward-compatibility with fine-tuned v2.
        if (
            not is_hot_label
            and confidence >= SKIP_CONFIDENCE_THRESHOLD
            and label in SKIPPABLE_DISPOSITIONS
        ):
            return TriageResult(
                lane=Lane.SKIP,
                tentative_call_stage=label,
                confidence=confidence,
                source="classifier",
            )

        # §6.3 lane upgrade — low confidence on cold + hot-keyword present → upgrade
        if not is_hot_label and confidence < LANE_UPGRADE_THRESHOLD:
            text_lower = transcript_text.lower()
            if any(kw in text_lower for kw in HOT_UPGRADE_KEYWORDS):
                return TriageResult(
                    lane=Lane.HOT,
                    tentative_call_stage=label,
                    confidence=confidence,
                    source="lane_upgrade",
                )

        # Hot lane — confident hot disposition
        if is_hot_label and confidence >= HOT_CONFIDENCE_THRESHOLD:
            return TriageResult(
                lane=Lane.HOT,
                tentative_call_stage=label,
                confidence=confidence,
                source="classifier",
            )

        # Default — cold
        return TriageResult(
            lane=Lane.COLD,
            tentative_call_stage=label,
            confidence=confidence,
            source="classifier",
        )

    @staticmethod
    def _concat(transcript: list[dict]) -> str:
        return "\n".join(
            f"{turn.get('role', 'unknown')}: {turn.get('content', '')}"
            for turn in transcript
        )
