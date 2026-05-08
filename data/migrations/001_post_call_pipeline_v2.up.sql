-- Migration 001 UP: Post-Call Pipeline v2
--
-- Adds the schema additions specified in SUBMISSION.md §10.
-- This migration is additive: no existing data is modified, no columns are renamed,
-- no tables are dropped. Existing application code continues to work; new code uses
-- the new tables/columns.
--
-- Run order:
--   1. ALTER existing interactions table to add new columns + indices (§10.1)
--   2. CREATE new tables in dependency order (§10.2 - §10.7)
--
-- Paired down script: 001_post_call_pipeline_v2.down.sql

BEGIN;

-- =============================================================================
-- 1. Additions to the interactions table  (SUBMISSION.md §10.1)
-- =============================================================================

ALTER TABLE interactions
    ADD COLUMN lane                     VARCHAR(16),
    ADD COLUMN analysis_status          VARCHAR(20)   DEFAULT 'pending',
    ADD COLUMN analysis_source          VARCHAR(32),
    ADD COLUMN analysis_completed_at    TIMESTAMPTZ,
    ADD COLUMN analysis_result_id       UUID,
    ADD COLUMN triage_confidence        NUMERIC(4,3),
    ADD COLUMN recording_status         VARCHAR(20)   DEFAULT 'pending',
    ADD COLUMN recording_attempt_count  INTEGER       DEFAULT 0;

COMMENT ON COLUMN interactions.lane              IS 'skip | hot | cold — set by triage worker';
COMMENT ON COLUMN interactions.analysis_status   IS 'pending | in_progress | completed | failed';
COMMENT ON COLUMN interactions.analysis_source   IS 'skip_heuristic | cache_hit | llm_full | llm_mini';
COMMENT ON COLUMN interactions.analysis_result_id IS 'Logical pointer to analysis_results.id; FK not enforced to allow replay/soft-delete scenarios';
COMMENT ON COLUMN interactions.recording_status  IS 'pending | uploaded | no_recording | dead_letter';

CREATE INDEX idx_interactions_lane_status
    ON interactions(lane, analysis_status);

CREATE INDEX idx_interactions_analysis_status
    ON interactions(analysis_status)
    WHERE analysis_status IN ('pending', 'in_progress');

-- =============================================================================
-- 2. New tables, in dependency order  (SUBMISSION.md §10.2 - §10.7)
-- =============================================================================

-- 2.1  analysis_results — append-only history, one row per attempt (§10.2)
CREATE TABLE analysis_results (
    id                  UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id      UUID         NOT NULL REFERENCES interactions(id),
    attempt_number      INTEGER      NOT NULL,
    lane                VARCHAR(16)  NOT NULL,
    model               VARCHAR(64)  NOT NULL,
    call_stage          VARCHAR(64),
    entities            JSONB        DEFAULT '{}',
    summary             TEXT,
    raw_response        JSONB,
    tokens_estimated    INTEGER,
    tokens_actual       INTEGER,
    latency_ms          INTEGER,
    analysis_source     VARCHAR(32)  NOT NULL,
    transcript_hash     CHAR(64),    -- SHA-256 of normalised transcript, used as cache key
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    UNIQUE (interaction_id, attempt_number)
);

CREATE INDEX idx_results_interaction ON analysis_results(interaction_id);
CREATE INDEX idx_results_hash        ON analysis_results(transcript_hash);

-- 2.2  processing_attempts — idempotency spine (§10.3)
CREATE TABLE processing_attempts (
    id                  UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id      UUID         NOT NULL REFERENCES interactions(id),
    attempt_number      INTEGER      NOT NULL,
    worker_id           VARCHAR(64),
    lane                VARCHAR(16)  NOT NULL,
    status              VARCHAR(20)  NOT NULL,    -- running | succeeded | failed | timeout
    started_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ,
    error_message       TEXT,
    error_code          VARCHAR(64),
    analysis_result_id  UUID         REFERENCES analysis_results(id),

    UNIQUE (interaction_id, attempt_number)
);

CREATE INDEX idx_attempts_status_started ON processing_attempts(status, started_at);

-- 2.3  outbox — transactional outbox for side effects (§10.4)
CREATE TABLE outbox (
    id                UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id    UUID         NOT NULL REFERENCES interactions(id),
    customer_id       UUID         NOT NULL,
    kind              VARCHAR(32)  NOT NULL,
    payload           JSONB        NOT NULL,
    status            VARCHAR(20)  NOT NULL DEFAULT 'pending',
    attempts          INTEGER      NOT NULL DEFAULT 0,
    max_attempts      INTEGER      NOT NULL DEFAULT 5,
    next_attempt_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    claimed_by        VARCHAR(64),
    claimed_at        TIMESTAMPTZ,
    last_error        TEXT,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    completed_at      TIMESTAMPTZ
);

COMMENT ON COLUMN outbox.kind IS
    'triage_pending | hot_pending | cold_pending | recording_pending | signal_jobs | lead_stage_update';

CREATE INDEX idx_outbox_pending     ON outbox(kind, next_attempt_at) WHERE status = 'pending';
CREATE INDEX idx_outbox_in_progress ON outbox(claimed_at)            WHERE status = 'in_progress';
CREATE INDEX idx_outbox_interaction ON outbox(interaction_id);

-- Enforces idempotent webhook delivery (§12.2): one triage_pending row per interaction.
-- A duplicate webhook from Exotel hits ON CONFLICT DO NOTHING and is swallowed.
CREATE UNIQUE INDEX idx_outbox_triage_unique
    ON outbox(interaction_id)
    WHERE kind = 'triage_pending';

-- 2.4  transcript_analysis_cache — content-hash dedup for the cold lane (§10.5)
CREATE TABLE transcript_analysis_cache (
    transcript_hash  CHAR(64)     PRIMARY KEY,
    call_stage       VARCHAR(64)  NOT NULL,
    entities         JSONB        DEFAULT '{}',
    summary          TEXT,
    model            VARCHAR(64)  NOT NULL,
    hit_count        INTEGER      NOT NULL DEFAULT 0,
    last_hit_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- 2.5  customer_budgets — per-customer weight + floor + lane policy (§10.6)
CREATE TABLE customer_budgets (
    customer_id            UUID          PRIMARY KEY,
    weight                 NUMERIC(6,2)  NOT NULL DEFAULT 1.0,
    floor_tpm              INTEGER       NOT NULL DEFAULT 500,
    hot_lane_dispositions  TEXT[]        NOT NULL
        DEFAULT ARRAY['rebook_confirmed', 'demo_booked', 'escalation_needed'],
    notes                  TEXT,
    updated_at             TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE customer_budgets IS
    'Per-customer scheduler config. Hot-reloaded by the scheduler every 30s. See §5.4.';

-- 2.6  Dead-letter queues (§10.7)
CREATE TABLE recording_dead_letter (
    id              UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id  UUID         NOT NULL REFERENCES interactions(id),
    attempt_history JSONB        NOT NULL,
    final_error     TEXT,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    replayed_at     TIMESTAMPTZ
);

CREATE TABLE analysis_dead_letter (
    id              UUID         PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id  UUID         NOT NULL REFERENCES interactions(id),
    payload         JSONB        NOT NULL,
    attempt_history JSONB        NOT NULL,
    final_error     TEXT,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    replayed_at     TIMESTAMPTZ
);

COMMIT;
