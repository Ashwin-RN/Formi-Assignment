-- Migration 001 DOWN: Post-Call Pipeline v2
--
-- Reverses 001_post_call_pipeline_v2.up.sql.
--
-- WARNING: This is destructive of NEW data only.
--   - Anything written to the new tables/columns since the up migration is lost.
--   - Existing pre-migration data in `leads`, `sessions`, and `interactions`
--     (excluding the columns this migration added) is untouched.
--
-- Drop order is the reverse of create order so foreign-key references resolve cleanly:
--   1. Tables that reference interactions (DLQs, outbox, processing_attempts, analysis_results)
--   2. Tables with no FK (transcript_analysis_cache, customer_budgets)
--   3. Indices on interactions
--   4. Columns added to interactions

BEGIN;

-- 1. Drop new tables (DLQs first; processing_attempts before analysis_results due to FK)

DROP TABLE IF EXISTS analysis_dead_letter;
DROP TABLE IF EXISTS recording_dead_letter;
DROP TABLE IF EXISTS customer_budgets;
DROP TABLE IF EXISTS transcript_analysis_cache;
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS processing_attempts;
DROP TABLE IF EXISTS analysis_results;

-- 2. Drop indices added to interactions

DROP INDEX IF EXISTS idx_interactions_lane_status;
DROP INDEX IF EXISTS idx_interactions_analysis_status;

-- 3. Drop columns added to interactions

ALTER TABLE interactions
    DROP COLUMN IF EXISTS lane,
    DROP COLUMN IF EXISTS analysis_status,
    DROP COLUMN IF EXISTS analysis_source,
    DROP COLUMN IF EXISTS analysis_completed_at,
    DROP COLUMN IF EXISTS analysis_result_id,
    DROP COLUMN IF EXISTS triage_confidence,
    DROP COLUMN IF EXISTS recording_status,
    DROP COLUMN IF EXISTS recording_attempt_count;

COMMIT;
