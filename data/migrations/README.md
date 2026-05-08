# Migrations

Hand-rolled SQL migrations for the post-call pipeline v2 schema. See `SUBMISSION.md` §10 for the full design rationale and §10.9 for the migration strategy.

## Files

| File | Purpose |
|---|---|
| `001_post_call_pipeline_v2.up.sql`   | Adds 8 columns to `interactions` + 7 new tables specified in §10. |
| `001_post_call_pipeline_v2.down.sql` | Reverses 001 — destructive of new data only; pre-migration data is untouched. |

## What 001 adds

- 8 new columns + 2 indices on `interactions` (lane, analysis_status, recording_status, …)
- `analysis_results` — append-only history, one row per LLM attempt
- `processing_attempts` — idempotency spine
- `outbox` — transactional outbox for side effects (with a unique partial index that makes webhook delivery idempotent)
- `transcript_analysis_cache` — content-hash dedup for the cold lane
- `customer_budgets` — per-customer weight + floor + lane policy
- `recording_dead_letter` and `analysis_dead_letter` — terminal failure stores

## Apply against local Postgres

After `docker-compose up -d` (Postgres + Redis):

```bash
psql postgresql://postgres:postgres@localhost:5432/voicebot \
    -f data/migrations/001_post_call_pipeline_v2.up.sql
```

## Roll back

```bash
psql postgresql://postgres:postgres@localhost:5432/voicebot \
    -f data/migrations/001_post_call_pipeline_v2.down.sql
```

## Verify

After apply, `\dt` in `psql` should list the original 3 tables (`leads`, `sessions`, `interactions`) plus the 7 new tables. `\d interactions` should show the 8 added columns.

A quick smoke check:

```sql
SELECT count(*) FROM analysis_results;       -- 0
SELECT count(*) FROM processing_attempts;    -- 0
SELECT count(*) FROM outbox;                 -- 0
SELECT count(*) FROM customer_budgets;       -- 0

SELECT column_name FROM information_schema.columns
WHERE table_name = 'interactions' AND column_name IN
  ('lane', 'analysis_status', 'analysis_source', 'analysis_completed_at',
   'analysis_result_id', 'triage_confidence', 'recording_status', 'recording_attempt_count');
-- expect 8 rows
```

## Future work

This is hand-rolled SQL — applied state is not tracked. Adopting Alembic is the v2 follow-up (`SUBMISSION.md` §15 item 11).
