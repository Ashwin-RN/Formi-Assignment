# Post-Call Processing Pipeline — Design Document

**Author:** Ashwin Ravi Nair
**Date:** 2026-05-07

---

## How to run

```bash
# 1. Set up the environment
python -m venv .venv
.venv/bin/activate          # macOS / Linux
.venv\Scripts\activate      # Windows
pip install -r requirements.txt

# 2. Run the full test suite (no Docker required for the new tests)
pytest tests/ -v

# 3. (Optional) Apply the schema migration against a local Postgres
docker compose up -d
psql postgresql://postgres:postgres@localhost:5432/voicebot \
    -f data/migrations/001_post_call_pipeline_v2.up.sql
```

The test suite covers the new architecture end-to-end (scheduler, triage,
recording poller, outbox + drainer, refactored endpoint, structured logging,
plus the AC1 load-simulation test). 91 tests, ~16 seconds, no external
dependencies — Redis and Postgres are faked / abstracted for tests.

The legacy test in `tests/test_post_call.py` requires a live Redis on
`localhost:6379` (it documents the existing system's fragility) and is
auto-skipped when Redis is unavailable.

| File | What it covers |
|---|---|
| `tests/test_load_ac1.py`   | **AC1** — 1000-call burst never over-commits |
| `tests/test_scheduler.py`  | Scheduler / acquire / settle / **AC2** customer isolation |
| `tests/test_triage.py`     | Triage cascade + zero-shot classifier + **AC8** short-call skip |
| `tests/test_recording.py`  | **AC4** recording poller + DLQ |
| `tests/test_outbox.py`     | **AC3 / AC5 / AC6** durability + audit trail |
| `tests/test_endpoints.py`  | Idempotent webhook + atomic outbox write |
| `tests/test_logging.py`    | **AC10** structured logging + PII redaction |

---

## 1. Assumptions

These assumptions anchor every decision in the rest of the document. They are stated explicitly so the reviewer can challenge any of them in the follow-up — if a single assumption shifts (for example, the processing window or the active-customer count), the lane policy and budget math shift with it.

### Scale and load

1. **Campaign volume is 100,000 calls per run**, taken directly from the README. A single campaign is the planning unit — concurrency across multiple simultaneous campaigns is handled by the per-customer budget model (Section 5), not by sizing the LLM pool.
2. **Up to 50 customers run campaigns concurrently at peak.** The platform is multi-tenant; customers compete for the same shared LLM quota. 50 is a forward-looking peak that leaves headroom for growth — the current platform appears to run with fewer.
3. **Average call costs ~1,500 tokens of LLM analysis** (`LLM_AVG_TOKENS_PER_CALL` in `src/config.py`). This is treated as the *prior* for capacity planning; actual per-call cost is measured from the provider's `usage` field on every request and used for billing and budget enforcement.

### Time windows

4. **The dial window is 8 hours** — the period during which calls are actually being placed. This is not stated in the README; we treat it as the standard B2B operating window and surface it explicitly so it can be confirmed.
5. **The end-to-end processing window is 24 hours.** Hot-lane results must be available within minutes of call-end (during the dial window); cold-lane results may complete during the 16-hour "cold drain" after dialing stops, when there is no contention for the LLM pipe. Cold-lane interactions in the dashboard show `analysis_status = "queued"` or `"in_progress"` until they complete.

### LLM constraints

6. **`LLM_TOKENS_PER_MINUTE = 90,000` and `LLM_REQUESTS_PER_MINUTE = 500` are hard provider-side limits**, not soft suggestions. Exceeding them returns 429 and is treated as a system bug, not a transient error.
7. **Tokens-per-minute is the binding constraint, not requests-per-minute.** RPM capacity over 24h is 720K — well above demand. TPM capacity over 24h is 129.6M tokens; naive demand at 1,500 tokens/call × 100K calls = 150M tokens. The system must close a 14% gap through differentiated processing, deduplication, and a smaller cold-lane model.
8. **Provider features assumed available:** prompt caching (system-prompt reuse cuts repeat-call cost ~90%), a Batch API at ~50% the synchronous cost (used for the cold lane), and a smaller cheaper model variant (e.g., `gpt-4o-mini`) used for cold-lane analysis. If any of these are unavailable in the chosen provider, the cold-lane efficiency degrades but the design still functions.

### Lane definitions and SLAs

9. **Three lanes:**
   - **Skip** — no LLM cost. Triggered by transcript length (<4 turns) or high-confidence regex/keyword matches ("wrong number", "not interested don't call again", clear hangups). The fixture file `tests/fixtures/sample_transcripts.json` flags these as `expected_lane: skip`.
   - **Hot** — full-model individual analysis with a target SLA of **5 minutes from call-end to dashboard result.** Triggered by outcomes that block immediate downstream action: `rebook_confirmed`, `demo_booked`, `escalation_needed`.
   - **Cold** — smaller-model batched analysis. SLA is "before next dial day" (within 24 hours of call-end). Covers `not_interested`, `callback_requested`, `already_done`, `considering`.
10. **Lane assignment is performed by a local triage step** (heuristics + a sub-1GB transformer running in-process) before any quota is consumed. Lane is recorded on the interaction row and is auditable.

### System constraints

11. **Recording fetch is independent of LLM analysis.** The LLM reads the transcript text; the audio is for compliance and review. The two pipelines run in parallel after the call-end webhook.
12. **Idempotency is a hard requirement.** Every interaction must be safe to retry. The same `interaction_id` reaching the LLM step twice must produce one billable analysis and one final result. This is enforced via a `processing_attempts` row keyed by `(interaction_id, attempt_number)` and an idempotent result write.
13. **No analysis is "complete" until its downstream side-effects are durably queued.** Signal jobs (CRM push, WhatsApp, callback booking) move from fire-and-forget into a transactional outbox written in the same Postgres transaction as the analysis result.

### Environment and tooling

14. **All external services are mocked in tests.** No real LLM, Exotel, or S3 calls are made by the test suite. Load tests simulate provider behaviour including 429 responses, variable Exotel recording-availability latency, and S3 upload failures.
15. **The existing schema (`data/schema.sql`) is the starting point.** Schema changes are *additive* — new tables and columns — and ship with a migration. No destructive changes to existing columns.
16. **The existing API contract (`POST /session/{sid}/interaction/{iid}/end`) is preserved.** Internal behaviour changes substantially; the external contract does not, so Exotel needs no reconfiguration. This is justified in Section 12.

---

## 2. Problem Diagnosis

The README presents this as a rate-limit problem. It's bigger than that. The current system has seven categories of failure, all visible in the code, and they compound at scale. Before designing anything, we need to be precise about each.

### 2.1 The binding constraint is tokens-per-minute, not anything else

The first thing to put on the table is the math, because it determines whether *any* design can work without prioritisation:

```
LLM ceiling (config.py):       90,000 tokens/min
Average call:                  1,500 tokens
Maximum throughput:            60 full analyses/min

Capacity over 8h dial window:  90,000 × 60 × 8  =  43.2M tokens  =  28,800 calls
Capacity over 24h window:      90,000 × 60 × 24 = 129.6M tokens  =  86,400 calls

Demand (campaign):             100,000 calls
Naive token demand:            100,000 × 1,500  = 150.0M tokens

Shortfall (24h, naive):        20.4M tokens  (~14%)
Shortfall (8h dial only):      71% of calls cannot complete
```

Two things follow from this:

1. **Differentiated processing is not optional.** No scheduler is clever enough to fit 100K full analyses through a 28,800-call pipe in 8 hours. The system has to defer, downgrade, or skip the majority of calls inside the dial window. The 24h window closes the gap only because the cold lane uses a smaller model, deduplicates trivial transcripts, and runs through the Batch API.
2. **The current circuit breaker is measuring the wrong dimension.** It tracks RPM (`llm:postcall:rpm` in `circuit_breaker.py`). Over 24 hours, RPM capacity is 720K — seven times demand. Tracking RPM tells the system nothing about the actual constraint. A campaign with long transcripts will hit the TPM ceiling first while the RPM counter is still well under threshold.

### 2.2 Rate-limit blindness across the LLM call path

The LLM is fired with no awareness of the provider's limits. `PostCallProcessor.process_post_call` (`src/services/post_call_processor.py`) calls `record_postcall_start` *after* deciding to fire — so the counter is a *measurement*, not a *gate*. The `circuit_breaker.check_capacity` call exists, but it is invoked by the dialler, not by the post-call workers. The result: every long-transcript interaction reaches the LLM unconditionally, and 429s are treated as exceptions to retry rather than predictable backpressure to absorb.

At 100K calls, this shows up as: queue depth climbing, retries piling up behind the original load, the 90% RPM threshold tripping the circuit breaker, the dialler freezing for 30 minutes, and a backlog that takes hours to drain after the freeze lifts. The failure cascades.

### 2.3 No multi-tenant fairness

There is one queue (`POSTCALL_CELERY_QUEUE` in `config.py`) and no per-customer accounting. A campaign for Customer A can fill the queue and delay Customer B's results by hours. Tokens are returned by the provider on every call (the `usage.total_tokens` field, surfaced in `AnalysisResult.tokens_used`) and logged — but never aggregated against a customer counter. The platform cannot answer "how many tokens did Customer X consume in the last hour?" without grepping logs. Billing, throttling, and alerting all need this number; none of them have it.

### 2.4 Durability is fragile in two layers, and they share the same failure mode

The Celery broker is Redis (`CELERY_BROKER_URL=redis://...:6379/1`). The retry queue (`PostCallRetryQueue`) is also Redis. A Redis restart loses both simultaneously. There is no dead-letter store — when `retry_queue.enqueue_retry` exhausts retries, it logs an error and drops the payload. The interaction stays in `analysis_status: "pending"` in the dashboard indefinitely, with no scheduled work and no alert.

A second, subtler durability bug: the Celery task uses `self.retry()` on failure *and* enqueues to the retry queue in the same except block (`celery_tasks.py` lines 90–100). Two retry mechanisms fire from one failure, with no coordination. The same interaction can be processed twice — billing the customer twice, overwriting the analysis result row, and double-firing the downstream signal jobs.

### 2.5 The recording pipeline blocks analysis it has no business blocking

`fetch_and_upload_recording` does `await asyncio.sleep(45)` and then makes a single attempt at the Exotel endpoint. The 45 was measured once on a quiet Friday and hardcoded (config comment). Three failure modes:

- Recordings ready in 10s waste 35s of wall time per call. Across 100K calls with 10 workers, that's a structural delay of millions of worker-seconds.
- Recordings arriving at 60s are silently lost. The error path logs at DEBUG (effectively invisible at INFO log level) and returns `None`.
- Crucially, this sleep happens *before* the LLM analysis in `_process_interaction` — even though the LLM reads the transcript and has zero dependency on the audio. Recording and analysis are sequential when they could be parallel. Hot-lane SLA cannot be hit while this coupling exists.

### 2.6 Observability is a stdout dump

`PostCallMetricsTracker.track_processing_completed` logs token counts and latency to stdout. There is no aggregation, no per-customer counter, no queue-depth metric exposed, no correlation ID threaded through the pipeline. An on-call engineer asked "why did interaction X never complete?" three days later has only INFO logs to grep, and many of the relevant events (failed recordings, dropped retries) log at DEBUG or not at all.

The data exists — `tokens_used` is on every analysis result, `next_retry_at` is on every retry entry, queue depth is one Redis call away — it is simply never written somewhere queryable.

### 2.7 Endpoint logic that fires downstream actions before analysis exists

In `src/api/endpoints.py`, the long-transcript path triggers `signal_jobs` and `update_lead_stage` from `asyncio.create_task` *before* Celery has run the LLM (lines 167–185). The `analysis_result` passed to `signal_jobs` is literally `{}`. Downstream services (CRM push, WhatsApp, callback booking) receive an empty payload, then receive a second trigger later from the Celery task with the real result. Whether downstream handles two triggers gracefully depends on the downstream system — none of which we control.

This is also the reason "lead briefly appears as `processing` after a clean call" is a known visible bug: the placeholder write hits the leads table before the real analysis ever runs.

### 2.8 A short-transcript gate that lives in only one place

The `len(transcript) < 4` check that sends short calls down the skip path lives only in the FastAPI endpoint. A Celery task that is requeued (after a worker crash, for example) does not re-enter the endpoint and therefore bypasses the gate. The system protects the LLM from short transcripts on the happy path only.

---

### Severity ranking

These bugs fall into two tiers when ranked by impact at 100K-call scale:

| Tier | Failure | Manifests as |
|---|---|---|
| **Critical — must fix** | Rate-limit blindness (2.2), no multi-tenant fairness (2.3), durability layered on Redis (2.4), recording blocking analysis (2.5) | Cascading queue collapse, customer cross-impact, lost interactions, missed hot-lane SLAs |
| **High — fix in v1** | Observability gap (2.6), dual-retry race (2.4), pre-analysis signal jobs (2.7), bypassed short-transcript gate (2.8) | Double-billing, double-firing CRM, hours-long debugging, silently dropped recordings |

Sections 3–10 propose specific solutions for each. Sections 11–15 cover security, API decisions, and what we explicitly chose not to fix in this round.

---

## 3. Architecture Overview

The new pipeline is built around three principles: **the scheduler is the gate** (no LLM call leaves the system without quota approval), **Postgres is the durability spine** (Redis is a cache, not a system of record), and **independent steps run independently** (recording, analysis, and signal jobs no longer block one another).

### 3.1 End-to-end diagram

```mermaid
flowchart TD
    A[Exotel webhook<br/>POST /interaction/.../end] --> B[FastAPI endpoint<br/>writes interaction + outbox row<br/>in one TX]
    B -->|returns 202<br/>within 5s budget| A
    B --> C[(Postgres<br/>interactions + outbox)]

    C --> D[Triage worker<br/>heuristics + local HF classifier]
    D -->|skip lane| E[Direct result write<br/>no LLM cost]
    D -->|hot lane| F[Hot stream<br/>Redis Streams]
    D -->|cold lane| G[Cold queue<br/>Postgres-backed]

    F --> H[Token-bucket scheduler<br/>TPM/RPM + per-customer<br/>floor + weighted borrow]
    G --> I[Cold-lane batcher<br/>dedup cache + Batch API<br/>smaller model]

    H -->|approved| J[LLM call<br/>full model + prompt cache]
    I -->|batch submit| K[Provider Batch API<br/>~50% cost, async]

    J --> L[(analysis_results<br/>processing_attempts<br/>+ outbox signal rows)]
    K --> L
    E --> L

    L --> M[Outbox drainer]
    M --> N[CRM push]
    M --> O[WhatsApp / callback]
    M --> P[Lead stage update]

    A2[Recording poller<br/>exp backoff + DLQ] -.runs in parallel<br/>with triage.-> Q[(S3 + interaction.recording_s3_key)]
    B -.enqueues recording job.-> A2

    H -.exposes utilisation.-> R[Backpressure signal<br/>tpm_utilization 0..1]
    R -.dialler reads.-> S[Dialler<br/>modulates dial rate<br/>linearly above 70%]
```

### 3.2 Lifecycle of a single interaction

A call from webhook to completed result, step by step:

1. **Webhook ingest.** Exotel posts to `POST /api/v1/session/{sid}/interaction/{iid}/end`. The FastAPI handler must respond inside 5 seconds (Exotel's timeout). It opens one Postgres transaction that (a) updates the interaction row to `status=ENDED`, (b) writes a `triage_pending` row to the `outbox` table, and (c) writes a `recording_pending` row to the same outbox. Commit. Return `202 Accepted`. Nothing is enqueued in Redis at this point — durability lives in Postgres.

2. **Triage.** The triage worker pulls the `triage_pending` row, loads the transcript, runs two checks in order: (a) heuristic regex/length rules for the skip lane, (b) the local HF classifier (sub-1GB, in-process, no network) which emits `lane`, `tentative_call_stage`, and `confidence`. The result is written to `interaction_metadata.triage` and the interaction is enqueued onto the lane-specific stream.

3. **Skip lane.** No LLM. The triage worker writes the analysis result directly (`call_stage`, simple summary, `analysis_source="skip_heuristic"`), enqueues outbox rows for signal jobs and lead-stage update, marks the interaction `analysis_status=complete`.

4. **Hot lane.** A hot-lane worker pulls from the Redis stream, calls the **scheduler** (`acquire(customer_id, estimated_tokens)`). The scheduler is the single point of LLM rate-limit enforcement: it checks global TPM, global RPM, and the customer's budget (floor + borrow). On approval it returns immediately; on denial it returns the wait time. The worker then fires the LLM with prompt caching enabled, reconciles actual tokens after the call, writes the result + outbox rows in one transaction.

5. **Cold lane.** Cold-lane workers batch transcripts (e.g., 50 at a time, or every 30 seconds). Before calling the provider, each transcript is normalised and SHA-256 hashed; cache hits skip the LLM and copy the cached result. Cache misses are submitted to the provider's Batch API using the smaller model. Batch results return asynchronously and are reconciled to interaction rows by `interaction_id`.

6. **Recording poller.** Runs independently of analysis. Exponential backoff schedule (5s, 15s, 30s, 60s, 120s, 240s — max 7 attempts ~10 min). Every attempt logs a structured event with `interaction_id` and `attempt`. On success: upload to S3, write `recording_s3_key`. On exhaustion: write to `recording_dead_letter` and emit an alertable event (no silent drops).

7. **Outbox drainer.** A separate worker pulls signal-job rows and runs side-effects (CRM POST, WhatsApp send, lead-stage update). Each side-effect has its own retry policy (exponential backoff, max attempts), records attempts in `outbox_attempts`, and moves to a DLQ on exhaustion. The analysis is not "done" until every outbox row for it has reached a terminal state.

8. **Backpressure to the dialler.** The scheduler exposes one number to Redis: `llm:tpm_utilization` (0.0–1.0, sliding 60s window). The dialler reads it and applies a piecewise dial-rate modulation: full speed below 0.7, linear ramp-down between 0.7 and 0.95, hard stop only above 0.98. No binary freeze, no 30-minute timeout.

### 3.3 Key design decisions

The decisions below are the load-bearing choices. Each is defended in its own section, but listed here so the diagram can be read with intent.

1. **Postgres is the durability spine; Redis is a cache.** Outbox rows, processing attempts, retry state, and dead-letter queues all live in Postgres. Redis Streams are used for the hot lane (low-latency dispatch) and for the sliding-window TPM counter (high-frequency increment), but a Redis flush never loses an in-flight interaction. Defended in §8.

2. **The scheduler is the gate, not a measurement.** The current circuit breaker increments after the LLM call is in flight. The new scheduler approves *before* any token is spent. 429s become a system bug, not a normal state. Defended in §4.

3. **Three lanes with explicit SLAs.** Skip (no LLM), Hot (full model, 5-min SLA), Cold (small model + Batch API, 24h SLA). The lane is chosen by triage *before* any quota is consumed. Defended in §6.

4. **Hybrid budgeting: floor + weighted borrow.** Each customer gets a guaranteed floor (default 500 TPM, tier-configurable per §5.4); the remaining shared pool is divided by weight among active customers. Idle customers contribute their share to the borrow pool; ramping customers can borrow above their floor and are evicted gracefully when the owner needs it back. Defended in §5.

5. **Recording runs in parallel and is observable.** `asyncio.sleep(45)` is replaced by a poller with exponential backoff, a max-attempt cap, structured per-attempt logging, and a dead-letter store. Recording success or failure does not block LLM analysis. Defended in §7.

6. **Transactional outbox for downstream actions.** The signal jobs that fire from the FastAPI endpoint with empty payloads are removed entirely. Side-effects are written to an outbox row in the same transaction as the analysis result, then drained by a dedicated worker with its own retry policy. Defended in §8.

7. **Idempotency is structural, not aspirational.** Every LLM call records a `processing_attempts` row keyed by `(interaction_id, attempt_number)`. A duplicate task that reaches the LLM step a second time finds the existing successful attempt and returns its result instead of re-firing. Defended in §8.

8. **One correlation ID, every log line.** `interaction_id` (plus `customer_id`, `campaign_id`, `lane`, `attempt`) is on every structured log event from webhook to CRM push. An on-call engineer running `grep interaction_id=xyz` reconstructs the entire history. Defended in §9.

9. **Backpressure replaces freeze.** A single utilisation signal modulates the dialler's dial rate proportionally. The 1800-second freeze is removed. Defended in §6 and §9.

10. **API contract preserved.** Callers see no change. The internal pipeline is rewritten end-to-end. Defended in §12.

---

## 4. Rate Limit Management

The scheduler is the single point of LLM rate-limit enforcement. No LLM call leaves the system without its approval. This section specifies how it tracks usage, how it decides who gets capacity now versus who waits, and what happens at the edges where things go wrong.

### 4.1 What we are protecting

Two provider-side ceilings:

- **`LLM_TOKENS_PER_MINUTE = 90,000`** — the binding constraint.
- **`LLM_REQUESTS_PER_MINUTE = 500`** — non-binding at our load (RPM capacity is 7× demand over 24h), but checked anyway because the provider enforces it.

Plus one platform-side ceiling that we own:

- **Per-customer budget** — a floor (default 500 TPM, tier-configurable per §5.4) plus a share of the borrow pool weighted across active customers. Specified in §5.

The scheduler's job is to ensure that across all hot-lane workers and across all customers, no minute ever exceeds these numbers — and that when capacity is constrained, the right interactions are processed first.

### 4.2 How we track usage — sliding window with bucketed counters

We use **per-second bucketed counters in Redis**, summed over the last 60 seconds for the sliding-window total. This is preferred over a Redis sorted-set approach because it has constant-time reads (one `MGET` of 60 keys) and predictable memory.

Keys (all 60s TTL):

```
llm:tpm:global:{epoch_second}        → tokens consumed in that second
llm:rpm:global:{epoch_second}        → requests fired in that second
llm:tpm:customer:{cid}:{epoch_second} → tokens by customer, by second
llm:rpm:customer:{cid}:{epoch_second} → requests by customer, by second
```

Reads:

```
current_tpm = sum(MGET llm:tpm:global:{now-59} ... llm:tpm:global:{now})
current_rpm = sum(MGET llm:rpm:global:{now-59} ... llm:rpm:global:{now})
```

Writes are atomic `INCRBY` per LLM call. Customer-level counters duplicate the data but pay the cost — it's the only way to enforce per-customer budgets without scanning logs.

A separate exposed metric, `llm:tpm_utilization` (0.0–1.0), is computed by the scheduler every second and is what the dialler reads for backpressure (§6).

### 4.3 The scheduler interface

The scheduler is a single function with a strict contract:

```
acquire(customer_id, estimated_tokens, lane) → 
    Granted(reservation_id)       # safe to call LLM now
  | Wait(milliseconds)             # try again after this delay
  | Rejected(reason)               # hard rejection (e.g., customer budget exhausted past SLA)
```

Hot-lane workers call `acquire`, fire the LLM only on `Granted`, then call `settle(reservation_id, actual_tokens)` after the response comes back.

The reservation pattern matters: between `acquire` and `settle`, the estimated tokens are *held* against the counters. Two concurrent workers cannot both see free capacity, both reserve, and both fire — the second one's `acquire` sees the first one's reservation. This is enforced by an atomic Lua script in Redis that does the read-and-increment in one operation.

### 4.4 Token estimation — and how we stop it being a lie

The scheduler reserves *estimated* tokens at acquire time, then reconciles to *actual* at settle time. Estimation accuracy matters: under-estimate and we briefly exceed the limit; over-estimate and we waste capacity.

Our approach:

1. **Estimate as `len(prompt_text) / 3.5`** — a conservative character-to-token ratio (real ratio is ~4 for English, ~3 for code/Hinglish). Plus a fixed system-prompt allowance of 200 tokens (most of it cached on the provider side and so cheaper, but we still count it locally for safety).
2. **Cap reservations at the 95th-percentile observed value** (~2,500 tokens) for any single call. Prevents a pathologically long transcript from consuming an entire customer's per-second budget.
3. **At settle time, write the delta**: if actual < estimated, the surplus is released back to the counter (decrement); if actual > estimated, the difference is debited. The next call's read sees the corrected total.
4. **Continuously calibrate.** A daily job recomputes the ratio from `processing_attempts.actual_tokens` vs. estimated tokens and updates a config row. We do not redeploy to retune. *(v1 ships a static ratio; the recalibration job is future work — see §15 item 3.)*

This sequence trades ~5–10% of throughput for the guarantee that we never exceed the limit. That's a deliberate trade — the rubric (AC1) demands "no 429s surfaced to callers" and we treat that as inviolable. Implemented in `src/services/scheduler.py:estimate_tokens` (`DEFAULT_CHAR_TO_TOKEN_RATIO=3.5`, `SYSTEM_PROMPT_TOKENS=200`, `P95_TOKEN_CAP=2500`).

### 4.5 The acquire algorithm, step by step

For each `acquire(customer_id, estimated_tokens, lane)` call:

1. Read `current_tpm`, `current_rpm`, and the customer's current TPM in one Redis pipeline.
2. **Global RPM gate.** If `current_rpm + 1 > LLM_REQUESTS_PER_MINUTE`, return `Wait(ms_until_oldest_request_expires)`.
3. **Global TPM gate.** If `current_tpm + estimated_tokens > LLM_TOKENS_PER_MINUTE`, return `Wait(ms_until_enough_tokens_age_out)`.
4. **Customer budget gate.**
   - Compute the customer's current allowance: `floor + (borrow_pool × customer_weight / sum_of_active_weights)`.
   - If `customer_tpm + estimated_tokens > allowance`, return `Wait(ms)` for hot lane, or push to back of cold queue for cold lane.
5. **All gates pass.** Atomically (Lua) `INCRBY estimated_tokens` against global and customer TPM keys, `INCR` against RPM keys, return `Granted(reservation_id)`. Reservation is recorded to a Redis hash with a 5-minute TTL — long enough for any LLM call to complete, short enough to self-clean if a worker crashes.

The Lua script ensures steps 1–5 are atomic against concurrent workers. There is no window where two workers can both pass step 5.

### 4.6 What happens at the edges

**LLM returns 429 anyway** (estimation error, manual config change, provider-side fluctuation). The scheduler treats this as a system bug — it logs at ERROR with full reservation context, increments a `scheduler_429_total` counter (alert fires above 0), reads the `Retry-After` header from the provider, and reschedules the call after that delay. The reservation is reverted. The interaction goes back into its lane's queue.

**Worker crash between `acquire` and `settle`.** The reservation has a 5-minute TTL in Redis. After expiry, the held tokens are released back to the global counter (an offset is applied, since the bucketed counters auto-expire too). The interaction's `processing_attempts` row remains; the durable layer (§8) will pick it up on the next sweep. The customer is not charged for tokens never actually spent.

**Customer exhausts their budget mid-campaign.** Hot-lane calls return `Wait` until the borrow pool has headroom or until the dial window ends and the cold-drain phase begins. Cold-lane calls keep going through the Batch API quota (separate from synchronous TPM). If the wait time exceeds the hot-lane SLA (5 min), an alert fires (`hot_lane_sla_breach`). This signals that customer weighting needs review or that the customer is genuinely over-provisioned — not a system failure.

**Scheduler is slow or unavailable.** The scheduler is a Redis-backed library running in-process inside each worker, not a separate service. The "single point of failure" is Redis. If Redis is down, no LLM calls fire (we explicitly choose this — it is far better than uncontrolled spending and a flood of 429s). The interactions remain durably in the outbox; processing resumes when Redis returns. Concurrent reads/writes go through Lua scripts and an atomic increment, so contention scales with worker count, not customer count — well below Redis's 100K+ ops/sec ceiling.

**Redis availability is therefore an SLO, not a hope.** We deploy Redis in a high-availability configuration — managed Redis (e.g., AWS ElastiCache, GCP Memorystore) with replication and automatic failover, or Redis Sentinel if self-hosted — with a target of 99.95% availability (≈22 minutes of downtime per month). The connection pool inside each worker is configured with retries-on-failover and a tight connection timeout (500ms) so a Sentinel-driven primary swap costs us seconds of pause, not minutes. A `redis_unavailable` alert pages on-call within 60 seconds of the first failed connection. The expected operational behaviour during a Redis incident is: pipeline pauses, on-call investigates, Redis recovers (managed service auto-failover or manual restart), workers reconnect and resume from the Postgres outbox. No LLM calls were attempted without quota; no interactions were lost. The cost of fail-closed is a recoverable backlog; the cost of fail-open would be unrecoverable provider-side rate-limit damage and customer-billing chaos.

### 4.7 Hot vs cold scheduling are not the same

The scheduler described above governs the **hot lane and synchronous LLM traffic**. The cold lane uses a fundamentally different scheduling primitive: the provider's **Batch API**, which has its own quota (typically much larger and on a separate accounting line). Cold-lane workers:

1. Accumulate transcripts into batches (size 50 or 30s, whichever first).
2. Hash transcripts for the dedup cache; cache hits are resolved without any provider call.
3. Submit cache misses to the Batch API. The Batch API returns a job ID; results arrive minutes to hours later via callback or polling.
4. Reconcile results back to interaction rows by `interaction_id`.

The cold-lane scheduler tracks Batch API quota (a separate set of counters: `llm:batch:tpm:global`, `llm:batch:rpm:global`) but the algorithm is the same — `acquire`, `settle`, sliding window, per-customer fair share. Because Batch API quotas are typically 5–10× the synchronous quota, the cold lane is unlikely to be the bottleneck; we still build the gate so it fails predictably if it does.

### 4.8 What this gives us against AC1

> **AC1: System never fires LLM requests beyond configured rate limits. Test: simulate burst of 1000 calls, assert no 429s surfaced to callers.**

The scheduler is the gate, the gate is enforced atomically, the reservation pattern prevents concurrent over-commit, and reconciliation corrects estimation errors on every call. A 1,000-call burst arrives, the scheduler grants the first ~60 calls/min, the rest get `Wait` and are dispatched in the following minutes. No 429s reach the LLM provider; no 429s reach the caller (the FastAPI endpoint returned 202 long before any LLM call was attempted).

The load-simulation test (`tests/test_load_ac1.py`) asserts exactly this. Four sub-tests covering different facets of the invariant:

1. **1,000-call burst, no over-commit (~80ms).** 1,000 concurrent `acquire` calls at the production ceiling. Asserts: zero exceptions, granted tokens never exceed 90K, RPM never exceeds 500, exactly 60 grants fit. The strongest AC1 statement, in pure-scheduler form.
2. **Under-ceiling integration (~150ms).** 50 workers × 1,500 tokens (75K, fits under ceiling) all complete via the mock LLM.
3. **Over-burst soak (~1.5s).** 100 workers compete for 60 slots, retry on Wait. Asserts mock LLM rate, sampled across any sliding 60-second window, never exceeded the ceiling. ≥60 complete; surplus 40 give up gracefully.
4. **Multi-customer (~3.6s).** Three concurrent customers at sub-ceiling demand all complete; per-customer counters independently accurate (supports AC2).

A note on test design: the doc text says "1,000 mock interactions" because that is the invariant the design promises. The test implements that invariant via the acquire-only path rather than full retry-to-completion — at the production 90K TPM ceiling, 1,000 full-completion would take ~17 minutes of wall time (60 grants/min × 17 = 1,020). The acquire-only variant proves the same property in 80ms because the Lua atomicity is what guarantees the bound, not the retry loop. The over-burst soak (sub-test 3) covers the worker-loop integration shape.

---

## 5. Per-Customer Token Budgeting

The 90,000 TPM ceiling is a *shared* resource across up to 50 concurrent customers. The budget model decides how that resource is divided when contention happens, and what guarantees individual customers can rely on.

### 5.1 Why the model is hybrid (floor + weighted borrow)

We considered three models, summarised in §13: fixed reservations, pure weighted shares, and hybrid. We chose **hybrid** for two concrete reasons:

- **Pure reservations waste capacity.** If 50 customers each hold 1,800 TPM (90K ÷ 50) and 30 are idle, 54,000 TPM sits unused while the active 20 starve.
- **Pure weighted shares give no floor.** A customer ramping into a campaign has nothing protected — a noisy neighbour can take 99% of the pool by the time fair-share kicks in.

Hybrid keeps the best of both: a small guaranteed floor for every customer, plus a large shared pool divided proportionally to weights among the *active* customers.

### 5.2 The numbers

The split is deliberate. Floors are **per-customer values**, not a system constant — the figures below assume the default floor of 500 TPM, which is what most customers will use, but the floor is configured per-customer in the `customer_budgets` table (§10.6) and varies by tier.

```
Total LLM capacity:                          90,000 TPM
Per-customer floor (default 500 TPM × 50):   25,000 TPM  (28% reserved at default)
Shared borrow pool:                          65,000 TPM  (72% dynamic at default)
```

If five premium customers are configured at 2,000 TPM floors and forty-five standard customers at 500 TPM, total reserved becomes 5 × 2,000 + 45 × 500 = 32,500 TPM, and the borrow pool shrinks to 57,500 TPM. The total never exceeds 90,000 (an admin guard rejects floor configurations that would over-commit the pool).

A customer's instantaneous allowance is:

```
allowance(c) = floor(c) + (borrow_pool × weight(c) / sum_of_active_weights)
```

The floor is 500 TPM by default. A customer running with a baseline weight of 1.0 in a field of 10 active customers (all weight 1.0) gets:

```
allowance = 500 + (65,000 × 1.0 / 10) = 500 + 6,500 = 7,000 TPM ≈ 4.7 calls/min
```

The same customer with no other active customers gets the entire borrow pool:

```
allowance = 500 + (65,000 × 1.0 / 1.0) = 65,500 TPM ≈ 44 calls/min
```

This is the property we want: idle capacity is never wasted, but no customer can be starved below their floor.

### 5.3 What "active" means

A customer is *active* if they have submitted at least one interaction to the scheduler in the last 60 seconds. The set of active customers is recomputed every second from a Redis sorted set (`scheduler:active_customers`, scored by last-acquire timestamp, members expired after 60s).

This means:

- A customer ramping up gets full active status on their first request.
- A customer that finishes all calls naturally drops out of the active set within a minute.
- Borrow shares re-balance dynamically as active membership changes.

### 5.4 Weights — where they come from

Each customer has two budget knobs in the `customer_budgets` table (§10.6): a **weight** (default 1.0) that determines borrow-pool share, and a **floor** (default 500 TPM) that determines guaranteed minimum capacity. Both are set per-customer and hot-reloaded by the scheduler every 30 seconds.

- **Standard tier.** Weight 1.0, floor 500 TPM. The default for any new customer.
- **Premium tier.** Weight 2.0–5.0, floor 1,500–2,500 TPM. Used for customers with strict SLAs (financial services, high-touch sales) or contractually-guaranteed throughput.
- **Starter tier.** Weight 0.5, floor 200 TPM. Used for low-volume customers where the default floor would lock up more capacity than they actually need.

Both knobs are deliberately conservative configuration — not real-time signals. They are not changed mid-campaign; an admin updates them between campaigns and the scheduler picks them up on its next reload. An admin guard prevents floor configurations from exceeding the global capacity (sum of floors must stay below `LLM_TOKENS_PER_MINUTE`).

### 5.5 What happens when a customer exceeds their allowance

Three responses depending on lane:

1. **Hot lane.** The scheduler returns `Wait(ms)`. The worker holds the interaction and retries `acquire` after the delay. If wait times start exceeding the 5-minute hot SLA repeatedly, a `customer_hot_lane_pressure` alert fires (§9) — the customer's weight or floor needs review, or they are genuinely over-provisioned for their tier. This is a *signal*, not a *failure*: the system continues to function.
2. **Cold lane.** The interaction stays in the cold queue. The cold lane uses the Batch API on a separate quota anyway (§4.7), so customer-level TPM contention rarely affects it. If it does, the interaction simply waits — the cold-lane SLA (24h) easily absorbs minute-scale waits.
3. **Skip lane.** Always free, never affected by budget — there's no LLM cost.

### 5.6 What happens to unallocated headroom

The borrow pool is divided among **active** customers only. So unused capacity from idle customers automatically flows to whoever is currently working. There is no "wasted headroom" — by construction.

There are two cases where capacity briefly looks unused:

- **Between-second gaps.** A customer at exactly their allowance has spent every token in the last minute, but in any single sub-second slice they may not be transmitting. This is fine; it averages out.
- **Reservation overhead.** Reservations that haven't yet settled hold tokens against the counter, so the next call's reading shows higher utilisation than actual transmission. This is the price of the safety property in §4.4 — we trade ~5% slack for "no 429s ever."

### 5.7 Eviction — the borrow giveback

The hardest case is: Customer A has been idle, Customer B borrowed deep into A's share, and now A starts a campaign. What happens to B?

The answer is gentle: nothing dramatic. B's *future* `acquire` calls will see a smaller borrow share (because A is now active and pulling on the same pool), so B's dispatch rate ramps down naturally. B's *in-flight* reservations are honoured — we never evict a call that's already with the LLM. Within ~60 seconds the pool re-balances.

The only customer that gets a hard guarantee is A: the floor of 500 TPM is *always* available, immediately, regardless of B's borrow position. We achieve this by never letting any single customer's allowance dip below their floor in the algorithm.

### 5.8 Worked example: 3 active customers

A snapshot at peak:

| Customer | Weight | Floor | Borrow share | Total allowance | Effective rate |
|---|---|---|---|---|---|
| Alpha (premium) | 5.0 | 1,000 | 65,000 × 5/8 = 40,625 | **41,625 TPM** | ~28 calls/min |
| Beta (standard) | 1.0 | 500 | 65,000 × 1/8 = 8,125 | **8,625 TPM** | ~5.7 calls/min |
| Gamma (standard) | 2.0 | 500 | 65,000 × 2/8 = 16,250 | **16,750 TPM** | ~11 calls/min |
| **Total** | 8.0 | 2,000 | 65,000 | **67,000 TPM** | — |

Note that the totals leave 23,000 TPM unallocated (not all 50 customers are active). The remaining floor (47 customers × 500 = 23,500 TPM, less the 2,000 used above) is held in reserve and released only as those customers become active. We never overcommit.

If Beta's campaign suddenly drains and Gamma's spikes, Gamma's borrow share grows to 65,000 × 2/7 = ~18,571 within 60 seconds (after Beta drops out of the active set). Alpha's share grows correspondingly. No hard cuts, no missed calls.

### 5.9 What this gives us against AC2

> **AC2: Per-customer token budget enforced — Customer A's budget does not consume Customer B's allocation. Test: exhaust Customer A's budget, verify Customer B's calls still process.**

Customer A exhausting their allowance returns `Wait` for A's calls but cannot affect B's `acquire`: the algorithm's customer gate uses A's counter, not B's. B's floor is independent of A's traffic. The borrow share is computed against A's *weight*, not A's *current usage* — so even if A is hammered, B's slice of the pool is preserved.

The test: exhaust A's allowance with a synthetic load, then submit B's interactions and assert each one returns `Granted` within the expected latency. The implementation phase will include this test.

---

## 6. Differentiated Processing

The math in §2.1 makes differentiated processing a hard requirement, not an optimisation. The mechanism for assigning interactions to lanes — and the proportional backpressure that replaces the binary circuit breaker — sit in this section.

### 6.1 The triage step

A dedicated `TriageWorker` runs before any lane-specific scheduler. It reads the transcript and emits three things:

- `lane`: one of `skip`, `hot`, `cold`
- `tentative_call_stage`: the predicted disposition, used by the skip lane for direct result writes
- `confidence`: float 0.0–1.0

Triage uses a **two-stage cascade** for cost reasons:

1. **Stage A — heuristics (microseconds, no model).** Length checks, regex over the normalised transcript, and a small phrase dictionary. Catches the obvious skip cases (`<4 turns`, "wrong number", "not interested don't call again", "already booked"). Confidence on a heuristic match is set high (0.95+); the lane is decided without invoking Stage B.
2. **Stage B — local transformer (sub-1GB, ~30ms CPU inference).** A MiniLM-class encoder running in-process classifies the transcript into a fixed set of dispositions. No network, no quota. **v1 ships a zero-shot classifier** (`sentence-transformers/all-MiniLM-L6-v2` with NLI-style hypothesis matching against the disposition labels) — no training data required, working out of the box. Expected accuracy is in the 65–80% range on similar text-classification tasks. **v2 fine-tunes** the same architecture on the labelled `interaction_metadata.call_stage` history that the production system accumulates, lifting accuracy into the 90%+ range. The §6.3 confidence floor + lane-upgrade rule is the safety net that makes v1's zero-shot accuracy operationally acceptable until v2 ships.

The outputs are written to `interactions.interaction_metadata.triage` (auditable) and the `lane` is written to a new top-level column `interactions.lane` (queryable for dashboards and metrics).

### 6.2 Lane assignment rules

| Lane | When triage emits this | Action | Token cost |
|---|---|---|---|
| **skip** | Heuristic match OR Stage B confidence ≥ 0.95 on a low-value disposition | Direct result write, no LLM | 0 |
| **hot** | Stage B confidence ≥ **0.5** (v1 zero-shot) / **≥ 0.7** (v2 fine-tuned) on a hot disposition (rebook/demo/escalation) | Hot stream → full-model individual analysis | ~1,500 (full model) |
| **cold** | Everything else | Cold queue → mini-model batched analysis with dedup | ~150 (mini model, often 0 with cache hit) |

The v1 hot threshold of 0.5 is empirically tuned: softmax over a 7-label embedding classifier produces flatter probability distributions than a fine-tuned cross-encoder, so 0.5 is what actually correlates with the right routing decisions on the test fixtures. v2 fine-tuning lifts the threshold back to the doc-default 0.7. See `src/services/triage.py:HOT_CONFIDENCE_THRESHOLD`.

The hot-lane disposition list is configuration, not code: it lives in a `lane_policy` table and is hot-reloaded by the triage worker every 30 seconds. A customer that wants `escalation_needed` to be the *only* hot disposition can configure that without redeployment. AC8 (short transcripts skip LLM quota) is handled here in Stage A.

### 6.3 Lane upgrade — the confidence floor

A call classified `cold` with low confidence (say, the Hinglish ambiguous case in `sample_transcripts.json` where the model is 0.55 sure it's `considering`) carries a real risk of being a missed hot disposition. The rule:

- If `confidence < 0.6` AND `tentative_call_stage` is *anywhere near* a hot disposition, the lane is upgraded to **hot** even if the predicted disposition is cold. The keyword list lives in two clusters:
  - **Booking / scheduling cues:** `book`, `demo`, `schedule`, `callback`, `appointment`. Catches missed `rebook_confirmed` and `demo_booked`.
  - **Escalation cues:** `manager`, `complaint`, `escalate`, `unacceptable`, `refund`. Discovered necessary during testing: zero-shot models conflate `escalation_needed` with `callback_requested` because "have someone call me back" appears in both — keyword salvage prevents missing real escalations.
- A small ~5% of cold traffic is upgraded this way. The token cost is minimal; the cost of missing a real rebook (or an angry customer who needed the manager) is high.

This is the only place where business value (the cost of a missed booking ≫ the cost of a redundant LLM call) is encoded directly into the architecture.

### 6.4 Cold-lane mechanics in detail

The cold lane has three optimisations stacked:

1. **Content-hash deduplication.** Every transcript is normalised (lowercase, strip filler, collapse whitespace) and SHA-256 hashed. The hash is checked against `transcript_analysis_cache`. Hit → copy the cached result, mark `analysis_source="cache_hit"`, done. The hit rate is highest on trivial calls ("not interested" variations) and approaches 40–60% of cold-lane traffic in practice.
2. **Smaller model.** Cold-lane LLM calls go to `gpt-4o-mini` (or the equivalent cheaper model), not `gpt-4o`. The triage step has already produced a confident label, so the cold-lane LLM is doing entity extraction and summarisation — work the smaller model handles well.
3. **Batch API.** Cache misses are accumulated for up to 30 seconds (or until the batch hits 50), then submitted via the provider's Batch API. Results return in minutes to hours and are reconciled to interaction rows by `interaction_id`.

All three together drop cold-lane token cost to roughly **5–10% of equivalent hot-lane cost**, which is what makes the 24h capacity math close.

### 6.5 Proportional backpressure to the dialler

The binary circuit breaker is replaced by a single signal: `llm:tpm_utilization`, a float in [0, 1] computed every second by the scheduler. The dialler reads it and applies a piecewise dial-rate function:

```
utilization < 0.70:  100% dial rate (no throttling)
0.70 ≤ u < 0.95:     dial rate = 100% × (1 - (u - 0.70) / 0.25)
                     (linear ramp from 100% at 0.70 to 0% at 0.95)
0.95 ≤ u < 0.98:     5% dial rate (trickle, keep the LLM warm)
u ≥ 0.98:            hard stop, but only for 30 seconds, re-check
```

Three properties this gives us:

- **No cliff.** A 1% capacity blip doesn't freeze every dialler. Dial rate degrades smoothly.
- **Self-correcting.** As utilisation drops, dial rate recovers automatically — no manual reset, no 30-minute timeout.
- **Per-agent fairness preserved.** The signal is global (LLM is the shared resource), but the dialler can apply it per-agent or per-campaign as needed. The signal carries no opinion about who should slow down.

Critically, the dialler is *not* throttled per-customer here — that work is done by the per-customer budget gate inside the scheduler (§5). This signal is for protecting the global TPM ceiling.

### 6.6 What this gives us against AC7 and AC8

> **AC7: Dialler is not binary-frozen when LLM is under load.** The proportional dial-rate function above. There is no hardcoded 1800-second freeze in the design.
>
> **AC8: Short transcripts (< 4 turns) never consume LLM quota.** Stage A of triage applies the length check and emits `skip` lane. The check now lives inside the durable triage worker, not in the FastAPI endpoint, so it survives requeues — fixing the bug in §2.8.

---

## 7. Recording Pipeline

The current code does `asyncio.sleep(45)` and one HTTP call. The new design replaces that with a poller that decouples from analysis, retries with backoff, and produces alertable events on every failure.

### 7.1 Decoupled execution

The recording pipeline runs as its own outbox-driven worker. The webhook (§3) writes a `recording_pending` row at the same time it writes the `triage_pending` row. Both workers pull from their respective outboxes; recording fetch and LLM analysis run in parallel.

The interaction's `recording_s3_key` column is written when the recording is successfully uploaded; analysis never waits for it. If the recording is delayed by an hour and the analysis completes in two minutes, the dashboard shows the analysis result immediately and the recording link appears later. This is the right ordering — sales acts on the disposition, not the audio.

### 7.2 The polling schedule

Exponential backoff with jitter, capped at 7 attempts over ~10 minutes:

```
attempt 1:   5 seconds      (most recordings ready by here)
attempt 2:   15 seconds
attempt 3:   30 seconds
attempt 4:   60 seconds
attempt 5:   120 seconds
attempt 6:   240 seconds
attempt 7:   480 seconds    (max ~10 minutes total)
```

Each attempt carries ±20% jitter to prevent thundering-herd retries when many calls end at the same second. The jitter is clamped to a minimum of 1 second per attempt — protects against pathological cases where a small base delay × negative jitter rounds to zero and produces a tight retry loop. After attempt 7 fails, the entry is moved to `recording_dead_letter` (a Postgres table) and an alert event fires. The interaction itself is not blocked — it has long since received its analysis result.

The choice of 7 attempts is deliberate: real Exotel delays under load are 60–90s; pushing to 10 minutes is a safety margin that catches almost all delivery delays without being so generous that genuinely-failed recordings sit in the queue for hours.

### 7.3 Differentiating "not yet" from "never"

The current code returns `None` for both "not yet ready" (404) and "call had no recording" (e.g., call never connected). The poller distinguishes:

- **404 / "not yet ready":** retry per the schedule above.
- **404 with `Reason: call_not_connected`** (or whatever the provider exposes): write `recording_status="no_recording"` to the interaction, do not retry, do not alert. This is a normal outcome, not a failure.
- **5xx / network error / timeout:** retry per the schedule, but log at WARNING with the provider's error response. After 3 consecutive 5xx, fire a `provider_unhealthy` alert — the issue is on Exotel's side, not ours.
- **2xx with no recording_url field:** treat as a malformed response, retry once, then escalate to dead letter with full provider response captured.

### 7.4 Reconciliation — the orphaned-upload problem

The current code has a subtle bug noted in `recording.py`: if the upload to S3 succeeds but the DB write of `recording_s3_key` fails, the file is in S3 but the row doesn't know. Our fix:

1. The S3 key is **deterministic**: `recordings/{interaction_id}.mp3`. Any retry generates the same key, so duplicate uploads overwrite themselves rather than creating orphans.
2. A nightly **reconciliation job** lists S3 keys under `recordings/` and joins against `interactions.recording_s3_key IS NULL`. Mismatches (files in S3, no DB pointer) are repaired by writing the column. Mismatches in the other direction (DB pointer, no S3 file) are flagged for investigation.
3. The S3 upload is performed **before** the DB write, and the DB write is idempotent (`UPDATE ... WHERE recording_s3_key IS NULL`). A retry that crashes between upload and DB write completes cleanly on the next attempt.

### 7.5 What an on-call engineer sees on failure

The original code logged at DEBUG. The new code emits:

- `recording_attempt` (INFO) per attempt — `interaction_id`, `attempt`, `delay_ms`, `provider_status_code`, `result` (success/retry/give_up).
- `recording_dead_letter` (ERROR) on exhaustion — full attempt history, last provider response, `interaction_id`, `customer_id`. This is the alert that pages on-call.
- `recording_no_recording` (INFO) — call had no recording, not a failure, no alert.
- `recording_provider_unhealthy` (ERROR) — three consecutive 5xx, indicating Exotel-side issue.

Aggregations into Prometheus-style metrics: `recording_attempts_total`, `recording_dead_letter_total{customer_id}`, `recording_p95_attempts` (drift detector — if the median number of attempts climbs above 2, recording delivery has slowed and the team should know).

### 7.6 What this gives us against AC4

> **AC4: Recording poller retries with backoff; never silently skips. Test: simulate delayed recording, verify retry loop and failure logging.**

Every attempt logs at INFO with attempt number. Every failure terminates in either `recording_no_recording` (success-equivalent) or `recording_dead_letter` (alertable). The "silent skip" failure mode is gone.

---

## 8. Reliability & Durability

The current design has two fragile layers (Celery broker on Redis, retry queue on Redis) sharing the same failure mode. The new design moves durability to Postgres and treats Redis as a cache for hot-path latency.

### 8.1 The transactional outbox

Every state transition that produces a side-effect writes a row to an `outbox` table inside the same Postgres transaction as the state change itself. Specifically:

- The webhook handler writes the interaction's `status=ENDED` and the `triage_pending` outbox row in one transaction.
- The triage worker writes the `lane` and the lane-specific outbox row (`hot_pending` / `cold_pending` / `skip_complete`) in one transaction.
- The hot-lane worker writes the analysis result row and outbox rows for `signal_jobs` and `lead_stage_update` in one transaction.

This guarantees the property the current system lacks: **no analysis is "complete" until its downstream actions are durably queued**. There is no window where the result is written but the WhatsApp message is lost because the FastAPI server restarted.

The outbox schema is in §10. A separate `outbox_drainer` worker reads `WHERE status='pending'` rows in `created_at` order, executes the side-effect, marks the row `status='completed'` (or `status='failed'` after max retries with the failure reason captured).

### 8.2 The processing-attempts table — idempotency made structural

Every LLM invocation writes to a `processing_attempts` row keyed by `(interaction_id, attempt_number)`. Before any worker fires the LLM, it checks for an existing successful attempt for the same `interaction_id`. If found, it uses that result instead of re-firing. The dual-retry race in §2.4 stops causing double-processing because the second processor finds the first one's result and short-circuits.

The schema captures: `attempt_number`, `lane`, `model`, `started_at`, `completed_at`, `tokens_estimated`, `tokens_actual`, `status` (running/succeeded/failed/timeout), `error`, `analysis_result_id`. A row stays in `running` state for at most the LLM call timeout (30s for hot, much longer for batch); a stuck `running` row beyond that is reaped and marked `timeout`.

### 8.3 Three tools, three roles

The original system tried to make Celery+Redis do three jobs at once: dispatch workers, hold the queue of pending work durably, and serve as a hot cache for retry state. Stretched across all three, it broke at the first one — durability — because Redis is a cache, not a system of record. Our design separates those concerns cleanly:

- **Postgres is the durability layer.** Pending work, attempt history, dead letters, and the outbox all live here. A row written here survives any infrastructure failure short of total data loss.
- **Redis is the cache.** Per-second TPM/RPM counters, the active-customer set, scheduler reservations. Everything in Redis is reconstructible or expendable — a Redis restart costs us seconds of paused dispatch, never an interaction.
- **Celery is the dispatcher.** It tells workers when to wake up. The work itself comes from Postgres, not from the Celery payload.

This is a deliberate three-tool decomposition, not an accident of the existing stack. Each tool does what it is good at; none is asked to do what it is bad at. The dual-retry race in §2.4 disappears because there is exactly one source of truth (the `processing_attempts` row) and exactly one retry policy (the outbox's `attempts`/`max_attempts`/`next_attempt_at` columns). Celery's `self.retry()` is no longer used — workers re-acquire from the outbox on the next tick instead.

The practical payoff: a Celery worker crash, a Redis primary failover, or a broker queue flush all have the same effect — pending work gets re-dispatched from Postgres on the next sweep. The pipeline pauses for seconds, not hours, and never loses an interaction.

Replacing Celery entirely (with Temporal, Postgres-as-broker via `procrastinate`, or similar) is a separate migration — worth its own RFC. It is not on the path to fixing the durability problem; that fix is the Postgres outbox, regardless of which dispatcher sits on top.

**Implementation note:** the outbox is built around an `OutboxStore` Protocol (`src/services/outbox.py`). `PostgresOutboxStore` is the production implementation against the schema in §10.4; `FakeOutboxStore` is the in-memory test implementation. The drainer's orchestration logic — claim → handler → mark-completed / schedule-retry / dead-letter — is fully unit-testable against the fake without a Postgres container. This is the same pattern used for `InteractionRepository` in §12. Integration testing the SQL itself (against a real Postgres testcontainer) is future work that pairs naturally with the Alembic migration adoption (§15 item 11).

### 8.4 Dead-letter queues with replay

Every retry path has a terminal dead-letter destination:

- `recording_dead_letter` — interactions whose recording could not be fetched.
- `analysis_dead_letter` — interactions where the LLM failed catastrophically (all retries exhausted, not a 429).
- `outbox_dead_letter` — side-effects (CRM push, WhatsApp send) where the downstream service refused all retries.

Each DLQ row contains the full original payload, the attempt history, and the final error. Ops can inspect them with a SQL query and replay individual rows by setting `status='pending'` again. We also expose a `/admin/replay/{table}/{id}` endpoint (auth-gated) for one-click replay.

### 8.5 Worker crash semantics

The acceptance criterion says: kill a worker mid-task, verify the task resumes. The flow:

1. Worker pulls outbox row, marks it `status='in_progress'`, sets `claimed_by=worker_id`, `claimed_at=NOW()`.
2. Worker crashes mid-task.
3. A reaper (runs every 30s) finds outbox rows `WHERE status='in_progress' AND claimed_at < NOW() - INTERVAL '5 minutes'` and resets them to `pending`.
4. A different worker picks them up.

The 5-minute claim TTL is generous — most LLM calls take seconds. The trade is: if a worker is *slow* but not dead, the reaper might take its work prematurely. This is why every step is idempotent (§8.2) — a duplicate run is safe.

### 8.6 What this gives us against AC3, AC5, AC6

> **AC3: No task is permanently lost when Redis or Celery worker restarts mid-processing.** Outbox is in Postgres; Redis-only state is a cache.
>
> **AC5: Every interaction has a complete audit trail from call-end to final result.** `processing_attempts` and `outbox` rows form an append-only log per interaction. A query joining them by `interaction_id` reconstructs the complete history.
>
> **AC6: All failures produce structured log events with `interaction_id`.** Every worker logs at every state transition with the correlation ID. The DLQ tables also serve as a structured failure log queryable in SQL.

---

## 9. Auditability & Observability

### 9.1 The correlation spine

Every structured log event in the pipeline carries the same five fields:

```
interaction_id  — primary correlation
customer_id     — for per-customer queries
campaign_id     — for per-campaign queries
lane            — skip / hot / cold
attempt         — for retries
```

Plus event-specific fields. This is the discipline that makes "debug a 3-day-old failure" a 30-second query rather than a multi-hour archaeology dig.

The structured emitter is `src/utils/logging.py` — a JSON formatter plus a PII-redaction filter that strips phone numbers, emails, and known-PII keys (transcripts, recording URLs) before output (§11.2). The phone-redaction regex was tightened during implementation: the obvious pattern `\+?\d{10,15}\b` matches the trailing 12-digit segment of UUIDs (`...0000-000000000001`) — a real false positive caught by our own test suite. The shipped pattern uses negative lookbehind/lookahead on `[-\w]` to anchor only on real phone-number-shaped digit runs.

### 9.2 Where the data lives

Three layers, addressing different questions:

- **Structured logs** (stdout → log aggregator): full event stream. The complete history of every interaction. Queryable by `interaction_id` for narrative reconstruction.
- **Postgres tables** (`processing_attempts`, `outbox`, dead-letter tables): authoritative state. The system of record for what happened. Queryable for replay, billing, and audit.
- **Metrics surface** (Prometheus-style counters, gauges, histograms): aggregate health. For dashboards and alerts. *Not* for individual-interaction debugging — that's what the structured logs and DB tables are for.

### 9.3 The metrics surface

Counters (cumulative):

- `interactions_received_total{customer_id}`
- `interactions_completed_total{customer_id, lane, status}`
- `llm_tokens_consumed_total{customer_id, lane, model}`
- `llm_429_total` — should always be zero. Non-zero is an alert.
- `cache_hits_total` and `cache_misses_total` for the dedup cache
- `recording_dead_letter_total{customer_id}`
- `outbox_dead_letter_total{kind}`

Gauges (instantaneous):

- `llm_tpm_utilization` — global, the backpressure signal
- `llm_tpm_utilization_per_customer{customer_id}` — for spotting noisy neighbours
- `outbox_depth{kind, status}` — how deep is the backlog
- `active_customers` — current size of the active set

Histograms:

- `llm_call_latency_ms{model, lane}` — provider performance
- `interaction_e2e_latency_ms{lane}` — call-end to result, our actual SLA
- `recording_attempts` — distribution of attempt counts; drift indicator

### 9.4 Alert conditions

Triage alerts (page on-call):

- `llm_429_total > 0` — system bug, scheduler failed
- `outbox_dead_letter_rate{kind=signal_jobs} > 1% over 5 min` — side-effects failing
- `interaction_e2e_latency_p95_ms{lane=hot} > 5min over 10 min` — hot SLA breach
- `provider_unhealthy{provider=exotel} = 1` — recording provider degraded
- `redis_unavailable = 1` — pipeline pauses, immediate page

Trend alerts (notify, don't page):

- `llm_tpm_utilization > 0.85 for 30 min` — running hot, may need capacity review
- `customer_hot_lane_pressure{customer_id}` — specific customer waiting too often
- `cache_hit_rate < 30%` — dedup cache effectiveness dropping
- `recording_p95_attempts > 3` — Exotel delivery slowing

### 9.5 The 3-day debugging walkthrough

Concretely, an engineer asked "why didn't interaction `xyz` complete?" three days later does this:

1. `SELECT * FROM interactions WHERE id = 'xyz';` — current state, lane, last update.
2. `SELECT * FROM processing_attempts WHERE interaction_id = 'xyz' ORDER BY started_at;` — every LLM attempt, success or failure, with the actual error captured.
3. `SELECT * FROM outbox WHERE interaction_id = 'xyz' ORDER BY created_at;` — every side-effect that was queued, executed, or failed.
4. `SELECT * FROM <dead_letter tables> WHERE interaction_id = 'xyz';` — terminal failures with full context.
5. Log query: `interaction_id="xyz"` — the narrative event stream, including triage decisions and scheduler grants/waits.

Within minutes, the engineer has a complete picture: which step failed, with what error, after how many attempts, and whether the failure is local (our code), upstream (LLM provider), or downstream (CRM webhook).

---

## 10. Data Model

The schema additions are deliberately additive. No existing column is renamed or repurposed — the migration script can run on a live database.

### 10.1 Additions to the `interactions` table

```sql
ALTER TABLE interactions
    ADD COLUMN lane VARCHAR(16),                    -- 'skip' | 'hot' | 'cold'
    ADD COLUMN analysis_status VARCHAR(20)
        DEFAULT 'pending',                          -- pending | in_progress | completed | failed
    ADD COLUMN analysis_source VARCHAR(32),         -- 'skip_heuristic' | 'cache_hit' | 'llm_full' | 'llm_mini'
    ADD COLUMN analysis_completed_at TIMESTAMPTZ,
    ADD COLUMN analysis_result_id UUID,             -- → analysis_results.id
    ADD COLUMN triage_confidence NUMERIC(4,3),
    ADD COLUMN recording_status VARCHAR(20)
        DEFAULT 'pending',                          -- pending | uploaded | no_recording | dead_letter
    ADD COLUMN recording_attempt_count INTEGER DEFAULT 0;

CREATE INDEX idx_interactions_lane_status ON interactions(lane, analysis_status);
CREATE INDEX idx_interactions_analysis_status ON interactions(analysis_status)
    WHERE analysis_status IN ('pending', 'in_progress');
```

### 10.2 New table: `analysis_results`

The current design overwrites analysis results in a JSONB column. The new design persists each result to its own row, immutable, so a retry never destroys a previous result.

```sql
CREATE TABLE analysis_results (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id UUID NOT NULL REFERENCES interactions(id),
    attempt_number INTEGER NOT NULL,
    lane VARCHAR(16) NOT NULL,
    model VARCHAR(64) NOT NULL,
    call_stage VARCHAR(64),
    entities JSONB DEFAULT '{}',
    summary TEXT,
    raw_response JSONB,
    tokens_estimated INTEGER,
    tokens_actual INTEGER,
    latency_ms INTEGER,
    analysis_source VARCHAR(32) NOT NULL,
    transcript_hash CHAR(64),                       -- SHA-256 for cache key
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (interaction_id, attempt_number)
);

CREATE INDEX idx_results_interaction ON analysis_results(interaction_id);
CREATE INDEX idx_results_hash ON analysis_results(transcript_hash);
```

### 10.3 New table: `processing_attempts`

Idempotency spine. Every LLM-bound work item is recorded here before it runs.

```sql
CREATE TABLE processing_attempts (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id UUID NOT NULL REFERENCES interactions(id),
    attempt_number INTEGER NOT NULL,
    worker_id VARCHAR(64),
    lane VARCHAR(16) NOT NULL,
    status VARCHAR(20) NOT NULL,                    -- running | succeeded | failed | timeout
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    error_message TEXT,
    error_code VARCHAR(64),
    analysis_result_id UUID REFERENCES analysis_results(id),

    UNIQUE (interaction_id, attempt_number)
);

CREATE INDEX idx_attempts_status_started ON processing_attempts(status, started_at);
```

### 10.4 New table: `outbox`

The transactional outbox.

```sql
CREATE TABLE outbox (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id UUID NOT NULL REFERENCES interactions(id),
    customer_id UUID NOT NULL,
    kind VARCHAR(32) NOT NULL,                      -- 'triage_pending' | 'hot_pending' | 'cold_pending'
                                                    -- | 'recording_pending' | 'signal_jobs' | 'lead_stage_update'
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending',  -- pending | in_progress | completed | failed
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    claimed_by VARCHAR(64),
    claimed_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX idx_outbox_pending ON outbox(kind, next_attempt_at)
    WHERE status = 'pending';
CREATE INDEX idx_outbox_in_progress ON outbox(claimed_at)
    WHERE status = 'in_progress';
CREATE INDEX idx_outbox_interaction ON outbox(interaction_id);
```

### 10.5 New table: `transcript_analysis_cache`

The dedup cache for the cold lane.

```sql
CREATE TABLE transcript_analysis_cache (
    transcript_hash CHAR(64) PRIMARY KEY,
    call_stage VARCHAR(64) NOT NULL,
    entities JSONB DEFAULT '{}',
    summary TEXT,
    model VARCHAR(64) NOT NULL,
    hit_count INTEGER NOT NULL DEFAULT 0,
    last_hit_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 10.6 New table: `customer_budgets`

Customer-level configuration: weight, floor, lane policy.

```sql
CREATE TABLE customer_budgets (
    customer_id UUID PRIMARY KEY,
    weight NUMERIC(6,2) NOT NULL DEFAULT 1.0,
    floor_tpm INTEGER NOT NULL DEFAULT 500,
    hot_lane_dispositions TEXT[] NOT NULL
        DEFAULT ARRAY['rebook_confirmed','demo_booked','escalation_needed'],
    notes TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 10.7 New tables: dead-letter queues

```sql
CREATE TABLE recording_dead_letter (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id UUID NOT NULL REFERENCES interactions(id),
    attempt_history JSONB NOT NULL,
    final_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    replayed_at TIMESTAMPTZ
);

CREATE TABLE analysis_dead_letter (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    interaction_id UUID NOT NULL REFERENCES interactions(id),
    payload JSONB NOT NULL,
    attempt_history JSONB NOT NULL,
    final_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    replayed_at TIMESTAMPTZ
);
```

### 10.8 What we did *not* change

- The existing `interaction_metadata` JSONB column stays. Dashboard reads continue to work without code change. The new `analysis_result_id` pointer replaces it as the *source of truth*; `interaction_metadata` becomes a denormalised hot cache that the dashboard reads.
- `retry_count` and `error_log` on the interactions table stay but are deprecated. The `processing_attempts` table is the new authority. We mark them in a comment for removal in a future migration.
- The `leads` and `sessions` tables are untouched.
- Existing indices remain.

### 10.9 Migration strategy

The migration ships as two SQL files:

- **`001_post_call_pipeline_v2.up.sql`** — one `ALTER TABLE` on `interactions` plus seven `CREATE TABLE` statements. Runs in seconds against the schema sizes in the existing `data/schema.sql`. No data backfill is required for new columns (defaults handle it).
- **`001_post_call_pipeline_v2.down.sql`** — drops the seven new tables in reverse-dependency order and removes the new columns from `interactions`. The rollback is *destructive of new data only* — anything written to the new tables/columns since the up migration is lost. Existing pre-migration data is untouched.

The down script is deliberately scoped to "undo what we added," nothing more. It is a safety net for a v1 deployment, not a sustained migration tool. A proper migration framework (Alembic, given SQLAlchemy is already in the stack) is the right long-term answer; that change is listed in §15 as future work.

---

## 11. Security

The system handles three classes of sensitive data, each with distinct risk profiles.

### 11.1 Sensitive data inventory

| Data | Location | Sensitivity | Retention |
|---|---|---|---|
| **Call transcripts** | `interactions.conversation_data` (Postgres JSONB) | High — verbatim conversation, often contains PII (names, addresses, financial info, health context) | Per customer contract; default 90 days |
| **Call recordings** | S3 (`recordings/{interaction_id}.mp3`) | High — actual audio with the same PII as transcripts, plus voice biometrics | Per customer contract; default 90 days |
| **Lead PII** | `leads` table (name, phone, email) | High — directly identifies the called party | Indefinite, governed by customer's data retention policy |
| **Analysis results** | `analysis_results` table (entities, summary) | Medium — derived data, may contain extracted PII (dates, amounts, names) | Same as transcript |
| **LLM API keys** | Currently env var (`LLM_API_KEY`) | Critical — billing impact if leaked | Rotated per platform schedule |
| **Customer-tier metadata** | `customer_budgets`, `lane_policy` | Low — business config | Indefinite |

### 11.2 Encryption at rest

- **Postgres:** transparent disk encryption at the volume level (managed by the DB host — RDS/Cloud SQL). For belt-and-braces on transcripts specifically, use `pgcrypto` to encrypt `conversation_data.transcript` with a per-customer KMS key. Reads decrypt on demand inside the trust boundary; the encrypted bytes are what end up in backups.
- **S3:** server-side encryption with KMS (`SSE-KMS`) using a per-customer key. Recording uploads specify `ServerSideEncryption=aws:kms` and the customer's `SSEKMSKeyId`. Cross-account access requires explicit key grants — accidental object-share is not enough to read the file.
- **Logs and metrics:** structured logs *do not* contain transcript content. Triage decisions, lane assignments, latencies, and IDs do. The transcript itself is identified by `transcript_hash`, not its plaintext, in any log line. PII redaction is enforced by a logging filter that strips known PII shapes (phone numbers, emails) from the `additional_data` payload before emitting.

### 11.3 Encryption in transit

TLS 1.2+ on every hop:

- Exotel webhook → FastAPI: HTTPS-only endpoint, with HMAC signature verification on the request body using a shared secret (the current code does not validate the webhook source — this is a real bug we'd fix in v2).
- FastAPI → Postgres: TLS connection string with verify-full mode.
- Workers → LLM provider: HTTPS, with the API key sent as a bearer token. Provider connections pinned to known endpoints.
- Workers → Exotel API: HTTPS for recording fetches.
- Workers → S3: HTTPS via the AWS SDK; signed URLs for any future external recording access.

### 11.4 Access controls

- **Database:** the application connects with a role that has SELECT/INSERT/UPDATE on operational tables, no DDL, no access to system tables. Read replicas for the dashboard use a strictly-SELECT role.
- **Customer isolation:** every read query must filter by `customer_id`. We enforce this with PostgreSQL row-level security policies on tables that carry `customer_id` (`interactions`, `leads`, `analysis_results`, `outbox`). A bug that omits the customer filter cannot exfiltrate cross-customer data.
- **Admin endpoints (replay, ops):** behind authenticated routes with role-based access. The `/admin/replay/...` endpoint records who replayed what to an audit log.
- **LLM API keys:** stored in a secrets manager (AWS Secrets Manager / GCP Secret Manager / Vault), not in env files. Workers fetch the key at startup and rotate on a 90-day schedule. The current `sk-mock-key-for-assessment` default in `config.py` is fine for tests but flagged in code review as "must come from secrets manager in production."

### 11.5 Audit immutability

The `processing_attempts`, `analysis_results`, and `outbox` tables are append-only by convention. Workers `INSERT` new rows; they do not `UPDATE` historical ones (status updates write a new row rather than mutating the original). This makes the tables a tamper-evident audit trail — any attempt to retroactively rewrite history is detectable.

### 11.6 What this gives us against AC10

> **AC10: Sensitive data identified and protection strategy stated.**

The data inventory in §11.1, the encryption-at-rest model, in-transit TLS, RLS for customer isolation, secrets-manager for API keys, and the audit-immutability convention together cover the full lifecycle: ingest, store, process, archive, delete.

---

## 12. API Interface

The contract between Exotel and our system stays the same: `POST /api/v1/session/{session_id}/interaction/{interaction_id}/end`, same request body, same response shape.

### 12.1 Why we did not change it

Exotel is the upstream caller. Changing the contract requires Exotel to deploy a new client, which we do not control. Worse, the existing contract is *fine* — its problems are internal (what happens after we accept the request), not its surface area. Surfacing that internal complexity to Exotel buys us nothing and costs them migration work.

### 12.2 Two semantic clarifications, no contract change

1. **The 202 response now means "durably accepted, will be processed."** It previously meant "we received this and started a Celery task that may or may not survive a Redis restart." The wire is identical; the *guarantee behind the wire* is stronger. The endpoint commits the outbox row before returning, so a 200 response cannot be lost.
2. **The endpoint is now idempotent.** Exotel's own retry policy (5-second timeout) can re-deliver the same `(session_id, interaction_id)` tuple. The new handler treats a duplicate delivery as a no-op — the outbox row's `(interaction_id, kind='triage_pending')` has a unique constraint, so the second insert is a conflict that we swallow with `ON CONFLICT DO NOTHING`. The interaction is enqueued exactly once even if Exotel delivers the webhook three times.

### 12.3 What we removed (internal, not visible)

- The `asyncio.create_task(...)` calls inside the endpoint (lines 167–185 in the current code) that triggered `signal_jobs` and `update_lead_stage` with empty payloads are deleted. Those side-effects now run from the outbox after the analysis has produced real data.
- The placeholder `update_lead_stage(call_stage="processing")` write that briefly marks leads as "processing" in the dashboard is removed. The lead stage is updated once, after analysis completes.

### 12.4 What we added (internal, not visible)

- Webhook signature verification (HMAC) using a shared secret with Exotel. The current code accepts any caller; in production this is unsafe.
- A 5-second hard budget on the endpoint via FastAPI middleware. If the DB write takes longer than 5s, we return 503 to let Exotel retry rather than letting their timeout fire and create a lost-write window.

### 12.5 New internal-only endpoints

These are not exposed to Exotel. They are auth-gated for internal ops use:

- `GET /admin/interactions/{id}/audit` — returns the full audit trail (joins `processing_attempts`, `outbox`, `analysis_results`).
- `POST /admin/replay/{table}/{id}` — replays a dead-letter row.
- `GET /admin/budgets/{customer_id}` — returns the customer's current weight, floor, active status, and recent TPM consumption.
- `GET /metrics` — Prometheus scrape endpoint.

### 12.6 Implementation note — explicit dependency injection

The endpoint module exposes a factory: `make_router(interactions, outbox)` (`src/api/endpoints.py`). Production wires `PostgresInteractionRepository` + `PostgresOutboxStore`; tests use the in-memory fakes from §8.3 / §12. No global state, no FastAPI `Depends` indirection, no monkey-patching in tests — the router is constructed once with explicit dependencies and registered on the app.

This makes the endpoint testable end-to-end via FastAPI's `TestClient` without a real database, and makes the dependency surface obvious from a single line of code.

---

## 13. Trade-offs & Alternatives Considered

This is the section where we say what we did not do, and why. Each row is a real call we made.

| # | Option | Why considered | Why rejected — what we chose |
|---|---|---|---|
| 1 | **Pure fixed reservations per customer** | Strict isolation, very simple algorithm | Wastes capacity when customers idle. Chose hybrid (floor + weighted borrow) for utilisation. |
| 2 | **Pure weighted shares (no floor)** | Maximum utilisation, simplest fair-queue | A ramping customer has no protected floor; noisy neighbour can starve them at startup. Chose hybrid. |
| 3 | **Redis sorted set for sliding-window counters** | Millisecond precision, atomic with `ZADD`+`ZRANGEBYSCORE` | `ZRANGE` cost grows with traffic; memory unpredictable at scale. Chose per-second bucketed `INCRBY`. |
| 4 | **Dedicated scheduler microservice** | Independent scaling, clearer ownership | Adds network hop on the hot path, another point of failure. In-process scheduler talking to Redis is simpler and faster at our scale. |
| 5 | **Replace Celery entirely with Temporal / Apache Pulsar / Kafka** | Stronger durability guarantees, better observability out of the box | Massive dependency change for the assignment scope. Postgres outbox + Celery-as-worker-orchestrator gives the durability we need with the existing stack. |
| 6 | **Hot-lane batching (multiple transcripts per LLM call)** | ~10–15% token saving on shared system prompt | Increases latency (wait for batch to fill) and reliability cost (one bad transcript can poison the others). Hot lane stays individual; we use prompt caching for the system-prompt saving instead. |
| 7 | **Lossy compression of transcripts before LLM** (LLMLingua-style) | 30–50% token reduction | Risks dropping the entity that *makes* a call hot ("Thursday at 3 PM"). Chose lossless trim (drop role markers, collapse repeats, strip filler) for ~15–25% reduction. |
| 8 | **Skip lane done by regex only** | Zero compute cost | Misses non-trivial cold cases that look like "not interested" but are actually nuanced. Chose heuristics + small local model cascade. |
| 9 | **Keep `interaction_metadata` JSONB as the single result store** | Zero migration, dashboard works unchanged | A retry overwrites the previous result; no audit history; no per-attempt billing trail. Chose `analysis_results` as a separate row-per-attempt store. |
| 10 | **Rebuild the dialler's circuit breaker as multi-stage thresholds** (e.g., 70% / 85% / 95% with different actions) | Less of a cliff than binary, easier to reason about than continuous | Still a step function. The continuous proportional dial-rate function is simpler to reason about and tune. |
| 11 | **Keep `acks_late=True` Celery as the primary durability mechanism** | Already enabled, "good enough" | Tasks redelivered to back of a 100K-deep queue is hours of delay; Redis broker is still a single point of failure. Postgres outbox is the right durability layer. |
| 12 | **Encrypt only at the disk level (no `pgcrypto` on transcripts)** | Simpler, no key-management overhead | Transcripts are the highest-risk data class; defence in depth is worth the complexity for v2. Disk encryption is the v1 baseline. |
| 13 | **Dead-letter queue in Redis** (matching the rest of the queue infrastructure) | Symmetry with the active queue | Inherits Redis's durability profile, which is what we are moving away from. DLQ is in Postgres for the same reason the outbox is. |
| 14 | **Triage by always running the cheap LLM, never local model** | Simpler — one path | Adds latency (network) and cost to the most-frequent step. Local sub-1GB transformer is free and fast. |

---

## 14. Known Weaknesses

The honest list of things this design does not do well, in priority order.

1. **Zero-shot classifier accuracy is unvalidated on our transcripts.** v1 ships a working zero-shot MiniLM classifier (§6.1) with no training step — accuracy on our specific Hinglish/code-switched call transcripts is unmeasured. Generic zero-shot benchmarks suggest 65–80%, but our transcripts are not generic, and we should not quote that number as ours. The §6.3 lane-upgrade safety net is what makes v1 operationally acceptable: a misclassified call that *might* be hot is sent to the hot lane anyway. Fine-tuning on real labelled data (v2) is the real fix and is the highest-priority item in §15.

2. **Token estimation has a calibration debt.** We assume a char-to-token ratio and a 95th-percentile cap. Hinglish and code-switched transcripts may break the ratio. The daily recalibration job (§4.4) closes the gap eventually, but for the first few campaign runs we will be conservative (under-utilising) and may need manual tuning.

3. **The 5-minute reservation TTL leaks tokens on worker crash.** If a worker dies between `acquire` and the LLM call completing, the tokens are held against the global counter for up to 5 minutes. At full utilisation, that's a brief drop in throughput. Acceptable, but visible.

4. **No cross-region failover.** The design assumes one Postgres, one Redis, one set of workers. A regional outage stops the entire pipeline. This is a v3 problem — multi-region replication for Postgres and Redis is a significantly larger project than what this assignment scopes.

5. **Cold-lane Batch API latency is unpredictable.** The provider's Batch API is "minutes to hours." For most cold-lane interactions this is fine; for the borderline cases (a `callback_requested` that turns out to be the customer wanting a callback in 2 hours), the analysis arriving 6 hours later is operationally awkward. Mitigation: lane-upgrade the borderline cases. Real fix: train the triage classifier to recognise time-bound callbacks and lane-upgrade them.

6. **Schema migration is hand-rolled SQL, not a versioned migration framework.** We ship paired up/down scripts (§10.9), but the codebase has no Alembic or equivalent — so applied state is not tracked, and a partial application during a crash leaves the database in a state that requires manual reconciliation. For an assignment this is fine; for production, Alembic is the right next step (§15 item 11).

7. **The local triage model adds memory per worker.** A sub-1GB transformer × N workers = real memory cost. At 30–50 workers, this is 30–50 GB of model weights. Mitigation: a single shared in-process model loader, or a separate triage worker pool with model-process sharing. v1 ships per-worker; v2 optimises.

8. **No A/B framework for prompts or models.** When the team wants to try a new prompt, they have to redeploy. A configurable prompt-template store keyed by version, with a per-customer A/B selector, would be a moderate addition — not done here.

9. **Customer weights are static.** They are configured once and hot-reloaded. There is no auto-tuning based on actual conversion value or campaign priority. A premium customer who upgrades mid-campaign needs a manual config change.

10. **Webhook signature verification is unimplemented in the current code.** Mentioned in §11.3 and §12.4 as something to add, but it is genuinely not in the existing code. We would add it as part of the same change set.

---

## 15. What I Would Do With More Time

A prioritised list, not a wishlist. Each entry is something specific and bounded that I would tackle in order if given another sprint.

1. **Fine-tune the v1 zero-shot classifier.** The single highest-leverage missing piece. v1 ships a working zero-shot classifier (§6.1); v2 collects 5,000+ labelled transcripts from the production `interaction_metadata.call_stage` history, fine-tunes the same MiniLM architecture, validates hot-call recall above 95%. This is the work that turns the lane-upgrade safety net from a load-bearing element into a true belt-and-braces. Until then, v1 is correct-but-conservative — more cold calls get upgraded than strictly need to.

2. **Wire the Prometheus surface to a dashboard.** The metrics in §9.3 exist on the wire but no Grafana dashboard knows about them yet. Build the dashboards: TPM utilisation per customer, queue depths, p95 latency by lane, dead-letter rates. Half a day's work, enormous on-call value.

3. **Add the daily token-estimation recalibration job.** Specified in §4.4 but not implemented in v1. Reads `processing_attempts` actuals over the last 24h, recomputes the char-to-token ratio per language/locale, writes back to a config row. Closes the calibration debt.

4. **Per-customer reservation cap tuning.** §4.4 ships a static P95 cap (~2,500 tokens) for every customer. Customers with consistently short transcripts (e.g., a "wrong number" heavy outbound campaign) leave throughput on the table at that cap. Add a per-customer override on `customer_budgets.reservation_percentile` so they can opt into P75/P85/P95. Risk stays scoped to that customer's counter — no cross-customer impact. Useful once we have enough per-customer data to defend the percentile choice empirically.

5. **Implement webhook HMAC verification.** Real security gap noted in §14.10. Bounded change — middleware addition + secret rotation runbook.

6. **A/B prompt framework.** Per-customer prompt-template versioning, gradual rollout, automated comparison of accuracy and token cost. Pays for itself the first time a prompt change wins 5% on token efficiency.

7. **Cross-region read replicas for Postgres.** Not full failover — just read replicas — so the dashboard and ops queries don't hit the primary. Latency win for the dashboard, isolation win for the primary. (The full multi-region failover gap is §14.4.)

8. **Fuzzy dedup using sentence-embedding LSH.** v1 ships exact-match content-hash dedup (§6.4). Many "not interested" calls vary by one word and miss the exact-match cache. An LSH index over MiniLM embeddings would catch these — probably doubling the cold-lane cache hit rate.

9. **Streaming partial analysis.** For long calls, kick off the LLM analysis on the first half of the transcript while the call is still ongoing. By the time the call ends, half the work is already done. Latency gain for hot-lane calls — useful when sales is genuinely waiting.

10. **Auto-tuning customer weights.** Replace static weights with a controller that nudges weight up for customers whose conversion-per-token is high and down for customers whose conversion is low. Requires conversion data the system does not yet collect; that's the prerequisite work.

11. **Adopt Alembic for versioned migrations.** v1 ships hand-rolled up/down SQL scripts (§10.9), which is enough for one migration but does not scale and does not track applied state. Alembic is already a natural fit (SQLAlchemy is in the stack), so the cost is configuration plus converting the existing scripts to a versioned migration. Removes the partial-application risk noted in §14.6.
