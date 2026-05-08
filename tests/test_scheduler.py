"""
Tests for the scheduler — SUBMISSION.md §4.

Uses fakeredis with Lua support (lupa) so the atomic `acquire`/`settle` scripts
run end-to-end without a real Redis container. Every assertion here would also
hold against a real Redis; fakeredis is purely a test convenience.

Coverage:
  - Happy path: acquire grants, settle reconciles
  - Global TPM gate
  - Global RPM gate
  - Per-customer budget gate (AC2)
  - Settle reconciles delta (over and under estimate)
  - Concurrent acquires never over-commit (atomicity)
  - Customer isolation: A exhausted does not affect B
  - tpm_utilization gauge updates on grant
  - Token estimation cap
"""
from __future__ import annotations

import asyncio

import fakeredis.aioredis
import pytest
import pytest_asyncio

from src.services.scheduler import (
    BudgetCache,
    CustomerBudget,
    Granted,
    Lane,
    P95_TOKEN_CAP,
    Rejected,
    Scheduler,
    SchedulerUnavailable,
    Wait,
    estimate_tokens,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture
async def redis():
    """Fresh fakeredis instance per test, fully isolated."""
    client = fakeredis.aioredis.FakeRedis(decode_responses=False)
    yield client
    await client.flushall()
    # fakeredis 2.x exposes close(), not aclose(). On real redis-py both exist
    # and aclose() is the new name; close() still works.
    await client.close()


@pytest.fixture
def budgets():
    """Three-tier sample population matching §5.4."""
    return BudgetCache({
        "premium-1": CustomerBudget("premium-1", weight=5.0, floor_tpm=2000),
        "standard-1": CustomerBudget("standard-1", weight=1.0, floor_tpm=500),
        "standard-2": CustomerBudget("standard-2", weight=1.0, floor_tpm=500),
        "starter-1": CustomerBudget("starter-1", weight=0.5, floor_tpm=200),
    })


@pytest_asyncio.fixture
async def scheduler(redis, budgets):
    """Scheduler with the doc's default ceilings."""
    return Scheduler(redis, budgets, tpm_ceiling=90_000, rpm_ceiling=500)


# ---------------------------------------------------------------------------
# Token estimation
# ---------------------------------------------------------------------------

def test_estimate_short_transcript():
    """A short transcript estimates well below the cap."""
    text = "agent: Hello\ncustomer: Hi"
    est = estimate_tokens(text)
    # System prompt allowance + small char count
    assert 200 < est < 250


def test_estimate_caps_at_p95():
    """A pathologically long transcript caps at P95_TOKEN_CAP."""
    text = "x" * 100_000
    est = estimate_tokens(text)
    assert est == P95_TOKEN_CAP


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_acquire_grants_when_capacity_available(scheduler):
    result = await scheduler.acquire("standard-1", 1500, Lane.HOT)
    assert isinstance(result, Granted)
    assert result.estimated_tokens == 1500
    assert result.reservation_id


@pytest.mark.asyncio
async def test_acquire_then_settle_actual_equals_estimate(scheduler):
    granted = await scheduler.acquire("standard-1", 1500, Lane.HOT)
    assert isinstance(granted, Granted)

    result = await scheduler.settle(granted.reservation_id, actual_tokens=1500)
    assert result["status"] == "settled"
    assert result["delta"] == 0
    assert result["estimated"] == 1500
    assert result["actual"] == 1500


@pytest.mark.asyncio
async def test_settle_reconciles_under_estimate(scheduler):
    """Actual < estimated → counter is decremented by the surplus (§4.4 item 3)."""
    granted = await scheduler.acquire("standard-1", 2000, Lane.HOT)
    assert isinstance(granted, Granted)

    tpm_before_settle = await scheduler.current_tpm()
    assert tpm_before_settle == 2000

    await scheduler.settle(granted.reservation_id, actual_tokens=1200)

    tpm_after_settle = await scheduler.current_tpm()
    assert tpm_after_settle == 1200  # 2000 reserved - 800 surplus released


@pytest.mark.asyncio
async def test_settle_reconciles_over_estimate(scheduler):
    """Actual > estimated → counter is bumped up by the shortfall."""
    granted = await scheduler.acquire("standard-1", 1000, Lane.HOT)
    assert isinstance(granted, Granted)

    await scheduler.settle(granted.reservation_id, actual_tokens=1800)

    tpm = await scheduler.current_tpm()
    assert tpm == 1800


@pytest.mark.asyncio
async def test_settle_unknown_reservation_is_noop(scheduler):
    """A reservation that has expired (or never existed) settles as not_found."""
    result = await scheduler.settle("00000000-0000-0000-0000-000000000000", 1500)
    assert result["status"] == "not_found"


# ---------------------------------------------------------------------------
# Rejection paths
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_reject_zero_tokens(scheduler):
    result = await scheduler.acquire("standard-1", 0, Lane.HOT)
    assert isinstance(result, Rejected)


@pytest.mark.asyncio
async def test_reject_tokens_exceed_global_ceiling(scheduler):
    result = await scheduler.acquire("standard-1", 100_000, Lane.HOT)
    assert isinstance(result, Rejected)


# ---------------------------------------------------------------------------
# Gate enforcement
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_global_tpm_gate(redis, budgets):
    """When global TPM is at the ceiling, the next acquire returns Wait."""
    sched = Scheduler(redis, budgets, tpm_ceiling=10_000, rpm_ceiling=500)

    # Fill to 7500
    for _ in range(5):
        r = await sched.acquire("premium-1", 1500, Lane.HOT)
        assert isinstance(r, Granted)
    # 7500 + 1000 = 8500 — still room
    r = await sched.acquire("premium-1", 1000, Lane.HOT)
    assert isinstance(r, Granted)
    # 8500 + 2000 = 10,500 > 10,000 ceiling — should hit the global TPM gate
    result = await sched.acquire("premium-1", 2000, Lane.HOT)
    assert isinstance(result, Wait)
    assert result.reason == "tpm_global"


@pytest.mark.asyncio
async def test_global_rpm_gate(redis, budgets):
    """A tight RPM ceiling triggers the rpm_global wait."""
    sched = Scheduler(redis, budgets, tpm_ceiling=1_000_000, rpm_ceiling=3)

    for _ in range(3):
        r = await sched.acquire("premium-1", 100, Lane.HOT)
        assert isinstance(r, Granted)

    result = await sched.acquire("premium-1", 100, Lane.HOT)
    assert isinstance(result, Wait)
    assert result.reason == "rpm_global"


@pytest.mark.asyncio
async def test_customer_budget_gate_when_only_one_active(redis):
    """Even alone, a starter-tier customer is bounded by the global ceiling.

    With weight 0.5 alone in the active set, this customer's allowance is:
      floor (200) + borrow_pool × 0.5/0.5 = 200 + (90,000 - 200) = 90,000

    So they get the entire ceiling. To exercise the customer gate, we set a
    very small allowance via a contrived budget config below.
    """
    # Make starter's effective allowance small by adding many other configured
    # but inactive customers — they don't count against the active-share math
    # because they're inactive, so allowance is still the whole pool.
    # We instead lower the global ceiling to force tight allowance.
    budgets = BudgetCache({
        "starter-1": CustomerBudget("starter-1", weight=1.0, floor_tpm=200),
    })
    sched = Scheduler(redis, budgets, tpm_ceiling=600, rpm_ceiling=500)

    # First acquire: allowance = 200 + (600-200)*1/1 = 600. So 500 is fine.
    r = await sched.acquire("starter-1", 500, Lane.HOT)
    assert isinstance(r, Granted)

    # Now another 500 would push customer_tpm to 1000 > allowance (600).
    # Global TPM is also at 500/600 = 83% — global gate fires first
    # (current_tpm + 500 = 1000 > ceiling 600).
    result = await sched.acquire("starter-1", 500, Lane.HOT)
    assert isinstance(result, Wait)


# ---------------------------------------------------------------------------
# AC2 — per-customer isolation
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_customer_isolation_a_exhausted_b_still_processes(redis):
    """AC2: exhaust Customer A's budget, verify Customer B's calls still process.

    Both customers must be in the active set before A reaches their allowance,
    or A would (correctly) see the entire pool when alone. We seed B's active
    membership with a tiny acquire first, then push A to its 2-customer share.
    """
    budgets = BudgetCache({
        "customer-a": CustomerBudget("customer-a", weight=1.0, floor_tpm=500),
        "customer-b": CustomerBudget("customer-b", weight=1.0, floor_tpm=500),
    })
    # Global ceiling 5000. With both active, each customer's allowance is:
    #   floor (500) + borrow (5000 - 1000) × 1/2 = 500 + 2000 = 2500
    sched = Scheduler(redis, budgets, tpm_ceiling=5_000, rpm_ceiling=500)

    # Seed B into the active set with a small acquire
    rb_seed = await sched.acquire("customer-b", 100, Lane.HOT)
    assert isinstance(rb_seed, Granted)

    # A consumes their full 2-customer-active allowance (2500 - 100 already used? no:
    # B used 100 of B's allowance. A has its own counter, not affected).
    # A's allowance is 2500; they ask for 2500.
    ra = await sched.acquire("customer-a", 2500, Lane.HOT)
    assert isinstance(ra, Granted), ra

    # A tries 100 more — total customer_tpm would be 2600 > 2500 → tpm_customer gate
    ra2 = await sched.acquire("customer-a", 100, Lane.HOT)
    assert isinstance(ra2, Wait), ra2
    assert ra2.reason == "tpm_customer"

    # B can still acquire — B has spent only 100 of their 2500 allowance.
    # Global TPM is at 100 + 2500 = 2600 of 5000 ceiling, so 1500 fits globally.
    rb2 = await sched.acquire("customer-b", 1500, Lane.HOT)
    assert isinstance(rb2, Granted), rb2


# ---------------------------------------------------------------------------
# Atomicity — concurrent acquires never over-commit
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_concurrent_acquires_do_not_over_commit(redis, budgets):
    """Many concurrent acquires under a tight ceiling: the sum of granted tokens
    must never exceed the ceiling. This proves the Lua atomicity (§4.5)."""
    sched = Scheduler(redis, budgets, tpm_ceiling=10_000, rpm_ceiling=500)

    async def one_acquire():
        return await sched.acquire("premium-1", 1500, Lane.HOT)

    # 50 workers race for capacity. Ceiling allows at most 6 grants (6 × 1500 = 9000).
    results = await asyncio.gather(*(one_acquire() for _ in range(50)))

    grants = [r for r in results if isinstance(r, Granted)]
    waits = [r for r in results if isinstance(r, Wait)]

    assert len(grants) + len(waits) == 50
    # At most 6 grants would fit. The 7th would push to 10500 > 10000.
    assert len(grants) <= 6
    # And at least one was granted (sanity check).
    assert len(grants) >= 1

    # Final TPM = sum of grants × 1500. Must be ≤ ceiling.
    final_tpm = await sched.current_tpm()
    assert final_tpm == 1500 * len(grants)
    assert final_tpm <= 10_000


# ---------------------------------------------------------------------------
# Utilization gauge
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_utilization_updates_on_grant(redis, budgets):
    """The dialler reads `tpm_utilization`; it must be updated after each grant."""
    sched = Scheduler(redis, budgets, tpm_ceiling=10_000, rpm_ceiling=500)

    # Initially 0
    assert await sched.utilization() == 0.0

    await sched.acquire("standard-1", 5000, Lane.HOT)
    util = await sched.utilization()
    # Should be ~0.5 (5000 / 10,000)
    assert 0.45 <= util <= 0.55


# ---------------------------------------------------------------------------
# Reservation accounting
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_reservation_held_until_settle(redis, budgets):
    """Between acquire and settle, estimated tokens count against the counter."""
    sched = Scheduler(redis, budgets, tpm_ceiling=90_000, rpm_ceiling=500)

    granted = await sched.acquire("standard-1", 2000, Lane.HOT)
    assert isinstance(granted, Granted)

    # Counter shows the reservation
    assert await sched.current_tpm() == 2000
    assert await sched.current_customer_tpm("standard-1") == 2000

    # After settle with smaller actual, counter drops
    await sched.settle(granted.reservation_id, 1200)
    assert await sched.current_tpm() == 1200
    assert await sched.current_customer_tpm("standard-1") == 1200


# ---------------------------------------------------------------------------
# Active set membership
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_active_set_includes_customer_after_acquire(redis, budgets):
    """A customer who acquires once is in the active set for the next 60s."""
    sched = Scheduler(redis, budgets, tpm_ceiling=90_000, rpm_ceiling=500)
    await sched.acquire("standard-1", 100, Lane.HOT)

    members = await redis.zrange("scheduler:active_customers", 0, -1)
    member_strs = {m.decode() if isinstance(m, bytes) else m for m in members}
    assert "standard-1" in member_strs
