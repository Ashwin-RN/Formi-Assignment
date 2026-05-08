"""
Scheduler — the single point of LLM rate-limit enforcement.

See SUBMISSION.md §4 for the full specification. The scheduler:
  1. Tracks per-second TPM and RPM in Redis bucket counters (sliding 60s window).
  2. Enforces global TPM/RPM ceilings and per-customer budgets (floor + weighted borrow).
  3. Reserves estimated tokens at acquire time, reconciles to actual at settle.
  4. Exposes `tpm_utilization` for dialler backpressure (§6.5).

The acquire path is atomic via a Lua script — concurrent workers cannot both pass the
gates simultaneously (§4.5). The settle path corrects the counter by (actual - estimated)
so estimation errors self-heal on each call (§4.4).

If Redis is unavailable, every acquire raises SchedulerUnavailable. Workers catch this
and pause; interactions remain durable in the Postgres outbox (§4.6).
"""
from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional, Union

from redis.asyncio.client import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

# Sliding window: sum 60 per-second buckets to get the last-minute total.
WINDOW_SECONDS = 60

# Reservation TTL — tokens held against the counter from acquire to settle.
# Long enough for any LLM call (incl. retries), short enough that crashed-worker
# leakage self-heals in 5 minutes (§4.6).
RESERVATION_TTL_SECONDS = 300

# Redis key prefixes
TPM_GLOBAL = "llm:tpm:global"
RPM_GLOBAL = "llm:rpm:global"
TPM_CUSTOMER = "llm:tpm:customer"
ACTIVE_CUSTOMERS = "scheduler:active_customers"
RESERVATION = "scheduler:reservation"
TPM_UTILIZATION = "llm:tpm_utilization"

# Default global ceilings (overridable per Settings)
DEFAULT_TPM_CEILING = 90_000
DEFAULT_RPM_CEILING = 500

# Per-customer defaults (§5.4 standard tier)
DEFAULT_FLOOR_TPM = 500
DEFAULT_WEIGHT = 1.0


class Lane(str, Enum):
    SKIP = "skip"
    HOT = "hot"
    COLD = "cold"


@dataclass(frozen=True)
class Granted:
    """Reservation granted; safe to call the LLM. Caller MUST call settle() after."""
    reservation_id: str
    estimated_tokens: int


@dataclass(frozen=True)
class Wait:
    """Capacity not available now; retry after wait_ms milliseconds.

    `reason` ∈ {'rpm_global', 'tpm_global', 'tpm_customer'}.
    """
    wait_ms: int
    reason: str


@dataclass(frozen=True)
class Rejected:
    """Hard rejection — the call should not be attempted (e.g., misconfiguration)."""
    reason: str


AcquireResult = Union[Granted, Wait, Rejected]


@dataclass(frozen=True)
class CustomerBudget:
    customer_id: str
    weight: float = DEFAULT_WEIGHT
    floor_tpm: int = DEFAULT_FLOOR_TPM


class SchedulerUnavailable(Exception):
    """Raised when Redis is unreachable. Workers should pause and resume on recovery."""


# ----------------------------------------------------------------------------
# Lua scripts — atomic acquire / settle
# ----------------------------------------------------------------------------

# Atomic acquire. Reads 60 buckets each for global TPM, global RPM, customer TPM;
# checks three gates; on pass increments the current-second buckets, records the
# reservation, and updates the active-customers sorted set.
#
# Returns JSON: {"status": "granted"|"wait", "reason"?, "tpm", "rpm", "cust"}
LUA_ACQUIRE = """
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local est = tonumber(ARGV[3])
local tpm_max = tonumber(ARGV[4])
local rpm_max = tonumber(ARGV[5])
local cust_max = tonumber(ARGV[6])
local res_ttl = tonumber(ARGV[7])
local customer_id = ARGV[8]

local function sum_window(base)
    local total = 0
    for i = 0, window - 1 do
        local v = redis.call('GET', base .. ':' .. (now - i))
        if v then total = total + tonumber(v) end
    end
    return total
end

local tpm  = sum_window(KEYS[1])
local rpm  = sum_window(KEYS[2])
local cust = sum_window(KEYS[3])

if rpm + 1 > rpm_max then
    return cjson.encode({status='wait', reason='rpm_global', tpm=tpm, rpm=rpm, cust=cust})
end
if tpm + est > tpm_max then
    return cjson.encode({status='wait', reason='tpm_global', tpm=tpm, rpm=rpm, cust=cust})
end
if cust + est > cust_max then
    return cjson.encode({status='wait', reason='tpm_customer', tpm=tpm, rpm=rpm, cust=cust})
end

-- Approved — increment current-second buckets
redis.call('INCRBY', KEYS[1] .. ':' .. now, est)
redis.call('EXPIRE', KEYS[1] .. ':' .. now, window)
redis.call('INCR',   KEYS[2] .. ':' .. now)
redis.call('EXPIRE', KEYS[2] .. ':' .. now, window)
redis.call('INCRBY', KEYS[3] .. ':' .. now, est)
redis.call('EXPIRE', KEYS[3] .. ':' .. now, window)

-- Record reservation hash for settle()
redis.call('HSET', KEYS[4],
    'estimated_tokens', est,
    'customer_id', customer_id,
    'second', now)
redis.call('EXPIRE', KEYS[4], res_ttl)

-- Update active-customers sorted set (score = last-seen epoch second)
redis.call('ZADD', KEYS[5], now, customer_id)

return cjson.encode({status='granted', tpm=tpm + est, rpm=rpm + 1, cust=cust + est})
"""

# Atomic settle. Reads the reservation, computes delta = actual - estimated, adjusts
# the current-second buckets so the counter reflects truth, deletes the reservation.
LUA_SETTLE = """
local now = tonumber(ARGV[1])
local actual = tonumber(ARGV[2])
local window = tonumber(ARGV[3])

local res = redis.call('HGETALL', KEYS[3])
if #res == 0 then
    return cjson.encode({status='not_found'})
end

local r = {}
for i = 1, #res, 2 do
    r[res[i]] = res[i+1]
end

local est = tonumber(r['estimated_tokens'])
local delta = actual - est

if delta ~= 0 then
    redis.call('INCRBY', KEYS[1] .. ':' .. now, delta)
    redis.call('EXPIRE', KEYS[1] .. ':' .. now, window)
    redis.call('INCRBY', KEYS[2] .. ':' .. now, delta)
    redis.call('EXPIRE', KEYS[2] .. ':' .. now, window)
end

redis.call('DEL', KEYS[3])

return cjson.encode({status='settled', delta=delta, actual=actual, estimated=est})
"""


# ----------------------------------------------------------------------------
# Customer budget cache
# ----------------------------------------------------------------------------

class BudgetCache:
    """In-memory cache of `customer_budgets`. Hot-reloaded from Postgres every 30s.

    For v1 we accept a static dict on construction. The DB-backed reload is wired
    against §10.6's customer_budgets table and is left as a TODO until the DB layer
    is ready (planned for the same code phase as the outbox).
    """

    def __init__(self, budgets: Optional[dict[str, CustomerBudget]] = None):
        self._budgets: dict[str, CustomerBudget] = dict(budgets or {})

    def get(self, customer_id: str) -> CustomerBudget:
        """Returns the budget for this customer, or the standard-tier default."""
        return self._budgets.get(
            customer_id,
            CustomerBudget(customer_id=customer_id),
        )

    def upsert(self, budget: CustomerBudget) -> None:
        self._budgets[budget.customer_id] = budget


# ----------------------------------------------------------------------------
# Token estimation (§4.4)
# ----------------------------------------------------------------------------

# Char-to-token ratio. Conservative — real ratio is ~4 for English, ~3 for
# Hinglish/code-mixed. Daily recalibration tunes this (§15 item 3).
DEFAULT_CHAR_TO_TOKEN_RATIO = 3.5

# Fixed system-prompt allowance. Most of it is cached provider-side, but we
# count locally for safety.
SYSTEM_PROMPT_TOKENS = 200

# 95th-percentile cap. Prevents a pathologically long transcript from consuming
# an entire customer's per-second budget (§4.4 item 2).
P95_TOKEN_CAP = 2500


def estimate_tokens(prompt_text: str) -> int:
    """Estimate tokens for a prompt, capped at the P95 reservation ceiling."""
    estimated = SYSTEM_PROMPT_TOKENS + int(len(prompt_text) / DEFAULT_CHAR_TO_TOKEN_RATIO)
    return min(estimated, P95_TOKEN_CAP)


# ----------------------------------------------------------------------------
# The scheduler
# ----------------------------------------------------------------------------

class Scheduler:
    """Token-bucket scheduler in front of the LLM. See SUBMISSION.md §4.

    Usage:
        scheduler = Scheduler(redis, budgets)
        result = await scheduler.acquire(customer_id, estimated_tokens, lane)
        if isinstance(result, Granted):
            try:
                resp = await call_llm(...)
                actual_tokens = resp["usage"]["total_tokens"]
            finally:
                await scheduler.settle(result.reservation_id, actual_tokens)
        elif isinstance(result, Wait):
            await asyncio.sleep(result.wait_ms / 1000)
            # caller's loop retries
    """

    def __init__(
        self,
        redis: Redis,
        budgets: BudgetCache,
        tpm_ceiling: int = DEFAULT_TPM_CEILING,
        rpm_ceiling: int = DEFAULT_RPM_CEILING,
    ):
        self._r = redis
        self._budgets = budgets
        self._tpm_ceiling = tpm_ceiling
        self._rpm_ceiling = rpm_ceiling
        self._acquire_sha: Optional[str] = None
        self._settle_sha: Optional[str] = None

    async def _load_scripts(self) -> None:
        """Load Lua scripts into Redis once and cache their SHAs."""
        if self._acquire_sha is None:
            self._acquire_sha = await self._r.script_load(LUA_ACQUIRE)
        if self._settle_sha is None:
            self._settle_sha = await self._r.script_load(LUA_SETTLE)

    async def acquire(
        self,
        customer_id: str,
        estimated_tokens: int,
        lane: Lane,
    ) -> AcquireResult:
        """Reserve `estimated_tokens` for an LLM call by `customer_id`.

        Returns Granted | Wait | Rejected. Raises SchedulerUnavailable on Redis failure.
        """
        if estimated_tokens <= 0:
            return Rejected(reason="estimated_tokens_non_positive")
        if estimated_tokens > self._tpm_ceiling:
            return Rejected(reason="estimated_tokens_exceeds_ceiling")

        try:
            await self._load_scripts()
            now = int(time.time())

            # Customer allowance: floor + weighted borrow share.
            # Computed in Python so the Lua only has the final number to gate against.
            allowance = await self._compute_allowance(customer_id, now)

            reservation_id = str(uuid.uuid4())

            raw = await self._r.evalsha(
                self._acquire_sha,
                5,  # number of KEYS
                TPM_GLOBAL,
                RPM_GLOBAL,
                f"{TPM_CUSTOMER}:{customer_id}",
                f"{RESERVATION}:{reservation_id}",
                ACTIVE_CUSTOMERS,
                # ARGV
                str(now),
                str(WINDOW_SECONDS),
                str(estimated_tokens),
                str(self._tpm_ceiling),
                str(self._rpm_ceiling),
                str(allowance),
                str(RESERVATION_TTL_SECONDS),
                customer_id,
            )
            result = json.loads(raw)

            if result["status"] == "granted":
                await self._update_utilization(result["tpm"])
                logger.info(
                    "scheduler_granted",
                    extra={
                        "customer_id": customer_id,
                        "lane": lane.value,
                        "estimated_tokens": estimated_tokens,
                        "reservation_id": reservation_id,
                        "post_acquire_tpm": result["tpm"],
                        "post_acquire_rpm": result["rpm"],
                        "customer_allowance": allowance,
                    },
                )
                return Granted(
                    reservation_id=reservation_id,
                    estimated_tokens=estimated_tokens,
                )

            wait_ms = self._estimate_wait_ms(result["reason"])
            logger.info(
                "scheduler_wait",
                extra={
                    "customer_id": customer_id,
                    "lane": lane.value,
                    "reason": result["reason"],
                    "wait_ms": wait_ms,
                    "current_tpm": result["tpm"],
                    "current_rpm": result["rpm"],
                    "current_cust": result["cust"],
                    "customer_allowance": allowance,
                },
            )
            return Wait(wait_ms=wait_ms, reason=result["reason"])

        except RedisError as e:
            logger.exception("scheduler_unavailable", extra={"error": str(e)})
            raise SchedulerUnavailable(str(e)) from e

    async def settle(self, reservation_id: str, actual_tokens: int) -> dict[str, Any]:
        """Reconcile a granted reservation with the actual tokens used.

        Adjusts global and customer counters by (actual - estimated). If the
        reservation has expired (5-min TTL), this is a no-op — bucket counters
        have moved on. Returns the settle result dict for logging.
        """
        try:
            await self._load_scripts()
            now = int(time.time())

            # Find the customer_id from the reservation hash, so we know which
            # customer counter to adjust.
            res_key = f"{RESERVATION}:{reservation_id}"
            customer_id = await self._r.hget(res_key, "customer_id")
            if customer_id is None:
                logger.warning(
                    "scheduler_settle_not_found",
                    extra={"reservation_id": reservation_id},
                )
                return {"status": "not_found"}

            customer_id_str = (
                customer_id.decode() if isinstance(customer_id, bytes) else customer_id
            )

            raw = await self._r.evalsha(
                self._settle_sha,
                3,
                TPM_GLOBAL,
                f"{TPM_CUSTOMER}:{customer_id_str}",
                res_key,
                str(now),
                str(actual_tokens),
                str(WINDOW_SECONDS),
            )
            result = json.loads(raw)

            logger.info(
                "scheduler_settled",
                extra={
                    "reservation_id": reservation_id,
                    "customer_id": customer_id_str,
                    "estimated_tokens": result.get("estimated"),
                    "actual_tokens": result.get("actual"),
                    "delta": result.get("delta"),
                },
            )
            return result

        except RedisError as e:
            logger.exception("scheduler_settle_failed", extra={"error": str(e)})
            raise SchedulerUnavailable(str(e)) from e

    async def utilization(self) -> float:
        """Current TPM utilisation in [0, 1] for the dialler backpressure signal (§6.5)."""
        v = await self._r.get(TPM_UTILIZATION)
        if v is None:
            return 0.0
        return float(v)

    async def current_tpm(self) -> int:
        """Sum of the last 60 TPM bucket values. Mainly for tests and observability."""
        now = int(time.time())
        keys = [f"{TPM_GLOBAL}:{now - i}" for i in range(WINDOW_SECONDS)]
        values = await self._r.mget(keys)
        return sum(int(v) for v in values if v is not None)

    async def current_rpm(self) -> int:
        now = int(time.time())
        keys = [f"{RPM_GLOBAL}:{now - i}" for i in range(WINDOW_SECONDS)]
        values = await self._r.mget(keys)
        return sum(int(v) for v in values if v is not None)

    async def current_customer_tpm(self, customer_id: str) -> int:
        now = int(time.time())
        keys = [f"{TPM_CUSTOMER}:{customer_id}:{now - i}" for i in range(WINDOW_SECONDS)]
        values = await self._r.mget(keys)
        return sum(int(v) for v in values if v is not None)

    # --- internal helpers -------------------------------------------------

    async def _compute_allowance(self, customer_id: str, now: int) -> int:
        """Customer's instantaneous TPM allowance.

            allowance = floor + (borrow_pool × weight / sum_of_active_weights)

        Active set = customers seen in the last WINDOW_SECONDS. The caller is
        treated as implicitly active even on their first acquire.
        """
        my_budget = self._budgets.get(customer_id)

        active_ids = await self._r.zrangebyscore(
            ACTIVE_CUSTOMERS,
            min=now - WINDOW_SECONDS,
            max=now + 1,
        )
        active_id_strs = {
            (cid.decode() if isinstance(cid, bytes) else cid)
            for cid in active_ids
        }
        active_id_strs.add(customer_id)

        sum_active_weights = sum(
            self._budgets.get(aid).weight for aid in active_id_strs
        )
        total_floors_active = sum(
            self._budgets.get(aid).floor_tpm for aid in active_id_strs
        )
        borrow_pool = max(self._tpm_ceiling - total_floors_active, 0)

        if sum_active_weights <= 0:
            borrow_share = 0
        else:
            borrow_share = int(borrow_pool * (my_budget.weight / sum_active_weights))

        return my_budget.floor_tpm + borrow_share

    async def _update_utilization(self, current_tpm: int) -> None:
        """Write the global tpm_utilization gauge for the dialler (§6.5)."""
        utilization = (
            current_tpm / self._tpm_ceiling if self._tpm_ceiling > 0 else 0.0
        )
        utilization = min(max(utilization, 0.0), 1.0)
        await self._r.set(TPM_UTILIZATION, f"{utilization:.4f}", ex=5)

    @staticmethod
    def _estimate_wait_ms(reason: str) -> int:
        """Rough back-off estimate by gate.

        We could read per-bucket ages for a precise time-until-aging-out, but
        a coarse back-off is operationally simpler. Workers retry on this
        cadence; the next attempt either succeeds or returns Wait again.
        """
        # All gates currently use the same back-off. Easy to differentiate
        # later if we want faster retry on customer-only waits.
        return 1000  # 1 second
