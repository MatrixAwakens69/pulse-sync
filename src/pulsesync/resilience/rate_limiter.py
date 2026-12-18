import asyncio
import hashlib

import asyncpg
from redis.asyncio import Redis
from redis.exceptions import RedisError

from ..observability.metrics import METRICS

_ACQUIRE_SCRIPT = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local capacity = tonumber(ARGV[1])
local refill = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local values = redis.call('HMGET', KEYS[1], 'tokens', 'updated_ms', 'blocked_ms')
local tokens = tonumber(values[1]) or capacity
local updated = tonumber(values[2]) or now
local blocked = tonumber(values[3]) or 0
if blocked > now then return math.ceil(blocked - now) end
local elapsed = math.max(0, now - updated) / 1000
 tokens = math.min(capacity, tokens + elapsed * refill)
local wait_ms = 0
if tokens >= cost then
  tokens = tokens - cost
else
  wait_ms = math.ceil(((cost - tokens) / refill) * 1000)
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'updated_ms', now)
redis.call('PEXPIRE', KEYS[1], math.max(60000, math.ceil(capacity / refill * 2000)))
return wait_ms
"""

_DEFER_SCRIPT = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local requested = now + tonumber(ARGV[1]) * 1000
local existing = tonumber(redis.call('HGET', KEYS[1], 'blocked_ms')) or 0
if requested > existing then redis.call('HSET', KEYS[1], 'blocked_ms', requested) end
redis.call('PEXPIRE', KEYS[1], math.max(60000, tonumber(ARGV[1]) * 2000))
return math.max(existing, requested) - now
"""


class DistributedRateLimiter:
    def __init__(
        self,
        *,
        capacity: float,
        refill_per_second: float,
        redis: Redis | None,
        pool: asyncpg.Pool,
        prefix: str = "pulsesync:ratelimit",
    ) -> None:
        if capacity <= 0 or refill_per_second <= 0:
            raise ValueError("rate limit capacity and refill rate must be positive")
        self.capacity = capacity
        self.refill_per_second = refill_per_second
        self.redis = redis
        self.pool = pool
        self.prefix = prefix

    def _key(self, scope: str) -> str:
        digest = hashlib.sha256(scope.encode("utf-8")).hexdigest()
        return f"{self.prefix}:{digest}"

    async def _postgres_take(self, key: str) -> float:
        async with self.pool.acquire() as connection, connection.transaction():
            await connection.execute(
                """INSERT INTO postgres_rate_buckets(bucket_key, tokens)
                VALUES($1, $2) ON CONFLICT(bucket_key) DO NOTHING""",
                key,
                self.capacity,
            )
            row = await connection.fetchrow(
                """SELECT tokens, updated_at, blocked_until, clock_timestamp() AS now
                FROM postgres_rate_buckets WHERE bucket_key = $1 FOR UPDATE""",
                key,
            )
            if row is None:
                raise RuntimeError("rate-limit bucket disappeared during acquisition")
            now = row["now"]
            blocked_until = row["blocked_until"]
            if blocked_until is not None and blocked_until > now:
                return float((blocked_until - now).total_seconds())
            elapsed = max(0.0, (now - row["updated_at"]).total_seconds())
            tokens = min(self.capacity, float(row["tokens"]) + elapsed * self.refill_per_second)
            if tokens >= 1.0:
                tokens -= 1.0
                wait_seconds = 0.0
            else:
                wait_seconds = (1.0 - tokens) / self.refill_per_second
            await connection.execute(
                """UPDATE postgres_rate_buckets SET tokens = $2, updated_at = $3,
                    blocked_until = NULL WHERE bucket_key = $1""",
                key,
                tokens,
                now,
            )
            return float(wait_seconds)

    async def take(self, scope: str) -> float:
        """Consume one token or return the number of seconds to wait."""
        key = self._key(scope)
        if self.redis is not None:
            try:
                wait_ms = await self.redis.eval(
                    _ACQUIRE_SCRIPT,
                    1,
                    key,
                    self.capacity,
                    self.refill_per_second,
                    1,
                )
                wait = max(0.0, float(wait_ms) / 1000.0)
                if wait > 0:
                    METRICS.increment("rate_limit_waits_total")
                    METRICS.observe("rate_limit_wait_seconds", wait)
                return wait
            except (RedisError, OSError, TimeoutError):
                METRICS.increment("rate_limit_postgres_fallback_total")
        wait = await self._postgres_take(key)
        if wait > 0:
            METRICS.increment("rate_limit_waits_total")
            METRICS.observe("rate_limit_wait_seconds", wait)
        return wait

    async def acquire(self, scope: str) -> None:
        while True:
            wait = await self.take(scope)
            if wait <= 0:
                return
            await asyncio.sleep(wait)

    async def defer(self, scope: str, delay_seconds: float) -> None:
        if delay_seconds <= 0:
            return
        key = self._key(scope)
        if self.redis is not None:
            try:
                await self.redis.eval(_DEFER_SCRIPT, 1, key, delay_seconds)
                METRICS.increment("rate_limit_provider_deferrals_total")
                return
            except (RedisError, OSError, TimeoutError):
                METRICS.increment("rate_limit_postgres_fallback_total")
        async with self.pool.acquire() as connection:
            await connection.execute(
                """INSERT INTO postgres_rate_buckets(bucket_key, tokens, blocked_until)
                VALUES($1, $2, clock_timestamp() + ($3 * interval '1 second'))
                ON CONFLICT(bucket_key) DO UPDATE SET
                  blocked_until = GREATEST(
                    COALESCE(postgres_rate_buckets.blocked_until, '-infinity'::timestamptz),
                    clock_timestamp() + ($3 * interval '1 second')
                  )""",
                key,
                self.capacity,
                delay_seconds,
            )
        METRICS.increment("rate_limit_provider_deferrals_total")
