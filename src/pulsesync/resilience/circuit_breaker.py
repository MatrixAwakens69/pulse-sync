from dataclasses import dataclass
from datetime import datetime

import asyncpg

from ..domain.states import CircuitState, transition
from ..observability.metrics import METRICS


@dataclass(frozen=True, slots=True)
class CircuitPermit:
    allowed: bool
    wait_seconds: float = 0.0


class CircuitOpenError(RuntimeError):
    failure_code = "CIRCUIT_OPEN"

    def __init__(self, wait_seconds: float) -> None:
        self.wait_seconds = max(0.0, wait_seconds)
        super().__init__("upstream circuit breaker is open")


class CircuitBreaker:
    """PostgreSQL-coordinated CLOSED/OPEN/HALF_OPEN breaker with one leased probe."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        *,
        failure_threshold: int = 5,
        cooldown_seconds: float = 30.0,
        probe_lease_seconds: float = 15.0,
    ) -> None:
        if failure_threshold < 1 or cooldown_seconds <= 0 or probe_lease_seconds <= 0:
            raise ValueError("circuit breaker thresholds and durations must be positive")
        self.pool = pool
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.probe_lease_seconds = probe_lease_seconds

    async def acquire_permit(self, connector_key: str, owner: str) -> CircuitPermit:
        async with self.pool.acquire() as connection, connection.transaction():
            await connection.execute(
                "INSERT INTO connector_health(connector_key) VALUES($1) ON CONFLICT DO NOTHING",
                connector_key,
            )
            row = await connection.fetchrow(
                """SELECT breaker_state, opened_until, probe_owner, probe_until,
                    clock_timestamp() AS now
                FROM connector_health WHERE connector_key = $1 FOR UPDATE""",
                connector_key,
            )
            if row is None:
                raise RuntimeError("connector health row disappeared")
            state = CircuitState(str(row["breaker_state"]))
            now: datetime = row["now"]
            if state is CircuitState.CLOSED:
                return CircuitPermit(True)
            if state is CircuitState.OPEN:
                opened_until = row["opened_until"]
                if opened_until is not None and opened_until > now:
                    return CircuitPermit(False, (opened_until - now).total_seconds())
                transition(state, CircuitState.HALF_OPEN)
                state = CircuitState.HALF_OPEN
                await connection.execute(
                    """UPDATE connector_health SET breaker_state = $2, probe_owner = $3,
                        probe_until = clock_timestamp() + ($4 * interval '1 second'), updated_at = now()
                    WHERE connector_key = $1""",
                    connector_key,
                    state.value,
                    owner,
                    self.probe_lease_seconds,
                )
                METRICS.increment("circuit_half_open_total")
                return CircuitPermit(True)

            probe_owner = row["probe_owner"]
            probe_until = row["probe_until"]
            if probe_owner == owner and probe_until is not None and probe_until > now:
                return CircuitPermit(True)
            if probe_until is not None and probe_until > now:
                return CircuitPermit(False, (probe_until - now).total_seconds())
            await connection.execute(
                """UPDATE connector_health SET probe_owner = $2,
                    probe_until = clock_timestamp() + ($3 * interval '1 second'), updated_at = now()
                WHERE connector_key = $1""",
                connector_key,
                owner,
                self.probe_lease_seconds,
            )
            return CircuitPermit(True)

    async def record_success(self, connector_key: str) -> None:
        async with self.pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                "SELECT breaker_state FROM connector_health WHERE connector_key = $1 FOR UPDATE",
                connector_key,
            )
            if row is None:
                return
            state = CircuitState(str(row["breaker_state"]))
            if state is not CircuitState.CLOSED:
                transition(state, CircuitState.CLOSED)
            await connection.execute(
                """UPDATE connector_health SET breaker_state = 'CLOSED', consecutive_failures = 0,
                    opened_until = NULL, probe_owner = NULL, probe_until = NULL,
                    last_success_at = now(), updated_at = now()
                WHERE connector_key = $1""",
                connector_key,
            )
            METRICS.increment("circuit_success_total")

    async def record_failure(self, connector_key: str, failure_code: str) -> None:
        async with self.pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow(
                """SELECT breaker_state, consecutive_failures
                FROM connector_health WHERE connector_key = $1 FOR UPDATE""",
                connector_key,
            )
            if row is None:
                raise RuntimeError("connector health row is required before recording failure")
            state = CircuitState(str(row["breaker_state"]))
            failures = int(row["consecutive_failures"]) + 1
            should_open = state is CircuitState.HALF_OPEN or failures >= self.failure_threshold
            if should_open:
                if state in {CircuitState.CLOSED, CircuitState.HALF_OPEN}:
                    transition(state, CircuitState.OPEN)
                await connection.execute(
                    """UPDATE connector_health SET breaker_state = 'OPEN',
                        consecutive_failures = $2,
                        opened_until = clock_timestamp() + ($3 * interval '1 second'),
                        probe_owner = NULL, probe_until = NULL,
                        last_failure_at = now(), last_failure_code = $4, updated_at = now()
                    WHERE connector_key = $1""",
                    connector_key,
                    failures,
                    self.cooldown_seconds,
                    failure_code[:128],
                )
                METRICS.increment("circuit_open_total")
            else:
                await connection.execute(
                    """UPDATE connector_health SET consecutive_failures = $2,
                        last_failure_at = now(), last_failure_code = $3, updated_at = now()
                    WHERE connector_key = $1""",
                    connector_key,
                    failures,
                    failure_code[:128],
                )
            METRICS.increment("circuit_failure_total")
