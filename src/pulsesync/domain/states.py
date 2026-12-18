from enum import StrEnum


class JobState(StrEnum):
    RECEIVED = "RECEIVED"
    CLAIMED = "CLAIMED"
    PROCESSING = "PROCESSING"
    RETRY_WAIT = "RETRY_WAIT"
    SUCCEEDED = "SUCCEEDED"
    DLQED = "DLQED"
    CANCELLED = "CANCELLED"


class SyncRunState(StrEnum):
    REQUESTED = "REQUESTED"
    CLAIMED = "CLAIMED"
    RUNNING = "RUNNING"
    COMMITTING = "COMMITTING"
    SUCCEEDED = "SUCCEEDED"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    FAILED_PERMANENT = "FAILED_PERMANENT"
    RECOVERABLE = "RECOVERABLE"
    CANCELLED = "CANCELLED"


class CircuitState(StrEnum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class DlqState(StrEnum):
    OPEN = "OPEN"
    REPLAY_REQUESTED = "REPLAY_REQUESTED"
    REPLAYING = "REPLAYING"
    RESOLVED = "RESOLVED"


_ALLOWED_TRANSITIONS: dict[type[StrEnum], dict[StrEnum, frozenset[StrEnum]]] = {
    JobState: {
        JobState.RECEIVED: frozenset({JobState.CLAIMED, JobState.CANCELLED}),
        JobState.CLAIMED: frozenset({JobState.PROCESSING, JobState.RETRY_WAIT, JobState.DLQED}),
        JobState.PROCESSING: frozenset({JobState.SUCCEEDED, JobState.RETRY_WAIT, JobState.DLQED}),
        JobState.RETRY_WAIT: frozenset({JobState.CLAIMED, JobState.DLQED, JobState.CANCELLED}),
        JobState.DLQED: frozenset(),
        JobState.SUCCEEDED: frozenset(),
        JobState.CANCELLED: frozenset(),
    },
    SyncRunState: {
        SyncRunState.REQUESTED: frozenset({SyncRunState.CLAIMED, SyncRunState.CANCELLED}),
        SyncRunState.CLAIMED: frozenset(
            {SyncRunState.RUNNING, SyncRunState.RECOVERABLE, SyncRunState.FAILED_PERMANENT}
        ),
        SyncRunState.RUNNING: frozenset(
            {
                SyncRunState.COMMITTING,
                SyncRunState.FAILED_RETRYABLE,
                SyncRunState.FAILED_PERMANENT,
                SyncRunState.RECOVERABLE,
            }
        ),
        SyncRunState.COMMITTING: frozenset({SyncRunState.SUCCEEDED, SyncRunState.FAILED_RETRYABLE}),
        SyncRunState.FAILED_RETRYABLE: frozenset({SyncRunState.REQUESTED, SyncRunState.CANCELLED}),
        SyncRunState.RECOVERABLE: frozenset(
            {SyncRunState.CLAIMED, SyncRunState.FAILED_RETRYABLE, SyncRunState.FAILED_PERMANENT}
        ),
        SyncRunState.FAILED_PERMANENT: frozenset(),
        SyncRunState.SUCCEEDED: frozenset(),
        SyncRunState.CANCELLED: frozenset(),
    },
    CircuitState: {
        CircuitState.CLOSED: frozenset({CircuitState.OPEN}),
        CircuitState.OPEN: frozenset({CircuitState.HALF_OPEN}),
        CircuitState.HALF_OPEN: frozenset({CircuitState.CLOSED, CircuitState.OPEN}),
    },
    DlqState: {
        DlqState.OPEN: frozenset({DlqState.REPLAY_REQUESTED}),
        DlqState.REPLAY_REQUESTED: frozenset({DlqState.REPLAYING, DlqState.OPEN}),
        DlqState.REPLAYING: frozenset(
            {DlqState.REPLAY_REQUESTED, DlqState.RESOLVED, DlqState.OPEN}
        ),
        DlqState.RESOLVED: frozenset(),
    },
}


def transition(current: StrEnum, target: StrEnum) -> StrEnum:
    """Validate and return a legal transition for one state machine."""
    transitions = _ALLOWED_TRANSITIONS.get(type(current))
    if transitions is None or type(target) is not type(current):
        raise ValueError(f"states belong to different state machines: {current!r}, {target!r}")
    if target not in transitions[current]:
        raise ValueError(f"illegal state transition: {current.value} -> {target.value}")
    return target
