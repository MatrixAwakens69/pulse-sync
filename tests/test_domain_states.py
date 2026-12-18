import unittest

from pulsesync.domain.states import CircuitState, DlqState, JobState, SyncRunState, transition


class StateTransitionTest(unittest.TestCase):
    def test_job_transitions_are_explicit(self) -> None:
        self.assertEqual(transition(JobState.RECEIVED, JobState.CLAIMED), JobState.CLAIMED)
        with self.assertRaisesRegex(ValueError, "illegal state transition"):
            transition(JobState.SUCCEEDED, JobState.RECEIVED)

    def test_circuit_breaker_transitions_are_explicit(self) -> None:
        self.assertEqual(transition(CircuitState.CLOSED, CircuitState.OPEN), CircuitState.OPEN)
        self.assertEqual(
            transition(CircuitState.OPEN, CircuitState.HALF_OPEN), CircuitState.HALF_OPEN
        )
        with self.assertRaisesRegex(ValueError, "illegal state transition"):
            transition(CircuitState.OPEN, CircuitState.CLOSED)

    def test_dlq_replay_transitions_are_explicit(self) -> None:
        self.assertEqual(
            transition(DlqState.OPEN, DlqState.REPLAY_REQUESTED), DlqState.REPLAY_REQUESTED
        )
        self.assertEqual(
            transition(DlqState.REPLAYING, DlqState.REPLAY_REQUESTED),
            DlqState.REPLAY_REQUESTED,
        )
        self.assertEqual(transition(DlqState.REPLAYING, DlqState.RESOLVED), DlqState.RESOLVED)

    def test_transition_rejects_mixed_state_machines(self) -> None:
        with self.assertRaisesRegex(ValueError, "different state machines"):
            transition(JobState.RECEIVED, SyncRunState.REQUESTED)


if __name__ == "__main__":
    unittest.main()
