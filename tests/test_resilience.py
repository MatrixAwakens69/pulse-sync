import unittest
from datetime import UTC, datetime

from pulsesync.resilience.backoff import exponential_backoff, parse_retry_after


class RetryPolicyTest(unittest.TestCase):
    def test_retry_after_accepts_delta_seconds_and_http_dates(self) -> None:
        self.assertEqual(parse_retry_after("2.5"), 2.5)
        now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
        self.assertEqual(parse_retry_after("Fri, 18 Dec 2026 12:00:05 GMT", now=now), 5.0)
        self.assertEqual(parse_retry_after("invalid", now=now), None)
        self.assertEqual(parse_retry_after("-2", now=now), 0.0)

    def test_exponential_backoff_uses_full_jitter_and_cap(self) -> None:
        self.assertEqual(exponential_backoff(1, random_value=lambda: 0.5), 0.25)
        self.assertEqual(exponential_backoff(4, random_value=lambda: 1.0), 4.0)
        self.assertEqual(
            exponential_backoff(20, base_seconds=1, max_seconds=3, random_value=lambda: 1.0),
            3.0,
        )
        with self.assertRaises(ValueError):
            exponential_backoff(0)


if __name__ == "__main__":
    unittest.main()
