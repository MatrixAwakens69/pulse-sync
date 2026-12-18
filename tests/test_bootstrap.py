import os
import unittest

from pulsesync.config import Settings
from pulsesync.observability.metrics import Metrics


class SettingsTest(unittest.TestCase):
    def test_settings_require_database_and_secrets(self) -> None:
        old = {
            key: os.environ.pop(key, None)
            for key in ("DATABASE_URL", "REDIS_URL", "WEBHOOK_SECRET")
        }
        try:
            with self.assertRaisesRegex(RuntimeError, "DATABASE_URL"):
                Settings.from_env()
        finally:
            for key, value in old.items():
                if value is not None:
                    os.environ[key] = value

    def test_settings_reject_nonpositive_retry_and_lease_values(self) -> None:
        keys = (
            "DATABASE_URL",
            "REDIS_URL",
            "WEBHOOK_SECRET",
            "JOB_CLAIMS",
            "JOB_LEASE_SECONDS",
            "SYNC_LEASE_SECONDS",
            "MAX_ATTEMPTS",
        )
        old = {key: os.environ.get(key) for key in keys}
        os.environ.update(
            {
                "DATABASE_URL": "postgresql://test",
                "REDIS_URL": "redis://test",
                "WEBHOOK_SECRET": "test-secret",
                "JOB_CLAIMS": "0",
                "JOB_LEASE_SECONDS": "30",
                "SYNC_LEASE_SECONDS": "120",
                "MAX_ATTEMPTS": "8",
            }
        )
        try:
            with self.assertRaisesRegex(RuntimeError, "lease durations"):
                Settings.from_env()
        finally:
            for key, value in old.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def test_metrics_render_counts(self) -> None:
        metrics = Metrics()
        metrics.increment("ingested_events", 2)
        metrics.observe("latency_seconds", 0.25)
        rendered = metrics.render()
        self.assertIn("ingested_events 2", rendered)
        self.assertIn("latency_seconds_count 1", rendered)


if __name__ == "__main__":
    unittest.main()
