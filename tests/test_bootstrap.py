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

    def test_metrics_render_counts(self) -> None:
        metrics = Metrics()
        metrics.increment("ingested_events", 2)
        metrics.observe("latency_seconds", 0.25)
        rendered = metrics.render()
        self.assertIn("ingested_events 2", rendered)
        self.assertIn("latency_seconds_count 1", rendered)


if __name__ == "__main__":
    unittest.main()
