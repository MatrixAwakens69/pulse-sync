from collections import defaultdict
from threading import Lock


class Metrics:
    def __init__(self) -> None:
        self._lock = Lock()
        self._counts: defaultdict[str, int] = defaultdict(int)
        self._values: defaultdict[str, list[float]] = defaultdict(list)

    def increment(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counts[name] += amount

    def observe(self, name: str, value: float) -> None:
        with self._lock:
            self._values[name].append(value)

    def render(self) -> str:
        lines = ["# PulseSync Prometheus-compatible metrics"]
        with self._lock:
            for name in sorted(self._counts):
                lines.append(f"{name} {self._counts[name]}")
            for name in sorted(self._values):
                values = self._values[name]
                lines.append(f"{name}_count {len(values)}")
                lines.append(f"{name}_sum {sum(values):.6f}")
                lines.append(f"{name}_max {max(values):.6f}")
        return "\n".join(lines) + "\n"


METRICS = Metrics()
