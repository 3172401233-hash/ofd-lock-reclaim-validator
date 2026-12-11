"""Small bounded latency/throughput metrics."""

from __future__ import annotations

import statistics
import threading
from collections import deque


class LatencyMetrics:
    def __init__(self, max_samples: int = 200_000) -> None:
        self._samples: dict[str, deque[float]] = {}
        self._lock = threading.Lock()
        self._max_samples = max_samples

    def record(self, operation: str, seconds: float) -> None:
        with self._lock:
            bucket = self._samples.setdefault(
                operation, deque(maxlen=self._max_samples)
            )
            bucket.append(seconds)

    def count(self, operation: str) -> int:
        with self._lock:
            return len(self._samples.get(operation, ()))

    def percentile(self, operation: str, percentile: float) -> float:
        with self._lock:
            samples = sorted(self._samples.get(operation, ()))
        if not samples:
            return 0.0
        rank = min(
            len(samples) - 1,
            max(0, round((percentile / 100.0) * (len(samples) - 1))),
        )
        return samples[rank]

    def summary(self, operation: str) -> dict[str, float | int]:
        with self._lock:
            samples = list(self._samples.get(operation, ()))
        if not samples:
            return {"count": 0, "p50_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
        return {
            "count": len(samples),
            "p50_ms": statistics.median(samples) * 1000.0,
            "p99_ms": self.percentile(operation, 99) * 1000.0,
            "max_ms": max(samples) * 1000.0,
        }
