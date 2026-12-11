"""Clock abstractions used by the coordinator and recovery checks."""

from __future__ import annotations

import time


class Clock:
    """Monotonic clock interface.

    Lock deadlines and recovery measurements must use a monotonic source.
    ``time.time`` is intentionally not used for deadline arithmetic.
    """

    def monotonic(self) -> float:
        return time.monotonic()

    def now_wall(self) -> float:
        return time.time()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


class MonotonicClock(Clock):
    """The default real clock."""


class ManualClock(Clock):
    """Deterministic clock for unit tests and scripted scenarios."""

    def __init__(self, start: float = 1000.0) -> None:
        self._value = start
        self._wall = 1_700_000_000.0

    def monotonic(self) -> float:
        return self._value

    def now_wall(self) -> float:
        return self._wall

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("clock cannot move backwards")
        self._value += seconds
        self._wall += seconds

    def sleep(self, seconds: float) -> None:
        self.advance(seconds)
