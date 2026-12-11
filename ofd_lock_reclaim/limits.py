"""Hard memory and state limits.

Every mutable registry in the coordinator has a corresponding limit.  The
limits are defaults for a validator run; callers can tighten them in tests
to prove that overflow fails closed instead of growing without bound.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Limits:
    max_files: int = 4_096
    max_active_locks: int = 100_000
    max_waiters: int = 10_000
    max_descriptor_refs: int = 100_000
    max_open_instances: int = 4_096
    max_completion_records: int = 10_000
    max_trace_events: int = 20_000
    max_identity_tombstones: int = 4_096
    recovery_deadline_seconds: float = 3.0

    def __post_init__(self) -> None:
        for name in (
            "max_files",
            "max_active_locks",
            "max_waiters",
            "max_descriptor_refs",
            "max_open_instances",
            "max_completion_records",
            "max_trace_events",
            "max_identity_tombstones",
        ):
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be at least 1")
        if self.recovery_deadline_seconds <= 0:
            raise ValueError("recovery_deadline_seconds must be positive")
