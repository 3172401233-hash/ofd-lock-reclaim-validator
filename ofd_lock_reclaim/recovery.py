"""Bounded recovery timing and post-fault stability checks."""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .coordinator import LockCoordinator, WorkerExitReport
from .validator import ValidationReport, check_coordinator


@dataclass(frozen=True)
class RecoveryResult:
    worker_id: str
    stable: bool
    elapsed_seconds: float
    deadline_seconds: float
    report: WorkerExitReport
    validation: ValidationReport
    issues: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "worker_id": self.worker_id,
            "stable": self.stable,
            "elapsed_seconds": self.elapsed_seconds,
            "deadline_seconds": self.deadline_seconds,
            "within_deadline": self.elapsed_seconds <= self.deadline_seconds,
            "cancelled_requests": list(self.report.cancelled_requests),
            "closed_handles": list(self.report.closed_handles),
            "released_lock_ids": list(self.report.released_lock_ids),
            "issues": self.issues + self.validation.issues,
        }


class RecoveryController:
    """Reclaim one exiting/crashed worker and measure the recovery boundary."""

    def __init__(self, coordinator: LockCoordinator) -> None:
        self.coordinator = coordinator
        self.deadline_seconds = coordinator.limits.recovery_deadline_seconds

    def recover_worker(
        self, worker_id: str, *, fault: str = "rolling-restart"
    ) -> RecoveryResult:
        started = time.perf_counter()
        report = self.coordinator.worker_exit(
            worker_id, reason=f"recovery:{fault}"
        )
        validation = check_coordinator(self.coordinator)
        elapsed = time.perf_counter() - started

        issues: list[str] = []
        if elapsed > self.deadline_seconds:
            issues.append(
                f"recovery for {worker_id} took {elapsed:.3f}s "
                f"> deadline {self.deadline_seconds:.3f}s"
            )
        remaining_for_worker = [
            waiter.request_id
            for waiter in self.coordinator._active_waiters.values()
            if waiter.worker_id == worker_id
        ]
        if remaining_for_worker:
            issues.append(
                f"worker {worker_id} still has active waiters: "
                f"{remaining_for_worker}"
            )
        stable = validation.ok and not issues
        return RecoveryResult(
            worker_id=worker_id,
            stable=stable,
            elapsed_seconds=elapsed,
            deadline_seconds=self.deadline_seconds,
            report=report,
            validation=validation,
            issues=issues,
        )
