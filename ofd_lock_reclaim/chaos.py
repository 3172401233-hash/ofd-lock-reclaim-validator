"""Deterministic reproductions of the rolling-restart lock reclaim attack.

Each phase drives the public coordinator API exactly as a file service would.
The phases are ordered and share one coordinator so that an unaffected file
can be exercised throughout the simulated incident.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from .coordinator import (
    LockCoordinator,
    LockMode,
    LockToken,
    Waiter,
    WaiterState,
)
from .errors import StaleGenerationError
from .limits import Limits
from .recovery import RecoveryController, RecoveryResult
from .ranges import RegionRange
from .validator import ValidationReport, check_coordinator


@dataclass
class PhaseResult:
    name: str
    ok: bool
    elapsed_seconds: float
    details: dict[str, Any] = field(default_factory=dict)
    issues: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "ok": self.ok,
            "elapsed_seconds": self.elapsed_seconds,
            "details": self.details,
            "issues": self.issues,
        }


@dataclass
class ChaosReport:
    ok: bool
    elapsed_seconds: float
    max_recovery_seconds: float
    phases: list[PhaseResult]
    recovery: list[RecoveryResult]
    validation: ValidationReport
    counts: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "elapsed_seconds": self.elapsed_seconds,
            "max_recovery_seconds": self.max_recovery_seconds,
            "recovery_deadline_seconds": 3.0,
            "phases": [phase.to_dict() for phase in self.phases],
            "recovery": [item.to_dict() for item in self.recovery],
            "validation": self.validation.to_dict(),
            "counts": self.counts,
        }

    def raise_if_failed(self) -> None:
        if not self.ok:
            raise AssertionError(
                "chaos scenario failed: "
                + "; ".join(issue for phase in self.phases for issue in phase.issues)
                + "; validation: "
                + "; ".join(self.validation.issues)
            )


def _expect(issues: list[str], condition: bool, message: str) -> None:
    if not condition:
        issues.append(message)


def _release_event_count(coord: LockCoordinator, lock_id: int) -> int:
    return sum(
        1
        for record in coord.completions.items()
        if record.kind == "lock-release"
        and record.detail.get("lock_id") == lock_id
    )


def run_descriptor_phase(coord: LockCoordinator) -> PhaseResult:
    started = time.perf_counter()
    issues: list[str] = []
    path = "chaos/descriptor.dat"
    identity = coord.create_file(path)
    parent = coord.open_file(path, worker_id="parent", fd=10)
    old_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-old", fd=11)
    new_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="worker-new", fd=12)

    owner_token = coord.acquire(
        request_id="descriptor-owner-lock",
        handle_id=new_worker.handle_id,
        region=(0, 4096),
        mode=LockMode.EXCLUSIVE,
    )
    owner_token = owner_token  # type: ignore[assignment]
    assert isinstance(owner_token, LockToken)

    other = coord.open_file(path, worker_id="worker-other", fd=13)
    conflict = coord.submit_lock(
        request_id="descriptor-conflict",
        handle_id=other.handle_id,
        region=(0, 4096),
        mode=LockMode.EXCLUSIVE,
    )
    _expect(issues, conflict.state is WaiterState.WAITING, "conflicting request should wait")

    old_exit = coord.worker_exit("worker-old", reason="rolling-restart-old")
    _expect(issues, old_exit.closed_handles == (old_worker.handle_id,), "old worker handle closed")
    _expect(issues, old_exit.released_lock_ids == (), "one duplicate close must not release shared lock")
    instance = coord._instances.get(parent.instance_id)
    _expect(issues, instance is not None and instance.refcount == 2, "parent and new worker still reference instance")
    _expect(issues, coord._locks_by_id.get(owner_token.lock_id) is not None, "owner lock survives old worker close")
    _expect(issues, conflict.state is WaiterState.WAITING, "conflict remains blocked by surviving owner")

    close_new = coord.close_descriptor(new_worker.handle_id)
    _expect(issues, close_new.remaining_refs == 1, "parent still holds one reference")
    _expect(issues, not close_new.reclaimed_instance, "closing new worker copy is not final reference")
    _expect(issues, coord._locks_by_id.get(owner_token.lock_id) is not None, "owner lock survives second duplicate close")

    close_parent = coord.close_descriptor(parent.handle_id)
    _expect(issues, close_parent.reclaimed_instance, "final parent close reclaims instance")
    _expect(issues, close_parent.released_lock_ids == (owner_token.lock_id,), "final close releases owner lock once")
    _expect(issues, _release_event_count(coord, owner_token.lock_id) == 1, "exactly one release completion exists")

    try:
        coord.unlock(owner_token)
    except StaleGenerationError:
        stale_rejected = True
    else:
        stale_rejected = False
        issues.append("second unlock of reclaimed token was accepted")
    _expect(issues, stale_rejected, "reclaimed token cannot produce another release")

    _expect(issues, conflict.state is WaiterState.GRANTED, "waiting conflict is granted after final reclaim")
    assert conflict.token is not None
    coord.unlock(conflict.token)

    validation = check_coordinator(coord)
    issues.extend(validation.issues)
    return PhaseResult(
        name="descriptor-reference-accounting",
        ok=not issues,
        elapsed_seconds=time.perf_counter() - started,
        details={
            "file_id": identity.file_id,
            "instance_id": parent.instance_id,
            "initial_refs": 3,
            "old_worker_closed": old_worker.handle_id,
            "owner_lock_id": owner_token.lock_id,
            "release_completions": _release_event_count(coord, owner_token.lock_id),
        },
        issues=issues,
    )


def run_upgrade_wake_phase(coord: LockCoordinator, recovery: RecoveryController) -> tuple[PhaseResult, RecoveryResult]:
    started = time.perf_counter()
    issues: list[str] = []
    path = "chaos/upgrade.dat"
    coord.create_file(path)

    holder = coord.open_file(path, worker_id="worker-holder")
    holder_token = coord.acquire(
        request_id="upgrade-holder-lock",
        handle_id=holder.handle_id,
        region=(2048, 4096),
        mode=LockMode.EXCLUSIVE,
    )
    assert isinstance(holder_token, LockToken)

    upgrader = coord.open_file(path, worker_id="worker-upgrade")
    base_token = coord.acquire(
        request_id="upgrade-base-shared",
        handle_id=upgrader.handle_id,
        region=(0, 1024),
        mode=LockMode.SHARED,
    )
    assert isinstance(base_token, LockToken)

    late_worker = coord.open_file(path, worker_id="worker-late")
    upgrade_waiter = coord.submit_lock(
        request_id="upgrade-escalation",
        handle_id=upgrader.handle_id,
        region=(0, 4096),
        mode=LockMode.EXCLUSIVE,
        upgrade_token=base_token,
    )
    late_waiter = coord.submit_lock(
        request_id="late-request",
        handle_id=late_worker.handle_id,
        region=(0, 4096),
        mode=LockMode.EXCLUSIVE,
    )
    _expect(issues, upgrade_waiter.state is WaiterState.WAITING, "upgrade waits for conflicting holder")
    _expect(issues, late_waiter.state is WaiterState.WAITING, "later request queues behind conflict")
    _expect(issues, upgrade_waiter.wake_count == 0 and late_waiter.wake_count == 0, "no premature wake")

    recovery_result = recovery.recover_worker("worker-upgrade", fault="upgrade-wait-exit")
    _expect(issues, recovery_result.stable, "recovery after upgrading worker exit is stable")
    _expect(issues, recovery_result.elapsed_seconds <= 3.0, "recovery within 3 seconds")
    _expect(issues, upgrade_waiter.state is WaiterState.CANCELLED, "upgrade waiter is cancelled")
    _expect(issues, upgrade_waiter.wake_count == 1, "upgrade gets one terminal wake")
    _expect(issues, late_waiter.state is WaiterState.WAITING, "spurious cancellation wake cannot grant later request")
    _expect(issues, late_waiter.wake_count == 0, "later waiter has not received a grant wake")
    _expect(issues, coord._locks_by_id.get(base_token.lock_id) is None, "exited worker's base lock is reclaimed with its last descriptor")
    upgraded_lock = next(
        (lock for lock in coord._locks_by_id.values() if lock.request_id == "upgrade-escalation"),
        None,
    )
    _expect(issues, upgraded_lock is None, "failed upgrade leaves no half-upgraded exclusive lock")

    coord.unlock(holder_token)
    _expect(issues, late_waiter.state is WaiterState.GRANTED, "late request is granted after real conflict release")
    _expect(issues, late_waiter.wake_count == 1, "late request receives exactly one grant wake")
    assert late_waiter.token is not None
    coord.unlock(late_waiter.token)

    grant_events = []
    if coord.events is not None:
        grant_events = [
            event
            for event in coord.events.items()
            if event.kind == "lock-granted"
            and event.payload.get("request_id") == "late-request"
        ]
    _expect(issues, len(grant_events) == 1, f"late request has one grant event, got {len(grant_events)}")

    validation = check_coordinator(coord)
    issues.extend(validation.issues)
    phase = PhaseResult(
        name="upgrade-exit-single-wake",
        ok=not issues,
        elapsed_seconds=time.perf_counter() - started,
        details={
            "upgrade_request": "upgrade-escalation",
            "late_request": "late-request",
            "recovery_seconds": recovery_result.elapsed_seconds,
            "late_wake_count": late_waiter.wake_count,
            "grant_events": len(grant_events),
        },
        issues=issues,
    )
    return phase, recovery_result


def run_generation_reuse_phase(coord: LockCoordinator) -> PhaseResult:
    started = time.perf_counter()
    issues: list[str] = []
    path = "chaos/reuse.dat"
    old_identity = coord.create_file(path)
    old_handle = coord.open_file(identity=old_identity, worker_id="old-file-service")
    old_token = coord.acquire(
        request_id="old-generation-lock",
        handle_id=old_handle.handle_id,
        region=(0, 1024),
        mode=LockMode.EXCLUSIVE,
    )
    assert isinstance(old_token, LockToken)

    coord.unlink_path(path)
    new_identity = coord.create_file(path, reuse_inode=True)
    _expect(issues, new_identity.file_id != old_identity.file_id, "path reuse allocates new file identity")
    _expect(issues, new_identity.path_generation == old_identity.path_generation + 1, "path generation advances")
    _expect(issues, new_identity.inode_token == old_identity.inode_token, "logical inode identifier is reused")

    new_handle = coord.open_file(path, worker_id="new-file-service")
    new_token = coord.acquire(
        request_id="new-generation-lock",
        handle_id=new_handle.handle_id,
        region=(0, 1024),
        mode=LockMode.EXCLUSIVE,
    )
    assert isinstance(new_token, LockToken)
    _expect(issues, coord._locks_by_id.get(old_token.lock_id) is not None, "old unlinked identity retains its lock")
    _expect(issues, coord._locks_by_id.get(new_token.lock_id) is not None, "new path identity gets independent lock")

    forged = LockToken(
        file_id=new_identity.file_id,
        file_generation=new_identity.path_generation,
        inode_token=new_identity.inode_token,
        instance_id=old_handle.instance_id,
        lock_id=old_token.lock_id,
        epoch=old_token.epoch,
        mode=old_token.mode,
        range=old_token.range,
    )
    try:
        coord.unlock(forged)
    except StaleGenerationError:
        cross_generation_rejected = True
    else:
        cross_generation_rejected = False
        issues.append("old lock generation was accepted against reused new identity")
    _expect(issues, cross_generation_rejected, "old generation cannot unlock reused path's new file")
    _expect(issues, coord._locks_by_id.get(new_token.lock_id) is not None, "new lock remains after forged release")

    old_release = coord.unlock(old_token)
    _expect(issues, old_release.released, "valid old identity token releases only old file")
    _expect(issues, coord._locks_by_id.get(new_token.lock_id) is not None, "new lock unaffected by old generation release")
    coord.unlock(new_token)

    rename_path = "chaos/rename.dat"
    renamed_path = "chaos/renamed.dat"
    rename_identity = coord.create_file(rename_path)
    rename_handle = coord.open_file(rename_path, worker_id="rename-service")
    rename_token = coord.acquire(
        request_id="rename-binding-lock", handle_id=rename_handle.handle_id,
        region=(0, 512), mode=LockMode.EXCLUSIVE,
    )
    assert isinstance(rename_token, LockToken)
    moved = coord.rename_path(rename_path, renamed_path)
    _expect(issues, moved.file_id == rename_identity.file_id, "rename preserves file identity")
    _expect(issues, coord.namespace.resolve(rename_path) is None, "old rename path is gone")
    _expect(issues, coord.namespace.resolve(renamed_path) is moved, "new rename path binds same identity")
    coord.unlock(rename_token)

    validation = check_coordinator(coord)
    issues.extend(validation.issues)
    return PhaseResult(
        name="path-generation-and-rename-binding",
        ok=not issues,
        elapsed_seconds=time.perf_counter() - started,
        details={
            "old_file_id": old_identity.file_id,
            "new_file_id": new_identity.file_id,
            "reused_inode": new_identity.inode_token,
            "cross_generation_rejected": cross_generation_rejected,
            "rename_file_id": moved.file_id,
        },
        issues=issues,
    )


def run_queue_generation_phase(coord: LockCoordinator) -> PhaseResult:
    started = time.perf_counter()
    issues: list[str] = []
    path = "chaos/queue.dat"
    old_identity = coord.create_file(path)
    old_holder_handle = coord.open_file(path, identity=old_identity, worker_id="old-holder")
    old_holder = coord.acquire(
        request_id="queue-old-holder", handle_id=old_holder_handle.handle_id,
        region=(0, 2048), mode=LockMode.EXCLUSIVE,
    )
    old_waiter_handle = coord.open_file(path, identity=old_identity, worker_id="old-waiter")
    old_waiter = coord.submit_lock(
        request_id="queue-old-waiter", handle_id=old_waiter_handle.handle_id,
        region=(0, 2048), mode=LockMode.EXCLUSIVE,
    )

    coord.unlink_path(path)
    new_identity = coord.create_file(path, reuse_inode=True)
    new_holder_handle = coord.open_file(path, worker_id="new-holder")
    new_holder = coord.acquire(
        request_id="queue-new-holder", handle_id=new_holder_handle.handle_id,
        region=(0, 2048), mode=LockMode.EXCLUSIVE,
    )
    new_waiter_handle = coord.open_file(path, worker_id="new-waiter")
    new_waiter = coord.submit_lock(
        request_id="queue-new-waiter", handle_id=new_waiter_handle.handle_id,
        region=(0, 2048), mode=LockMode.EXCLUSIVE,
    )
    assert isinstance(old_holder, LockToken) and isinstance(new_holder, LockToken)

    old_state = coord.state_for(old_identity.file_id)
    new_state = coord.state_for(new_identity.file_id)
    _expect(issues, old_state is not None and len(old_state.waiters) == 1, "old generation queue remains separate")
    _expect(issues, new_state is not None and len(new_state.waiters) == 1, "new generation queue is not merged")
    _expect(issues, old_waiter.file_id != new_waiter.file_id, "waiters carry distinct file identities")

    coord.unlock(old_holder)
    coord.unlock(new_holder)
    _expect(issues, old_waiter.state is WaiterState.GRANTED, "old queue drains without cross-generation merge")
    _expect(issues, new_waiter.state is WaiterState.GRANTED, "new queue drains independently")
    _expect(issues, old_waiter.wake_count == 1 and new_waiter.wake_count == 1, "each queued request wakes once")
    assert old_waiter.token is not None and new_waiter.token is not None
    coord.unlock(old_waiter.token)
    coord.unlock(new_waiter.token)

    validation = check_coordinator(coord)
    issues.extend(validation.issues)
    return PhaseResult(
        name="separate-generation-queues",
        ok=not issues,
        elapsed_seconds=time.perf_counter() - started,
        details={
            "old_file_id": old_identity.file_id,
            "new_file_id": new_identity.file_id,
            "old_wake_count": old_waiter.wake_count,
            "new_wake_count": new_waiter.wake_count,
        },
        issues=issues,
    )


def run_unaffected_file_phase(
    coord: LockCoordinator,
    *,
    path: str = "service/health.dat",
    create: bool = True,
) -> PhaseResult:
    started = time.perf_counter()
    issues: list[str] = []
    if create:
        identity = coord.create_file(path)
    else:
        identity = coord.namespace.require(path)
    handle = coord.open_file(path, worker_id="unaffected-service")
    first = coord.acquire(
        request_id="unaffected-main-range", handle_id=handle.handle_id,
        region=(0, 4096), mode=LockMode.EXCLUSIVE,
    )
    second = coord.acquire(
        request_id="unaffected-disjoint-range", handle_id=handle.handle_id,
        region=(4096, 8192), mode=LockMode.EXCLUSIVE,
    )
    assert isinstance(first, LockToken) and isinstance(second, LockToken)
    _expect(issues, coord.active_lock_count() >= 2, "unaffected file keeps serving region locks")
    coord.unlock(second)
    coord.unlock(first)
    validation = check_coordinator(coord)
    issues.extend(validation.issues)
    return PhaseResult(
        name="unaffected-files-available",
        ok=not issues,
        elapsed_seconds=time.perf_counter() - started,
        details={"path": path, "file_id": identity.file_id, "ranges": [(0, 4096), (4096, 8192)]},
        issues=issues,
    )


def run_full_chaos(
    limits: Limits | None = None,
    coordinator: LockCoordinator | None = None,
) -> ChaosReport:
    started = time.perf_counter()
    coord = coordinator or LockCoordinator(limits=limits or Limits())
    recovery = RecoveryController(coord)
    phases: list[PhaseResult] = []
    recovery_results: list[RecoveryResult] = []

    phases.append(run_unaffected_file_phase(coord))
    phases.append(run_descriptor_phase(coord))
    upgrade_phase, upgrade_recovery = run_upgrade_wake_phase(coord, recovery)
    phases.append(upgrade_phase)
    recovery_results.append(upgrade_recovery)
    phases.append(run_generation_reuse_phase(coord))
    phases.append(run_queue_generation_phase(coord))
    phases.append(run_unaffected_file_phase(coord, create=False))

    validation = check_coordinator(coord)
    phases_ok = all(phase.ok for phase in phases)
    recovery_ok = all(item.stable and item.elapsed_seconds <= 3.0 for item in recovery_results)
    max_recovery = max((item.elapsed_seconds for item in recovery_results), default=0.0)
    report = ChaosReport(
        ok=phases_ok and validation.ok and recovery_ok,
        elapsed_seconds=time.perf_counter() - started,
        max_recovery_seconds=max_recovery,
        phases=phases,
        recovery=recovery_results,
        validation=validation,
        counts=validation.counts,
    )
    return report
