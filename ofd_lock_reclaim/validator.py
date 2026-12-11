"""Independent invariant checker for a coordinator state snapshot."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .coordinator import LockCoordinator, LockMode, WaiterState


@dataclass
class ValidationReport:
    ok: bool
    issues: list[str] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    memory_limits: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "issues": self.issues,
            "counts": self.counts,
            "memory_limits": self.memory_limits,
        }

    def raise_if_invalid(self) -> None:
        if not self.ok:
            raise AssertionError("lock invariant violations: " + "; ".join(self.issues))


def check_coordinator(coord: LockCoordinator) -> ValidationReport:
    issues: list[str] = []
    limits = coord.limits

    with coord.lock():
        handles = list(coord._handles.values())
        instances = list(coord._instances.values())
        locks = list(coord._locks_by_id.values())
        waiters = list(coord._active_waiters.values())
        states = list(coord._states.values())

        counts = {
            "files": coord.namespace.active_file_count(),
            "path_bindings": coord.namespace.path_count(),
            "identity_tombstones": coord.namespace.tombstone_count(),
            "open_instances": len(instances),
            "descriptor_refs": len(handles),
            "active_locks": len(locks),
            "ranges": len(locks),
            "active_waiters": len(waiters),
            "completion_records": len(coord._completions),
            "trace_events": len(coord._events) if coord._events is not None else 0,
            "total_grants": coord.total_grants,
            "total_upgrades": coord.total_upgrades,
            "total_releases": coord.total_releases,
            "total_cancellations": coord.total_cancellations,
        }
        memory_limits = {
            "max_files": limits.max_files,
            "max_open_instances": limits.max_open_instances,
            "max_descriptor_refs": limits.max_descriptor_refs,
            "max_active_locks": limits.max_active_locks,
            "max_ranges": limits.max_active_locks,
            "max_waiters": limits.max_waiters,
            "max_completion_records": limits.max_completion_records,
            "max_trace_events": limits.max_trace_events,
            "max_identity_tombstones": limits.max_identity_tombstones,
        }

        if counts["files"] > limits.max_files:
            issues.append(f"active files {counts['files']} exceeds {limits.max_files}")
        if counts["open_instances"] > limits.max_open_instances:
            issues.append("open instance capacity exceeded")
        if counts["descriptor_refs"] > limits.max_descriptor_refs:
            issues.append("descriptor reference capacity exceeded")
        if counts["active_locks"] > limits.max_active_locks:
            issues.append("active lock capacity exceeded")
        if counts["active_waiters"] > limits.max_waiters:
            issues.append("waiter capacity exceeded")
        if counts["completion_records"] > limits.max_completion_records:
            issues.append("completion log capacity exceeded")
        if counts["trace_events"] > limits.max_trace_events:
            issues.append("trace log capacity exceeded")
        if counts["identity_tombstones"] > limits.max_identity_tombstones:
            issues.append("identity tombstone capacity exceeded")

        handles_by_instance: dict[int, int] = {}
        process_handles: dict[str, set[int]] = {}
        for handle in handles:
            if handle.instance_id not in coord._instances:
                issues.append(
                    f"handle {handle.handle_id} points to missing instance "
                    f"{handle.instance_id}"
                )
            handles_by_instance[handle.instance_id] = (
                handles_by_instance.get(handle.instance_id, 0) + 1
            )
            process_handles.setdefault(handle.process_id, set()).add(handle.handle_id)

        for instance in instances:
            expected_refs = handles_by_instance.get(instance.instance_id, 0)
            if instance.refcount != expected_refs:
                issues.append(
                    f"instance {instance.instance_id} refcount {instance.refcount} "
                    f"!= handle count {expected_refs}"
                )
            if instance.closed:
                issues.append(f"closed instance {instance.instance_id} remains registered")

        for worker_id, handle_ids in coord._process_handles.items():
            actual = {h.handle_id for h in handles if h.process_id == worker_id}
            if handle_ids != actual:
                issues.append(f"process {worker_id} handle index is inconsistent")

        lock_ids_in_states: set[int] = set()
        instance_lock_sets: dict[int, set[int]] = {}
        for state in states:
            identity = state.identity
            known = coord.namespace.get_identity(identity.file_id)
            if known is None or known != identity:
                issues.append(f"state for file {identity.file_id} has unknown identity")

            state_lock_ids = {lock.lock_id for lock in state.locks}
            if len(state_lock_ids) != len(state.locks):
                issues.append(f"file {identity.file_id} has duplicate lock IDs")
            lock_ids_in_states.update(state_lock_ids)

            for lock in state.locks:
                if lock.file_id != identity.file_id:
                    issues.append(f"lock {lock.lock_id} file_id mismatch")
                if lock.file_generation != identity.path_generation:
                    issues.append(f"lock {lock.lock_id} generation mismatch")
                if lock.inode_token != identity.inode_token:
                    issues.append(f"lock {lock.lock_id} inode identity mismatch")
                if lock.lock_id not in coord._locks_by_id:
                    issues.append(f"lock {lock.lock_id} missing global index")
                if coord._locks_by_id.get(lock.lock_id) is not lock:
                    issues.append(f"lock {lock.lock_id} index points to another object")
                if lock.instance_id not in coord._instances:
                    issues.append(
                        f"lock {lock.lock_id} owner instance {lock.instance_id} absent"
                    )
                instance_lock_sets.setdefault(lock.instance_id, set()).add(lock.lock_id)

            active_waiter_ids: set[str] = set()
            for waiter in state.waiters:
                if waiter.state is not WaiterState.WAITING:
                    issues.append(
                        f"terminal waiter {waiter.request_id} remains in queue"
                    )
                if waiter.request_id in active_waiter_ids:
                    issues.append(f"duplicate queued request {waiter.request_id}")
                active_waiter_ids.add(waiter.request_id)
                if coord._active_waiters.get(waiter.request_id) is not waiter:
                    issues.append(
                        f"waiter {waiter.request_id} missing from active index"
                    )
                if waiter.file_id != identity.file_id:
                    issues.append(f"waiter {waiter.request_id} crosses file identity")
                if waiter.file_generation != identity.path_generation:
                    issues.append(
                        f"waiter {waiter.request_id} crosses path generation"
                    )
                if waiter.wake_count != 0:
                    issues.append(
                        f"active waiter {waiter.request_id} already woke "
                        f"{waiter.wake_count} times"
                    )
                if waiter.upgrade_lock_id is not None:
                    target = next(
                        (
                            lock
                            for lock in state.locks
                            if lock.lock_id == waiter.upgrade_lock_id
                        ),
                        None,
                    )
                    if target is None:
                        issues.append(
                            f"upgrade waiter {waiter.request_id} lost base lock"
                        )
                    elif target.epoch != waiter.upgrade_epoch:
                        issues.append(
                            f"upgrade waiter {waiter.request_id} references stale epoch"
                        )

            for index_lock in coord._locks_by_id.values():
                if index_lock.file_id == identity.file_id and index_lock not in state.locks:
                    issues.append(
                        f"global lock {index_lock.lock_id} absent from its file state"
                    )

            for left_index, left in enumerate(state.locks):
                for right in state.locks[left_index + 1 :]:
                    if not left.range.overlaps(right.range):
                        continue
                    if left.mode is LockMode.EXCLUSIVE or right.mode is LockMode.EXCLUSIVE:
                        issues.append(
                            "overlapping active locks violate single-owner invariant: "
                            f"{left.lock_id}({left.mode.value},{left.range.as_tuple()}) "
                            f"vs {right.lock_id}({right.mode.value},{right.range.as_tuple()}) "
                            f"file={identity.file_id}"
                        )

        if lock_ids_in_states != set(coord._locks_by_id):
            issues.append("global lock index and per-file states disagree")

        for instance_id, lock_ids in coord._instance_locks.items():
            expected = instance_lock_sets.get(instance_id, set())
            if lock_ids != expected:
                issues.append(f"instance {instance_id} lock index is inconsistent")

        indexed_waiters = set(coord._active_waiters)
        queued_waiters = {w.request_id for state in states for w in state.waiters}
        if indexed_waiters != queued_waiters:
            issues.append("active waiter index and queues disagree")

        for event in coord._events.items() if coord._events is not None else []:
            if event.kind == "lock-granted" and event.payload.get("wake_count") != 1:
                issues.append(f"grant event {event.sequence} has non-once wake count")
            if event.kind == "lock-cancelled" and event.payload.get("wake_count") != 1:
                issues.append(f"cancel event {event.sequence} has non-once wake count")

    return ValidationReport(
        ok=not issues,
        issues=issues,
        counts=counts,
        memory_limits=memory_limits,
    )
