"""Generation-safe OFD region-lock coordinator.

Locks are bound to immutable file identities. Descriptor duplicates share an
open instance and only the final reference reclaims its locks. Wait queues
are per identity, so path reuse cannot merge generations.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Iterator

from .clock import Clock, MonotonicClock
from .errors import CapacityExceeded, DescriptorClosed, StaleGenerationError, WaiterCancelled, WaiterTimeout
from .identity import FileIdentity, PathNamespace
from .limits import Limits
from .records import CompletionLog, TraceLog
from .ranges import RegionRange


class LockMode(str, Enum):
    SHARED = "shared"
    EXCLUSIVE = "exclusive"


class WaiterState(str, Enum):
    WAITING = "waiting"
    GRANTED = "granted"
    CANCELLED = "cancelled"
    TIMEOUT = "timeout"


@dataclass(frozen=True)
class LockToken:
    file_id: int
    file_generation: int
    inode_token: int
    instance_id: int
    lock_id: int
    epoch: int
    mode: LockMode
    range: RegionRange


@dataclass
class RegionLock:
    lock_id: int
    file_id: int
    file_generation: int
    inode_token: int
    instance_id: int
    worker_id: str
    range: RegionRange
    mode: LockMode
    epoch: int
    request_id: str
    created_seq: int
    upgrade_from: int | None = None


@dataclass(frozen=True)
class DescriptorHandle:
    handle_id: int
    process_id: str
    fd: int
    instance_id: int


@dataclass
class OpenInstance:
    instance_id: int
    file: FileIdentity
    refcount: int = 0
    created_seq: int = 0
    closed: bool = False


@dataclass
class Waiter:
    request_id: str
    seq: int
    file_id: int
    file_generation: int
    inode_token: int
    range: RegionRange
    mode: LockMode
    worker_id: str
    instance_id: int
    handle_id: int | None
    upgrade_lock_id: int | None
    upgrade_epoch: int | None
    state: WaiterState = WaiterState.WAITING
    enqueued_at: float = 0.0
    deadline_monotonic: float | None = None
    token: LockToken | None = None
    reason: str | None = None
    wake_count: int = 0


@dataclass
class FileLockState:
    identity: FileIdentity
    locks: list[RegionLock] = field(default_factory=list)
    waiters: list[Waiter] = field(default_factory=list)


@dataclass(frozen=True)
class CloseResult:
    handle_id: int
    instance_id: int
    remaining_refs: int
    reclaimed_instance: bool
    released_lock_ids: tuple[int, ...]


@dataclass(frozen=True)
class UnlockResult:
    lock_id: int
    epoch: int
    released: bool
    reason: str


@dataclass(frozen=True)
class WorkerExitReport:
    worker_id: str
    cancelled_requests: tuple[str, ...]
    closed_handles: tuple[int, ...]
    released_lock_ids: tuple[int, ...]


class LockCoordinator:
    def __init__(
        self,
        limits: Limits | None = None,
        clock: Clock | None = None,
        namespace: PathNamespace | None = None,
        record_trace: bool = True,
    ) -> None:
        self.limits = limits or Limits()
        self.clock = clock or MonotonicClock()
        self.namespace = namespace or PathNamespace(
            max_active_files=self.limits.max_files,
            max_tombstones=self.limits.max_identity_tombstones,
        )
        self._condition = threading.Condition(threading.Lock())
        self._instances: dict[int, OpenInstance] = {}
        self._handles: dict[int, DescriptorHandle] = {}
        self._process_handles: dict[str, set[int]] = {}
        self._states: dict[int, FileLockState] = {}
        self._locks_by_id: dict[int, RegionLock] = {}
        self._instance_locks: dict[int, set[int]] = {}
        self._active_waiters: dict[str, Waiter] = {}
        self._completions = CompletionLog(self.limits.max_completion_records)
        self._events = TraceLog(self.limits.max_trace_events) if record_trace else None
        self._next_handle_id = 1
        self._next_instance_id = 1
        self._next_lock_id = 1
        self._next_waiter_seq = 1
        self._next_epoch = 1
        self._next_fd = 3
        self.total_grants = 0
        self.total_upgrades = 0
        self.total_releases = 0
        self.total_cancellations = 0

    @contextmanager
    def lock(self) -> Iterator[None]:
        with self._condition:
            yield

    def _event(self, kind: str, **payload: Any) -> None:
        if self._events is not None:
            self._events.append(kind, self.clock.monotonic(), **payload)

    @property
    def completions(self) -> CompletionLog:
        return self._completions

    @property
    def events(self) -> TraceLog | None:
        return self._events

    def active_lock_count(self) -> int:
        with self._condition:
            return len(self._locks_by_id)

    def range_count(self) -> int:
        return self.active_lock_count()

    def active_waiter_count(self) -> int:
        with self._condition:
            return len(self._active_waiters)

    def descriptor_ref_count(self) -> int:
        with self._condition:
            return len(self._handles)

    def open_instance_count(self) -> int:
        with self._condition:
            return len(self._instances)

    def completion_count(self) -> int:
        return len(self._completions)

    def trace_count(self) -> int:
        return 0 if self._events is None else len(self._events)

    def create_file(self, path: str, *, reuse_inode: bool = False) -> FileIdentity:
        with self._condition:
            identity = self.namespace.create(path, reuse_inode=reuse_inode)
            self._completions.record(
                "file-create", f"file:{identity.file_id}", "created",
                path=path, file_id=identity.file_id,
                generation=identity.path_generation, inode=identity.inode_token,
            )
            self._event(
                "file-create", path=path, file_id=identity.file_id,
                generation=identity.path_generation, inode=identity.inode_token,
                reused_inode=reuse_inode,
            )
            return identity

    def unlink_path(self, path: str) -> FileIdentity:
        with self._condition:
            identity = self.namespace.unlink(path)
            self._completions.record(
                "file-unlink", f"file:{identity.file_id}", "unlinked",
                path=path, file_id=identity.file_id,
                generation=identity.path_generation,
            )
            self._event(
                "file-unlink", path=path, file_id=identity.file_id,
                generation=identity.path_generation, inode=identity.inode_token,
            )
            return identity

    def rename_path(self, old_path: str, new_path: str) -> FileIdentity:
        with self._condition:
            identity = self.namespace.rename(old_path, new_path)
            self._completions.record(
                "file-rename", f"file:{identity.file_id}", "renamed",
                old_path=old_path, new_path=new_path, file_id=identity.file_id,
            )
            self._event(
                "file-rename", old_path=old_path, new_path=new_path,
                file_id=identity.file_id, generation=identity.path_generation,
            )
            return identity

    def open_file(
        self,
        path: str | None = None,
        *,
        identity: FileIdentity | None = None,
        worker_id: str = "parent",
        fd: int | None = None,
    ) -> DescriptorHandle:
        with self._condition:
            if identity is None:
                if path is None:
                    raise ValueError("path or identity is required")
                identity = self.namespace.require(path)
            if len(self._instances) >= self.limits.max_open_instances:
                raise CapacityExceeded(
                    f"max open instances {self.limits.max_open_instances} reached"
                )
            instance = OpenInstance(
                instance_id=self._next_instance_id,
                file=identity,
                created_seq=self._next_instance_id,
            )
            self._next_instance_id += 1
            self._instances[instance.instance_id] = instance
            return self._add_handle_locked(instance, worker_id, fd)

    def duplicate_descriptor(
        self,
        handle_id: int,
        *,
        worker_id: str | None = None,
        fd: int | None = None,
    ) -> DescriptorHandle:
        with self._condition:
            source = self._handles.get(handle_id)
            if source is None:
                raise DescriptorClosed(f"descriptor {handle_id} is not open")
            instance = self._instances.get(source.instance_id)
            if instance is None or instance.closed:
                raise DescriptorClosed(
                    f"instance {source.instance_id} is already reclaimed"
                )
            target_worker = worker_id or source.process_id
            duplicate = self._add_handle_locked(instance, target_worker, fd)
            self._event(
                "descriptor-duplicate", source_handle=handle_id,
                new_handle=duplicate.handle_id, instance_id=instance.instance_id,
                worker=target_worker, refcount=instance.refcount,
            )
            return duplicate

    def close_descriptor(
        self, handle_id: int, *, reason: str = "descriptor-close"
    ) -> CloseResult:
        with self._condition:
            return self._close_handle_locked(handle_id, reason)

    def worker_exit(
        self, worker_id: str, *, reason: str = "worker-exit"
    ) -> WorkerExitReport:
        with self._condition:
            cancelled: list[str] = []
            for waiter in list(self._active_waiters.values()):
                if waiter.worker_id == worker_id:
                    if self._cancel_waiter_locked(waiter, reason):
                        cancelled.append(waiter.request_id)

            closed_handles: list[int] = []
            released_locks: list[int] = []
            for handle_id in list(self._process_handles.get(worker_id, set())):
                result = self._close_handle_locked(handle_id, reason)
                closed_handles.append(result.handle_id)
                released_locks.extend(result.released_lock_ids)

            self._pump_all_locked()
            self._condition.notify_all()
            return WorkerExitReport(
                worker_id=worker_id,
                cancelled_requests=tuple(cancelled),
                closed_handles=tuple(closed_handles),
                released_lock_ids=tuple(released_locks),
            )

    def submit_lock(
        self,
        *,
        request_id: str,
        handle_id: int,
        region: RegionRange | tuple[int, int],
        mode: LockMode | str = LockMode.EXCLUSIVE,
        timeout: float | None = None,
        upgrade_token: LockToken | None = None,
    ) -> Waiter:
        with self._condition:
            existing = self._active_waiters.get(request_id)
            if existing is not None:
                return existing

            handle, instance, identity = self._resolve_handle_locked(handle_id)
            requested_range = RegionRange.parse(region)
            requested_mode = LockMode(mode)
            upgrade_lock: RegionLock | None = None
            upgrade_epoch: int | None = None
            if upgrade_token is not None:
                upgrade_lock = self._validate_upgrade_locked(
                    upgrade_token, instance, identity
                )
                upgrade_epoch = upgrade_lock.epoch

            if len(self._active_waiters) >= self.limits.max_waiters:
                raise CapacityExceeded(
                    f"max waiters {self.limits.max_waiters} reached"
                )

            deadline = (
                None
                if timeout is None
                else self.clock.monotonic() + timeout
            )
            waiter = Waiter(
                request_id=request_id,
                seq=self._next_waiter_seq,
                file_id=identity.file_id,
                file_generation=identity.path_generation,
                inode_token=identity.inode_token,
                range=requested_range,
                mode=requested_mode,
                worker_id=handle.process_id,
                instance_id=instance.instance_id,
                handle_id=handle.handle_id,
                upgrade_lock_id=upgrade_lock.lock_id if upgrade_lock else None,
                upgrade_epoch=upgrade_epoch,
                enqueued_at=self.clock.monotonic(),
                deadline_monotonic=deadline,
            )
            self._next_waiter_seq += 1
            state = self._state_for_locked(identity)
            state.waiters.append(waiter)
            self._active_waiters[request_id] = waiter
            self._completions.record(
                "lock-request", request_id, "waiting",
                file_id=identity.file_id, generation=identity.path_generation,
                range=requested_range.as_tuple(), mode=requested_mode.value,
                upgrade=upgrade_lock.lock_id if upgrade_lock else None,
            )
            self._event(
                "lock-request", request_id=request_id, file_id=identity.file_id,
                generation=identity.path_generation,
                range=requested_range.as_tuple(), mode=requested_mode.value,
                upgrade_lock=upgrade_lock.lock_id if upgrade_lock else None,
            )
            self._pump_state_locked(state)
            self._condition.notify_all()
            return waiter

    def acquire(
        self,
        *,
        request_id: str,
        handle_id: int,
        region: RegionRange | tuple[int, int],
        mode: LockMode | str = LockMode.EXCLUSIVE,
        wait: bool = True,
        timeout: float | None = None,
        upgrade_token: LockToken | None = None,
    ) -> LockToken | Waiter:
        if wait and upgrade_token is None:
            with self._condition:
                fast_token = self._fast_acquire_locked(
                    request_id=request_id,
                    handle_id=handle_id,
                    region=region,
                    mode=mode,
                )
            if fast_token is not None:
                return fast_token

        waiter = self.submit_lock(
            request_id=request_id,
            handle_id=handle_id,
            region=region,
            mode=mode,
            timeout=timeout,
            upgrade_token=upgrade_token,
        )
        if waiter.state is WaiterState.GRANTED:
            assert waiter.token is not None
            return waiter.token
        if not wait:
            return waiter
        return self._await_waiter(waiter, timeout)

    def _fast_acquire_locked(
        self,
        *,
        request_id: str,
        handle_id: int,
        region: RegionRange | tuple[int, int],
        mode: LockMode | str,
    ) -> LockToken | None:
        handle, instance, identity = self._resolve_handle_locked(handle_id)
        requested_range = RegionRange.parse(region)
        requested_mode = LockMode(mode)
        state = self._state_for_locked(identity)
        if state.waiters:
            return None
        if len(self._locks_by_id) >= self.limits.max_active_locks:
            raise CapacityExceeded(
                f"max active locks {self.limits.max_active_locks} reached"
            )
        if not self._compatible_locked(state, requested_range, requested_mode):
            return None

        lock_id = self._next_lock_id
        self._next_lock_id += 1
        epoch = self._next_epoch
        self._next_epoch += 1
        lock = RegionLock(
            lock_id=lock_id,
            file_id=identity.file_id,
            file_generation=identity.path_generation,
            inode_token=identity.inode_token,
            instance_id=instance.instance_id,
            worker_id=handle.process_id,
            range=requested_range,
            mode=requested_mode,
            epoch=epoch,
            request_id=request_id,
            created_seq=lock_id,
        )
        state.locks.append(lock)
        self._locks_by_id[lock_id] = lock
        self._instance_locks.setdefault(lock.instance_id, set()).add(lock_id)
        self.total_grants += 1
        token = self._token_for(lock)
        self._completions.record(
            "lock-grant", request_id, "granted", lock_id=lock_id,
            epoch=epoch, wake_count=1, file_id=identity.file_id,
            fast_path=True,
        )
        self._event(
            "lock-granted", request_id=request_id, lock_id=lock_id, epoch=epoch,
            mode=requested_mode.value, range=requested_range.as_tuple(),
            wake_count=1, upgrade=False, fast_path=True,
        )
        return token

    def await_waiter(self, waiter: Waiter, timeout: float | None = None) -> LockToken:
        return self._await_waiter(waiter, timeout)

    def unlock(self, token: LockToken) -> UnlockResult:
        with self._condition:
            state = self._states.get(token.file_id)
            if state is None:
                raise StaleGenerationError(
                    f"file {token.file_id} state is no longer retained"
                )
            identity = state.identity
            if (
                token.file_generation != identity.path_generation
                or token.inode_token != identity.inode_token
            ):
                raise StaleGenerationError("token belongs to another path generation")
            lock = self._locks_by_id.get(token.lock_id)
            if lock is None:
                raise StaleGenerationError(
                    f"lock {token.lock_id} is not active or was reclaimed"
                )
            if (
                lock.epoch != token.epoch
                or lock.instance_id != token.instance_id
                or lock.mode != token.mode
                or lock.range != token.range
                or lock.file_generation != token.file_generation
            ):
                raise StaleGenerationError("token epoch does not match current lock")
            if not self._remove_lock_locked(state, lock, "explicit-unlock"):
                raise StaleGenerationError("lock removal did not occur")
            self.total_releases += 1
            if state.waiters:
                self._pump_state_locked(state)
                self._condition.notify_all()
            return UnlockResult(lock_id=lock.lock_id, epoch=token.epoch,
                                released=True, reason="explicit-unlock")

    def cancel_request(self, request_id: str, reason: str = "request-cancelled") -> bool:
        with self._condition:
            waiter = self._active_waiters.get(request_id)
            if waiter is None:
                return False
            cancelled = self._cancel_waiter_locked(waiter, reason)
            self._pump_all_locked()
            self._condition.notify_all()
            return cancelled

    def pump(self) -> None:
        with self._condition:
            self._pump_all_locked()
            self._condition.notify_all()

    def waiter_state(self, request_id: str) -> WaiterState | None:
        with self._condition:
            waiter = self._active_waiters.get(request_id)
            return waiter.state if waiter is not None else None

    def state_for(self, file_id: int) -> FileLockState | None:
        with self._condition:
            return self._states.get(file_id)

    def _add_handle_locked(self, instance: OpenInstance, worker_id: str,
                           fd: int | None) -> DescriptorHandle:
        if len(self._handles) >= self.limits.max_descriptor_refs:
            raise CapacityExceeded(
                f"max descriptor references {self.limits.max_descriptor_refs} reached"
            )
        handle_id = self._next_handle_id
        self._next_handle_id += 1
        if fd is None:
            fd = self._next_fd
            self._next_fd += 1
        handle = DescriptorHandle(handle_id, worker_id, fd, instance.instance_id)
        self._handles[handle_id] = handle
        self._process_handles.setdefault(worker_id, set()).add(handle_id)
        instance.refcount += 1
        self._completions.record(
            "descriptor-open", f"handle:{handle_id}", "opened",
            worker=worker_id, instance_id=instance.instance_id,
            refcount=instance.refcount,
        )
        self._event(
            "descriptor-open", handle_id=handle_id, worker=worker_id,
            instance_id=instance.instance_id, refcount=instance.refcount,
        )
        return handle

    def _resolve_handle_locked(self, handle_id: int):
        handle = self._handles.get(handle_id)
        if handle is None:
            raise DescriptorClosed(f"descriptor {handle_id} is not open")
        instance = self._instances.get(handle.instance_id)
        if instance is None or instance.closed:
            raise DescriptorClosed(f"open instance {handle.instance_id} was reclaimed")
        return handle, instance, instance.file

    def _state_for_locked(self, identity: FileIdentity) -> FileLockState:
        state = self._states.get(identity.file_id)
        if state is None:
            state = FileLockState(identity=identity)
            self._states[identity.file_id] = state
        return state

    def _validate_upgrade_locked(self, token: LockToken, instance: OpenInstance,
                                 identity: FileIdentity) -> RegionLock:
        if (
            token.file_id != identity.file_id
            or token.file_generation != identity.path_generation
            or token.inode_token != identity.inode_token
            or token.instance_id != instance.instance_id
        ):
            raise StaleGenerationError("upgrade token is bound to another identity")
        lock = self._locks_by_id.get(token.lock_id)
        if lock is None:
            raise StaleGenerationError("upgrade target lock is not active")
        if (
            lock.epoch != token.epoch
            or lock.instance_id != instance.instance_id
            or lock.file_id != identity.file_id
            or lock.file_generation != identity.path_generation
            or lock.range != token.range
            or lock.mode != token.mode
        ):
            raise StaleGenerationError("upgrade token is not the current lock epoch")
        return lock

    def _await_waiter(self, waiter: Waiter, timeout: float | None) -> LockToken:
        with self._condition:
            if timeout is None and waiter.deadline_monotonic is not None:
                timeout = max(0.0, waiter.deadline_monotonic - self.clock.monotonic())
            deadline = None if timeout is None else self.clock.monotonic() + timeout
            while waiter.state is WaiterState.WAITING:
                remaining = None if deadline is None else deadline - self.clock.monotonic()
                if remaining is not None and remaining <= 0:
                    self._cancel_waiter_locked(waiter, "wait-timeout")
                    self._condition.notify_all()
                    raise WaiterTimeout(f"lock request {waiter.request_id} timed out")
                self._condition.wait(remaining)
            if waiter.state is WaiterState.GRANTED and waiter.token is not None:
                return waiter.token
            raise WaiterCancelled(
                f"lock request {waiter.request_id} ended as {waiter.state.value}: "
                f"{waiter.reason or 'no reason'}"
            )

    def _can_grant_locked(self, state: FileLockState, waiter: Waiter) -> bool:
        return self._compatible_locked(
            state,
            waiter.range,
            waiter.mode,
            exclude_lock_id=waiter.upgrade_lock_id,
        )

    def _compatible_locked(
        self,
        state: FileLockState,
        requested_range: RegionRange,
        requested_mode: LockMode,
        exclude_lock_id: int | None = None,
    ) -> bool:
        for lock in state.locks:
            if exclude_lock_id is not None and lock.lock_id == exclude_lock_id:
                continue
            if not requested_range.overlaps(lock.range):
                continue
            if requested_mode is LockMode.SHARED and lock.mode is LockMode.SHARED:
                continue
            return False
        return True

    def _pump_all_locked(self) -> None:
        for state in self._states.values():
            self._pump_state_locked(state)

    def _pump_state_locked(self, state: FileLockState) -> bool:
        changed = False
        for waiter in list(state.waiters):
            if waiter.state is not WaiterState.WAITING:
                try:
                    state.waiters.remove(waiter)
                except ValueError:
                    pass
                changed = True
                continue
            if not self._can_grant_locked(state, waiter):
                continue
            if self._grant_waiter_locked(state, waiter):
                try:
                    state.waiters.remove(waiter)
                except ValueError:
                    pass
                changed = True
        return changed

    def _grant_waiter_locked(self, state: FileLockState, waiter: Waiter) -> bool:
        if waiter.upgrade_lock_id is not None:
            lock = self._locks_by_id.get(waiter.upgrade_lock_id)
            if lock is None or lock.epoch != waiter.upgrade_epoch:
                self._cancel_waiter_locked(waiter, "upgrade-lock-vanished")
                return False
            lock.mode = waiter.mode
            lock.range = waiter.range
            lock.epoch = self._next_epoch
            self._next_epoch += 1
            lock.request_id = waiter.request_id
            token = self._token_for(lock)
            outcome = "upgraded"
            self.total_upgrades += 1
        else:
            if len(self._locks_by_id) >= self.limits.max_active_locks:
                return False
            lock_id = self._next_lock_id
            self._next_lock_id += 1
            epoch = self._next_epoch
            self._next_epoch += 1
            lock = RegionLock(
                lock_id=lock_id, file_id=waiter.file_id,
                file_generation=waiter.file_generation,
                inode_token=waiter.inode_token,
                instance_id=waiter.instance_id, worker_id=waiter.worker_id,
                range=waiter.range, mode=waiter.mode, epoch=epoch,
                request_id=waiter.request_id, created_seq=lock_id,
            )
            state.locks.append(lock)
            self._locks_by_id[lock_id] = lock
            self._instance_locks.setdefault(lock.instance_id, set()).add(lock_id)
            token = self._token_for(lock)
            outcome = "granted"
            self.total_grants += 1

        waiter.token = token
        waiter.state = WaiterState.GRANTED
        waiter.wake_count += 1
        self._active_waiters.pop(waiter.request_id, None)
        self._completions.record(
            "lock-grant", waiter.request_id, outcome, lock_id=token.lock_id,
            epoch=token.epoch, wake_count=waiter.wake_count, file_id=waiter.file_id,
        )
        self._event(
            "lock-granted", request_id=waiter.request_id, lock_id=token.lock_id,
            epoch=token.epoch, mode=token.mode.value,
            range=token.range.as_tuple(), wake_count=waiter.wake_count,
            upgrade=waiter.upgrade_lock_id is not None,
        )
        return True

    def _cancel_waiter_locked(self, waiter: Waiter, reason: str) -> bool:
        if waiter.state is not WaiterState.WAITING:
            return False
        waiter.state = (
            WaiterState.TIMEOUT if reason == "wait-timeout" else WaiterState.CANCELLED
        )
        waiter.reason = reason
        waiter.wake_count += 1
        self._active_waiters.pop(waiter.request_id, None)
        state = self._states.get(waiter.file_id)
        if state is not None:
            try:
                state.waiters.remove(waiter)
            except ValueError:
                pass
        self.total_cancellations += 1
        self._completions.record(
            "lock-cancel", waiter.request_id, waiter.state.value, reason=reason,
            wake_count=waiter.wake_count, file_id=waiter.file_id,
        )
        self._event(
            "lock-cancelled", request_id=waiter.request_id,
            state=waiter.state.value, reason=reason, wake_count=waiter.wake_count,
        )
        return True

    def _remove_lock_locked(self, state: FileLockState, lock: RegionLock,
                            reason: str) -> bool:
        if lock not in state.locks:
            return False
        state.locks.remove(lock)
        self._locks_by_id.pop(lock.lock_id, None)
        instance_locks = self._instance_locks.get(lock.instance_id)
        if instance_locks is not None:
            instance_locks.discard(lock.lock_id)
            if not instance_locks:
                self._instance_locks.pop(lock.instance_id, None)
        self.total_releases += 1
        self._completions.record(
            "lock-release", lock.request_id, "released", lock_id=lock.lock_id,
            epoch=lock.epoch, reason=reason, file_id=lock.file_id,
            instance_id=lock.instance_id,
        )
        self._event(
            "lock-released", lock_id=lock.lock_id, epoch=lock.epoch,
            request_id=lock.request_id, reason=reason, file_id=lock.file_id,
        )
        return True

    def _close_handle_locked(self, handle_id: int, reason: str) -> CloseResult:
        handle = self._handles.pop(handle_id, None)
        if handle is None:
            raise DescriptorClosed(f"descriptor {handle_id} is not open")
        worker_handles = self._process_handles.get(handle.process_id)
        if worker_handles is not None:
            worker_handles.discard(handle_id)
            if not worker_handles:
                self._process_handles.pop(handle.process_id, None)

        instance = self._instances.get(handle.instance_id)
        if instance is None:
            raise DescriptorClosed(f"instance {handle.instance_id} is no longer registered")
        instance.refcount -= 1
        if instance.refcount < 0:
            raise RuntimeError("descriptor reference count became negative")

        self._completions.record(
            "descriptor-close", f"handle:{handle_id}", "closed",
            worker=handle.process_id, instance_id=instance.instance_id,
            remaining_refs=instance.refcount, reason=reason,
        )
        self._event(
            "descriptor-close", handle_id=handle_id, worker=handle.process_id,
            instance_id=instance.instance_id, remaining_refs=instance.refcount,
            reason=reason,
        )

        released_lock_ids: list[int] = []
        reclaimed = False
        if instance.refcount == 0:
            instance.closed = True
            reclaimed = True
            for lock_id in list(self._instance_locks.get(instance.instance_id, ())):
                lock = self._locks_by_id.get(lock_id)
                if lock is None:
                    continue
                state = self._states.get(lock.file_id)
                if state is None:
                    continue
                if self._remove_lock_locked(
                    state, lock, f"last-descriptor-close:{reason}"
                ):
                    released_lock_ids.append(lock.lock_id)
            self._instance_locks.pop(instance.instance_id, None)
            self._instances.pop(instance.instance_id, None)
            self._pump_all_locked()
            self._condition.notify_all()

        return CloseResult(
            handle_id=handle_id,
            instance_id=instance.instance_id,
            remaining_refs=instance.refcount,
            reclaimed_instance=reclaimed,
            released_lock_ids=tuple(released_lock_ids),
        )

    def _token_for(self, lock: RegionLock) -> LockToken:
        return LockToken(
            file_id=lock.file_id,
            file_generation=lock.file_generation,
            inode_token=lock.inode_token,
            instance_id=lock.instance_id,
            lock_id=lock.lock_id,
            epoch=lock.epoch,
            mode=lock.mode,
            range=lock.range,
        )
