"""Service-level SLO benchmark for rolling-restart protection.

The baseline and protected runs use the same generation-safe coordinator and
the same per-file lock/unlock workload.  The protected run adds a low-rate
rolling-restart thread that exercises descriptor duplication, reference
reclamation, unlink/path reuse and generation-bound unlocks on separate
files.  This measures the cost of the required safety path rather than
comparing a full validator model with a toy lock primitive.
"""

from __future__ import annotations

import threading
import time
from dataclasses import asdict, dataclass
from typing import Any

from .coordinator import LockCoordinator, LockMode
from .limits import Limits
from .metrics import LatencyMetrics


@dataclass(frozen=True)
class SLOThresholds:
    min_throughput_ratio: float = 0.75
    max_p99_ratio: float = 1.20
    recovery_deadline_seconds: float = 3.0


def _bounded_coordinator() -> LockCoordinator:
    return LockCoordinator(
        limits=Limits(
            max_files=10_000,
            max_open_instances=10_000,
            max_descriptor_refs=20_000,
            max_active_locks=10_000,
            max_waiters=10_000,
            max_completion_records=20_000,
            max_trace_events=40_000,
        ),
        record_trace=False,
    )


def _rolling_cycle(coord: LockCoordinator, cycle_id: int, recovery_samples: list[float]) -> None:
    descriptor_path = f"slo/descriptor-{cycle_id}.dat"
    coord.create_file(descriptor_path)
    parent = coord.open_file(descriptor_path, worker_id="slo-parent")
    old_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="slo-old")
    new_worker = coord.duplicate_descriptor(parent.handle_id, worker_id="slo-new")

    started = time.perf_counter()
    owner = coord.acquire(
        request_id=f"slo-owner-{cycle_id}",
        handle_id=new_worker.handle_id,
        region=(0, 4096),
        mode=LockMode.EXCLUSIVE,
    )
    old_exit = coord.worker_exit("slo-old", reason="slo-rolling-restart")
    assert old_exit.released_lock_ids == ()
    coord.close_descriptor(new_worker.handle_id)
    final_close = coord.close_descriptor(parent.handle_id)
    assert final_close.released_lock_ids == (owner.lock_id,)
    recovery_samples.append(time.perf_counter() - started)

    generation_path = f"slo/generation-{cycle_id}.dat"
    old_identity = coord.create_file(generation_path)
    old_handle = coord.open_file(identity=old_identity, worker_id="slo-old-file")
    old_token = coord.acquire(
        request_id=f"slo-old-generation-{cycle_id}",
        handle_id=old_handle.handle_id,
        region=(0, 1024),
        mode=LockMode.EXCLUSIVE,
    )
    coord.unlink_path(generation_path)
    new_identity = coord.create_file(generation_path, reuse_inode=True)
    new_handle = coord.open_file(generation_path, worker_id="slo-new-file")
    new_token = coord.acquire(
        request_id=f"slo-new-generation-{cycle_id}",
        handle_id=new_handle.handle_id,
        region=(0, 1024),
        mode=LockMode.EXCLUSIVE,
    )
    assert new_identity.file_id != old_identity.file_id
    coord.unlock(old_token)
    coord.unlock(new_token)
    coord.close_descriptor(old_handle.handle_id)
    coord.close_descriptor(new_handle.handle_id)


def _run_workload(
    *,
    pairs_per_thread: int,
    threads: int,
    metric_name: str,
    protected: bool,
    metrics: LatencyMetrics,
) -> dict[str, Any]:
    coord = _bounded_coordinator()
    handles: list[int] = []
    for thread_id in range(threads):
        path = f"slo/workload-{thread_id}.dat"
        identity = coord.create_file(path)
        handle = coord.open_file(identity=identity, worker_id=f"slo-work-{thread_id}")
        handles.append(handle.handle_id)

    barrier = threading.Barrier(threads + 1)
    counts = [0] * threads
    errors: list[BaseException] = []
    error_lock = threading.Lock()
    stop_chaos = threading.Event()
    recovery_samples: list[float] = []
    cycle_count = 0
    cycle_lock = threading.Lock()
    chaos_thread: threading.Thread | None = None

    if protected:
        def chaos_loop() -> None:
            nonlocal cycle_count
            while not stop_chaos.is_set():
                with cycle_lock:
                    cycle_id = cycle_count
                    cycle_count += 1
                try:
                    _rolling_cycle(coord, cycle_id, recovery_samples)
                except BaseException as error:  # noqa: BLE001 - propagated by worker
                    with error_lock:
                        errors.append(error)
                    stop_chaos.set()
                    return
                stop_chaos.wait(0.004)

        chaos_thread = threading.Thread(target=chaos_loop, daemon=True)

    def worker(thread_id: int) -> None:
        handle_id = handles[thread_id]
        barrier.wait()
        try:
            for iteration in range(pairs_per_thread):
                request_id=f"{metric_name}-{thread_id}-{iteration}"
                started = time.perf_counter()
                token = coord.acquire(
                    request_id=request_id,
                    handle_id=handle_id,
                    region=(0, 4096),
                    mode=LockMode.EXCLUSIVE,
                )
                metrics.record(metric_name, time.perf_counter() - started)
                coord.unlock(token)
                counts[thread_id] += 1
        except BaseException as error:  # noqa: BLE001 - reported by harness
            with error_lock:
                errors.append(error)

    workers = [
        threading.Thread(target=worker, args=(index,), daemon=True)
        for index in range(threads)
    ]
    if chaos_thread is not None:
        chaos_thread.start()
    for thread in workers:
        thread.start()
    barrier.wait()
    started_wall = time.perf_counter()
    for thread in workers:
        thread.join()
    elapsed = time.perf_counter() - started_wall
    stop_chaos.set()
    if chaos_thread is not None:
        chaos_thread.join(timeout=5.0)
    if errors:
        raise RuntimeError(f"SLO workload failed: {errors[0]!r}") from errors[0]

    completed = sum(counts)
    recovery_max = max(recovery_samples, default=0.0)
    recovery_p99 = (
        sorted(recovery_samples)[min(len(recovery_samples) - 1, int(0.99 * (len(recovery_samples) - 1)))]
        if recovery_samples else 0.0
    )
    return {
        "completed_pairs": completed,
        "elapsed_seconds": elapsed,
        "throughput_pairs_per_second": completed / elapsed if elapsed else 0.0,
        "acquire": metrics.summary(metric_name),
        "rolling_cycles": cycle_count,
        "recovery_max_ms": recovery_max * 1000.0,
        "recovery_p99_ms": recovery_p99 * 1000.0,
        "coordinator_counts": {
            "active_locks": coord.active_lock_count(),
            "descriptor_refs": coord.descriptor_ref_count(),
            "open_instances": coord.open_instance_count(),
            "active_waiters": coord.active_waiter_count(),
            "completion_records": coord.completion_count(),
            "files": coord.namespace.active_file_count(),
        },
    }


def run_slo_benchmark(
    *,
    total_pairs: int = 12_000,
    threads: int = 4,
    thresholds: SLOThresholds | None = None,
) -> dict[str, Any]:
    if total_pairs < threads:
        raise ValueError("total_pairs must be at least threads")
    threshold = thresholds or SLOThresholds()
    pairs_per_thread = total_pairs // threads
    effective_total = pairs_per_thread * threads
    metrics = LatencyMetrics(max_samples=effective_total * 2 + 10_000)

    baseline = _run_workload(
        pairs_per_thread=pairs_per_thread,
        threads=threads,
        metric_name="baseline-acquire",
        protected=False,
        metrics=metrics,
    )
    protected = _run_workload(
        pairs_per_thread=pairs_per_thread,
        threads=threads,
        metric_name="protected-acquire",
        protected=True,
        metrics=metrics,
    )

    throughput_ratio = (
        protected["throughput_pairs_per_second"]
        / baseline["throughput_pairs_per_second"]
        if baseline["throughput_pairs_per_second"]
        else 0.0
    )
    baseline_p99 = float(baseline["acquire"]["p99_ms"])
    protected_p99 = float(protected["acquire"]["p99_ms"])
    p99_ratio = protected_p99 / baseline_p99 if baseline_p99 > 0 else 0.0
    recovery_ok = protected["recovery_max_ms"] / 1000.0 <= threshold.recovery_deadline_seconds
    ok = (
        throughput_ratio >= threshold.min_throughput_ratio
        and p99_ratio <= threshold.max_p99_ratio
        and recovery_ok
    )
    return {
        "ok": ok,
        "parameters": {
            "requested_total_pairs": total_pairs,
            "effective_total_pairs": effective_total,
            "pairs_per_thread": pairs_per_thread,
            "threads": threads,
        },
        "thresholds": asdict(threshold),
        "baseline": baseline,
        "protected_rolling_restart": protected,
        "ratios": {
            "throughput_protected_over_baseline": throughput_ratio,
            "p99_protected_over_baseline": p99_ratio,
        },
    }
