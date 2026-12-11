"""Generation-safe OFD region-lock reclaim validator.

The package is a dependency-free executable model of the rolling-restart
failure described in the task.  It combines:

* immutable file identities that survive ``unlink`` and ``rename`` and do
  not merge with a freshly created path when an inode number is reused;
* Open File Description style descriptor references shared by duplicated
  descriptors in parent and worker processes;
* overlapping byte-range locks with shared/exclusive modes;
* per-identity wait queues, atomic upgrades and exactly-once wake completion;
* bounded lock, range, waiter, descriptor and completion-record state;
* deterministic chaos scenarios, an invariant checker and benchmarks.
"""

from .clock import Clock, ManualClock, MonotonicClock
from .coordinator import (
    CloseResult,
    LockCoordinator,
    LockMode,
    LockToken,
    RegionLock,
    Waiter,
    WaiterState,
)
from .errors import (
    CapacityExceeded,
    DescriptorClosed,
    LockConflict,
    OFDLockError,
    StaleGenerationError,
    WaiterCancelled,
    WaiterTimeout,
)
from .identity import FileIdentity, PathNamespace
from .limits import Limits
from .ranges import RegionRange
from .validator import ValidationReport, check_coordinator
from .chaos import ChaosReport, PhaseResult, run_full_chaos
from .recovery import RecoveryController, RecoveryResult
from .slo import SLOThresholds, run_slo_benchmark
from .metrics import LatencyMetrics

__version__ = "0.1.0"

__all__ = [
    "CapacityExceeded",
    "Clock",
    "CloseResult",
    "DescriptorClosed",
    "ChaosReport",
    "LatencyMetrics",
    "FileIdentity",
    "Limits",
    "LockCoordinator",
    "LockConflict",
    "LockMode",
    "LockToken",
    "ManualClock",
    "MonotonicClock",
    "OFDLockError",
    "PathNamespace",
    "PhaseResult",
    "RecoveryController",
    "RecoveryResult",
    "RegionLock",
    "RegionRange",
    "SLOThresholds",
    "StaleGenerationError",
    "ValidationReport",
    "Waiter",
    "WaiterCancelled",
    "WaiterState",
    "WaiterTimeout",
    "check_coordinator",
    "run_full_chaos",
    "run_slo_benchmark",
]
