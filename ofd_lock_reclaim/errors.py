"""Typed failures for the lock reclaim model."""

from __future__ import annotations


class OFDLockError(Exception):
    """Base class for all lock-coordinator failures."""


class StaleGenerationError(OFDLockError):
    """A token or release request belongs to an old file/lock generation."""


class LockConflict(OFDLockError):
    """An immediate lock request conflicts with an active region lock."""


class WaiterTimeout(OFDLockError):
    """A blocking lock request exhausted its wait deadline."""


class WaiterCancelled(OFDLockError):
    """A waiting request was cancelled, usually because its worker exited."""


class CapacityExceeded(OFDLockError):
    """A hard in-memory capacity limit was reached."""


class DescriptorClosed(OFDLockError):
    """A descriptor reference was already closed or never existed."""
