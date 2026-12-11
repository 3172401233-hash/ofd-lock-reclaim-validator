"""Byte-range value object.

Ranges use the conventional half-open interval ``[start, end)``.  The model
does not need to split ranges into segment trees for the sizes exercised by
the validator; overlap checks are explicit and therefore easy to audit.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, order=True)
class RegionRange:
    """A contiguous byte range."""

    start: int
    end: int

    def __post_init__(self) -> None:
        if not isinstance(self.start, int) or not isinstance(self.end, int):
            raise TypeError("range endpoints must be integers")
        if self.start < 0:
            raise ValueError("range start must be non-negative")
        if self.end <= self.start:
            raise ValueError("range end must be greater than start")

    @classmethod
    def parse(cls, value: "RegionRange | tuple[int, int]") -> "RegionRange":
        if isinstance(value, RegionRange):
            return value
        if isinstance(value, tuple) and len(value) == 2:
            return cls(int(value[0]), int(value[1]))
        raise TypeError("range must be RegionRange or (start, end) tuple")

    @property
    def length(self) -> int:
        return self.end - self.start

    def overlaps(self, other: "RegionRange") -> bool:
        """Return true when two half-open ranges share at least one byte."""
        return self.start < other.end and other.start < self.end

    def intersection(self, other: "RegionRange") -> "RegionRange | None":
        start = max(self.start, other.start)
        end = min(self.end, other.end)
        if start >= end:
            return None
        return RegionRange(start, end)

    def contains(self, offset: int) -> bool:
        return self.start <= offset < self.end

    def as_tuple(self) -> tuple[int, int]:
        return (self.start, self.end)
