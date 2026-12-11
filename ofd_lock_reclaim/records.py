"""Bounded completion and trace record stores."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class CompletionRecord:
    sequence: int
    kind: str
    request_id: str
    outcome: str
    detail: dict[str, Any] = field(default_factory=dict)


class CompletionLog:
    """Fixed-size ring of completion records.

    A ``deque(maxlen=...)`` is a real memory bound: old records are dropped
    by the runtime rather than retained in an ever-growing list.
    """

    def __init__(self, max_records: int) -> None:
        if max_records < 1:
            raise ValueError("max_records must be positive")
        self._records: deque[CompletionRecord] = deque(maxlen=max_records)
        self._next_sequence = 1

    def record(
        self, kind: str, request_id: str, outcome: str, **detail: Any
    ) -> CompletionRecord:
        item = CompletionRecord(
            sequence=self._next_sequence,
            kind=kind,
            request_id=request_id,
            outcome=outcome,
            detail=detail,
        )
        self._next_sequence += 1
        self._records.append(item)
        return item

    def __len__(self) -> int:
        return len(self._records)

    def items(self) -> list[CompletionRecord]:
        return list(self._records)

    def outcomes_for(self, request_id: str) -> list[CompletionRecord]:
        return [item for item in self._records if item.request_id == request_id]


@dataclass(frozen=True)
class TraceEvent:
    sequence: int
    monotonic_time: float
    kind: str
    payload: dict[str, Any] = field(default_factory=dict)


class TraceLog:
    """Bounded event trace used by the independent invariant checker."""

    def __init__(self, max_events: int) -> None:
        if max_events < 1:
            raise ValueError("max_events must be positive")
        self._events: deque[TraceEvent] = deque(maxlen=max_events)
        self._next_sequence = 1

    def append(self, kind: str, monotonic_time: float, **payload: Any) -> TraceEvent:
        event = TraceEvent(
            sequence=self._next_sequence,
            monotonic_time=monotonic_time,
            kind=kind,
            payload=payload,
        )
        self._next_sequence += 1
        self._events.append(event)
        return event

    def __len__(self) -> int:
        return len(self._events)

    def items(self) -> list[TraceEvent]:
        return list(self._events)
