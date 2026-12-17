"""Portable contracts for host-observed history, never memory authority."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

EventType = Literal["source", "message", "tool_call", "tool_result", "usage", "error", "lifecycle"]
EVENT_TYPES = {"source", "message", "tool_call", "tool_result", "usage", "error", "lifecycle"}


def timestamp(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("timestamp must be a timezone-aware ISO string")
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise ValueError("timestamp requires a timezone")
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=True, sort_keys=True).encode()).hexdigest()


@dataclass(frozen=True)
class Usage:
    """Reported billing measurements. Cache/reasoning counts are informational subsets."""

    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    cached_input_tokens: int | None = None
    reasoning_output_tokens: int | None = None
    cost: float | None = None
    currency: str | None = None

    def __post_init__(self) -> None:
        for name in ("input_tokens", "output_tokens", "total_tokens", "cached_input_tokens", "reasoning_output_tokens"):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or not 0 <= value < 2**63):
                raise ValueError(name)
        if self.cost is not None:
            if type(self.cost) not in (int, float) or not math.isfinite(self.cost) or self.cost < 0:
                raise ValueError("cost")
        if self.currency is not None and (not isinstance(self.currency, str) or not self.currency.strip()):
            raise ValueError("currency")

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ContextEvent:
    harness: str
    host_id: str
    session_id: str
    event_type: EventType
    role: str
    content: str
    occurred_at: str | None
    source_path: str
    source_offset: int
    run_id: str | None = None
    project: str | None = None
    model: str | None = None
    tool_name: str | None = None
    call_id: str | None = None
    failed: bool | None = None
    text_tokens_estimate: int | None = None
    usage: Usage = field(default_factory=Usage)
    metadata: dict[str, Any] = field(default_factory=dict)
    event_id: str = ""

    def __post_init__(self) -> None:
        for name in ("harness", "host_id", "session_id", "role", "source_path"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(name)
        if self.event_type not in EVENT_TYPES or not isinstance(self.content, str):
            raise ValueError("event_type or content")
        if type(self.source_offset) is not int or self.source_offset < 0:
            raise ValueError("source_offset")
        if self.failed is not None and type(self.failed) is not bool:
            raise ValueError("failed")
        if self.text_tokens_estimate is not None and (
            type(self.text_tokens_estimate) is not int or not 0 <= self.text_tokens_estimate < 2**63
        ):
            raise ValueError("text_tokens_estimate")
        if not isinstance(self.metadata, dict):
            raise ValueError("metadata")
        for name in ("run_id", "project", "model", "tool_name", "call_id"):
            if getattr(self, name) is not None and not isinstance(getattr(self, name), str):
                raise ValueError(name)
        if not isinstance(self.usage, Usage):
            raise ValueError("usage")
        object.__setattr__(self, "occurred_at", timestamp(self.occurred_at))
        if not self.event_id:
            native = self.metadata.get("native_id")
            identity = asdict(self)
            identity.pop("event_id")
            if native:
                identity.pop("source_path")
                identity.pop("source_offset")
            object.__setattr__(self, "event_id", digest(identity))

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> ContextEvent:
        fields = dict(value)
        fields["usage"] = Usage(**fields.get("usage", {}))
        event = cls(**fields)
        expected = cls(**{**fields, "event_id": ""}).event_id
        if event.event_id != expected:
            raise ValueError("event_id does not match its content")
        return event


@dataclass(frozen=True)
class HistoryCursor:
    path: str
    offset: int = 0
    size: int = 0
    mtime_ns: int = 0
    prefix_sha256: str = ""
    anchor_sha256: str = ""
    state: dict[str, Any] = field(default_factory=dict)
