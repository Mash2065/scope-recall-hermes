"""Host usage normalization and cumulative snapshot accounting."""

from __future__ import annotations

import math
from typing import Any

from .models import Usage


def _integer(value: dict, *names: str) -> int | None:
    for name in names:
        number = value.get(name)
        if type(number) is int and 0 <= number < 2**63:
            return number
    return None


def reported_usage(value: dict, *, claude: bool = False) -> Usage:
    incoming = _integer(value, "input_tokens", "prompt_tokens", "inputTokens")
    outgoing = _integer(value, "output_tokens", "completion_tokens", "outputTokens")
    cached = _integer(value, "cache_read_input_tokens", "cached_input_tokens", "cachedInputTokens")
    details = value.get("input_tokens_details", value.get("prompt_tokens_details", {}))
    if cached is None and isinstance(details, dict):
        cached = _integer(details, "cached_tokens")
    # Anthropic excludes cache reads/creation from input_tokens. OpenAI includes cache reads.
    if claude and incoming is not None:
        incoming += (cached or 0) + (_integer(value, "cache_creation_input_tokens") or 0)
    reasoning = _integer(value, "reasoning_output_tokens")
    details = value.get("output_tokens_details", value.get("completion_tokens_details", {}))
    if reasoning is None and isinstance(details, dict):
        reasoning = _integer(details, "reasoning_tokens")
    total = _integer(value, "total_tokens", "totalTokens")
    if total is None and incoming is not None and outgoing is not None:
        total = incoming + outgoing
    cost = value.get("cost", value.get("total_cost", value.get("totalCost")))
    if isinstance(cost, (int, float)) and not isinstance(cost, bool):
        if not math.isfinite(cost) or cost < 0:
            cost = None
    else:
        cost = None
    currency = value.get("currency")
    if not isinstance(currency, str) or not currency.strip():
        currency = None
    return Usage(incoming, outgoing, total, cached, reasoning, cost, currency)


def usage_delta(current: Usage, previous: dict[str, Any] | None) -> Usage | None:
    """Repeated snapshots contribute zero. A counter reset starts a new measurement."""
    now = current.as_dict()
    numbers = [name for name in now if name != "currency"]
    if all(now[name] is None for name in numbers):
        return None
    before = previous or {}
    reset = any(now[name] is not None and before.get(name) is not None and now[name] < before[name] for name in numbers)
    delta = {
        name: None if now[name] is None else now[name] - (0 if reset else before.get(name) or 0) for name in numbers
    }
    if previous and not any(value for value in delta.values()):
        return None
    return Usage(**delta, currency=current.currency)
