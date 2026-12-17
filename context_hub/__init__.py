"""Unified history and usage events for multiple AI harnesses.

The context hub is deliberately a sidecar to Scope Recall's truth store.  It
keeps complete host-observed events and usage measurements while the existing
Scope Recall core remains the authority for durable memories and evidence.
"""

from .models import ContextEvent, EventType, HistoryCursor, Usage
from .store import ContextStore

__all__ = ["ContextEvent", "ContextStore", "EventType", "HistoryCursor", "Usage"]
