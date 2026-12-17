"""Read native JSONL observations, with raw rows retained beside safe speaker projections."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scope_recall.adapters.clients import transcript_parsers
from scope_recall.core.recall_budget import estimate_tokens

from .models import ContextEvent, HistoryCursor, digest
from .usage import reported_usage, usage_delta

PAGE_BYTES = 16 * 1024 * 1024
MAX_LINE_BYTES = 64 * 1024 * 1024
TIME_KEYS = ("timestamp", "created_at", "createdAt", "occurred_at", "time")
SESSION_KEYS = ("session_id", "sessionId", "conversation_id", "conversationId", "thread_id", "threadId")


def _mapping(value: Any) -> dict[str, Any]:
    return {str(key): item for key, item in value.items()} if isinstance(value, dict) else {}


def _first(row: dict[str, Any], keys: tuple[str, ...]) -> Any:
    return next((row[key] for key in keys if row.get(key) not in (None, "")), None)


def _string(value: Any) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return "\n".join(_text(item) for item in value)
    if isinstance(value, dict):
        return _text(value.get("text", value.get("content", "")))
    return ""


def _stamp(value: Any) -> str | None:
    try:
        if type(value) in (int, float) and math.isfinite(value):
            value = datetime.fromtimestamp(value / 1000 if value > 10_000_000_000 else value, UTC).isoformat()
        if not isinstance(value, str):
            return None
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if moment.tzinfo is None:
            return None
        return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")
    except (ValueError, OverflowError, OSError):
        return None


def file_hashes(path: Path, offset: int) -> tuple[str, str]:
    import hashlib

    with path.open("rb") as stream:
        prefix = stream.read(min(offset, 4096))
        stream.seek(max(0, offset - 4096))
        anchor = stream.read(min(offset, 4096))
    return hashlib.sha256(prefix).hexdigest(), hashlib.sha256(anchor).hexdigest()


class HistoryAdapter:
    harness = "dsh"
    pattern = "**/*.jsonl"

    def __init__(self, host_id: str) -> None:
        if not host_id.strip():
            raise ValueError("host_id is required")
        self.host_id = host_id

    def discover(self, root: Path) -> tuple[Path, ...]:
        return tuple(sorted(root.glob(self.pattern)))

    def read(self, path: Path, cursor: HistoryCursor | None = None) -> tuple[tuple[ContextEvent, ...], HistoryCursor]:
        start = cursor.offset if cursor else 0
        state = json.loads(json.dumps(cursor.state)) if cursor else {}
        events: list[ContextEvent] = []
        stat = path.stat()
        with path.open("rb") as stream:
            stream.seek(start)
            while stream.tell() - start < PAGE_BYTES:
                offset = stream.tell()
                raw = stream.readline(MAX_LINE_BYTES + 1)
                if not raw:
                    break
                if not raw.strip():
                    continue
                if len(raw) > MAX_LINE_BYTES:
                    raise ValueError(f"record exceeds {MAX_LINE_BYTES} bytes at {path}:{offset}")
                try:
                    decoded = json.loads(raw.decode("utf-8-sig"))
                except (ValueError, UnicodeDecodeError):
                    # An incomplete tail may become valid on the next pass. Invalid complete rows stay auditable.
                    if not raw.endswith(b"\n"):
                        stream.seek(offset)
                        break
                    row = {"type": "malformed_record", "raw_hex": raw.hex()}
                else:
                    row = (
                        _mapping(decoded)
                        if isinstance(decoded, dict)
                        else {"type": "unrecognized_record", "value": decoded}
                    )
                events.extend(self._row_events(row, path, offset, state))
            position = stream.tell()
        after = path.stat()
        if after.st_size < position or (after.st_size == stat.st_size and after.st_mtime_ns != stat.st_mtime_ns):
            raise ValueError(f"source changed during import: {path}")
        prefix, anchor = file_hashes(path, position)
        next_cursor = HistoryCursor(str(path), position, after.st_size, after.st_mtime_ns, prefix, anchor, state)
        return tuple(events), next_cursor

    def _context(self, row: dict[str, Any], state: dict[str, Any]) -> dict[str, Any]:
        payload = _mapping(row.get("payload"))
        message = _mapping(row.get("message"))
        provider = _mapping(row.get("providerData"))
        merged = {**provider, **row, **message}
        if self.harness == "codex":
            merged.update(payload)
        session = _string(_first(merged, SESSION_KEYS))
        if self.harness == "codex" and row.get("type") == "session_meta":
            session = _string(payload.get("id"))
        if session and session != state.get("session_id"):
            state.clear()
            state["session_id"] = session
        for name, keys in (
            ("project", ("project", "project_id", "projectId", "cwd", "working_directory")),
            ("model", ("model", "model_name", "modelName")),
        ):
            value = _string(_first(merged, keys))
            if value:
                state[name] = value
        return merged

    def _row_events(self, row: dict[str, Any], path: Path, offset: int, state: dict[str, Any]) -> list[ContextEvent]:
        merged = self._context(row, state)
        native = _string(row.get("uuid") or row.get("id") or merged.get("id"))
        common = dict(
            harness=self.harness,
            host_id=self.host_id,
            session_id=state.get("session_id", path.stem),
            occurred_at=_stamp(_first(row, TIME_KEYS)),
            source_path=str(path),
            source_offset=offset,
            project=state.get("project"),
            model=state.get("model"),
            run_id=_string(_first(merged, ("run_id", "runId", "turn_id", "turnId", "request_id", "requestId"))),
        )
        metadata = {"row_sha256": digest(row), "native_id": native, "native_type": row.get("type")}

        def emit(kind, content, role="system", **fields):
            part = fields.pop("part", 0)
            detail = {**metadata, "part": part, **fields.pop("metadata", {})}
            return ContextEvent(event_type=kind, role=role, content=content, metadata=detail, **common, **fields)

        result = [emit("source", json.dumps(row, ensure_ascii=True, sort_keys=True))]
        metadata["source_event_id"] = result[0].event_id
        said = self._spoken(row)
        if said:
            role, content = said
            result.append(emit("message", content, role, text_tokens_estimate=estimate_tokens(content)))
        for index, tool in enumerate(self._tools(merged)):
            result.append(emit(**tool, part=index))
        measured = self._measurement(row, merged, state)
        if measured is not None:
            result.append(emit("usage", "reported usage delta", usage=measured))
        error = merged.get("error")
        if error or merged.get("type") in {"error", "failure", "failed", "malformed_record"}:
            result.append(emit("error", _text(error) or json.dumps(error or merged, ensure_ascii=True)))
        if row.get("type") in {"session_meta", "session_start", "session_end", "turn_context", "compaction"}:
            result.append(emit("lifecycle", str(row["type"])))
        return result

    def _spoken(self, row: dict[str, Any]) -> tuple[str, str] | None:
        message = _mapping(row.get("message")) or row
        role = message.get("role")
        content = _text(message.get("content", message.get("text")))
        return (role, content) if role in {"user", "assistant", "system", "developer"} and content.strip() else None

    def _tools(self, merged: dict[str, Any]) -> list[dict[str, Any]]:
        blocks = merged.get("content")
        parts = [merged]
        if isinstance(blocks, list):
            parts.extend(_mapping(part) for part in blocks if isinstance(part, dict))
        result: list[dict[str, Any]] = []
        for part in parts:
            kind = part.get("type")
            if kind not in {
                "tool_use",
                "tool_call",
                "function_call",
                "custom_tool_call",
                "tool_result",
                "function_call_output",
                "function_call_result",
                "custom_tool_call_output",
            }:
                continue
            is_result = kind in {
                "tool_result",
                "function_call_output",
                "function_call_result",
                "custom_tool_call_output",
            }
            body = _first(part, ("output", "result", "arguments", "input", "content"))
            failed = part.get("is_error")
            if type(failed) is not bool:
                failed = True if part.get("error") or part.get("status") in {"failed", "error"} else None
            if failed is None and part.get("status") in {"completed", "success"}:
                failed = False
            result.append(
                dict(
                    kind="tool_result" if is_result else "tool_call",
                    role="tool",
                    content=body if isinstance(body, str) else json.dumps(body, ensure_ascii=True),
                    tool_name=_string(part.get("name") or part.get("tool_name")),
                    call_id=_string(_first(part, ("call_id", "tool_use_id", "tool_call_id", "callId", "id"))),
                    failed=failed,
                )
            )
        return result

    def _measurement(self, row: dict[str, Any], merged: dict[str, Any], state: dict[str, Any]):
        if self.harness == "codex":
            return self._codex_measurement(merged, state)
        value = merged.get("usage")
        key = _string(merged.get("request_id") or merged.get("id") or row.get("uuid"))
        if not isinstance(value, dict):
            return None
        current = reported_usage(value, claude=self.harness == "claude-code")
        snapshots = state.setdefault("usage_snapshots", {})
        measured = usage_delta(current, snapshots.get(key))
        if key:
            snapshots[key] = {
                **snapshots.get(key, {}),
                **{name: value for name, value in current.as_dict().items() if value is not None},
            }
        return measured

    def _codex_measurement(self, merged: dict, state: dict):
        info = merged.get("info")
        if merged.get("type") != "token_count" or not isinstance(info, dict):
            return None
        total = info.get("total_token_usage")
        if isinstance(total, dict):
            state["codex_cumulative_seen"] = True
            current = reported_usage(total)
            measured = usage_delta(current, state.get("codex_accounted"))
            state["codex_accounted"] = current.as_dict()
            return measured
        request = _string(_first(merged, ("request_id", "turn_id", "requestId", "turnId")))
        last = info.get("last_token_usage")
        if state.get("codex_cumulative_seen") or not request or not isinstance(last, dict):
            return None
        current = reported_usage(last)
        snapshots = state.setdefault("usage_snapshots", {})
        measured = usage_delta(current, snapshots.get(request))
        snapshots[request] = current.as_dict()
        if measured:
            accounted = state.setdefault("codex_accounted", {})
            for name, value in measured.as_dict().items():
                if name != "currency" and value is not None:
                    accounted[name] = (accounted.get(name) or 0) + value
        return measured


class CodexAdapter(HistoryAdapter):
    harness = "codex"
    pattern = "sessions/*/*/*/rollout-*.jsonl"

    def _spoken(self, row: dict) -> tuple[str, str] | None:
        said = transcript_parsers.codex_said(row)
        return (said.role, said.text) if said else None


class ClaudeCodeAdapter(HistoryAdapter):
    harness = "claude-code"
    pattern = "projects/**/*.jsonl"

    def _spoken(self, row: dict) -> tuple[str, str] | None:
        said = transcript_parsers.said(row)
        return (said.role, said.text) if said else None


class WorkBuddyAdapter(HistoryAdapter):
    harness = "workbuddy"
    pattern = "projects/**/*.jsonl"

    def _spoken(self, row: dict) -> tuple[str, str] | None:
        said = transcript_parsers.workbuddy_said(row)
        return (said.role, said.text) if said else None


class DeepSeekHarnessAdapter(HistoryAdapter):
    """Explicit JSONL exports or dsh plugin payloads with a record array."""

    harness = "dsh"

    def _row_events(self, row: dict, path: Path, offset: int, state: dict) -> list[ContextEvent]:
        result = super()._row_events(row, path, offset, state)
        records = row.get("record")
        if isinstance(records, list):
            for index, item in enumerate(records):
                if isinstance(item, dict):
                    nested = {
                        **item,
                        "id": item.get("id") or f"record:{digest(row)}:{index}",
                        "session_id": state.get("session_id", path.stem),
                    }
                    result.extend(super()._row_events(nested, path, offset, state))
        return result


ADAPTERS = {cls.harness: cls for cls in (CodexAdapter, ClaudeCodeAdapter, WorkBuddyAdapter, DeepSeekHarnessAdapter)}


def adapter_for(harness: str, *, host_id: str) -> HistoryAdapter:
    try:
        return ADAPTERS[harness](host_id)
    except KeyError as exc:
        raise ValueError(f"unsupported harness: {harness}") from exc
