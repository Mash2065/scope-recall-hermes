"""Transactional sidecar journal and portable history exchange."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .adapters import HistoryAdapter, file_hashes
from .models import ContextEvent, HistoryCursor, timestamp

SCHEMA_VERSION = 1
FILTERS = {"harness", "host_id", "project", "model", "session_id"}
GROUPS = {
    "harness": "harness",
    "host": "host_id",
    "project": "project",
    "model": "model",
    "day": "substr(occurred_at,1,10)",
}


def _where(filters: dict[str, Any]) -> tuple[str, list]:
    unknown = set(filters) - FILTERS - {"since", "until"}
    if unknown:
        raise ValueError(f"unknown filters: {sorted(unknown)}")
    clauses, args = [], []
    for name, value in filters.items():
        if value is None:
            continue
        if name in {"since", "until"}:
            clauses.append("occurred_at >= ?" if name == "since" else "occurred_at < ?")
            args.append(timestamp(value))
        else:
            clauses.append(f"{name}=?")
            args.append(value)
    return (" WHERE " + " AND ".join(clauses) if clauses else ""), args


class ContextStore:
    """Local owner access. Project filters do not grant Scope Recall entry authority."""

    def __init__(self, path: Path | str, *, read_only: bool = False) -> None:
        self.path = Path(path)
        self.read_only = read_only
        if not read_only:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if read_only:
                tables = {
                    row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                if version != SCHEMA_VERSION or not {"context_events", "context_cursors"} <= tables:
                    raise ValueError("unsupported context journal schema")
                return
            old = conn.execute("SELECT name FROM sqlite_master WHERE name='context_events'").fetchone()
            foreign = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT IN ('context_events','context_cursors')"
            ).fetchone()
            if foreign or (version != SCHEMA_VERSION and (version or old)):
                raise ValueError("unsupported context journal schema, use a new sidecar database")
            conn.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS context_events (
                    event_id TEXT PRIMARY KEY, harness TEXT NOT NULL, host_id TEXT NOT NULL,
                    session_id TEXT NOT NULL, event_type TEXT NOT NULL, occurred_at TEXT,
                    project TEXT, model TEXT, content TEXT NOT NULL, payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS context_time ON context_events(occurred_at);
                CREATE INDEX IF NOT EXISTS context_scope ON context_events(harness,host_id,session_id);
                CREATE INDEX IF NOT EXISTS context_project ON context_events(project,model);
                CREATE TABLE IF NOT EXISTS context_cursors (
                    harness TEXT NOT NULL, host_id TEXT NOT NULL, source_path TEXT NOT NULL,
                    cursor_json TEXT NOT NULL, PRIMARY KEY(harness,host_id,source_path)
                );
                PRAGMA user_version=1;
            """)
            conn.commit()

    def _connect(self) -> sqlite3.Connection:
        if self.read_only:
            if not self.path.is_file():
                raise FileNotFoundError(self.path)
            conn = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
        else:
            conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.create_function("casefold", 1, lambda value: value.casefold())
        return conn

    @staticmethod
    def _insert(conn: sqlite3.Connection, events: Iterable[ContextEvent]) -> int:
        before = conn.total_changes
        conn.executemany(
            "INSERT OR IGNORE INTO context_events VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                (
                    event.event_id,
                    event.harness,
                    event.host_id,
                    event.session_id,
                    event.event_type,
                    event.occurred_at,
                    event.project,
                    event.model,
                    event.content,
                    json.dumps(event.as_dict(), ensure_ascii=True, sort_keys=True, allow_nan=False),
                )
                for event in events
            ),
        )
        return conn.total_changes - before

    @staticmethod
    def _cursor_valid(path: Path, cursor: HistoryCursor) -> bool:
        stat = path.stat()
        if stat.st_size < cursor.offset:
            return False
        if stat.st_size == cursor.size and stat.st_mtime_ns != cursor.mtime_ns:
            return False
        return file_hashes(path, cursor.offset) == (cursor.prefix_sha256, cursor.anchor_sha256)

    def _ingest_page(self, adapter: HistoryAdapter, path: Path) -> tuple[int, HistoryCursor, int]:
        # The writer lock covers reading the cursor and source page, preventing concurrent cursor regression.
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            key = (adapter.harness, adapter.host_id, str(path))
            row = conn.execute(
                "SELECT cursor_json FROM context_cursors WHERE harness=? AND host_id=? AND source_path=?", key
            ).fetchone()
            previous = HistoryCursor(**json.loads(row[0])) if row else None
            if previous and not self._cursor_valid(path, previous):
                previous = None
            start = previous.offset if previous else 0
            events, cursor = adapter.read(path, previous)
            imported = self._insert(conn, events)
            conn.execute(
                "INSERT INTO context_cursors VALUES(?,?,?,?) ON CONFLICT(harness,host_id,source_path) "
                "DO UPDATE SET cursor_json=excluded.cursor_json",
                (*key, json.dumps(asdict(cursor))),
            )
        return imported, cursor, start

    def ingest(self, adapter: HistoryAdapter, paths: Iterable[Path]) -> dict:
        imported, files, pages = 0, 0, 0
        for item in dict.fromkeys(paths):
            path = item.resolve(strict=True)
            if not path.is_file():
                raise ValueError(f"not a file: {path}")
            files += 1
            while True:
                count, cursor, start = self._ingest_page(adapter, path)
                imported += count
                pages += 1
                if cursor.offset >= cursor.size or cursor.offset == start:
                    break
        return {"files": files, "events_inserted": imported, "pages": pages}

    def stats(self, *, group_by: str = "harness", **filters) -> dict:
        if group_by not in GROUPS:
            raise ValueError("unsupported group_by")
        where, args = _where(filters)
        with closing(self._connect()) as conn:
            total = self._aggregate(conn, where, args)
            expression = GROUPS[group_by]
            values = conn.execute(
                f"SELECT DISTINCT {expression} value FROM context_events{where} ORDER BY value", args
            ).fetchall()
            groups = []
            for row in values:
                clause = where + (" AND " if where else " WHERE ") + f"{expression} IS ?"
                groups.append({"value": row[0], **self._aggregate(conn, clause, [*args, row[0]])})
        return {**total, "group_by": group_by, "groups": groups}

    def sessions(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        query: str = "",
        **filters,
    ) -> dict:
        """List native sessions with full-result pagination and harness counts."""
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("limit must be 1..200")
        if type(offset) is not int or not 0 <= offset < 2**63:
            raise ValueError("offset must be non-negative")
        if not isinstance(query, str) or len(query) > 512:
            raise ValueError("query must be at most 512 characters")
        where, args = _where(filters)
        if query.strip():
            where += " AND " if where else " WHERE "
            where += (
                "EXISTS (SELECT 1 FROM context_events matched "
                "WHERE matched.harness=context_events.harness "
                "AND matched.host_id=context_events.host_id "
                "AND matched.session_id=context_events.session_id "
                "AND instr(casefold(matched.content),?)>0)"
            )
            args.append(query.casefold())
        grouped = (
            "SELECT harness,host_id,session_id,group_concat(DISTINCT project) projects,"
            "group_concat(DISTINCT model) models,max(occurred_at) last_activity,count(*) observations,"
            "sum(event_type='source') source_records,sum(event_type='message') messages,"
            "sum(event_type='tool_call') tool_calls,sum(event_type='tool_result') tool_results "
            f"FROM context_events{where} GROUP BY harness,host_id,session_id"
        )
        with closing(self._connect()) as conn:
            total = conn.execute(f"SELECT count(*) FROM ({grouped})", args).fetchone()[0]
            counts = conn.execute(
                f"SELECT harness,count(*) sessions FROM ({grouped}) GROUP BY harness ORDER BY harness", args
            ).fetchall()
            rows = conn.execute(
                f"SELECT * FROM ({grouped}) ORDER BY last_activity DESC,harness,host_id,session_id LIMIT ? OFFSET ?",
                [*args, limit, offset],
            ).fetchall()
        items = [dict(row) for row in rows]
        next_offset = offset + len(items) if offset + len(items) < total else None
        return {
            "items": items,
            "total": total,
            "offset": offset,
            "next_offset": next_offset,
            "harness_counts": [dict(row) for row in counts],
        }

    def session_events(
        self,
        *,
        harness: str,
        host_id: str,
        session_id: str,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        """Read every event field for one selected session, in bounded pages."""
        for name, value in (("harness", harness), ("host_id", host_id), ("session_id", session_id)):
            if not isinstance(value, str) or not value.strip() or len(value) > 8192:
                raise ValueError(name)
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit must be 1..100")
        if type(offset) is not int or not 0 <= offset < 2**63:
            raise ValueError("offset must be non-negative")
        where = " WHERE harness=? AND host_id=? AND session_id=?"
        identity = [harness, host_id, session_id]
        with closing(self._connect()) as conn:
            total = conn.execute("SELECT count(*) FROM context_events" + where, identity).fetchone()[0]
            rows = conn.execute(
                "SELECT payload_json FROM context_events"
                + where
                + " ORDER BY json_extract(payload_json,'$.source_offset'),"
                "CASE event_type WHEN 'source' THEN 0 ELSE 1 END,event_id LIMIT ? OFFSET ?",
                [*identity, limit, offset],
            ).fetchall()
        items = [json.loads(row[0]) for row in rows]
        next_offset = offset + len(items) if offset + len(items) < total else None
        return {"items": items, "total": total, "offset": offset, "next_offset": next_offset}

    @staticmethod
    def _aggregate(conn: sqlite3.Connection, where: str, args: list) -> dict:
        usage = "json_extract(payload_json,'$.usage.{}')"
        sums = ",".join(
            f"sum({usage.format(name)}) {name},count({usage.format(name)}) {name}_known_events"
            for name in (
                "input_tokens",
                "output_tokens",
                "total_tokens",
                "cached_input_tokens",
                "reasoning_output_tokens",
            )
        )
        row = conn.execute(
            f"""SELECT
            count(*) observations,
            count(DISTINCT json_array(harness,host_id,session_id)) sessions,
            sum(event_type='source') source_records, sum(event_type='message') messages,
            sum(event_type='tool_call') tool_calls, sum(event_type='tool_result') tool_results,
            sum(event_type='error') error_events, sum(event_type='usage') usage_events,
            sum(occurred_at IS NULL) unknown_time_events,
            sum(json_extract(payload_json,'$.text_tokens_estimate')) text_tokens_estimate,
            sum(event_type='tool_result' AND json_extract(payload_json,'$.failed')=1) failed_tool_results,
            sum(event_type='tool_result' AND json_extract(payload_json,'$.failed') IS NOT NULL) known_tool_results,
            {sums} FROM context_events{where}""",
            args,
        ).fetchone()
        result = dict(row)
        for name in (
            "source_records",
            "messages",
            "tool_calls",
            "tool_results",
            "error_events",
            "usage_events",
            "unknown_time_events",
            "failed_tool_results",
            "known_tool_results",
        ):
            result[name] = result[name] or 0
        result["events"] = result["observations"] - result["source_records"]
        result["tool_result_failure_rate"] = (
            result["failed_tool_results"] / result["known_tool_results"] if result["known_tool_results"] else None
        )
        result["error_event_ratio"] = result["error_events"] / result["events"] if result["events"] else None
        costs = conn.execute(
            "SELECT json_extract(payload_json,'$.usage.currency') currency,"
            "sum(json_extract(payload_json,'$.usage.cost')) cost,count(*) known_events FROM context_events"
            + where
            + (" AND " if where else " WHERE ")
            + "json_extract(payload_json,'$.usage.cost') IS NOT NULL GROUP BY currency",
            args,
        ).fetchall()
        result["reported_costs"] = [dict(item) for item in costs]
        return result

    def context_pack(
        self, query: str, *, limit: int = 12, max_chars: int = 12000, include_source: bool = False, **filters
    ) -> list[dict]:
        if not 1 <= limit <= 100 or not 1 <= max_chars <= 1_000_000:
            raise ValueError("limit must be 1..100 and max_chars 1..1000000")
        terms = list(dict.fromkeys(query.casefold().split()))
        if not terms:
            return []
        if len(terms) > 32:
            raise ValueError("at most 32 search terms")
        where, args = _where(filters)
        where += " AND " if where else " WHERE "
        if not include_source:
            where += "event_type != 'source' AND "
        where += "("
        where += " OR ".join("instr(casefold(content),?)>0" for _ in terms) + ")"
        result, remaining = [], max_chars
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT payload_json FROM context_events" + where + " ORDER BY occurred_at DESC,event_id LIMIT ?",
                [*args, *terms, limit],
            )
            for row in rows:
                if remaining <= 0:
                    break
                item = json.loads(row[0])
                original = len(item["content"])
                item["content"] = item["content"][:remaining]
                item["content_truncated"] = original > remaining
                item["original_content_chars"] = original
                remaining -= len(item["content"])
                result.append(item)
        return result

    def event(self, event_id: str) -> dict | None:
        with closing(self._connect()) as conn:
            row = conn.execute("SELECT payload_json FROM context_events WHERE event_id=?", (event_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def export_events(self, output: Path, **filters) -> int:
        """Use exclusive creation so an export cannot replace a source log or database."""
        where, args = _where(filters)
        count = 0
        with closing(self._connect()) as conn, output.open("x", encoding="utf-8") as stream:
            for row in conn.execute("SELECT payload_json FROM context_events" + where + " ORDER BY event_id", args):
                stream.write(json.dumps({"schema_version": SCHEMA_VERSION, "event": json.loads(row[0])}) + "\n")
                count += 1
        return count

    def import_events(self, source: Path) -> int:
        from .adapters import MAX_LINE_BYTES

        count = 0
        # A malformed exchange rolls back the whole import. Original host and source evidence are preserved.
        with closing(self._connect()) as conn, conn, source.open("rb") as stream:
            conn.execute("BEGIN IMMEDIATE")
            while raw := stream.readline(MAX_LINE_BYTES + 1):
                if len(raw) > MAX_LINE_BYTES:
                    raise ValueError("exchange record is too large")
                envelope = json.loads(raw)
                if not isinstance(envelope, dict) or envelope.get("schema_version") != SCHEMA_VERSION:
                    raise ValueError("unsupported exchange schema")
                count += self._insert(conn, [ContextEvent.from_dict(envelope["event"])])
        return count
