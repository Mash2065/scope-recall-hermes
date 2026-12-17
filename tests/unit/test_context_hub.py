"""Synthetic native formats and journal recovery, without opening personal histories."""

from __future__ import annotations

import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from scope_recall.context_hub import adapters
from scope_recall.context_hub.adapters import adapter_for
from scope_recall.context_hub.cli import main
from scope_recall.context_hub.models import Usage
from scope_recall.context_hub.store import ContextStore

AT = "2026-12-01T12:00:00Z"


def _write(path: Path, rows: list[dict], *, mode="w", newline=True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open(mode, encoding="utf-8") as stream:
        stream.write("\n".join(json.dumps(row) for row in rows) + ("\n" if newline else ""))


def _message(text="hello", **fields):
    return {"session_id": "s1", "timestamp": AT, "role": "user", "content": text, **fields}


def _all(store: ContextStore, tmp_path: Path) -> list[dict]:
    output = tmp_path / "all.jsonl"
    store.export_events(output)
    return [json.loads(line)["event"] for line in output.read_text().splitlines()]


def test_incremental_append_unknown_time_and_host_identity(tmp_path):
    record = tmp_path / "history.jsonl"
    _write(record, [_message(timestamp=None)])
    store = ContextStore(tmp_path / "context.sqlite3")
    adapter = adapter_for("dsh", host_id="laptop")
    assert store.ingest(adapter, [record])["events_inserted"] == 2
    assert store.ingest(adapter, [record])["events_inserted"] == 0
    _write(record, [_message("second")], mode="a")
    assert store.ingest(adapter, [record])["events_inserted"] == 2
    assert store.ingest(adapter_for("dsh", host_id="server"), [record])["events_inserted"] == 4
    stats = store.stats(group_by="host")
    assert stats["sessions"] == 2
    assert stats["messages"] == 4
    assert stats["unknown_time_events"] == 4
    assert stats["total_tokens"] is None
    assert stats["text_tokens_estimate"] > 0
    assert len(stats["groups"]) == 2


def test_rewrite_retains_observations_and_rescan_is_idempotent(tmp_path):
    record = tmp_path / "history.jsonl"
    store = ContextStore(tmp_path / "context.sqlite3")
    adapter = adapter_for("dsh", host_id="server")
    _write(record, [_message("first")])
    store.ingest(adapter, [record])
    _write(record, [_message("replacement")])
    assert store.ingest(adapter, [record])["events_inserted"] == 2
    assert store.stats()["messages"] == 2
    assert store.ingest(adapter, [record])["events_inserted"] == 0


def test_codex_metadata_usage_snapshots_and_all_raw_context(tmp_path):
    record = tmp_path / "rollout.jsonl"
    meta = {"type": "session_meta", "timestamp": AT, "payload": {"id": "native-session", "cwd": "/repo"}}
    turn = {"type": "turn_context", "timestamp": AT, "payload": {"model": "model-a", "cwd": "/repo"}}
    message = {
        "type": "response_item",
        "timestamp": AT,
        "payload": {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "ready"}]},
    }

    def tokens(incoming, outgoing, **fields):
        return {
            "type": "event_msg",
            "timestamp": AT,
            "payload": {
                "type": "token_count",
                "info": {
                    "total_token_usage": {
                        "input_tokens": incoming,
                        "output_tokens": outgoing,
                        "total_tokens": incoming + outgoing,
                    }
                },
                **fields,
            },
        }

    rows = [meta, turn, message, tokens(100, 20), tokens(100, 20), tokens(150, 30)]
    _write(record, rows)
    store = ContextStore(tmp_path / "context.sqlite3")
    adapter = adapter_for("codex", host_id="server")
    store.ingest(adapter, [record])
    _write(record, [message, tokens(200, 40)], mode="a")
    store.ingest(adapter, [record])
    stats = store.stats(project="/repo", model="model-a")
    assert stats["total_tokens"] == 240
    assert stats["input_tokens"] == 200
    assert stats["usage_events"] == 3
    item = store.context_pack("ready")[0]
    assert item["session_id"] == "native-session"
    assert item["project"] == "/repo"
    assert store.event(item["metadata"]["source_event_id"])["event_type"] == "source"
    assert store.stats()["source_records"] == 8
    assert store.stats()["sessions"] == 1


def test_codex_tools_and_last_usage_require_request_identity(tmp_path):
    record = tmp_path / "rollout.jsonl"
    _write(
        record,
        [
            {
                "type": "response_item",
                "payload": {"type": "function_call", "call_id": "c1", "name": "shell", "arguments": "pwd"},
            },
            {"type": "response_item", "payload": {"type": "function_call_output", "call_id": "c1", "output": "ok"}},
            {
                "type": "event_msg",
                "payload": {
                    "type": "token_count",
                    "request_id": "r1",
                    "info": {"last_token_usage": {"input_tokens": 10, "output_tokens": 2}},
                },
            },
            {
                "type": "event_msg",
                "payload": {
                    "type": "token_count",
                    "info": {"last_token_usage": {"input_tokens": 10, "output_tokens": 2}},
                },
            },
        ],
    )
    store = ContextStore(tmp_path / "context.sqlite3")
    store.ingest(adapter_for("codex", host_id="h1"), [record])
    stats = store.stats()
    assert (stats["tool_calls"], stats["tool_results"], stats["total_tokens"]) == (1, 1, 12)
    assert stats["tool_result_failure_rate"] is None


def test_claude_nested_tools_cache_tokens_and_partial_response_usage(tmp_path):
    record = tmp_path / "claude.jsonl"
    common = {"timestamp": AT, "sessionId": "claude-s1", "cwd": "/repo", "type": "assistant"}
    _write(
        record,
        [
            {
                **common,
                "uuid": "part1",
                "message": {
                    "id": "request1",
                    "role": "assistant",
                    "model": "claude-x",
                    "content": [
                        {"type": "text", "text": "checking"},
                        {"type": "tool_use", "id": "t1", "name": "Read", "input": {"path": "a.py"}},
                    ],
                    "usage": {
                        "input_tokens": 10,
                        "cache_read_input_tokens": 20,
                        "cache_creation_input_tokens": 5,
                        "output_tokens": 2,
                    },
                },
            },
            {
                **common,
                "uuid": "part2",
                "message": {
                    "id": "request1",
                    "role": "assistant",
                    "model": "claude-x",
                    "content": [{"type": "text", "text": "done"}],
                    "usage": {
                        "input_tokens": 10,
                        "cache_read_input_tokens": 20,
                        "cache_creation_input_tokens": 5,
                        "output_tokens": 8,
                    },
                },
            },
            {
                "type": "user",
                "uuid": "result",
                "timestamp": AT,
                "sessionId": "claude-s1",
                "message": {
                    "role": "user",
                    "content": [
                        {"type": "tool_result", "tool_use_id": "t1", "content": "missing file", "is_error": True}
                    ],
                },
            },
        ],
    )
    store = ContextStore(tmp_path / "context.sqlite3")
    store.ingest(adapter_for("claude-code", host_id="h1"), [record])
    stats = store.stats()
    assert stats["input_tokens"] == 35
    assert stats["output_tokens"] == 8
    assert stats["total_tokens"] == 43
    assert stats["cached_input_tokens"] == 20
    assert stats["tool_calls"] == stats["tool_results"] == 1
    assert stats["tool_result_failure_rate"] == 1.0
    assert store.context_pack("missing")[0]["call_id"] == "t1"


def test_workbuddy_native_messages_provider_error_and_usage(tmp_path):
    record = tmp_path / "wb.jsonl"
    _write(
        record,
        [
            {
                "type": "message",
                "role": "user",
                "id": "u1",
                "sessionId": "s1",
                "timestamp": 1760000000000,
                "content": [{"type": "input_text", "text": "<user_query>inspect build</user_query>"}],
            },
            {"type": "function_call", "id": "c1", "sessionId": "s1", "name": "shell", "arguments": "pytest"},
            {"type": "function_call_result", "id": "r1", "sessionId": "s1", "call_id": "c1", "result": "passed"},
            {
                "type": "message",
                "role": "assistant",
                "id": "a1",
                "sessionId": "s1",
                "timestamp": 1760000001000,
                "content": [{"type": "output_text", "text": "Build passed"}],
                "providerData": {"model": "wb-model", "usage": {"prompt_tokens": 10, "completion_tokens": 5}},
            },
            {
                "type": "message",
                "role": "assistant",
                "id": "err",
                "sessionId": "s1",
                "timestamp": 1760000002000,
                "content": [{"type": "output_text", "text": "login required"}],
                "providerData": {"error": {"message": "login required"}},
            },
        ],
    )
    store = ContextStore(tmp_path / "context.sqlite3")
    store.ingest(adapter_for("workbuddy", host_id="h1"), [record])
    stats = store.stats()
    assert stats["messages"] == 2
    assert stats["error_events"] == 1
    assert stats["total_tokens"] == 15
    assert store.context_pack("build")[0]["content"] == "Build passed"


def test_dsh_record_payload_retains_real_source_offset(tmp_path):
    record = tmp_path / "dsh.jsonl"
    _write(
        record,
        [
            {
                "session_id": "s1",
                "record": [
                    {"id": "d1", "role": "user", "text": "question", "time": 1760000000000},
                    {"id": "d2", "role": "assistant", "text": "answer", "time": 1760000001000},
                ],
            }
        ],
    )
    store = ContextStore(tmp_path / "context.sqlite3")
    store.ingest(adapter_for("dsh", host_id="h1"), [record])
    assert store.stats()["messages"] == 2
    assert store.context_pack("answer")[0]["source_offset"] == 0


def test_incomplete_tail_complete_final_json_and_malformed_rows(tmp_path):
    record = tmp_path / "history.jsonl"
    record.write_bytes(b'{"role":"user","content":')
    store = ContextStore(tmp_path / "context.sqlite3")
    adapter = adapter_for("dsh", host_id="h1")
    assert store.ingest(adapter, [record])["events_inserted"] == 0
    with record.open("ab") as stream:
        stream.write(b'"finished"}')
    assert store.ingest(adapter, [record])["events_inserted"] == 2
    with record.open("ab") as stream:
        stream.write(b"\ninvalid json\n")
    store.ingest(adapter, [record])
    assert store.stats()["messages"] == 1
    assert store.stats()["error_events"] == 1


def test_page_boundaries_persist_parser_state_and_oversize_rolls_back(tmp_path, monkeypatch):
    record = tmp_path / "history.jsonl"
    _write(record, [_message("a", project="/repo"), {"role": "assistant", "content": "b"}])
    monkeypatch.setattr(adapters, "PAGE_BYTES", 1)
    store = ContextStore(tmp_path / "context.sqlite3")
    receipt = store.ingest(adapter_for("dsh", host_id="h1"), [record])
    assert receipt["pages"] == 2
    assert store.stats(project="/repo")["messages"] == 2
    monkeypatch.setattr(adapters, "MAX_LINE_BYTES", 8)
    _write(record, [_message("x" * 100)], mode="a")
    with pytest.raises(ValueError, match="exceeds"):
        store.ingest(adapter_for("dsh", host_id="h1"), [record])
    assert store.stats()["messages"] == 2


def test_concurrent_ingesters_do_not_regress_or_duplicate(tmp_path):
    record = tmp_path / "history.jsonl"
    _write(record, [_message(str(i), id=str(i)) for i in range(30)])
    store = ContextStore(tmp_path / "context.sqlite3")
    with ThreadPoolExecutor(max_workers=2) as pool:
        receipts = list(pool.map(lambda _: store.ingest(adapter_for("dsh", host_id="h1"), [record]), range(2)))
    assert sum(item["events_inserted"] for item in receipts) == 60
    assert store.stats()["messages"] == 30


def test_portable_exchange_keeps_evidence_deduplicates_and_rolls_back(tmp_path):
    record = tmp_path / "history.jsonl"
    _write(record, [_message("share", id="u1", usage={"total_tokens": 7, "cost": 0.2, "currency": "USD"})])
    store = ContextStore(tmp_path / "local.sqlite3")
    store.ingest(adapter_for("dsh", host_id="remote-host"), [record])
    exchange = tmp_path / "exchange.jsonl"
    assert store.export_events(exchange) == 3
    target = ContextStore(tmp_path / "central.sqlite3")
    assert target.import_events(exchange) == 3
    assert target.import_events(exchange) == 0
    item = target.context_pack("share")[0]
    assert item["host_id"] == "remote-host"
    assert item["source_path"] == str(record.resolve())
    assert target.stats()["reported_costs"] == [{"currency": "USD", "cost": 0.2, "known_events": 1}]
    rows = exchange.read_text().splitlines()
    damaged = tmp_path / "damaged.jsonl"
    damaged.write_text("\n".join([*rows, '{"schema_version":999}']) + "\n")
    empty = ContextStore(tmp_path / "empty.sqlite3")
    with pytest.raises(ValueError):
        empty.import_events(damaged)
    assert empty.stats()["observations"] == 0
    with pytest.raises(FileExistsError):
        store.export_events(exchange)


def test_native_identity_deduplicates_copied_log(tmp_path):
    original, copied = tmp_path / "a.jsonl", tmp_path / "b.jsonl"
    _write(original, [_message("same", id="u1")])
    copied.write_bytes(original.read_bytes())
    store = ContextStore(tmp_path / "context.sqlite3")
    adapter = adapter_for("dsh", host_id="h1")
    store.ingest(adapter, [original])
    assert store.ingest(adapter, [copied])["events_inserted"] == 0


def test_filters_unicode_literal_search_and_excerpt_budget(tmp_path):
    record = tmp_path / "history.jsonl"
    _write(
        record,
        [
            _message("Straße 100%_成功" * 100, project="/one", model="model1"),
            _message("other", timestamp="2026-12-02T00:00:00Z", project="/two", model="model2"),
        ],
    )
    store = ContextStore(tmp_path / "context.sqlite3")
    store.ingest(adapter_for("dsh", host_id="h1"), [record])
    items = store.context_pack("STRASSE", project="/one", max_chars=10)
    assert len(items) == 1
    assert len(items[0]["content"]) == 10
    assert items[0]["content_truncated"] is True
    assert len(store.event(items[0]["event_id"])["content"]) == 1400
    assert store.context_pack("%_", project="/one")
    assert not store.context_pack("not%_")
    assert store.stats(since="2026-12-02T00:00:00Z", until="2026-12-03T00:00:00Z")["messages"] == 1
    assert len(store.stats(group_by="day")["groups"]) == 2
    assert len(store.stats(group_by="project")["groups"]) == 2


def test_session_catalog_groups_harnesses_searches_and_paginates_read_only(tmp_path):
    codex = tmp_path / "codex.jsonl"
    claude = tmp_path / "claude.jsonl"
    remote = tmp_path / "remote.jsonl"
    _write(codex, [_message("codex needle", session_id="shared-id"), _message("second turn", session_id="shared-id")])
    _write(claude, [_message("claude context", session_id="claude-id")])
    _write(remote, [_message("remote context", session_id="shared-id")])
    database = tmp_path / "context.sqlite3"
    store = ContextStore(database)
    store.ingest(adapter_for("dsh", host_id="laptop"), [codex])
    store.ingest(adapter_for("claude-code", host_id="laptop"), [claude])
    store.ingest(adapter_for("codex", host_id="server"), [remote])

    reader = ContextStore(database, read_only=True)
    first = reader.sessions(limit=1)
    assert first["total"] == 3
    assert first["next_offset"] == 1
    assert first["harness_counts"] == [
        {"harness": "claude-code", "sessions": 1},
        {"harness": "codex", "sessions": 1},
        {"harness": "dsh", "sessions": 1},
    ]
    assert first["items"][0]["harness"] == "claude-code"
    second = reader.sessions(limit=1, offset=first["next_offset"])
    assert second["items"][0]["host_id"] == "server"
    matching = reader.sessions(query="needle")
    assert matching["total"] == 1
    assert matching["items"][0]["observations"] == 4
    assert matching["items"][0]["messages"] == 2

    events = reader.session_events(harness="dsh", host_id="laptop", session_id="shared-id", limit=2)
    assert events["total"] == 4
    assert [event["event_type"] for event in events["items"]] == ["source", "message"]
    assert events["next_offset"] == 2
    assert reader.session_events(harness="dsh", host_id="laptop", session_id="shared-id", limit=2, offset=2)["items"][
        0
    ]["content"]
    connection = reader._connect()
    try:
        with pytest.raises(sqlite3.OperationalError):
            connection.execute("CREATE TABLE forbidden_write(value TEXT)")
    finally:
        connection.close()


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -1, True])
def test_invalid_costs_are_rejected(value):
    with pytest.raises(ValueError):
        Usage(cost=value)


def test_memory_database_is_never_used_as_a_journal(tmp_path):
    database = tmp_path / "memory.sqlite3"
    with sqlite3.connect(database) as conn:
        conn.execute("CREATE TABLE memories(value TEXT)")
    with pytest.raises(ValueError, match="schema"):
        ContextStore(database)
    with sqlite3.connect(database) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall() == [("memories",)]


def test_cli_discovery_ingest_stats_and_missing_files(tmp_path, capsys):
    record = tmp_path / "projects" / "p" / "s.jsonl"
    _write(record, [_message()])
    db = str(tmp_path / "context.sqlite3")
    assert main(["discover", "--harness", "workbuddy", "--root", str(tmp_path)]) == 0
    assert len(json.loads(capsys.readouterr().out)["files"]) == 1
    assert main(["--db", db, "ingest", "--harness", "dsh", "--host-id", "h1", "--file", str(record)]) == 0
    assert json.loads(capsys.readouterr().out)["events_inserted"] == 2
    assert main(["stats", "--db", db, "--group-by", "host"]) == 0
    assert json.loads(capsys.readouterr().out)["groups"][0]["value"] == "h1"
    assert main(["ingest", "--db", db, "--harness", "dsh", "--host-id", "h1", "--file", "missing.jsonl"]) == 1
    assert "error" in json.loads(capsys.readouterr().err)
