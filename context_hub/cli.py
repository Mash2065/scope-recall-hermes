"""Local history collection, portable aggregation and evidence retrieval."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from .adapters import ADAPTERS, adapter_for
from .store import GROUPS, ContextStore


def _filters(command: argparse.ArgumentParser) -> None:
    for name in ("harness", "host-id", "project", "model", "session-id", "since", "until"):
        command.add_argument("--" + name)


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="scope-recall context")
    root.add_argument("--db", type=Path, help="separate context journal database")
    commands = root.add_subparsers(dest="action", required=True)
    discover = commands.add_parser("discover", help="list available JSONL files without reading their content")
    discover.add_argument("--harness", required=True, choices=tuple(ADAPTERS))
    discover.add_argument("--root", required=True, type=Path)
    ingest = commands.add_parser("ingest", help="incrementally import native history or dsh JSONL exports")
    ingest.add_argument("--harness", required=True, choices=tuple(ADAPTERS))
    ingest.add_argument("--root", type=Path)
    ingest.add_argument("--file", type=Path, action="append", default=[])
    ingest.add_argument("--host-id", required=True, help="stable unique host identity, preserved during exchange")
    stats = commands.add_parser("stats", help="reported usage, text estimates and coverage")
    stats.add_argument("--group-by", choices=tuple(GROUPS), default="harness")
    pack = commands.add_parser("pack", help="find history excerpts with source evidence")
    pack.add_argument("query")
    pack.add_argument("--limit", type=int, default=12)
    pack.add_argument("--max-chars", type=int, default=12000)
    pack.add_argument("--include-source", action="store_true", help="also search full raw host records")
    get = commands.add_parser("get", help="retrieve an unabridged event, including source records")
    get.add_argument("event_id")
    export = commands.add_parser("export", help="write portable JSONL for aggregation on another host")
    export.add_argument("--output", type=Path, required=True)
    load = commands.add_parser("import", help="merge an exported event file idempotently")
    load.add_argument("--file", type=Path, required=True)
    for command in (stats, pack, export):
        _filters(command)
    for command in (discover, ingest, stats, pack, get, export, load):
        command.add_argument("--db", dest="sub_db", type=Path, default=argparse.SUPPRESS)
    return root


def _run(args: argparse.Namespace, cli: argparse.ArgumentParser) -> dict:
    if args.action == "discover":
        if not args.root.is_dir():
            cli.error("--root must be an existing directory")
        adapter = adapter_for(args.harness, host_id="discovery")
        return {"harness": args.harness, "files": [str(path) for path in adapter.discover(args.root)]}
    db = getattr(args, "sub_db", None) or args.db
    if not db:
        cli.error("--db is required")
    if args.action == "ingest" and not (args.file or args.root):
        cli.error("ingest requires --file or --root")
    store = ContextStore(db)
    filters = {
        key: getattr(args, key, None)
        for key in ("harness", "host_id", "project", "model", "session_id", "since", "until")
    }
    if args.action == "ingest":
        adapter = adapter_for(args.harness, host_id=args.host_id)
        if args.root and not args.root.is_dir():
            cli.error("--root must be an existing directory")
        paths = tuple(args.file) + (adapter.discover(args.root) if args.root else ())
        return {"harness": args.harness, **store.ingest(adapter, paths)}
    if args.action == "stats":
        return store.stats(group_by=args.group_by, **filters)
    if args.action == "pack":
        return {
            "query": args.query,
            "untrusted_history": True,
            "items": store.context_pack(
                args.query, limit=args.limit, max_chars=args.max_chars, include_source=args.include_source, **filters
            ),
        }
    if args.action == "get":
        item = store.event(args.event_id)
        if item is None:
            raise ValueError("event not found")
        return {"event": item}
    if args.action == "export":
        return {"events_exported": store.export_events(args.output, **filters), "output": str(args.output)}
    return {"events_inserted": store.import_events(args.file)}


def main(argv: list[str] | None = None) -> int:
    cli = parser()
    args = cli.parse_args(argv)
    try:
        result = _run(args, cli)
    except (OSError, ValueError, TypeError, KeyError, sqlite3.Error) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=True), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=True, sort_keys=True, indent=2, allow_nan=False))
    return 0
