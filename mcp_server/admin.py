"""Local operator CLI. Never start a second worker or run startup recovery."""

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path
from time import time

from integrations.sp_http import SpHttpClient
from pricing.control_store import ControlStore
from pricing.notice_admin import NoticeAdmin
from pricing.notice_store import NoticeStore
from pricing.operations import TaskAdmin
from pricing.service import PricingService
from pricing.store import ExecutionStore

from .settings import load_settings


NOTICE_ACTIONS = ("exception-status", "exception-history", "exception-failed", "exception-resend")


def _notice_command(args: argparse.Namespace) -> dict | list:
    path = Path(os.environ.get("MCP_DB_PATH", ".mcp_data/pricing.sqlite3").strip())
    if not path.is_file():
        raise ValueError("Check MCP_DB_PATH: existing database required")
    source = os.environ.get("NOTICE_SOURCE_ID", os.environ.get("KAFKA_SOURCE_ID", "")).strip()
    admin = NoticeAdmin(NoticeStore(path), source)
    if args.action == "exception-failed":
        return admin.failed()
    if args.action == "exception-status":
        return admin.status(args.event_id)
    if args.action == "exception-history":
        return admin.history(args.event_id)
    admin.resend(args.event_id, args.operator)
    return {"event_id": args.event_id, "action": "RESEND_PENDING"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect and manage local pricing tasks")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("health", help="Check the background worker heartbeat")
    commands.add_parser("kafka-status", help="Read the last sanitized Kafka health snapshot")
    listing = commands.add_parser("list", help="List tasks for the configured client")
    listing.add_argument("kind", choices=("unknown", "unfinished", "failed", "isolated", "resolved", "cancelled"))
    listing.add_argument("--older-than", type=float, default=0, metavar="SECONDS")
    commands.add_parser("history", help="Show task events").add_argument("request_id")
    cancel = commands.add_parser("cancel", help="Cancel unsubmitted tasks")
    cancel.add_argument("request_ids", nargs="+")
    cancel.add_argument("--operator", required=True)
    cancel.add_argument("--reason", required=True)
    for action in ("pause", "resume"):
        commands.add_parser(action, help=f"{action.capitalize()} automatic MQ submissions").add_argument(
            "--operator", required=True,
        )
    for action, description in (
        ("recheck", "Read the listing once and record verified evidence"),
        ("review", "Record an evidence reference and the verified decision"),
        ("resend", "Queue the saved result of one failed delivery"),
        ("release", "Release the listing of a manually checked UNKNOWN task"),
    ):
        command = commands.add_parser(action, help=description)
        command.add_argument("request_id")
        command.add_argument("--operator", required=True)
        if action == "release":
            command.add_argument("--evidence", required=True, help="Non-sensitive ticket or evidence identifier")
        if action == "review":
            command.add_argument("--decision", choices=("UNKNOWN", "CONFIRMED", "REJECTED"), required=True)
            command.add_argument("--evidence", required=True, help="Non-sensitive ticket or evidence identifier")
    for action in NOTICE_ACTIONS:
        command = commands.add_parser(action)
        if action != "exception-failed":
            command.add_argument("event_id")
        if action == "exception-resend":
            command.add_argument("--operator", required=True)
    args = parser.parse_args(argv)
    try:
        if args.action in NOTICE_ACTIONS:
            print(json.dumps(_notice_command(args), ensure_ascii=False, indent=2))
            return 0
        if args.action == "kafka-status":
            from mq.health import read_snapshot

            path = os.environ.get("MCP_DB_PATH", ".mcp_data/pricing.sqlite3").strip()
            snapshot = read_snapshot(path, time())
            print(json.dumps(snapshot, indent=2))
            return int(snapshot["state"] == "UNAVAILABLE")
        settings = load_settings(os.environ)
        if not settings.db_path.is_file():
            raise ValueError("Check MCP_DB_PATH: existing database required")
        if args.action in {"pause", "resume"}:
            if not settings.access.can_write:
                raise PermissionError("Write permission required")
            paused = args.action == "pause"
            epoch = ControlStore(settings.db_path).set_paused(paused, args.operator)
            print(json.dumps({"manual_paused": paused, "pause_epoch": epoch}))
            return 0
        service = PricingService(SpHttpClient(settings.sp_base_url, settings.sp_api_key), ExecutionStore(settings.db_path))
        admin = TaskAdmin(service, settings.access, can_resend=settings.callback_url is not None,
                          notice_source=settings.notice_source_id)
        if args.action == "health":
            result = admin.health()
        elif args.action == "cancel":
            result = admin.cancel(args.request_ids, args.operator, args.reason)
        elif args.action == "list":
            result = admin.tasks(args.kind, older_than=args.older_than)
        elif args.action == "history":
            result = admin.history(args.request_id)
        elif args.action == "recheck":
            result = admin.recheck(args.request_id, args.operator)
        elif args.action == "review":
            admin.review(args.request_id, args.operator, args.decision, args.evidence)
            result = {"request_id": args.request_id, "review": args.decision}
        elif args.action == "release":
            admin.release(args.request_id, args.operator, args.evidence)
            result = {"request_id": args.request_id, "listing": "RELEASED"}
        else:
            admin.resend(args.request_id, args.operator)
            result = {"request_id": args.request_id, "delivery_status": "RESEND_PENDING"}
    except (ValueError, PermissionError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except (sqlite3.Error, TypeError, KeyError, RuntimeError) as exc:
        print(f"Operation failed ({type(exc).__name__})", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if args.action == "cancel":
        return int(any(row["operation_result"] not in {"CANCELLED", "ALREADY_CANCELLED"} for row in result))
    return int(args.action == "health" and not result["healthy"])


if __name__ == "__main__":
    raise SystemExit(main())
