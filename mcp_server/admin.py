"""Local operator CLI. Never start a second worker or run startup recovery."""

import argparse
import json
import os
import sqlite3
import sys
from time import time

from integrations.sp_http import SpHttpClient
from pricing.operations import TaskAdmin
from pricing.service import PricingService
from pricing.store import ExecutionStore

from .settings import load_settings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect and manage local pricing tasks")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("health", help="Check the background worker heartbeat")
    commands.add_parser("kafka-status", help="Read the last sanitized Kafka health snapshot")
    listing = commands.add_parser("list", help="List tasks for the configured client")
    listing.add_argument("kind", choices=("unknown", "unfinished", "failed", "isolated", "resolved"))
    listing.add_argument("--older-than", type=float, default=0, metavar="SECONDS")
    commands.add_parser("history", help="Show task events").add_argument("request_id")
    for action, description in (
        ("recheck", "Read the listing once and record verified evidence"),
        ("review", "Record an evidence reference and the verified decision"),
        ("resend", "Queue the saved result of one failed delivery"),
    ):
        command = commands.add_parser(action, help=description)
        command.add_argument("request_id")
        command.add_argument("--operator", required=True)
        if action == "review":
            command.add_argument("--decision", choices=("UNKNOWN", "CONFIRMED", "REJECTED"), required=True)
            command.add_argument("--evidence", required=True, help="Non-sensitive ticket or evidence identifier")
    args = parser.parse_args(argv)
    try:
        if args.action == "kafka-status":
            from mq.health import read_snapshot

            path = os.environ.get("MCP_DB_PATH", ".mcp_data/pricing.sqlite3").strip()
            snapshot = read_snapshot(path, time())
            print(json.dumps(snapshot, indent=2))
            return int(snapshot["state"] == "UNAVAILABLE")
        settings = load_settings(os.environ)
        if not settings.db_path.is_file():
            raise ValueError("Check MCP_DB_PATH: existing database required")
        service = PricingService(SpHttpClient(settings.sp_base_url, settings.sp_api_key), ExecutionStore(settings.db_path))
        admin = TaskAdmin(service, settings.access, can_resend=settings.callback_url is not None)
        if args.action == "health":
            result = admin.health()
        elif args.action == "list":
            result = admin.tasks(args.kind, older_than=args.older_than)
        elif args.action == "history":
            result = admin.history(args.request_id)
        elif args.action == "recheck":
            result = admin.recheck(args.request_id, args.operator)
        elif args.action == "review":
            admin.review(args.request_id, args.operator, args.decision, args.evidence)
            result = {"request_id": args.request_id, "review": args.decision}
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
    return int(args.action == "health" and not result["healthy"])


if __name__ == "__main__":
    raise SystemExit(main())
