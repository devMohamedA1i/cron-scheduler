"""CLI for sys-cron-scheduler."""

from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime

from . import __version__
from .core import Scheduler, next_run


def build_parser():
    p = argparse.ArgumentParser(prog="sys-cron-scheduler", description="Scheduler demo.")
    sub = p.add_subparsers(dest="command", required=True)
    nxt = sub.add_parser("next", help="next run of a cron expression")
    nxt.add_argument("expression")
    demo = sub.add_parser("demo", help="run interval jobs deterministically")
    for cmd in (nxt, demo):
        cmd.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


async def _demo():
    scheduler = Scheduler()
    log = []
    scheduler.add_interval("heartbeat", lambda: log.append("beat"), 60)
    start = datetime(2026, 1, 1, 0, 0, 0)
    await scheduler.tick(start)
    await scheduler.tick(start.replace(minute=1))
    await scheduler.drain()
    return {"log": log, "stats": scheduler.stats()}


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.command == "next":
        result = {"next": next_run(args.expression, datetime.now()).isoformat()}
    else:
        result = asyncio.run(_demo())
    print(json.dumps(result, indent=2) if args.json else result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
