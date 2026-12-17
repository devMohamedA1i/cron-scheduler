# sys-cron-scheduler

In-process async cron and interval job scheduler with overlap guards (max concurrent runs) and misfire policies. Written in Python for systems utilities, schedulers, and process management, it runs locally and its test suite is fully testable offline.

## Problem

Background jobs inside a process need cron semantics without a daemon. This scheduler parses 5-field cron, ticks interval jobs, skips overlapping runs beyond a cap, and handles late ticks per policy.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Demo scheduling:

```bash
sys-cron-scheduler demo --json
```

3. Next cron fire time:

```bash
sys-cron-scheduler next "*/15 9-17 * * 1-5" --json
```

## Architecture

`Scheduler` holds `Job`s; `tick(now)` fires due cron matches and elapsed intervals as tasks. Overlap beyond `max_overlap` counts skips; lag beyond one interval counts misfires (`skip` drops, `run_once` runs).

## Usage

```python
from sys_cron_scheduler import Scheduler

scheduler = Scheduler()
scheduler.add_cron("report", send_report, "0 9 * * 1-5")
await scheduler.tick()
```

CLI commands: `next EXPRESSION` and `demo`, each with `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).
