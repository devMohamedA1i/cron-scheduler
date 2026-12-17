import json
from datetime import datetime

from sys_cron_scheduler import Scheduler, next_run, parse_cron
from sys_cron_scheduler.cli import main


def test_cron_parsing_and_next_run():
    parsed = parse_cron("*/15 9-17 * * 1-5")
    assert parsed["minute"] == {0, 15, 30, 45}
    assert next_run("0 9 * * *", datetime(2026, 1, 1, 8, 59)) == datetime(2026, 1, 1, 9, 0)
    assert next_run("0 9 * * *", datetime(2026, 1, 1, 9, 0)) == datetime(2026, 1, 2, 9, 0)


def test_interval_scheduler_and_overlap():
    import asyncio

    calls = []

    async def run():
        scheduler = Scheduler()
        scheduler.add_interval("job", lambda: calls.append(1), 60)
        start = datetime(2026, 1, 1, 0, 0, 0)
        await scheduler.tick(start)
        await scheduler.tick(datetime(2026, 1, 1, 0, 1, 0))
        await scheduler.drain()
        return scheduler.stats()["job"]["runs"]

    assert asyncio.run(run()) == 1
    assert calls == [1]


def test_cli(capsys):
    assert main(["demo", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["log"] == ["beat"]
