"""In-process cron/interval job scheduler with overlap guards and misfires."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta

_FIELDS = [
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day_of_month", 1, 31),
    ("month", 1, 12),
    ("day_of_week", 0, 6),
]


def _parse_field(text, low, high):
    values = set()
    for part in str(text).split(","):
        part = part.strip()
        if "/" in part:
            base, step_text = part.split("/", 1)
            step = int(step_text)
        else:
            base, step = part, 1
        if base == "*":
            start, end = low, high
        elif "-" in base:
            a, b = base.split("-", 1)
            start, end = int(a), int(b)
        else:
            start = end = int(base)
        if start < low or end > high or start > end:
            raise ValueError(f"cron field out of range: {part}")
        values.update(range(start, end + 1, step))
    return values


def parse_cron(expression):
    parts = str(expression).strip().split()
    if len(parts) != 5:
        raise ValueError("cron expression needs 5 fields: minute hour dom month dow")
    parsed = {}
    for (name, low, high), text in zip(_FIELDS, parts, strict=True):
        parsed[name] = _parse_field(text, low, high)
    return parsed


def cron_matches(parsed, moment):
    dow = (moment.weekday() + 1) % 7  # cron: Sunday=0
    return (
        moment.minute in parsed["minute"]
        and moment.hour in parsed["hour"]
        and moment.day in parsed["day_of_month"]
        and moment.month in parsed["month"]
        and dow in parsed["day_of_week"]
    )


def next_run(expression, after):
    parsed = parse_cron(expression) if isinstance(expression, str) else expression
    candidate = after.replace(second=0, microsecond=0) + timedelta(minutes=1)
    for _ in range(60 * 24 * 366 * 2):
        if cron_matches(parsed, candidate):
            return candidate
        candidate += timedelta(minutes=1)
    raise ValueError("no run within two years")


class Job:
    def __init__(
        self, name, func, cron=None, interval_seconds=None, misfire_policy="skip", max_overlap=1
    ):
        if (cron is None) == (interval_seconds is None):
            raise ValueError("exactly one of cron or interval_seconds is required")
        self.name = str(name)
        self.func = func
        self.cron = cron
        self.interval_seconds = interval_seconds
        self.misfire_policy = misfire_policy
        self.max_overlap = int(max_overlap)
        self.runs = 0
        self.skips = 0
        self.misfires = 0
        self.last_run = None
        self._running = 0
        self.next_due = None

    def due_at(self, now):
        if self.interval_seconds is not None:
            if self.next_due is None:
                return now
            return now >= self.next_due
        return cron_matches(parse_cron(self.cron), now)


class Scheduler:
    def __init__(self):
        self.jobs = {}
        self._tasks = set()

    def add_job(self, job):
        self.jobs[job.name] = job
        return job

    def add_interval(self, name, func, seconds, **kwargs):
        return self.add_job(Job(name, func, interval_seconds=float(seconds), **kwargs))

    def add_cron(self, name, func, expression, **kwargs):
        parse_cron(expression)  # validate eagerly
        return self.add_job(Job(name, func, cron=expression, **kwargs))

    async def _run_job(self, job):
        if job._running >= job.max_overlap:
            job.skips += 1
            return
        job._running += 1
        try:
            result = job.func()
            if asyncio.iscoroutine(result):
                await result
            job.runs += 1
            job.last_run = time.time()
        finally:
            job._running -= 1

    async def tick(self, now=None):
        moment = now or datetime.now()
        started = []
        for job in self.jobs.values():
            if job.interval_seconds is not None:
                if job.next_due is None:
                    job.next_due = moment + timedelta(seconds=job.interval_seconds)
                    continue
                if moment >= job.next_due:
                    lag = (moment - job.next_due).total_seconds()
                    if lag > job.interval_seconds:
                        job.misfires += 1
                        if job.misfire_policy == "skip":
                            job.next_due = moment + timedelta(seconds=job.interval_seconds)
                            continue
                    job.next_due = moment + timedelta(seconds=job.interval_seconds)
                    task = asyncio.create_task(self._run_job(job))
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
                    started.append(job.name)
            elif cron_matches(parse_cron(job.cron), moment):
                task = asyncio.create_task(self._run_job(job))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
                started.append(job.name)
        return started

    async def drain(self):
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    def stats(self):
        return {
            name: {"runs": j.runs, "skips": j.skips, "misfires": j.misfires, "last_run": j.last_run}
            for name, j in self.jobs.items()
        }
