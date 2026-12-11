"""Widok całego klastra zbudowany wyłącznie z zawartości katalogu współdzielonego.

Używają go dashboard webowy, ``scheduler status`` i ``scheduler monitor``.
Obserwator niczego nie zmienia, tylko czyta.
"""

from __future__ import annotations

import json
import os
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from scheduler.heartbeat import PeerHealth, PeerMonitor
from scheduler.job_queue import JobSelector
from scheduler.models import Event, Heartbeat, JobResult
from scheduler.storage import SharedDir

RECENT_DEAD_WINDOW = 600  # ile sekund pokazujemy martwe węzły na dashboardzie
EVENT_TAIL_BYTES = 24_000


def _tail_lines(path: Path, max_bytes: int) -> list[str]:
    try:
        with open(path, "rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - max_bytes))
            data = handle.read().decode("utf-8", errors="replace")
    except OSError:
        return []
    lines = data.splitlines()
    return lines[1:] if size > max_bytes else lines  # pierwsza linia może być ucięta


class ClusterView:
    def __init__(self, shared: SharedDir, node_timeout: float = 10.0, aging_per_minute: float = 1.0):
        self.shared = shared
        self.monitor = PeerMonitor(shared, node_timeout)
        self.selector = JobSelector(shared, aging_per_minute, top_k=1)
        self._results: dict[Path, tuple[float, JobResult | None]] = {}
        self._jobs: dict[str, dict[str, Any]] = {}

    # ---------------------------------------------------------------- części

    def _load_results(self, directory: Path) -> list[JobResult]:
        """Wyniki są niezmienne, więc każdy plik parsujemy tylko raz (cache po mtime)."""
        results = []
        for path in self.shared.list_json(directory):
            try:
                mtime = path.stat().st_mtime
            except OSError:
                continue
            cached = self._results.get(path)
            if cached is None or cached[0] != mtime:
                try:
                    parsed: JobResult | None = JobResult.model_validate_json(path.read_bytes())
                except (OSError, ValidationError, ValueError):
                    parsed = None
                cached = (mtime, parsed)
                self._results[path] = cached
            if cached[1] is not None:
                results.append(cached[1])
        return results

    def _job_info(self, path: Path) -> dict[str, Any]:
        info = self._jobs.get(path.name)
        if info is None:
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                info = {
                    "command": str(raw.get("command", "")), "priority": int(raw.get("priority", 5)),
                    "attempt": int(raw.get("failures", 0)) + 1,
                }
            except (OSError, ValueError, TypeError, AttributeError):
                return {"command": "?", "priority": 0, "attempt": 1}
            self._jobs[path.name] = info
        return info

    def _recent_dead(self, alive_ids: set[str]) -> list[dict[str, Any]]:
        result = []
        now = time.time()
        for path in self.shared.list_json(self.shared.dead_nodes):
            try:
                if now - path.stat().st_mtime > RECENT_DEAD_WINDOW:
                    continue
                hb = Heartbeat.model_validate_json(path.read_bytes())
            except (OSError, ValidationError, ValueError):
                continue
            if hb.node_id in alive_ids:
                continue
            health = PeerHealth.STOPPED if hb.state == "stopped" else PeerHealth.DEAD
            result.append(self._node_dict(hb, health, None))
        return result

    @staticmethod
    def _node_dict(hb: Heartbeat, health: PeerHealth, silence: float | None) -> dict[str, Any]:
        return {
            "node_id": hb.node_id, "host": hb.host, "pid": hb.pid, "seq": hb.seq,
            "state": hb.state.value, "health": health.value,
            "silence": None if silence is None else round(silence, 1),
            "slots": hb.slots, "running": [r.model_dump(mode="json") for r in hb.running],
            "jobs_done": hb.jobs_done, "jobs_failed": hb.jobs_failed, "takeovers": hb.takeovers,
            "started_at": hb.started_at.isoformat(),
        }

    @staticmethod
    def _result_dict(r: JobResult) -> dict[str, Any]:
        return {
            "job_id": r.job_id, "status": r.status.value, "attempt": r.attempt,
            "node_id": r.node_id, "exit_code": r.exit_code, "duration": r.duration,
            "finished_at": r.finished_at.isoformat(), "error": r.error,
            "command": r.job.command if r.job else "",
            "priority": r.job.priority if r.job else None,
        }

    def _events(self, limit: int) -> list[dict[str, Any]]:
        events: list[Event] = []
        try:
            with os.scandir(self.shared.events) as it:
                files = [Path(e.path) for e in it if e.name.endswith(".jsonl")]
        except FileNotFoundError:
            files = []
        horizon = time.time() - 3600
        for path in files:
            try:
                if path.stat().st_mtime < horizon:
                    continue
            except OSError:
                continue
            for line in _tail_lines(path, EVENT_TAIL_BYTES):
                try:
                    events.append(Event.model_validate_json(line))
                except (ValidationError, ValueError):
                    continue
        events.sort(key=lambda e: e.ts, reverse=True)
        return [e.model_dump(mode="json") for e in events[:limit]]

    @staticmethod
    def _throughput(results: list[JobResult], minutes: int = 15) -> dict[str, list[Any]]:
        now = datetime.now(UTC).replace(second=0, microsecond=0)
        buckets = [now - timedelta(minutes=i) for i in range(minutes - 1, -1, -1)]
        done: Counter[datetime] = Counter()
        failed: Counter[datetime] = Counter()
        oldest = buckets[0]
        for result in results:
            minute = result.finished_at.astimezone(UTC).replace(second=0, microsecond=0)
            if minute < oldest:
                continue
            (done if result.status == "done" else failed)[minute] += 1
        return {
            "labels": [b.strftime("%H:%M") for b in buckets],
            "done": [done[b] for b in buckets],
            "failed": [failed[b] for b in buckets],
        }

    # ---------------------------------------------------------------- całość

    def snapshot(self, recent_limit: int = 30, events_limit: int = 60) -> dict[str, Any]:
        statuses = self.monitor.refresh()
        nodes = [
            self._node_dict(s.heartbeat, s.health, s.silence)
            for s in statuses.values() if s.heartbeat is not None
        ]
        nodes.sort(key=lambda n: n["node_id"])
        nodes += self._recent_dead({n["node_id"] for n in nodes})

        queue = [
            {
                "job_id": c.entry.job_id, "gen": c.entry.gen, "attempt": c.meta.failures + 1,
                "priority": c.meta.priority,
                "score": round(c.score, 2), "command": c.meta.command,
                "created_at": c.meta.created_at.isoformat(), "valid": c.meta.valid,
            }
            for c in self.selector.ordered()
        ]

        started = {(r["job_id"], r["gen"]): r["started_at"] for n in nodes for r in n["running"]}
        running = []
        for entry in self.shared.list_running():
            info = self._job_info(entry.path)
            running.append({
                "job_id": entry.job_id, "gen": entry.gen, "attempt": info["attempt"],
                "node_id": entry.node_id, "command": info["command"], "priority": info["priority"],
                "started_at": started.get((entry.job_id, entry.gen)),
                "orphaned": self.monitor.is_dead(entry.node_id),
            })
        live_names = {e.path.name for e in self.shared.list_running()}
        for stale in self._jobs.keys() - live_names:
            del self._jobs[stale]

        done = self._load_results(self.shared.done)
        failed = self._load_results(self.shared.failed)
        finished = sorted(done + failed, key=lambda r: r.finished_at, reverse=True)
        failed_sorted = sorted(failed, key=lambda r: r.finished_at, reverse=True)

        alive = sum(1 for n in nodes if n["health"] in ("alive", "suspect"))
        return {
            "generated_at": datetime.now(UTC).isoformat(),
            "shared_dir": str(self.shared.root),
            "totals": {
                "nodes_alive": alive, "queued": len(queue), "running": len(running),
                "done": len(done), "failed": len(failed),
                "takeovers": sum(n["takeovers"] for n in nodes),
            },
            "nodes": nodes,
            "queue": queue,
            "running": running,
            "recent": [self._result_dict(r) for r in finished[:recent_limit]],
            "recent_failed": [self._result_dict(r) for r in failed_sorted[:recent_limit]],
            "throughput": self._throughput(finished),
            "events": self._events(events_limit),
        }
