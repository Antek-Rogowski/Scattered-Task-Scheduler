"""Dashboard webowy: tylko czyta katalog współdzielony i pozwala dodawać zadania.

Dashboard nie jest „serwerem centralnym”. Klaster działa bez niego, a on
sam jest tylko kolejnym obserwatorem tego samego katalogu.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import re
import threading
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from scheduler.client import demo_job, submit_job
from scheduler.cluster import ClusterView
from scheduler.executor import read_tail
from scheduler.models import Job
from scheduler.storage import SharedDir

STATIC_DIR = Path(__file__).parent / "static"
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,120}$")


class JobRequest(BaseModel):
    command: str = Field(min_length=1, max_length=10_000)
    priority: int = Field(default=5, ge=0, le=10)
    timeout: float = Field(default=300, gt=0, le=24 * 3600)
    max_retries: int = Field(default=2, ge=0, le=20)
    name: str | None = Field(default=None, max_length=60)
    count: int = Field(default=1, ge=1, le=100)


class SnapshotCache:
    """Jeden snapshot na ``ttl`` sekund niezależnie od liczby otwartych kart."""

    def __init__(self, view: ClusterView, ttl: float = 0.8) -> None:
        self.view = view
        self.ttl = ttl
        self._lock = threading.Lock()
        self._value: dict[str, Any] | None = None
        self._taken = 0.0

    def get(self) -> dict[str, Any]:
        with self._lock:
            if self._value is None or time.monotonic() - self._taken > self.ttl:
                self._value = self.view.snapshot()
                self._taken = time.monotonic()
            return self._value


def create_app(shared_dir: Path) -> FastAPI:
    shared = SharedDir(shared_dir).ensure()
    view = ClusterView(
        shared,
        node_timeout=float(os.environ.get("SCHED_NODE_TIMEOUT", "10")),
        aging_per_minute=float(os.environ.get("SCHED_AGING_PER_MINUTE", "1")),
    )
    cache = SnapshotCache(view)
    rng = random.Random()

    app = FastAPI(title="Scattered Scheduler", version="1.0.0", docs_url="/api/docs")
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    @app.get("/", include_in_schema=False)
    def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/api/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/state")
    async def state() -> dict[str, Any]:
        return await asyncio.to_thread(cache.get)

    @app.get("/api/stream")
    async def stream() -> StreamingResponse:
        """Server-Sent Events: nowy stan klastra co sekundę."""

        async def events() -> AsyncIterator[str]:
            while True:
                snapshot = await asyncio.to_thread(cache.get)
                yield f"data: {json.dumps(snapshot)}\n\n"
                await asyncio.sleep(1.0)

        return StreamingResponse(
            events(), media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.post("/api/jobs", status_code=201)
    def create_jobs(request: JobRequest) -> dict[str, list[str]]:
        job = Job(command=request.command, priority=request.priority, timeout=request.timeout,
                  max_retries=request.max_retries, name=request.name)
        ids = [submit_job(shared, job, request.name) for _ in range(request.count)]
        return {"job_ids": ids}

    @app.post("/api/demo", status_code=201)
    def demo(count: int = Query(default=10, ge=1, le=100)) -> dict[str, list[str]]:
        ids = []
        for _ in range(count):
            name, job = demo_job(rng)
            ids.append(submit_job(shared, job, name))
        return {"job_ids": ids}

    @app.get("/api/jobs/{job_id}/log", response_class=PlainTextResponse)
    def job_log(job_id: str) -> str:
        if not _JOB_ID_RE.match(job_id):
            raise HTTPException(400, "niepoprawny identyfikator")
        path = shared.log_path(job_id)
        if not path.resolve().is_relative_to(shared.logs.resolve()) or not path.exists():
            raise HTTPException(404, "brak logu (zadanie jeszcze nie wystartowało?)")
        return read_tail(path, 20_000)

    return app
