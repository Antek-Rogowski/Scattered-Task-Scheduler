"""Zgłaszanie zadań do kolejki (CLI, dashboard, generator demo)."""

from __future__ import annotations

import random
import secrets
from datetime import UTC, datetime
from pathlib import Path

from scheduler.models import Job
from scheduler.storage import SharedDir, queue_name, sanitize_job_id


def new_job_id(name: str | None = None) -> str:
    stamp = datetime.now(UTC).strftime("%H%M%S")
    return f"{sanitize_job_id(name or 'job')[:40]}-{stamp}-{secrets.token_hex(2)}"


def submit_job(shared: SharedDir, job: Job, name: str | None = None) -> str:
    """Atomowo umieszcza zadanie w ``queue/``.

    Plik powstaje najpierw jako ukryty ``.tmp`` (węzły go ignorują), a potem
    jest podmieniany jednym ``rename``, więc nikt nie przeczyta połowy JSON-a.
    """
    job_id = new_job_id(name or job.name)
    shared.atomic_write(shared.queue / queue_name(job_id, 1), job.model_dump_json(indent=2))
    return job_id


def submit_file(shared: SharedDir, path: Path) -> str:
    """Waliduje i zgłasza istniejący plik ``.job`` (oryginał zostaje na miejscu)."""
    job = Job.model_validate_json(path.read_bytes())
    return submit_job(shared, job, path.stem)


# Komendy demo działają i w /bin/sh (Docker), i w cmd.exe (Windows).
_DEMO_TASKS = [
    ("render", "python -c \"import time,random; time.sleep(random.uniform(2,6)); print('frame ok')\""),
    ("etl", "python -c \"import time; [print('batch', i, flush=True) or time.sleep(0.7) "
            "for i in range(6)]\""),
    ("backup", "python -c \"import time; time.sleep(3); print('backup done')\""),
    ("report", "python -c \"import time,random; time.sleep(random.uniform(1,3)); print('report.pdf')\""),
    ("hash", "python -c \"import hashlib; print(hashlib.sha256(b'x'*10**7).hexdigest())\""),
    ("thumbnail", "python -c \"import time; time.sleep(1.5); print('thumb.png')\""),
]
_FLAKY_TASK = (
    "flaky",
    "python -c \"import random,sys,time; time.sleep(2); ok=random.random()<0.5; "
    "print('ok' if ok else 'boom'); sys.exit(0 if ok else 1)\"",
)
_LONG_TASK = (
    "train-model",
    "python -c \"import time; [print('epoch', i, flush=True) or time.sleep(1) for i in range(15)]\"",
)


def demo_job(rng: random.Random, fail_ratio: float = 0.1) -> tuple[str, Job]:
    roll = rng.random()
    if roll < fail_ratio:
        name, command = _FLAKY_TASK
    elif roll < fail_ratio + 0.08:
        name, command = _LONG_TASK
    else:
        name, command = rng.choice(_DEMO_TASKS)
    priority = rng.choices(range(11), weights=[3, 3, 4, 5, 6, 8, 6, 5, 4, 2, 1])[0]
    return name, Job(command=command, priority=priority, timeout=60, max_retries=2, name=name)
