from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from scheduler.client import submit_job
from scheduler.config import Settings
from scheduler.job_queue import INVALID_PRIORITY, JobSelector, effective_priority
from scheduler.models import Job
from scheduler.storage import SharedDir

# ------------------------------------------------------------------ modele


def test_job_defaults_and_strip() -> None:
    job = Job(command="  echo hi  ")
    assert job.command == "echo hi"
    assert job.priority == 5
    assert job.created_at.tzinfo is not None


@pytest.mark.parametrize("payload", [
    {"command": ""}, {"command": "   "}, {"command": "x", "priority": 11},
    {"command": "x", "priority": -1}, {"command": "x", "timeout": 0}, {},
])
def test_job_validation_rejects(payload: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Job.model_validate(payload)


def test_naive_created_at_is_utc() -> None:
    job = Job.model_validate({"command": "x", "created_at": "2026-01-01T10:00:00"})
    assert job.created_at == datetime(2026, 1, 1, 10, tzinfo=UTC)


def test_settings_reject_unsafe_timeouts(tmp_path: object) -> None:
    with pytest.raises(ValueError, match="node_timeout"):
        Settings(heartbeat_interval=5, node_timeout=8)


def test_node_id_has_no_double_underscore() -> None:
    settings = Settings(node_name="my__host.local")
    assert "__" not in settings.node_id and "_" not in settings.node_id


# ------------------------------------------------------------------ kolejka


def test_effective_priority_aging() -> None:
    now = datetime.now(UTC)
    assert effective_priority(3, now - timedelta(minutes=4), now, 1.0) == pytest.approx(7)
    assert effective_priority(3, now + timedelta(minutes=4), now, 1.0) == 3  # zegar producenta „z przyszłości”


def test_selector_orders_by_priority(shared: SharedDir) -> None:
    ids = {p: submit_job(shared, Job(command="x", priority=p), f"p{p}") for p in (2, 9, 5)}
    order = [c.entry.job_id for c in JobSelector(shared, 0.0).ordered()]
    assert order == [ids[9], ids[5], ids[2]]


def test_selector_aging_beats_priority(shared: SharedDir) -> None:
    old = Job(command="x", priority=1, created_at=datetime.now(UTC) - timedelta(minutes=30))
    old_id = submit_job(shared, old, "old")
    submit_job(shared, Job(command="x", priority=10), "new")
    first = JobSelector(shared, aging_per_minute=1.0).ordered()[0]
    assert first.entry.job_id == old_id


def test_selector_invalid_files_get_top_priority(shared: SharedDir) -> None:
    submit_job(shared, Job(command="x", priority=9), "ok")
    (shared.queue / "broken.job").write_text("{not json")
    first = JobSelector(shared, 0.0).ordered()[0]
    assert first.entry.job_id == "broken"
    assert first.meta.priority == INVALID_PRIORITY and not first.meta.valid


def test_selector_cache_is_pruned(shared: SharedDir) -> None:
    job_id = submit_job(shared, Job(command="x"), "a")
    selector = JobSelector(shared, 0.0)
    selector.ordered()
    assert len(selector._cache) == 1
    (shared.queue / f"{job_id}.job").unlink()
    selector.ordered()
    assert selector._cache == {}


def test_candidates_shuffle_only_head(shared: SharedDir) -> None:
    for p in range(10, 0, -1):
        submit_job(shared, Job(command="x", priority=p), f"p{p}")
    selector = JobSelector(shared, 0.0, top_k=3, rng=random.Random(1))
    ordered = [c.entry.job_id for c in selector.ordered()]
    for _ in range(5):
        cand = [e.job_id for e in selector.candidates()]
        assert set(cand[:3]) == set(ordered[:3])
        assert cand[3:] == ordered[3:]
