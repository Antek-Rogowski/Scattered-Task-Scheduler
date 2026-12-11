"""Modele danych zapisywane w katalogu współdzielonym (JSON)."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


def utc_now() -> datetime:
    return datetime.now(UTC)


class Job(BaseModel):
    """Zawartość pliku ``.job``: co uruchomić i jak ważne to jest."""

    model_config = ConfigDict(extra="ignore")

    command: str = Field(min_length=1, max_length=10_000)
    priority: int = Field(default=5, ge=0, le=10)
    timeout: float = Field(default=300.0, gt=0, le=24 * 3600)
    max_retries: int = Field(default=2, ge=0, le=20)
    failures: int = Field(default=0, ge=0)  # ile wykonań już się nie powiodło (ustawia scheduler)
    env: dict[str, str] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    name: str | None = None

    @property
    def attempt(self) -> int:
        """Numer bieżącego wykonania (1 = pierwsze)."""
        return self.failures + 1

    @property
    def max_attempts(self) -> int:
        return self.max_retries + 1

    @property
    def can_retry(self) -> bool:
        return self.failures + 1 <= self.max_retries

    @field_validator("command")
    @classmethod
    def _strip_command(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("komenda nie może być pusta")
        return value

    @field_validator("created_at")
    @classmethod
    def _ensure_tz(cls, value: datetime) -> datetime:
        # Daty bez strefy traktujemy jako UTC, żeby porównania były spójne.
        return value if value.tzinfo else value.replace(tzinfo=UTC)


class JobStatus(StrEnum):
    DONE = "done"
    FAILED = "failed"
    INVALID = "invalid"


class JobResult(BaseModel):
    """Raport z wykonania zadania zapisywany w ``done/`` lub ``failed/``."""

    job_id: str
    status: JobStatus
    attempt: int  # numer wykonania (1 = pierwsze)
    generation: int = 1  # ile razy zadanie przechodziło przez kolejkę
    node_id: str | None = None
    exit_code: int | None = None
    started_at: datetime | None = None
    finished_at: datetime = Field(default_factory=utc_now)
    duration: float | None = None
    error: str | None = None
    job: Job | None = None
    output_tail: str = ""


class NodeState(StrEnum):
    STARTING = "starting"
    IDLE = "idle"
    BUSY = "busy"
    DRAINING = "draining"
    STOPPED = "stopped"


class RunningInfo(BaseModel):
    job_id: str
    gen: int
    attempt: int
    command: str
    priority: int
    started_at: datetime


class Heartbeat(BaseModel):
    """Zawartość ``nodes/<node_id>.json``.

    ``seq`` to licznik monotonicznie rosnący, bo obserwatorzy oceniają żywotność
    po zmianie licznika (wg własnego zegara), a nie po znaczniku czasu.
    """

    node_id: str
    host: str
    pid: int
    seq: int
    state: NodeState
    slots: int
    running: list[RunningInfo] = Field(default_factory=list)
    jobs_done: int = 0
    jobs_failed: int = 0
    takeovers: int = 0
    started_at: datetime
    wall_time: datetime = Field(default_factory=utc_now)  # tylko informacyjnie


class EventKind(StrEnum):
    NODE_UP = "node_up"
    NODE_DOWN = "node_down"
    CLAIMED = "claimed"
    STARTED = "started"
    FINISHED = "finished"
    FAILED = "failed"
    RETRY = "retry"
    INVALID = "invalid"
    TAKEOVER = "takeover"
    NODE_DEAD = "node_dead"
    FENCED = "fenced"
    LOST = "lost"
    RELEASED = "released"


class Event(BaseModel):
    ts: datetime = Field(default_factory=utc_now)
    node_id: str
    kind: EventKind
    job_id: str | None = None
    message: str = ""
    data: dict[str, Any] = Field(default_factory=dict)
