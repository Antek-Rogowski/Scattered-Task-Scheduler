"""Przejmowanie zadań porzuconych przez martwe węzły."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from pydantic import ValidationError

from scheduler.events import EventLog
from scheduler.heartbeat import PeerHealth, PeerMonitor
from scheduler.models import EventKind, Job, JobResult, JobStatus
from scheduler.storage import RunningEntry, SharedDir
from scheduler.transitions import acquire_end, finalize, requeue

log = logging.getLogger(__name__)


@dataclass
class RecoveryReport:
    requeued: int = 0
    failed: int = 0
    unstuck: int = 0
    dead_nodes: int = 0


def _read_job(shared: SharedDir, entry: RunningEntry) -> Job | None:
    try:
        return Job.model_validate_json(shared.read_bytes(entry.path))
    except (OSError, ValidationError, ValueError):
        return None


def _recover_running(
    shared: SharedDir, monitor: PeerMonitor, self_id: str, events: EventLog, report: RecoveryReport
) -> None:
    for entry in shared.list_running():
        if entry.node_id == self_id or not monitor.is_dead(entry.node_id):
            continue
        # Token .end wybiera dokładnie jeden węzeł sprzątający (także spośród wielu naraz).
        if not acquire_end(shared, entry.job_id, entry.gen, self_id, monitor.is_dead):
            continue

        job = _read_job(shared, entry)
        if job is not None and job.can_retry:
            if requeue(shared, entry.path, entry.job_id, entry.gen, job, count_failure=True):
                report.requeued += 1
                events.emit(
                    EventKind.TAKEOVER,
                    f"odzyskane od {entry.node_id}, próba {job.attempt + 1}/{job.max_attempts}",
                    job_id=entry.job_id, from_node=entry.node_id,
                )
            continue

        result = JobResult(
            job_id=entry.job_id, status=JobStatus.FAILED if job else JobStatus.INVALID,
            attempt=job.attempt if job else 1, generation=entry.gen, node_id=entry.node_id, job=job,
            error=f"węzeł {entry.node_id} przestał odpowiadać, limit prób wyczerpany",
        )
        if finalize(shared, entry.path, shared.failed, entry.gen, result):
            report.failed += 1
            events.emit(
                EventKind.FAILED, f"porzucone przez {entry.node_id}, brak kolejnych prób",
                job_id=entry.job_id, from_node=entry.node_id,
            )


def _recover_stuck_claims(
    shared: SharedDir, monitor: PeerMonitor, self_id: str, events: EventLog, report: RecoveryReport
) -> None:
    """Węzeł zginął między utworzeniem tokenu ``.claim`` a przeniesieniem pliku.

    Plik został w kolejce, ale nikt nie może go wziąć, bo token istnieje.
    Taki plik przenosimy do nowej generacji, która ma czyste tokeny. To bardzo
    rzadka sytuacja, bo okno trwa ułamek milisekundy.
    """
    tokens = shared.list_tokens()
    for entry in shared.list_queue():
        token = shared.claim_token(entry.job_id, entry.gen)
        if token.name not in tokens:
            continue
        owner = shared.token_owner(token)
        if owner is None or owner == self_id or not monitor.is_dead(owner):
            continue
        if not acquire_end(shared, entry.job_id, entry.gen, self_id, monitor.is_dead):
            continue
        if requeue(shared, entry.path, entry.job_id, entry.gen, None, count_failure=False):
            report.unstuck += 1
            events.emit(EventKind.TAKEOVER, f"odblokowane po {owner}", job_id=entry.job_id)


def _archive_dead_nodes(
    shared: SharedDir, monitor: PeerMonitor, self_id: str, events: EventLog, report: RecoveryReport
) -> None:
    """Pliki heartbeat martwych węzłów trafiają do ``nodes/_dead/``."""
    for node_id, status in monitor.statuses.items():
        if node_id == self_id or status.health not in (PeerHealth.DEAD, PeerHealth.STOPPED):
            continue
        # Token zawiera też seq: gdyby ten sam plik pojawił się ponownie z innym
        # stanem, będzie można go zarchiwizować jeszcze raz.
        seq = status.heartbeat.seq if status.heartbeat else 0
        if not shared.try_create_token(shared.locks / f"node-{node_id}-{seq}.dead", self_id):
            continue  # ktoś inny już to ogłosił
        src = shared.heartbeat_path(node_id)
        if not shared.move(src, shared.dead_nodes / src.name, overwrite=True):
            continue
        report.dead_nodes += 1
        if status.health == PeerHealth.DEAD:
            events.emit(
                EventKind.NODE_DEAD, f"{node_id} milczy od {status.silence:.0f}s", dead_node=node_id
            )


def recover_abandoned(
    shared: SharedDir, monitor: PeerMonitor, self_id: str, events: EventLog
) -> RecoveryReport:
    """Oddaje do kolejki zadania węzłów uznanych za martwe.

    Kolejność ma znaczenie: najpierw odświeżamy widok węzłów, dopiero potem
    listujemy ``running/``. Węzeł martwy w naszym widoku od dawna nie ma
    ważnego lease'a (sam przerwał swoje zadania i wycofał swoje ID), więc nie
    mógł przejąć niczego nowego po naszym odczycie.
    """
    report = RecoveryReport()
    monitor.refresh()
    _recover_running(shared, monitor, self_id, events, report)
    _recover_stuck_claims(shared, monitor, self_id, events, report)
    _archive_dead_nodes(shared, monitor, self_id, events, report)
    return report
