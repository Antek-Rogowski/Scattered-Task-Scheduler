"""Węzeł schedulera: pobiera zadania z kolejki, wykonuje je i sprząta po innych.

Cykl życia zadania (szczegóły w ``transitions.py``)::

    queue/X.job ──[.claim]──▶ running/X__g1__<node>.job ──[.end]──▶ done/X.job (+ X.json)
         ▲                              │
         └──── retry / takeover ────────┴──▶ failed/X.job (+ X.json)
"""

from __future__ import annotations

import logging
import os
import random
import signal
import socket
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from pydantic import ValidationError

from scheduler.config import Settings, make_node_id
from scheduler.events import EventLog
from scheduler.executor import ExecutionOutcome, ProcessHandle, read_tail, run_job
from scheduler.heartbeat import HeartbeatWriter, PeerMonitor
from scheduler.job_queue import JobSelector
from scheduler.models import (
    EventKind,
    Heartbeat,
    Job,
    JobResult,
    JobStatus,
    NodeState,
    RunningInfo,
    utc_now,
)
from scheduler.recovery import recover_abandoned
from scheduler.storage import QueueEntry, SharedDir
from scheduler.transitions import acquire_end, finalize, requeue
from scheduler.watchdog import LeaseWatchdog, OwnedJob, OwnershipMonitor

log = logging.getLogger(__name__)


@dataclass
class RunningJob:
    """Zadanie przejęte i wykonywane przez ten węzeł."""

    job_id: str
    gen: int
    job: Job
    claim_path: Path
    end_token: Path
    node_id: str
    handle: ProcessHandle = field(default_factory=ProcessHandle)
    started_at: datetime = field(default_factory=utc_now)
    started_mono: float = field(default_factory=time.monotonic)
    committing: bool = False

    @property
    def attempt(self) -> int:
        return self.job.attempt

    @property
    def max_attempts(self) -> int:
        return self.job.max_attempts

    def cancel(self, reason: str) -> None:
        self.handle.cancel(reason)

    def info(self) -> RunningInfo:
        return RunningInfo(
            job_id=self.job_id, gen=self.gen, attempt=self.attempt, command=self.job.command,
            priority=self.job.priority, started_at=self.started_at,
        )


@dataclass
class NodeStats:
    jobs_done: int = 0
    jobs_failed: int = 0
    takeovers: int = 0


class Node:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.shared = SharedDir(settings.shared_dir).ensure()
        self.node_id = settings.node_id
        self.incarnation = 1
        self.host = socket.gethostname()
        self.pid = os.getpid()
        self.started_at = utc_now()
        self.state = NodeState.STARTING
        self.stats = NodeStats()

        self.events = EventLog(self.shared, self.node_id)
        self.selector = JobSelector(self.shared, settings.aging_per_minute, settings.top_k)
        self.monitor = PeerMonitor(self.shared, settings.node_timeout)

        self._running: dict[str, RunningJob] = {}
        self._threads: dict[str, threading.Thread] = {}
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._force_stop = threading.Event()
        self._fenced = threading.Event()
        self._wake = threading.Event()
        self._needs_new_identity = False
        self._previous_id = self.node_id

        self.heartbeat = HeartbeatWriter(
            self.shared, self._snapshot, settings.heartbeat_interval,
            paused=self._fenced.is_set, lease_timeout=settings.lease_timeout,
        )
        self.lease_watchdog = LeaseWatchdog(self.lease_valid, self._on_lease_expired)
        self.ownership = OwnershipMonitor(self._owned_jobs)

    # ------------------------------------------------------------ stan / lease

    def lease_remaining(self) -> float:
        return self.settings.lease_timeout - (time.monotonic() - self.heartbeat.last_success)

    def lease_valid(self) -> bool:
        return self.lease_remaining() > 0

    def can_claim(self) -> bool:
        return not self._stop.is_set() and not self._fenced.is_set() and self.lease_valid()

    @property
    def fenced(self) -> bool:
        return self._fenced.is_set()

    def running_jobs(self) -> list[RunningJob]:
        with self._lock:
            return list(self._running.values())

    def _owned_jobs(self) -> list[OwnedJob]:
        return list(self.running_jobs())

    def free_slots(self) -> int:
        with self._lock:
            return self.settings.slots - len(self._running)

    def _snapshot(self, seq: int) -> Heartbeat:
        return Heartbeat(
            node_id=self.node_id, host=self.host, pid=self.pid, seq=seq, state=self.state,
            slots=self.settings.slots, running=[rj.info() for rj in self.running_jobs()],
            jobs_done=self.stats.jobs_done, jobs_failed=self.stats.jobs_failed,
            takeovers=self.stats.takeovers, started_at=self.started_at,
        )

    def _set_state(self, state: NodeState) -> None:
        if self.state != state:
            self.state = state
            self.heartbeat.trigger()

    # ------------------------------------------------------------ self-fencing

    def _on_lease_expired(self) -> None:
        """Wołane z wątku watchdoga, gdy od dawna nie udało się zapisać heartbeatu.

        Inni mogą nas wkrótce uznać za martwych i oddać nasze zadania komuś
        innemu, więc musimy przerwać wszystko **zanim** to nastąpi.
        Najpierw zabijamy procesy, a dopiero potem robimy cokolwiek z IO.
        """
        if self._fenced.is_set() or (self._stop.is_set() and not self.running_jobs()):
            return
        # Dziennik i ID zapamiętujemy, zanim ustawimy flagę. Po jej ustawieniu pętla główna
        # może w każdej chwili przełączyć węzeł na nową inkarnację.
        events, old_id = self.events, self.node_id
        # Kolejność ma znaczenie:
        # 1. najpierw „potrzebna nowa tożsamość”, potem flaga, bo pętla główna po zobaczeniu
        #    flagi nie może odnowić lease'a pod starym ID;
        # 2. najpierw flaga, potem lista zadań (patrz komentarz w _start).
        self._needs_new_identity = True
        self._fenced.set()
        jobs = self.running_jobs()
        for rj in jobs:
            rj.cancel("fenced")
        self._wake.set()
        events.emit(
            EventKind.FENCED, f"lease wygasł, przerwano {len(jobs)} zadań, ID {old_id} wycofane"
        )

    def _handle_fenced(self) -> None:
        """Po utracie lease'a startujemy jako nowa inkarnacja z nowym ID.

        Stare ID nigdy już niczego nie przejmie, więc nie ma wyścigu z węzłem,
        który właśnie sprząta po „martwym” nas.
        """
        if self.running_jobs():
            return  # czekamy, aż wątki przerwanych zadań się zakończą
        if self._needs_new_identity:
            self._previous_id = self.node_id
            with self._lock:
                self.node_id = make_node_id(self.settings.node_name)
                self.incarnation += 1
                self.events = EventLog(self.shared, self.node_id)
                self.heartbeat.reset()
            self._needs_new_identity = False
        if self.heartbeat.beat():  # udany zapis pod nowym ID odnawia lease
            self._fenced.clear()
            self.events.emit(
                EventKind.NODE_UP,
                f"nowa inkarnacja #{self.incarnation} (poprzednie ID {self._previous_id} wygasło)",
                previous=self._previous_id,
            )
        # w przeciwnym razie udział wciąż jest niedostępny, więc spróbujemy w kolejnym obiegu

    # ------------------------------------------------------------ przejmowanie

    def _claim(self, entry: QueueEntry) -> RunningJob | None:
        """Próba przejęcia jednego zadania z kolejki.

        1. Token ``.claim`` (O_EXCL) wybiera jednego zwycięzcę spośród węzłów.
        2. Tylko zwycięzca przenosi plik do ``running/``.
        """
        node_id = self.node_id
        token = self.shared.claim_token(entry.job_id, entry.gen)
        if not self.shared.try_create_token(token, node_id):
            return None  # inny węzeł był szybszy

        claim = self.shared.claim_path(entry.job_id, entry.gen, node_id)
        if not self.shared.move(entry.path, claim):
            self.shared.unlink(token)  # plik zniknął (np. usunięty ręcznie), więc oddajemy token
            return None

        if not self.lease_valid() or self._fenced.is_set():
            # Lease wygasł w trakcie (np. zawieszony SMB). Nie wykonujemy niczego, a nasze
            # ID i tak zostanie wycofane, więc inne węzły odzyskają zadanie.
            return None

        end_token = self.shared.end_token(entry.job_id, entry.gen)
        try:
            job = Job.model_validate_json(self.shared.read_bytes(claim))
        except (ValidationError, ValueError, OSError) as exc:
            if acquire_end(self.shared, entry.job_id, entry.gen, node_id):
                self._reject_invalid(entry.job_id, entry.gen, claim, str(exc))
            return None

        rj = RunningJob(entry.job_id, entry.gen, job, claim, end_token, node_id)
        if self._stop.is_set():
            self._release(rj)
            return None
        self.events.emit(
            EventKind.CLAIMED, f"priorytet {job.priority}, próba {job.attempt}/{job.max_attempts}",
            job_id=entry.job_id, gen=entry.gen,
        )
        return rj

    def _claim_next(self) -> RunningJob | None:
        try:
            candidates = self.selector.candidates()
        except OSError as exc:
            log.warning("Nie można odczytać kolejki: %s", exc)
            return None
        for entry in candidates:
            if not self.can_claim():
                return None
            rj = self._claim(entry)
            if rj is not None:
                return rj
        return None

    def _reject_invalid(self, job_id: str, gen: int, claim: Path, error: str) -> None:
        short = error.splitlines()[0] if error else "niepoprawny plik"
        result = JobResult(
            job_id=job_id, status=JobStatus.INVALID, attempt=1, generation=gen,
            node_id=self.node_id, error=error[:2000],
        )
        if finalize(self.shared, claim, self.shared.failed, gen, result):
            self.stats.jobs_failed += 1
            self.events.emit(EventKind.INVALID, short, job_id=job_id)

    def _release(self, rj: RunningJob) -> None:
        """Oddaje zadanie bez liczenia próby (np. przy zamykaniu węzła)."""
        rj.committing = True
        if acquire_end(self.shared, rj.job_id, rj.gen, rj.node_id) and requeue(
            self.shared, rj.claim_path, rj.job_id, rj.gen, rj.job, count_failure=False
        ):
            self.events.emit(EventKind.RELEASED, "oddane do kolejki", job_id=rj.job_id)

    # ------------------------------------------------------------ wykonanie

    def _start(self, rj: RunningJob) -> None:
        thread = threading.Thread(target=self._execute, args=(rj,), name=f"job-{rj.job_id}")
        with self._lock:
            self._running[rj.claim_path.name] = rj
            self._threads[rj.claim_path.name] = thread
        # Watchdog najpierw ustawia flagę, potem czyta listę zadań. My najpierw
        # rejestrujemy zadanie, potem czytamy flagę. W każdym przeplocie jedna
        # ze stron zauważy drugą, więc zadanie nie wystartuje bez ważnego lease'a.
        if self._fenced.is_set():
            rj.cancel("fenced")
        self._set_state(NodeState.BUSY)
        thread.start()

    def _execute(self, rj: RunningJob) -> None:
        try:
            self.events.emit(EventKind.STARTED, rj.job.command[:80], job_id=rj.job_id)
            header = (
                f"\n===== {rj.job_id} | próba {rj.attempt} | węzeł {rj.node_id} | "
                f"{rj.started_at:%Y-%m-%d %H:%M:%S} UTC =====\n$ {rj.job.command}\n"
            )
            env = {
                "SCHED_JOB_ID": rj.job_id,
                "SCHED_NODE_ID": rj.node_id,
                "SCHED_ATTEMPT": str(rj.attempt),
                # Generacja rośnie przy każdym przejęciu, więc to naturalny „fencing token”.
                "SCHED_FENCING_TOKEN": f"{rj.job_id}:{rj.gen}",
            }
            try:
                outcome = run_job(rj.job, self.shared.log_path(rj.job_id), rj.handle, env, header)
            except OSError as exc:
                log.error("Błąd uruchomienia %s: %s", rj.job_id, exc)
                outcome = ExecutionOutcome(None, rj.started_at, 0.0)
            self._finish(rj, outcome)
        except Exception:
            log.exception("Nieoczekiwany błąd w zadaniu %s", rj.job_id)
        finally:
            with self._lock:
                self._running.pop(rj.claim_path.name, None)
                self._threads.pop(rj.claim_path.name, None)
            self.heartbeat.trigger()
            self._wake.set()

    def _finish(self, rj: RunningJob, outcome: ExecutionOutcome) -> None:
        reason = outcome.cancel_reason
        if reason == "lost":
            self.events.emit(EventKind.LOST, "inny węzeł przejął zadanie, przerwano", job_id=rj.job_id)
            return
        if reason == "shutdown":
            self._release(rj)
            return

        # Zamknięcie generacji: token .end rozstrzyga, czy to wciąż nasze zadanie.
        rj.committing = True
        if not acquire_end(self.shared, rj.job_id, rj.gen, rj.node_id):
            self.events.emit(
                EventKind.LOST, "utracono własność przed zapisem wyniku", job_id=rj.job_id
            )
            return

        if reason == "fenced":
            self._retry_or_fail(rj, outcome, "przerwane przez self-fencing (utrata lease)")
        elif outcome.succeeded:
            result = self._result(rj, outcome, JobStatus.DONE)
            if finalize(self.shared, rj.claim_path, self.shared.done, rj.gen, result):
                self.stats.jobs_done += 1
                self.events.emit(
                    EventKind.FINISHED, f"OK w {outcome.duration:.1f}s", job_id=rj.job_id,
                    duration=outcome.duration,
                )
        else:
            error = "przekroczono timeout" if outcome.timed_out else f"kod wyjścia {outcome.exit_code}"
            self._retry_or_fail(rj, outcome, error)

    def _retry_or_fail(self, rj: RunningJob, outcome: ExecutionOutcome, error: str) -> None:
        if rj.job.can_retry:
            if requeue(self.shared, rj.claim_path, rj.job_id, rj.gen, rj.job, count_failure=True):
                self.events.emit(
                    EventKind.RETRY, f"{error}, ponowienie {rj.attempt + 1}/{rj.max_attempts}",
                    job_id=rj.job_id,
                )
            return
        result = self._result(rj, outcome, JobStatus.FAILED, error)
        if finalize(self.shared, rj.claim_path, self.shared.failed, rj.gen, result):
            self.stats.jobs_failed += 1
            self.events.emit(EventKind.FAILED, error, job_id=rj.job_id)

    def _result(
        self, rj: RunningJob, outcome: ExecutionOutcome, status: JobStatus, error: str | None = None
    ) -> JobResult:
        return JobResult(
            job_id=rj.job_id, status=status, attempt=rj.attempt, generation=rj.gen,
            node_id=rj.node_id, exit_code=outcome.exit_code, started_at=outcome.started_at,
            duration=round(outcome.duration, 3), error=error, job=rj.job,
            output_tail=read_tail(self.shared.log_path(rj.job_id), 1500),
        )

    # ------------------------------------------------------------ pętla główna

    def request_stop(self) -> None:
        """Pierwsze wywołanie zamyka łagodnie, drugie przerywa zadania od razu."""
        if self._stop.is_set():
            self._force_stop.set()
            for rj in self.running_jobs():
                rj.cancel("shutdown")
        self._stop.set()
        self._wake.set()

    def install_signal_handlers(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        names = ["SIGINT", "SIGTERM", "SIGBREAK"]
        for name in names:
            sig = getattr(signal, name, None)
            if sig is not None:
                signal.signal(sig, lambda *_: self.request_stop())

    def start_background(self) -> None:
        if not self.heartbeat.beat():
            raise RuntimeError(f"Brak dostępu do katalogu współdzielonego {self.shared.root}")
        self.heartbeat.start()
        self.lease_watchdog.start()
        self.ownership.start()
        self.events.emit(
            EventKind.NODE_UP, f"start na {self.host} (pid {self.pid}, slotów {self.settings.slots})"
        )

    def run(self) -> None:
        self.start_background()
        self._set_state(NodeState.IDLE)
        delay = self.settings.poll_interval
        next_recovery = 0.0
        try:
            while not self._stop.is_set():
                if self._fenced.is_set():
                    self._handle_fenced()
                    self._wake.wait(0.5)
                    self._wake.clear()
                    continue

                now = time.monotonic()
                if now >= next_recovery:
                    try:
                        report = recover_abandoned(self.shared, self.monitor, self.node_id, self.events)
                        self.stats.takeovers += report.requeued
                    except OSError as exc:
                        log.warning("Odzyskiwanie nie powiodło się: %s", exc)
                    next_recovery = now + self.settings.recovery_interval * random.uniform(0.7, 1.3)

                claimed = False
                while self.free_slots() > 0 and self.can_claim():
                    rj = self._claim_next()
                    if rj is None:
                        break
                    self._start(rj)
                    claimed = True

                if not self.running_jobs():
                    self._set_state(NodeState.IDLE)

                if claimed or self.free_slots() == 0:
                    delay = self.settings.poll_interval
                else:
                    delay = min(delay * 2, self.settings.max_poll_interval)  # pusta kolejka: backoff
                self._wake.wait(delay * random.uniform(0.8, 1.2))
                self._wake.clear()
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        self._stop.set()
        self._set_state(NodeState.DRAINING)
        deadline = time.monotonic() + self.settings.shutdown_grace
        while self.running_jobs() and time.monotonic() < deadline and not self._force_stop.is_set():
            time.sleep(0.2)
        for rj in self.running_jobs():
            rj.cancel("shutdown")
        with self._lock:
            threads = list(self._threads.values())
        for thread in threads:
            thread.join(timeout=10)

        self.ownership.stop()
        self.lease_watchdog.stop()
        self.heartbeat.stop()
        if self.heartbeat.is_alive():
            self.heartbeat.join(timeout=self.settings.heartbeat_interval + 1)
        self.state = NodeState.STOPPED
        if not self._fenced.is_set():
            self.heartbeat.beat()
        self.events.emit(
            EventKind.NODE_DOWN,
            f"zatrzymany (wykonane {self.stats.jobs_done}, błędy {self.stats.jobs_failed})",
        )
