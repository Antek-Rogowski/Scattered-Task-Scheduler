"""Heartbeat węzła i wykrywanie martwych węzłów.

Zegary ścienne różnych maszyn mogą się rozjeżdżać nawet o minuty, dlatego
nigdy nie porównujemy znaczników czasu zapisanych przez inny węzeł.
Obserwator patrzy tylko, czy licznik ``seq`` się zmienił, i mierzy czas od
ostatniej zmiany **własnym** zegarem monotonicznym.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from pydantic import ValidationError

from scheduler.models import Heartbeat, NodeState
from scheduler.storage import SharedDir

log = logging.getLogger(__name__)

Clock = Callable[[], float]


class HeartbeatWriter(threading.Thread):
    """Wątek, który co ``interval`` sekund zapisuje heartbeat węzła.

    ``last_success`` to moment **rozpoczęcia** ostatniego udanego zapisu
    (zegar monotoniczny). Bierzemy początek, a nie koniec zapisu, bo to
    ostrożniejsze: zapis, który zawisł na SMB i skończył się późno, nie
    przedłuża lease'a.
    """

    def __init__(
        self,
        shared: SharedDir,
        snapshot: Callable[[int], Heartbeat],
        interval: float,
        clock: Clock = time.monotonic,
        paused: Callable[[], bool] = lambda: False,
        lease_timeout: float | None = None,
    ) -> None:
        super().__init__(name="heartbeat", daemon=True)
        self.shared = shared
        self.snapshot = snapshot
        self.interval = interval
        self.clock = clock
        self.paused = paused
        self.lease_timeout = lease_timeout
        self.seq = 0
        self.last_success = clock()
        self.failures = 0
        self._stop_event = threading.Event()
        self._beat_now = threading.Event()
        self._lock = threading.Lock()

    def beat(self) -> bool:
        """Jeden zapis heartbeatu. Zwraca ``True`` przy sukcesie."""
        with self._lock:
            started = self.clock()
            self.seq += 1
            heartbeat = self.snapshot(self.seq)
            try:
                self.shared.atomic_write(
                    self.shared.heartbeat_path(heartbeat.node_id), heartbeat.model_dump_json()
                )
            except OSError as exc:
                self.failures += 1
                log.warning("Nie udało się zapisać heartbeatu (%s): %s", self.failures, exc)
                return False
            self.failures = 0
            self.last_success = max(self.last_success, started)
            return True

    def lease_expired(self) -> bool:
        if self.lease_timeout is None:
            return False
        return self.clock() - self.last_success > self.lease_timeout

    def reset(self) -> None:
        """Nowa inkarnacja węzła zaczyna liczenie od zera."""
        with self._lock:
            self.seq = 0

    def trigger(self) -> None:
        """Wymusza natychmiastowy zapis (np. po zmianie stanu)."""
        self._beat_now.set()

    def run(self) -> None:
        while not self._stop_event.is_set():
            # Po utracie lease'a (np. po odmrożeniu procesu) nie wolno „ożywić” starego ID:
            # węzeł milknie i czeka, aż pętla główna założy nową inkarnację.
            if not self.paused() and not self.lease_expired():
                self.beat()
            self._beat_now.wait(self.interval)
            self._beat_now.clear()

    def stop(self) -> None:
        self._stop_event.set()
        self._beat_now.set()


class PeerHealth(StrEnum):
    ALIVE = "alive"
    SUSPECT = "suspect"
    DEAD = "dead"
    STOPPED = "stopped"


@dataclass
class PeerStatus:
    node_id: str
    health: PeerHealth
    silence: float  # sekundy od ostatniej zmiany seq (wg naszego zegara)
    heartbeat: Heartbeat | None


@dataclass
class _Seen:
    seq: int
    changed_at: float


class PeerMonitor:
    """Ocenia żywotność węzłów na podstawie plików ``nodes/*.json``."""

    def __init__(self, shared: SharedDir, node_timeout: float, clock: Clock = time.monotonic):
        self.shared = shared
        self.node_timeout = node_timeout
        self.clock = clock
        self._seen: dict[str, _Seen] = {}
        self._missing_since: dict[str, float] = {}
        self.statuses: dict[str, PeerStatus] = {}

    def _read(self) -> dict[str, Heartbeat]:
        result = {}
        for path in self.shared.list_json(self.shared.nodes):
            try:
                hb = Heartbeat.model_validate_json(path.read_bytes())
            except (OSError, ValidationError, ValueError):
                continue  # plik w trakcie podmiany albo uszkodzony, więc spróbujemy następnym razem
            result[hb.node_id] = hb
        return result

    def refresh(self) -> dict[str, PeerStatus]:
        now = self.clock()
        heartbeats = self._read()
        statuses: dict[str, PeerStatus] = {}

        for node_id, hb in heartbeats.items():
            self._missing_since.pop(node_id, None)
            seen = self._seen.get(node_id)
            if seen is None or seen.seq != hb.seq:
                # Pierwsze spotkanie też liczymy jako „zmianę”, co daje nowemu węzłowi pełny czas.
                seen = _Seen(hb.seq, now)
                self._seen[node_id] = seen
            silence = now - seen.changed_at
            if hb.state == NodeState.STOPPED:
                health = PeerHealth.STOPPED
            elif silence > self.node_timeout:
                health = PeerHealth.DEAD
            elif silence > self.node_timeout / 2:
                health = PeerHealth.SUSPECT
            else:
                health = PeerHealth.ALIVE
            statuses[node_id] = PeerStatus(node_id, health, silence, hb)

        # Węzły znane wcześniej, których plik zniknął (np. przeniesiony do _dead/).
        for node_id in list(self._seen):
            if node_id not in heartbeats:
                since = self._missing_since.setdefault(node_id, now)
                if now - since > 10 * self.node_timeout:
                    self._seen.pop(node_id, None)
                    self._missing_since.pop(node_id, None)

        self.statuses = statuses
        return statuses

    def is_dead(self, node_id: str) -> bool:
        """Czy można bezpiecznie przejąć zadania tego węzła?

        Węzeł bez pliku heartbeat uznajemy za martwy dopiero, gdy nie widać
        go przez ``node_timeout`` od momentu, w którym pierwszy raz o nim
        usłyszeliśmy (np. z nazwy pliku w ``running/``).
        """
        status = self.statuses.get(node_id)
        if status is not None:
            return status.health in (PeerHealth.DEAD, PeerHealth.STOPPED)
        now = self.clock()
        since = self._missing_since.setdefault(node_id, now)
        return now - since > self.node_timeout
