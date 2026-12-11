"""Strażnicy węzła: lease (self-fencing) i kontrola własności przejętych zadań.

Dwa osobne wątki, bo mają różne wymagania:

* ``LeaseWatchdog`` **nie dotyka dysku**, tylko porównuje zegar monotoniczny z
  czasem ostatniego udanego heartbeatu. Dzięki temu działa nawet wtedy, gdy
  udział SMB zawiesił się i każda operacja plikowa wisi.
* ``OwnershipMonitor`` sprawdza, czy zadanie wciąż należy do nas: plik claim
  musi istnieć, a token ``.end`` nie może mieć innego właściciela. Jeśli coś
  się nie zgadza, natychmiast przerywa zadanie.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Protocol

log = logging.getLogger(__name__)


class LeaseWatchdog(threading.Thread):
    def __init__(
        self,
        lease_valid: Callable[[], bool],
        on_expired: Callable[[], None],
        interval: float = 0.25,
    ) -> None:
        super().__init__(name="lease-watchdog", daemon=True)
        self.lease_valid = lease_valid
        self.on_expired = on_expired
        self.interval = interval
        self._stop_event = threading.Event()

    def run(self) -> None:
        while not self._stop_event.wait(self.interval):
            if not self.lease_valid():
                self.on_expired()

    def stop(self) -> None:
        self._stop_event.set()


class OwnedJob(Protocol):
    claim_path: Path
    end_token: Path
    committing: bool

    def cancel(self, reason: str) -> None: ...


class OwnershipMonitor(threading.Thread):
    def __init__(self, jobs: Callable[[], list[OwnedJob]], interval: float = 1.0) -> None:
        super().__init__(name="ownership", daemon=True)
        self.jobs = jobs
        self.interval = interval
        self._stop_event = threading.Event()

    def check_once(self) -> int:
        lost = 0
        for job in self.jobs():
            if job.committing:
                continue  # plik właśnie przenosimy do done/, więc jego brak jest oczekiwany
            try:
                owned = job.claim_path.exists() and not job.end_token.exists()
            except OSError as exc:
                log.debug("Nie można sprawdzić %s: %s", job.claim_path, exc)
                continue  # chwilowy błąd IO to jeszcze nie dowód utraty własności
            if not owned and not job.committing:
                job.cancel("lost")
                lost += 1
        return lost

    def run(self) -> None:
        while not self._stop_event.wait(self.interval):
            self.check_once()

    def stop(self) -> None:
        self._stop_event.set()
