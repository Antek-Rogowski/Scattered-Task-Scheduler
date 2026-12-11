"""Dziennik zdarzeń węzła: plik ``events/<node_id>.jsonl`` i bufor w pamięci dla TUI."""

from __future__ import annotations

import logging
import threading
from collections import deque
from typing import Any

from rich.markup import escape

from scheduler.models import Event, EventKind
from scheduler.storage import SharedDir

log = logging.getLogger("scheduler.events")

_COLORS = {
    EventKind.FINISHED: "green", EventKind.FAILED: "red", EventKind.RETRY: "yellow",
    EventKind.TAKEOVER: "bold yellow", EventKind.NODE_DEAD: "bold red", EventKind.FENCED: "bold red",
    EventKind.LOST: "red", EventKind.CLAIMED: "cyan", EventKind.STARTED: "blue",
    EventKind.NODE_UP: "bold green", EventKind.INVALID: "magenta",
}

_LEVELS = {
    EventKind.FAILED: logging.WARNING,
    EventKind.INVALID: logging.WARNING,
    EventKind.FENCED: logging.ERROR,
    EventKind.LOST: logging.ERROR,
    EventKind.NODE_DEAD: logging.WARNING,
    EventKind.TAKEOVER: logging.WARNING,
}


class EventLog:
    """Każdy węzeł pisze tylko do własnego pliku, więc dopisywanie jest bezpieczne
    także na udziale sieciowym (nie ma dwóch pisarzy jednego pliku)."""

    def __init__(self, shared: SharedDir, node_id: str, memory: int = 200) -> None:
        self.shared = shared
        self.node_id = node_id
        self.recent: deque[Event] = deque(maxlen=memory)
        self._lock = threading.Lock()

    def emit(
        self, kind: EventKind, message: str = "", job_id: str | None = None, **data: Any
    ) -> Event:
        event = Event(node_id=self.node_id, kind=kind, job_id=job_id, message=message, data=data)
        with self._lock:
            self.recent.append(event)
            try:
                with open(self.shared.events_path(self.node_id), "a", encoding="utf-8") as handle:
                    handle.write(event.model_dump_json() + "\n")
            except OSError as exc:  # dziennik jest pomocniczy, więc jego awaria nie zatrzymuje węzła
                log.debug("Nie udało się zapisać zdarzenia: %s", exc)
        color = _COLORS.get(kind, "white")
        log.log(
            _LEVELS.get(kind, logging.INFO),
            f"[{color}]{kind.value:<9}[/] [bold]{escape(job_id or '')}[/] {escape(message)}",
            extra={"markup": True},
        )
        return event
