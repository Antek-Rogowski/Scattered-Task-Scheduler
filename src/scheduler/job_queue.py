"""Wybór kolejnego zadania z kolejki: priorytet, aging i ograniczenie rywalizacji."""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime

from scheduler.storage import QueueEntry, SharedDir

INVALID_PRIORITY = 10  # niepoprawne pliki zabieramy szybko, żeby trafiły do failed/


def effective_priority(
    priority: int, created_at: datetime, now: datetime, aging_per_minute: float
) -> float:
    """Priorytet rośnie z wiekiem zadania, co chroni przed zagłodzeniem."""
    age_minutes = max(0.0, (now - created_at).total_seconds() / 60)
    return priority + age_minutes * aging_per_minute


@dataclass(frozen=True)
class JobMeta:
    priority: int
    created_at: datetime
    command: str = ""
    valid: bool = True
    failures: int = 0


@dataclass(frozen=True)
class Candidate:
    entry: QueueEntry
    meta: JobMeta
    score: float


class JobSelector:
    """Układa kolejkę w kolejności wykonywania.

    Pliki w ``queue/`` są niezmienne (zmienia się tylko ich nazwa), więc
    metadane każdego pliku czytamy raz i trzymamy w cache. Dzięki temu
    przeglądanie kolejki kosztuje jedno ``scandir``, a nie N odczytów.
    """

    def __init__(
        self,
        shared: SharedDir,
        aging_per_minute: float = 1.0,
        top_k: int = 3,
        rng: random.Random | None = None,
    ) -> None:
        self.shared = shared
        self.aging_per_minute = aging_per_minute
        self.top_k = max(1, top_k)
        self.rng = rng or random.Random()
        self._cache: dict[str, JobMeta] = {}
        self.last_snapshot: list[Candidate] = []

    def _read_meta(self, entry: QueueEntry) -> JobMeta | None:
        try:
            raw = json.loads(entry.path.read_text(encoding="utf-8"))
            created = datetime.fromisoformat(str(raw.get("created_at")))
            if created.tzinfo is None:
                created = created.replace(tzinfo=UTC)
            priority = int(raw.get("priority", 5))
            return JobMeta(
                max(0, min(10, priority)), created, str(raw.get("command", "")),
                failures=int(raw.get("failures", 0)),
            )
        except (FileNotFoundError, PermissionError):
            return None  # ktoś właśnie zabrał plik albo go trzyma, więc pomijamy w tej turze
        except (ValueError, TypeError, AttributeError, OSError):
            # Uszkodzony lub niepełny plik. Węzeł, który go przejmie, przeniesie go do failed/.
            return JobMeta(INVALID_PRIORITY, datetime.now(UTC), "", valid=False)

    def ordered(self) -> list[Candidate]:
        """Wszystkie zadania z kolejki od najważniejszego (bez losowania)."""
        entries = self.shared.list_queue()
        names = {e.name for e in entries}
        for stale in self._cache.keys() - names:
            del self._cache[stale]

        now = datetime.now(UTC)
        candidates = []
        for entry in entries:
            meta = self._cache.get(entry.name)
            if meta is None:
                meta = self._read_meta(entry)
                if meta is None:
                    continue
                self._cache[entry.name] = meta
            score = effective_priority(meta.priority, meta.created_at, now, self.aging_per_minute)
            candidates.append(Candidate(entry, meta, score))

        candidates.sort(key=lambda c: (-c.score, c.meta.created_at, c.entry.name))
        self.last_snapshot = candidates
        return candidates

    def candidates(self) -> list[QueueEntry]:
        """Kolejność prób przejęcia dla tego węzła.

        Pierwsze ``top_k`` pozycji jest tasowane. Gdyby wszystkie węzły celowały
        w ten sam plik, tylko jeden by wygrał, a reszta traciłaby cykl.
        """
        ordered = [c.entry for c in self.ordered()]
        head, tail = ordered[: self.top_k], ordered[self.top_k :]
        self.rng.shuffle(head)
        return head + tail
