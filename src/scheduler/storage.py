"""Warstwa dostępu do katalogu współdzielonego.

Tu jest cała „magia” koordynacji, oparta na dwóch prymitywach:

1. **Token własności**: plik tworzony przez ``os.open(O_CREAT | O_EXCL)``.
   System plików (NTFS, ext4, serwer SMB2, NFSv3+) gwarantuje, że z wielu
   jednoczesnych prób utworzenia tego samego pliku uda się dokładnie jedna.
   Token rozstrzyga, **kto** może wykonać dane przejście stanu zadania.

2. **rename / replace**: przenosi plik zadania między katalogami. Wykonuje go
   wyłącznie posiadacz tokenu, więc nigdy nie ma dwóch rywali.

Dlaczego nie sam ``rename``? Na NTFS i SMB zmiana nazwy działa przez uchwyt
pliku: jeśli dwa procesy otworzą plik jednocześnie, **oba** rename'y mogą się
powieść (plik zostanie przemianowany dwa razy). Test
``test_tokens_are_exclusive`` i ``tests/test_cluster_race.py`` to pokazują.

Konwencja nazw (``g<N>`` to generacja, rosnąca przy każdym powrocie do kolejki)::

    queue/<job_id>.job                       generacja 1
    queue/<job_id>__g<N>.job                 generacja N >= 2
    running/<job_id>__g<N>__<node_id>.job    wykonywane przez węzeł
    locks/<job_id>__g<N>.claim               token: kto zabrał generację N z kolejki
    locks/<job_id>__g<N>.end                 token: kto zamyka generację N (wynik / powrót)
"""

from __future__ import annotations

import contextlib
import glob
import os
import re
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

JOB_SUFFIX = ".job"
IO_RETRIES = 8  # Windows/SMB: plik bywa chwilowo otwarty przez czytelnika
IO_RETRY_DELAY = 0.02

_QUEUE_RE = re.compile(r"^(?P<job>.+?)(?:__g(?P<gen>\d+))?\.job$")
_RUNNING_RE = re.compile(r"^(?P<job>.+?)__g(?P<gen>\d+)__(?P<node>[A-Za-z0-9-]+)\.job$")
_SAFE_ID_RE = re.compile(r"[^A-Za-z0-9._-]+")

T = TypeVar("T")


def is_hidden(name: str) -> bool:
    """Pliki tymczasowe (``.cos.tmp``) i ukryte są pomijane przez węzły."""
    return name.startswith(".") or name.endswith(".tmp")


def sanitize_job_id(raw: str) -> str:
    """Zamienia dowolny tekst na bezpieczny identyfikator zadania (bez ``__``)."""
    cleaned = _SAFE_ID_RE.sub("-", raw).strip(".-")
    while "__" in cleaned:
        cleaned = cleaned.replace("__", "_")
    return cleaned[:80] or "job"


def retry_on_lock(action: Callable[[], T]) -> T:
    """Ponawia operację, gdy Windows/SMB zgłasza chwilową blokadę pliku.

    Liczba prób jest ograniczona, więc to nie jest czekanie bez końca i nie
    może prowadzić do zakleszczenia.
    """
    for attempt in range(IO_RETRIES):
        try:
            return action()
        except PermissionError:
            if attempt == IO_RETRIES - 1:
                raise
            time.sleep(IO_RETRY_DELAY * (attempt + 1))
    raise AssertionError("unreachable")


@dataclass(frozen=True)
class QueueEntry:
    path: Path
    job_id: str
    gen: int

    @property
    def name(self) -> str:
        return self.path.name


@dataclass(frozen=True)
class RunningEntry:
    path: Path
    job_id: str
    gen: int
    node_id: str


def queue_name(job_id: str, gen: int) -> str:
    return f"{job_id}{JOB_SUFFIX}" if gen <= 1 else f"{job_id}__g{gen}{JOB_SUFFIX}"


def running_name(job_id: str, gen: int, node_id: str) -> str:
    return f"{job_id}__g{gen}__{node_id}{JOB_SUFFIX}"


def parse_queue_name(name: str) -> tuple[str, int] | None:
    match = _QUEUE_RE.match(name)
    if not match:
        return None
    return match["job"], int(match["gen"] or 1)


def parse_running_name(name: str) -> tuple[str, int, str] | None:
    match = _RUNNING_RE.match(name)
    if not match:
        return None
    return match["job"], int(match["gen"]), match["node"]


class SharedDir:
    """Ścieżki i operacje na katalogu współdzielonym."""

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)
        self.queue = self.root / "queue"
        self.running = self.root / "running"
        self.done = self.root / "done"
        self.failed = self.root / "failed"
        self.logs = self.root / "logs"
        self.locks = self.root / "locks"
        self.nodes = self.root / "nodes"
        self.dead_nodes = self.nodes / "_dead"
        self.events = self.root / "events"

    def ensure(self) -> SharedDir:
        for directory in (
            self.queue, self.running, self.done, self.failed, self.logs,
            self.locks, self.nodes, self.dead_nodes, self.events,
        ):
            directory.mkdir(parents=True, exist_ok=True)
        return self

    # ------------------------------------------------------------ tokeny

    @staticmethod
    def try_create_token(path: Path, owner: str) -> bool:
        """Atomowo tworzy token. ``True`` oznacza, że to my jesteśmy właścicielem.

        ``O_EXCL`` sprawia, że gdy plik już istnieje, dostajemy ``FileExistsError``,
        a nie nadpisanie. Funkcja nigdy na nic nie czeka.
        """
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except (FileExistsError, PermissionError):
            return False
        try:
            os.write(fd, owner.encode("utf-8"))
        finally:
            os.close(fd)
        return True

    @staticmethod
    def token_owner(path: Path) -> str | None:
        try:
            return retry_on_lock(path.read_text).strip() or None
        except OSError:
            return None

    def claim_token(self, job_id: str, gen: int) -> Path:
        return self.locks / f"{job_id}__g{gen}.claim"

    def end_token(self, job_id: str, gen: int) -> Path:
        return self.locks / f"{job_id}__g{gen}.end"

    def remove_tokens(self, job_id: str, gen: int) -> None:
        """Sprząta tokeny zamkniętej generacji.

        Jest to bezpieczne, bo nazwy generacji nigdy się nie powtarzają. Spóźniony
        węzeł, który utworzy token ponownie, nie znajdzie już pliku zadania i
        po prostu zrezygnuje.
        """
        pattern = f"{glob.escape(job_id)}__g{gen}.*"
        for token in self.locks.glob(pattern):
            with contextlib.suppress(OSError):
                token.unlink()

    def list_tokens(self) -> set[str]:
        try:
            with os.scandir(self.locks) as it:
                return {e.name for e in it}
        except FileNotFoundError:
            return set()

    # ------------------------------------------------------------ zapis

    @staticmethod
    def atomic_write(path: Path, text: str) -> None:
        """Zapisuje plik tak, żeby czytelnik nigdy nie zobaczył połowy treści.

        Najpierw piszemy do ukrytego pliku tymczasowego w tym samym katalogu,
        potem ``os.replace`` podmienia plik jednym krokiem.
        """
        tmp = path.with_name(f".{path.name}.{secrets.token_hex(4)}.tmp")
        try:
            with open(tmp, "w", encoding="utf-8") as handle:
                handle.write(text)
                handle.flush()
                os.fsync(handle.fileno())
            retry_on_lock(lambda: os.replace(tmp, path))
        except BaseException:
            with contextlib.suppress(OSError):
                tmp.unlink()
            raise

    @staticmethod
    def move(src: Path, dst: Path, *, overwrite: bool = False) -> bool:
        """Przenosi plik, którego jesteśmy właścicielem (mamy token).

        Zwraca ``False``, gdy źródła nie ma (np. ktoś je usunął ręcznie).
        """
        try:
            retry_on_lock(lambda: os.replace(src, dst) if overwrite else os.rename(src, dst))
        except (FileNotFoundError, FileExistsError, PermissionError):
            return False
        return True

    @staticmethod
    def unlink(path: Path) -> bool:
        try:
            retry_on_lock(path.unlink)
        except (FileNotFoundError, PermissionError):
            return False
        return True

    @staticmethod
    def read_bytes(path: Path) -> bytes:
        """Czyta plik, ponawiając przy chwilowej blokadzie (Windows/SMB/antywirus)."""
        return retry_on_lock(path.read_bytes)

    # ------------------------------------------------------------ odczyt

    @staticmethod
    def _scan(directory: Path) -> list[os.DirEntry[str]]:
        try:
            with os.scandir(directory) as it:
                return [e for e in it if not is_hidden(e.name) and e.name.endswith(JOB_SUFFIX)]
        except FileNotFoundError:
            return []

    def list_queue(self) -> list[QueueEntry]:
        entries = []
        for entry in self._scan(self.queue):
            parsed = parse_queue_name(entry.name)
            if parsed:
                entries.append(QueueEntry(Path(entry.path), parsed[0], parsed[1]))
        return entries

    def list_running(self) -> list[RunningEntry]:
        entries = []
        for entry in self._scan(self.running):
            parsed = parse_running_name(entry.name)
            if parsed:
                entries.append(RunningEntry(Path(entry.path), *parsed))
        return entries

    def list_json(self, directory: Path) -> list[Path]:
        try:
            with os.scandir(directory) as it:
                return [
                    Path(e.path) for e in it
                    if e.name.endswith(".json") and not is_hidden(e.name) and e.is_file()
                ]
        except FileNotFoundError:
            return []

    # ------------------------------------------------------------ ścieżki

    def claim_path(self, job_id: str, gen: int, node_id: str) -> Path:
        return self.running / running_name(job_id, gen, node_id)

    def queue_path(self, job_id: str, gen: int) -> Path:
        return self.queue / queue_name(job_id, gen)

    def log_path(self, job_id: str) -> Path:
        return self.logs / f"{job_id}.log"

    def heartbeat_path(self, node_id: str) -> Path:
        return self.nodes / f"{node_id}.json"

    def events_path(self, node_id: str) -> Path:
        return self.events / f"{node_id}.jsonl"
