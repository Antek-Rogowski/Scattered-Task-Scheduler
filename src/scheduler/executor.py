"""Uruchamianie komend zadań w osobnych procesach z timeoutem i możliwością przerwania."""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from scheduler.models import Job, utc_now

IS_WINDOWS = sys.platform == "win32"
KILL_GRACE = 2.0  # ile czekamy po SIGTERM, zanim użyjemy SIGKILL


@dataclass
class ExecutionOutcome:
    exit_code: int | None
    started_at: datetime
    duration: float
    timed_out: bool = False
    cancel_reason: str | None = None

    @property
    def succeeded(self) -> bool:
        return self.exit_code == 0 and not self.timed_out and self.cancel_reason is None


class ProcessHandle:
    """Proces zadania, który można bezpiecznie zabić z dowolnego wątku.

    Komenda startuje w nowej grupie procesów, dzięki czemu zabijamy całe
    drzewo (powłokę i jej dzieci), a nie tylko ``/bin/sh``.
    """

    def __init__(self) -> None:
        self._proc: subprocess.Popen[bytes] | None = None
        self._lock = threading.Lock()
        self._cancel_reason: str | None = None

    @property
    def cancel_reason(self) -> str | None:
        return self._cancel_reason

    def get_cancel_reason(self) -> str | None:
        return self._cancel_reason

    def attach(self, proc: subprocess.Popen[bytes]) -> None:
        with self._lock:
            self._proc = proc
            already_cancelled = self._cancel_reason is not None
        if already_cancelled:
            self._kill_tree()

    def cancel(self, reason: str) -> None:
        """Przerywa zadanie. Pierwszy podany powód wygrywa."""
        with self._lock:
            if self._cancel_reason is None:
                self._cancel_reason = reason
        self._kill_tree()

    def _kill_tree(self) -> None:
        proc = self._proc
        if proc is None or proc.poll() is not None:
            return
        if sys.platform == "win32":
            # Na Windows nie ma grup procesów POSIX, więc taskkill /T zabija całe drzewo.
            subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False,
            )
        else:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=KILL_GRACE)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.killpg(proc.pid, signal.SIGKILL)


# Nowa grupa procesów, dzięki której zabijamy całe drzewo procesów zadania.
_CREATION_FLAGS: int = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)


def run_job(
    job: Job,
    log_path: Path,
    handle: ProcessHandle,
    extra_env: dict[str, str] | None = None,
    header: str = "",
) -> ExecutionOutcome:
    """Uruchamia komendę zadania i czeka na jej koniec (albo timeout/przerwanie).

    Wyjście (stdout + stderr) trafia prosto do pliku logu w katalogu
    współdzielonym, więc dashboard i inne węzły mogą je podglądać.
    """
    env = {**os.environ, **job.env, **(extra_env or {})}
    started_at = utc_now()
    t0 = time.monotonic()

    with open(log_path, "ab") as log:
        if header:
            log.write(header.encode("utf-8"))
            log.flush()
        if handle.cancel_reason:
            return ExecutionOutcome(None, started_at, 0.0, cancel_reason=handle.cancel_reason)
        try:
            # Komenda startuje przez strażnika (scheduler.guard). Otwarty pipe na jego stdin
            # działa jak „dead man's switch”: gdy węzeł zginie, zadanie zginie razem z nim.
            proc = subprocess.Popen(
                [sys.executable, "-m", "scheduler.guard", job.command],
                stdin=subprocess.PIPE,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=env,
                creationflags=_CREATION_FLAGS,
                start_new_session=not IS_WINDOWS,
            )
        except OSError as exc:
            log.write(f"\n[scheduler] nie udało się uruchomić procesu: {exc}\n".encode())
            return ExecutionOutcome(127, started_at, time.monotonic() - t0)

        handle.attach(proc)
        timed_out = False
        try:
            proc.wait(timeout=job.timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            handle.cancel("timeout")
            proc.wait()
        finally:
            if proc.stdin:
                with contextlib.suppress(OSError):
                    proc.stdin.close()

    reason = handle.get_cancel_reason()
    if reason == "timeout":
        reason = None
    return ExecutionOutcome(
        exit_code=proc.returncode,
        started_at=started_at,
        duration=time.monotonic() - t0,
        timed_out=timed_out,
        cancel_reason=reason,
    )


def read_tail(path: Path, max_bytes: int = 2048) -> str:
    """Zwraca końcówkę pliku logu (do raportu i podglądu)."""
    try:
        with open(path, "rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - max_bytes))
            return handle.read().decode("utf-8", errors="replace")
    except OSError:
        return ""
