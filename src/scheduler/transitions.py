"""Przejścia stanu zadania. Wykonuje je wyłącznie posiadacz tokenu ``.end``.

Maszyna stanów (generacja ``g`` rośnie przy każdym powrocie do kolejki)::

    queue/X__gN ──[token .claim]──▶ running/X__gN__node ──[token .end]──┬──▶ done/X
                                                                        ├──▶ failed/X
                                                                        └──▶ queue/X__g(N+1)

Każda generacja ma dokładnie jeden token ``.claim`` i jeden ``.end``, więc
każde przejście wykona dokładnie jeden węzeł.
"""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable
from pathlib import Path

from scheduler.models import Job, JobResult
from scheduler.storage import SharedDir

log = logging.getLogger(__name__)

MAX_TOKEN_CHAIN = 8


def acquire_end(
    shared: SharedDir,
    job_id: str,
    gen: int,
    me: str,
    is_dead: Callable[[str], bool] | None = None,
) -> bool:
    """Próbuje zostać jedynym węzłem, który zamknie generację ``gen`` zadania.

    Właściciel zadania (``is_dead=None``) próbuje raz: jeśli token już istnieje,
    ktoś inny uznał go za martwego i przejął zadanie.

    Węzeł sprzątający (``is_dead`` podane) może natrafić na token, którego
    posiadacz sam umarł w trakcie sprzątania. Wtedy przechodzi do kolejnego
    tokenu w łańcuchu, nazwanego od martwego posiadacza (``X__gN.end~<węzeł>``).
    Nazwa jest unikalna dla każdego martwego posiadacza, więc i tu wygrywa jeden.
    """
    token = shared.end_token(job_id, gen)
    for _ in range(MAX_TOKEN_CHAIN):
        if shared.try_create_token(token, me):
            return True
        if is_dead is None:
            return False
        holder = shared.token_owner(token)
        if holder is None or holder == me or not is_dead(holder):
            return False
        token = token.with_name(f"{token.name}~{holder}")
    return False


def finalize(shared: SharedDir, src: Path, directory: Path, gen: int, result: JobResult) -> bool:
    """Przenosi zadanie do ``done/`` lub ``failed/`` i zapisuje raport."""
    if not shared.move(src, directory / f"{result.job_id}.job", overwrite=True):
        log.error("Nie można przenieść %s do %s", src.name, directory.name)
        return False
    try:
        shared.atomic_write(directory / f"{result.job_id}.json", result.model_dump_json(indent=2))
    except OSError as exc:
        log.error("Nie udało się zapisać raportu %s: %s", result.job_id, exc)
    shared.remove_tokens(result.job_id, gen)
    return True


def requeue(
    shared: SharedDir, src: Path, job_id: str, gen: int, job: Job | None, count_failure: bool
) -> Path | None:
    """Oddaje zadanie do kolejki jako nową generację ``gen + 1``.

    Przy nieudanej próbie zapisujemy nową treść z ``failures + 1``. Plik powstaje
    najpierw jako ukryty, potem usuwamy stary i dopiero wtedy ujawniamy nowy,
    więc nigdy nie ma dwóch widocznych kopii zadania.
    """
    target = shared.queue_path(job_id, gen + 1)
    if count_failure and job is not None:
        updated = job.model_copy(update={"failures": job.failures + 1})
        hidden = target.with_name(f".{target.name}.requeue.tmp")
        shared.atomic_write(hidden, updated.model_dump_json(indent=2))
        if not shared.unlink(src):
            with contextlib.suppress(OSError):
                hidden.unlink()
            return None
        if not shared.move(hidden, target):
            log.error("Nie można ujawnić %s (plik pozostał jako %s)", target.name, hidden.name)
            return None
    elif not shared.move(src, target):
        return None
    shared.remove_tokens(job_id, gen)
    return target
