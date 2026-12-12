"""Testy całego klastra: kilka prawdziwych procesów węzłów na jednym katalogu.

To główny dowód dwóch wymagań projektu:
* żadne zadanie nie jest wykonywane przez dwa węzły jednocześnie,
* system kończy całą pracę, czyli nie ma zakleszczeń (globalny timeout testu),
  nawet gdy węzły giną w trakcie pracy.
"""

from __future__ import annotations

import itertools
import os
import random
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import pytest
from conftest import wait_for

from scheduler.client import submit_job
from scheduler.models import Job
from scheduler.storage import SharedDir

LEDGER_SCRIPT = Path(__file__).parent / "helpers" / "ledger_job.py"

FAST_ENV = {
    "SCHED_HEARTBEAT_INTERVAL": "0.4",
    "SCHED_NODE_TIMEOUT": "5",  # lease 2.5 s: zapas na wolne runnery CI
    "SCHED_POLL_INTERVAL": "0.05",
    "SCHED_MAX_POLL_INTERVAL": "0.3",
    "SCHED_RECOVERY_INTERVAL": "0.4",
    "SCHED_SHUTDOWN_GRACE": "2",
    "SCHED_UI": "plain",
}


def spawn_node(shared: SharedDir, name: str, logs: Path) -> subprocess.Popen[bytes]:
    env = {**os.environ, **FAST_ENV}
    out = open(logs / f"{name}.out", "wb")  # noqa: SIM115 - zamykany razem z procesem
    return subprocess.Popen(
        [sys.executable, "-m", "scheduler", "node", "--shared", str(shared.root), "--name", name],
        stdout=out, stderr=subprocess.STDOUT, env=env,
    )


def submit_ledger_jobs(shared: SharedDir, ledger: Path, count: int, durations: tuple[float, float]) -> set[str]:
    rng = random.Random(42)
    ids = set()
    for i in range(count):
        command = f'"{sys.executable}" "{LEDGER_SCRIPT}" "{ledger}" {rng.uniform(*durations):.2f}'
        ids.add(submit_job(shared, Job(command=command, priority=rng.randint(0, 10), max_retries=5), f"t{i}"))
    return ids


def read_ledger(ledger: Path) -> dict[str, list[tuple[float, float, bool]]]:
    """job_id -> lista wykonań (start, koniec, czy dobiegło końca)."""
    runs: dict[str, list[tuple[float, float, bool]]] = defaultdict(list)
    for path in ledger.glob("*.log"):
        lines = path.read_text(encoding="utf-8").split()
        stamps = [float(x) for x in lines if x != "END"]
        if stamps:
            runs[path.name.split("__")[0]].append((stamps[0], stamps[-1], lines[-1] == "END"))
    return runs


def assert_no_overlap(runs: dict[str, list[tuple[float, float, bool]]]) -> None:
    for job_id, executions in runs.items():
        executions.sort()
        for (_, prev_end, _), (next_start, _, _) in itertools.pairwise(executions):
            assert next_start > prev_end, f"{job_id}: wykonania nakładają się w czasie!"


def in_progress_runs(ledger: Path, node_prefix: str) -> int:
    """Ile wykonań danego węzła już pisze do księgi i jeszcze się nie skończyło."""
    count = 0
    for path in ledger.glob(f"*__{node_prefix}-*__*.log"):
        try:
            lines = path.read_text(encoding="utf-8").split()
        except OSError:
            continue
        if lines and lines[-1] != "END":
            count += 1
    return count


def stop_all(procs: list[subprocess.Popen[bytes]]) -> None:
    for proc in procs:
        if proc.poll() is None:
            proc.kill()
    for proc in procs:
        proc.wait(timeout=10)


@pytest.fixture
def cluster(shared: SharedDir, tmp_path: Path):  # type: ignore[no-untyped-def]
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    logs = tmp_path / "logs"
    logs.mkdir()
    procs: list[subprocess.Popen[bytes]] = []
    yield shared, ledger, logs, procs
    stop_all(procs)


def done_count(shared: SharedDir) -> int:
    return len(shared.list_json(shared.done))


@pytest.mark.timeout(180)
def test_many_nodes_each_job_exactly_once(cluster) -> None:  # type: ignore[no-untyped-def]
    shared, ledger, logs, procs = cluster
    ids = submit_ledger_jobs(shared, ledger, count=80, durations=(0.05, 0.3))
    procs += [spawn_node(shared, f"race{i}", logs) for i in range(5)]

    wait_for(lambda: done_count(shared) == len(ids), timeout=150, interval=0.3)

    runs = read_ledger(ledger)
    assert set(runs) == ids
    assert all(len(r) == 1 for r in runs.values()), "jakieś zadanie wykonano więcej niż raz"
    assert not shared.list_json(shared.failed)
    assert not list(shared.running.iterdir())
    # Wszystkie tokeny zadań zostały posprzątane.
    assert not [t for t in shared.list_tokens() if not t.startswith("node-")]
    nodes_used = {p.name.split("__")[2] for p in ledger.glob("*.log")}
    assert len(nodes_used) > 1, "praca nie została rozdzielona między węzły"


@pytest.mark.timeout(180)
def test_chaos_killed_nodes_no_concurrent_execution(cluster) -> None:  # type: ignore[no-untyped-def]
    """Twarde zabijanie węzłów (kill -9) w trakcie pracy.

    Zadania zabitych węzłów muszą zostać przejęte i dokończone, a żadne
    wykonania tego samego zadania nie mogą się nakładać w czasie.
    """
    shared, ledger, logs, procs = cluster
    ids = submit_ledger_jobs(shared, ledger, count=40, durations=(1.0, 2.5))
    procs += [spawn_node(shared, f"chaos{i}", logs) for i in range(5)]

    # Zabijamy dopiero wtedy, gdy ofiary naprawdę wykonują zadanie (piszą do księgi).
    # Stałe opóźnienie zawodziło na wolnych runnerach, bo start procesu bywa tam długi.
    wait_for(lambda: all(in_progress_runs(ledger, f"chaos{i}") for i in (0, 1)), timeout=60, interval=0.02)
    victims = procs[:2]
    for proc in victims:
        proc.kill()  # SIGKILL / TerminateProcess, bez szansy na sprzątanie

    wait_for(lambda: done_count(shared) == len(ids), timeout=150, interval=0.3)

    runs = read_ledger(ledger)
    assert set(runs) == ids
    assert_no_overlap(runs)
    interrupted = sum(1 for r in runs.values() for run in r if not run[2])
    assert interrupted >= 1, "zabite węzły powinny były coś wykonywać"
    completed = {job for job, r in runs.items() if any(done for *_, done in r)}
    assert completed == ids
    assert not shared.list_json(shared.failed)
