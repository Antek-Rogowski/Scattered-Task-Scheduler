"""Testy integracyjne węzła uruchamianego w wątku (prawdziwe procesy zadań)."""

from __future__ import annotations

import json
import time

from conftest import NodeRunner, make_job, py, wait_for

from scheduler.client import submit_job
from scheduler.models import EventKind, JobResult, JobStatus
from scheduler.storage import SharedDir


def results(shared: SharedDir, directory: str = "done") -> dict[str, JobResult]:
    folder = getattr(shared, directory)
    return {p.stem: JobResult.model_validate_json(p.read_bytes()) for p in shared.list_json(folder)}


def heartbeat_state(shared: SharedDir) -> str | None:
    for path in shared.nodes.glob("*.json"):
        try:
            return str(json.loads(path.read_text(encoding="utf-8"))["state"])
        except (OSError, ValueError):
            return None  # plik właśnie podmieniany, więc spróbujemy ponownie
    return None


def kinds(node: object) -> list[EventKind]:
    return [e.kind for e in node.events.recent]  # type: ignore[attr-defined]


def test_executes_job_and_reports(shared: SharedDir, runner: NodeRunner) -> None:
    job_id = submit_job(shared, make_job(py("print('hello from job')")), "hello")
    runner.start()
    wait_for(lambda: job_id in results(shared))
    result = results(shared)[job_id]
    assert result.status == JobStatus.DONE and result.exit_code == 0
    assert "hello from job" in result.output_tail
    assert (shared.done / f"{job_id}.job").exists()
    assert not list(shared.running.iterdir())


def test_job_receives_fencing_token(shared: SharedDir, runner: NodeRunner) -> None:
    job_id = submit_job(shared, make_job(py("import os; print(os.environ['SCHED_FENCING_TOKEN'])")), "tok")
    runner.start()
    wait_for(lambda: job_id in results(shared))
    assert f"{job_id}:1" in results(shared)[job_id].output_tail


def test_failing_job_is_retried_then_failed(shared: SharedDir, runner: NodeRunner) -> None:
    job_id = submit_job(shared, make_job(py("import sys; sys.exit(3)"), max_retries=2), "bad")
    runner.start()
    wait_for(lambda: job_id in results(shared, "failed"))
    result = results(shared, "failed")[job_id]
    assert result.status == JobStatus.FAILED
    assert result.attempt == 3 and result.exit_code == 3
    log = shared.log_path(job_id).read_text(encoding="utf-8")
    assert log.count("=====") == 6  # trzy nagłówki prób (każdy ma dwa znaczniki =====)


def test_timeout_kills_job(shared: SharedDir, runner: NodeRunner) -> None:
    job_id = submit_job(shared, make_job(py("import time; time.sleep(30)"), timeout=1, max_retries=0), "slow")
    runner.start()
    t0 = time.monotonic()
    wait_for(lambda: job_id in results(shared, "failed"), timeout=15)
    assert time.monotonic() - t0 < 10
    assert "timeout" in (results(shared, "failed")[job_id].error or "")


def test_invalid_job_goes_to_failed(shared: SharedDir, runner: NodeRunner) -> None:
    (shared.queue / "broken.job").write_text('{"priority": 5}')
    runner.start()
    wait_for(lambda: "broken" in results(shared, "failed"))
    assert results(shared, "failed")["broken"].status == JobStatus.INVALID


def test_priority_order_single_slot(shared: SharedDir, runner: NodeRunner) -> None:
    ids = [submit_job(shared, make_job(py("print(1)"), priority=p), f"p{p}") for p in (1, 9, 5)]
    runner.start(top_k=1)  # bez tasowania czołówki kolejka jest ściśle priorytetowa
    wait_for(lambda: len(results(shared)) == 3)
    done = sorted(results(shared).values(), key=lambda r: r.finished_at)
    assert [r.job_id for r in done] == [ids[1], ids[2], ids[0]]


def test_lost_ownership_kills_job(shared: SharedDir, runner: NodeRunner) -> None:
    """Gdy ktoś zabierze plik claim, węzeł natychmiast przerywa zadanie i nie publikuje wyniku."""
    job_id = submit_job(shared, make_job(py("import time; time.sleep(30)")), "victim")
    node = runner.start()
    wait_for(lambda: bool(node.running_jobs()))
    rj = node.running_jobs()[0]
    rj.claim_path.rename(shared.root / "stolen.job")
    wait_for(lambda: not node.running_jobs(), timeout=10)
    assert EventKind.LOST in kinds(node)
    assert job_id not in results(shared)


def test_graceful_shutdown_releases_job(shared: SharedDir, runner: NodeRunner) -> None:
    job_id = submit_job(shared, make_job(py("import time; time.sleep(30)")), "long")
    node = runner.start(shutdown_grace=0.5)
    wait_for(lambda: bool(node.running_jobs()))
    node.request_stop()
    # Powrót do kolejki jako nowa generacja, ale bez liczenia nieudanej próby.
    wait_for(lambda: (shared.queue / f"{job_id}__g2.job").exists(), timeout=15)
    assert json.loads((shared.queue / f"{job_id}__g2.job").read_text())["failures"] == 0
    # Stan „stopped” węzeł zapisuje jako ostatni krok zamykania, już po oddaniu zadania.
    wait_for(lambda: heartbeat_state(shared) == "stopped")
    assert EventKind.RELEASED in kinds(node)


def test_self_fencing_when_heartbeat_fails(shared: SharedDir, runner: NodeRunner) -> None:
    """Brak zapisu heartbeatu powoduje, że węzeł sam zabija zadanie, zanim inni uznają go za martwego."""
    submit_job(shared, make_job(py("import time; time.sleep(30)")), "fenced")
    node = runner.start()
    wait_for(lambda: bool(node.running_jobs()))
    old_id = node.node_id

    original = node.heartbeat.shared.atomic_write
    calls = {"blocked": True}

    def flaky_write(path, text):  # type: ignore[no-untyped-def]
        if calls["blocked"] and path.parent == shared.nodes:
            raise OSError("udział niedostępny")
        return original(path, text)

    node.heartbeat.shared.atomic_write = flaky_write  # type: ignore[method-assign]
    t0 = time.monotonic()
    wait_for(lambda: node.fenced, timeout=10)
    fence_time = time.monotonic() - t0
    assert fence_time < node.settings.node_timeout  # przed uznaniem za martwego przez innych
    wait_for(lambda: not node.running_jobs(), timeout=10)

    calls["blocked"] = False
    wait_for(lambda: not node.fenced, timeout=10)
    assert node.node_id != old_id and node.incarnation == 2
    # Zdarzenie FENCED trafiło do dziennika starej inkarnacji.
    assert '"fenced"' in shared.events_path(old_id).read_text(encoding="utf-8")


def test_takeover_from_dead_node(shared: SharedDir, runner: NodeRunner) -> None:
    """Zadanie „martwego” węzła (bez heartbeatu) zostaje przejęte i wykonane."""
    job = make_job(py("print('rescued')"))
    claim = shared.claim_path("orphan", 1, "ghost-0001")
    claim.write_text(job.model_dump_json())
    node = runner.start()
    wait_for(lambda: "orphan" in results(shared), timeout=20)
    result = results(shared)["orphan"]
    assert result.attempt == 2 and result.node_id == node.node_id
    assert node.stats.takeovers == 1
