from __future__ import annotations

import threading

import pytest

from scheduler.storage import (
    SharedDir,
    is_hidden,
    parse_queue_name,
    parse_running_name,
    queue_name,
    running_name,
    sanitize_job_id,
)


@pytest.mark.parametrize(("job_id", "gen"), [("render-1", 1), ("a.b-c", 3), ("x_y", 12)])
def test_queue_name_roundtrip(job_id: str, gen: int) -> None:
    assert parse_queue_name(queue_name(job_id, gen)) == (job_id, gen)


def test_queue_name_first_generation_has_no_suffix() -> None:
    assert queue_name("job", 1) == "job.job"
    assert queue_name("job", 2) == "job__g2.job"


def test_running_name_roundtrip() -> None:
    name = running_name("my__weird-job", 2, "host-ab12")
    assert parse_running_name(name) == ("my__weird-job", 2, "host-ab12")


def test_parse_rejects_garbage() -> None:
    assert parse_queue_name("notes.txt") is None
    assert parse_running_name("job.job") is None


def test_sanitize_job_id() -> None:
    assert sanitize_job_id("Raport Q3 / 2026") == "Raport-Q3-2026"
    assert "__" not in sanitize_job_id("a____b")
    assert sanitize_job_id("...") == "job"


def test_hidden_files() -> None:
    assert is_hidden(".tmp-file")
    assert is_hidden("job.job.tmp")
    assert not is_hidden("job.job")


def test_atomic_write_leaves_no_temp_files(shared: SharedDir) -> None:
    target = shared.nodes / "n.json"
    shared.atomic_write(target, '{"a": 1}')
    shared.atomic_write(target, '{"a": 2}')
    assert target.read_text() == '{"a": 2}'
    assert [p.name for p in shared.nodes.iterdir() if p.is_file()] == ["n.json"]


def test_list_queue_ignores_hidden_and_foreign(shared: SharedDir) -> None:
    (shared.queue / "a.job").write_text("{}")
    (shared.queue / "b__g2.job").write_text("{}")
    (shared.queue / ".c.job.123.tmp").write_text("{}")
    (shared.queue / "readme.txt").write_text("x")
    entries = sorted((e.job_id, e.gen) for e in shared.list_queue())
    assert entries == [("a", 1), ("b", 2)]


def _race(contenders: int, action: object) -> list[int]:
    barrier = threading.Barrier(contenders)
    wins: list[int] = []

    def run(i: int) -> None:
        barrier.wait()
        if action(i):  # type: ignore[operator]
            wins.append(i)

    threads = [threading.Thread(target=run, args=(i,)) for i in range(contenders)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return wins


def test_tokens_are_exclusive(shared: SharedDir) -> None:
    """O_EXCL: z wielu jednoczesnych prób utworzenia tokenu udaje się dokładnie jedna."""
    for round_no in range(50):
        token = shared.claim_token(f"job{round_no}", 1)
        wins = _race(8, lambda i, token=token: SharedDir.try_create_token(token, f"n{i}"))
        assert len(wins) == 1
        assert SharedDir.token_owner(token) == f"n{wins[0]}"


def test_remove_tokens_only_for_given_generation(shared: SharedDir) -> None:
    for gen in (1, 2):
        SharedDir.try_create_token(shared.claim_token("a", gen), "n")
        SharedDir.try_create_token(shared.end_token("a", gen), "n")
    SharedDir.try_create_token(shared.claim_token("a-b", 1), "n")
    shared.remove_tokens("a", 1)
    assert sorted(shared.list_tokens()) == ["a-b__g1.claim", "a__g2.claim", "a__g2.end"]


def test_move_missing_source_returns_false(shared: SharedDir) -> None:
    assert not SharedDir.move(shared.queue / "nope.job", shared.running / "x.job")
