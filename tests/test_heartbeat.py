from __future__ import annotations

from datetime import UTC, datetime

from scheduler.heartbeat import HeartbeatWriter, PeerHealth, PeerMonitor
from scheduler.models import Heartbeat, NodeState
from scheduler.storage import SharedDir


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def write_hb(shared: SharedDir, node_id: str, seq: int, state: NodeState = NodeState.IDLE) -> None:
    hb = Heartbeat(node_id=node_id, host="h", pid=1, seq=seq, state=state, slots=1,
                   started_at=datetime.now(UTC))
    shared.atomic_write(shared.heartbeat_path(node_id), hb.model_dump_json())


def test_peer_lifecycle_alive_suspect_dead(shared: SharedDir) -> None:
    clock = FakeClock()
    monitor = PeerMonitor(shared, node_timeout=10, clock=clock)
    write_hb(shared, "a", 1)
    assert monitor.refresh()["a"].health == PeerHealth.ALIVE

    clock.now += 6
    assert monitor.refresh()["a"].health == PeerHealth.SUSPECT
    clock.now += 5
    assert monitor.refresh()["a"].health == PeerHealth.DEAD
    assert monitor.is_dead("a")


def test_seq_change_resets_silence(shared: SharedDir) -> None:
    clock = FakeClock()
    monitor = PeerMonitor(shared, node_timeout=10, clock=clock)
    write_hb(shared, "a", 1)
    monitor.refresh()
    clock.now += 9
    write_hb(shared, "a", 2)
    clock.now += 9  # 18 s od startu, ale tylko 9 s od zmiany seq
    assert monitor.refresh()["a"].health != PeerHealth.DEAD


def test_wall_clock_in_file_is_ignored(shared: SharedDir) -> None:
    """Znacznik czasu z innej maszyny (np. sprzed roku) nie wpływa na ocenę."""
    clock = FakeClock()
    monitor = PeerMonitor(shared, node_timeout=10, clock=clock)
    hb = Heartbeat(node_id="skewed", host="h", pid=1, seq=1, state=NodeState.IDLE, slots=1,
                   started_at=datetime(2000, 1, 1, tzinfo=UTC), wall_time=datetime(2000, 1, 1, tzinfo=UTC))
    shared.atomic_write(shared.heartbeat_path("skewed"), hb.model_dump_json())
    assert monitor.refresh()["skewed"].health == PeerHealth.ALIVE


def test_stopped_node_is_immediately_reclaimable(shared: SharedDir) -> None:
    monitor = PeerMonitor(shared, node_timeout=10, clock=FakeClock())
    write_hb(shared, "a", 5, NodeState.STOPPED)
    monitor.refresh()
    assert monitor.is_dead("a")


def test_unknown_node_gets_grace_period(shared: SharedDir) -> None:
    clock = FakeClock()
    monitor = PeerMonitor(shared, node_timeout=10, clock=clock)
    monitor.refresh()
    assert not monitor.is_dead("ghost")  # pierwszy raz słyszymy o nim z nazwy pliku
    clock.now += 11
    assert monitor.is_dead("ghost")


def test_corrupted_heartbeat_is_skipped(shared: SharedDir) -> None:
    (shared.nodes / "bad.json").write_text("{oops")
    assert PeerMonitor(shared, 10).refresh() == {}


def test_writer_updates_last_success_only_on_success(shared: SharedDir) -> None:
    clock = FakeClock()

    def snapshot(seq: int) -> Heartbeat:
        return Heartbeat(node_id="w", host="h", pid=1, seq=seq, state=NodeState.IDLE, slots=1,
                         started_at=datetime.now(UTC))

    writer = HeartbeatWriter(shared, snapshot, interval=1, clock=clock)
    clock.now += 5
    assert writer.beat()
    assert writer.last_success == clock.now

    def broken(*_: object) -> None:
        raise OSError("share unavailable")

    writer.shared.atomic_write = broken  # type: ignore[method-assign]
    clock.now += 5
    assert not writer.beat()
    assert writer.last_success == clock.now - 5
    assert writer.failures == 1


def test_writer_goes_silent_after_lease_expired(shared: SharedDir) -> None:
    """Po odmrożeniu procesu wątek heartbeat nie może „ożywić” starego ID węzła."""
    clock = FakeClock()

    def snapshot(seq: int) -> Heartbeat:
        return Heartbeat(node_id="z", host="h", pid=1, seq=seq, state=NodeState.IDLE, slots=1,
                         started_at=datetime.now(UTC))

    writer = HeartbeatWriter(shared, snapshot, interval=1, clock=clock, lease_timeout=5)
    writer.beat()
    clock.now += 4
    assert not writer.lease_expired()
    clock.now += 2
    assert writer.lease_expired()
