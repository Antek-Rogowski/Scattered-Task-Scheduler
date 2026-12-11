"""Wspólne fixture'y: szybkie ustawienia czasowe i węzeł uruchamiany w wątku."""

from __future__ import annotations

import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from scheduler.config import Settings
from scheduler.models import Job
from scheduler.node import Node
from scheduler.storage import SharedDir

PY = f'"{sys.executable}"'


def py(code: str) -> str:
    """Komenda shell uruchamiająca kod Pythona (działa w sh i cmd.exe)."""
    return f'{PY} -c "{code}"'


def fast_settings(shared: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "shared_dir": shared, "heartbeat_interval": 0.2, "node_timeout": 1.6,
        "poll_interval": 0.05, "max_poll_interval": 0.2, "recovery_interval": 0.3,
        "shutdown_grace": 3.0, "ui": "plain", "aging_per_minute": 0.0,
    }
    values.update(overrides)
    return Settings(**values)


def wait_for(predicate: Callable[[], bool], timeout: float = 20.0, interval: float = 0.05) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("warunek nie został spełniony w czasie")


@pytest.fixture
def shared(tmp_path: Path) -> SharedDir:
    return SharedDir(tmp_path / "shared").ensure()


class NodeRunner:
    """Uruchamia węzły w wątkach i sprząta po teście."""

    def __init__(self, shared: SharedDir) -> None:
        self.shared = shared
        self.nodes: list[tuple[Node, threading.Thread]] = []

    def start(self, **overrides: Any) -> Node:
        node = Node(fast_settings(self.shared.root, **overrides))
        thread = threading.Thread(target=node.run, daemon=True)
        thread.start()
        self.nodes.append((node, thread))
        return node

    def stop_all(self) -> None:
        for node, _ in self.nodes:
            node.request_stop()
        for node, thread in self.nodes:
            thread.join(timeout=15)
            for rj in node.running_jobs():
                rj.cancel("shutdown")


@pytest.fixture
def runner(shared: SharedDir) -> Iterator[NodeRunner]:
    r = NodeRunner(shared)
    yield r
    r.stop_all()


def make_job(command: str, **kwargs: Any) -> Job:
    return Job(command=command, **kwargs)
