"""Konfiguracja węzła: wartości domyślne, zmienne środowiskowe i argumenty CLI."""

from __future__ import annotations

import os
import secrets
import socket
from dataclasses import dataclass, field
from pathlib import Path


def _env_float(name: str, default: float) -> float:
    value = os.environ.get(name)
    return float(value) if value else default


def _env_int(name: str, default: int) -> int:
    value = os.environ.get(name)
    return int(value) if value else default


def make_node_id(name: str | None = None) -> str:
    """Tworzy unikalny identyfikator inkarnacji węzła.

    Losowy sufiks sprawia, że po restarcie (albo po wykryciu, że inni uznali nas
    za martwych) węzeł jest traktowany jako nowy uczestnik. Znaki ``_`` są
    zamieniane na ``-``, bo podwójne podkreślenie jest separatorem w nazwach plików.
    """
    base = (name or socket.gethostname()).replace("_", "-").replace(".", "-").lower()
    return f"{base[:24]}-{secrets.token_hex(2)}"


@dataclass
class Settings:
    """Parametry pracy węzła.

    Relacje między czasami są istotne dla poprawności:
    ``heartbeat_interval`` < ``lease_timeout`` < ``node_timeout``.
    Węzeł sam zabija swoje zadania po ``lease_timeout`` bez udanego heartbeatu,
    a inni uznają go za martwego dopiero po ``node_timeout``.
    """

    shared_dir: Path = field(default_factory=lambda: Path(os.environ.get("SCHED_SHARED_DIR", "./shared")))
    node_name: str | None = field(default_factory=lambda: os.environ.get("SCHED_NODE_NAME"))
    slots: int = field(default_factory=lambda: _env_int("SCHED_SLOTS", 1))
    heartbeat_interval: float = field(default_factory=lambda: _env_float("SCHED_HEARTBEAT_INTERVAL", 2.0))
    node_timeout: float = field(default_factory=lambda: _env_float("SCHED_NODE_TIMEOUT", 10.0))
    poll_interval: float = field(default_factory=lambda: _env_float("SCHED_POLL_INTERVAL", 0.5))
    max_poll_interval: float = field(default_factory=lambda: _env_float("SCHED_MAX_POLL_INTERVAL", 5.0))
    aging_per_minute: float = field(default_factory=lambda: _env_float("SCHED_AGING_PER_MINUTE", 1.0))
    top_k: int = field(default_factory=lambda: _env_int("SCHED_TOP_K", 3))
    shutdown_grace: float = field(default_factory=lambda: _env_float("SCHED_SHUTDOWN_GRACE", 20.0))
    recovery_interval: float = field(default_factory=lambda: _env_float("SCHED_RECOVERY_INTERVAL", 3.0))
    ui: str = field(default_factory=lambda: os.environ.get("SCHED_UI", "tui"))
    log_level: str = field(default_factory=lambda: os.environ.get("SCHED_LOG_LEVEL", "INFO"))
    node_id: str = ""

    def __post_init__(self) -> None:
        self.shared_dir = Path(self.shared_dir)
        if not self.node_id:
            self.node_id = make_node_id(self.node_name)
        self.validate()

    @property
    def lease_timeout(self) -> float:
        """Po tylu sekundach bez udanego heartbeatu węzeł przerywa swoje zadania."""
        return self.node_timeout / 2

    def validate(self) -> None:
        if self.slots < 1:
            raise ValueError("slots musi być >= 1")
        if self.heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval musi być > 0")
        if self.lease_timeout <= self.heartbeat_interval:
            raise ValueError(
                "node_timeout musi być co najmniej 2x większy niż heartbeat_interval "
                f"(teraz {self.node_timeout} vs {self.heartbeat_interval})"
            )
        if self.ui not in ("tui", "plain"):
            raise ValueError("ui musi być 'tui' albo 'plain'")
