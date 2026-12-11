"""Interfejs terminalowy (Rich): panel pojedynczego węzła i monitor całego klastra."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from rich import box
from rich.console import Group, RenderableType
from rich.layout import Layout
from rich.panel import Panel
from rich.progress_bar import ProgressBar
from rich.table import Table
from rich.text import Text

from scheduler.heartbeat import PeerHealth

if TYPE_CHECKING:
    from scheduler.cluster import ClusterView
    from scheduler.node import Node

ACCENT = "bright_cyan"

EVENT_STYLE: dict[str, tuple[str, str]] = {
    "node_up": ("▲", "bright_green"),
    "node_down": ("▼", "grey62"),
    "claimed": ("◆", "cyan"),
    "started": ("▶", "bright_blue"),
    "finished": ("✔", "bright_green"),
    "failed": ("✖", "bright_red"),
    "retry": ("↻", "yellow"),
    "invalid": ("⚠", "magenta"),
    "takeover": ("⚡", "bold yellow"),
    "node_dead": ("☠", "bold red"),
    "fenced": ("⛔", "bold red"),
    "lost": ("⚠", "red"),
    "released": ("⏏", "cyan"),
}

HEALTH_STYLE = {
    PeerHealth.ALIVE.value: ("●", "bright_green"),
    PeerHealth.SUSPECT.value: ("◐", "yellow"),
    PeerHealth.DEAD.value: ("✖", "bright_red"),
    PeerHealth.STOPPED.value: ("○", "grey50"),
}


def priority_badge(priority: int) -> Text:
    """Kolorowy „pasek” priorytetu 0–10."""
    colors = ["grey50", "grey62", "blue", "blue", "cyan", "green", "green",
              "yellow", "dark_orange", "red", "bold bright_red"]
    style = colors[max(0, min(10, priority))]
    return Text(f"{'▮' * (priority // 2 + 1):<6}", style=style) + Text(f"{priority:>2}", style=style)


def _age(iso_or_dt: str | datetime | None) -> str:
    if iso_or_dt is None:
        return "-"
    dt = datetime.fromisoformat(iso_or_dt) if isinstance(iso_or_dt, str) else iso_or_dt
    seconds = max(0, int((datetime.now(UTC) - dt).total_seconds()))
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"


def _short(text: str, width: int) -> str:
    return text if len(text) <= width else text[: width - 1] + "…"


def events_table(events: list[dict[str, Any]], limit: int, show_node: bool = True) -> Table:
    table = Table(box=None, show_header=False, expand=True, padding=(0, 1))
    table.add_column(style="grey50", no_wrap=True, width=8)
    table.add_column(width=2, no_wrap=True)
    if show_node:
        table.add_column(style="grey70", no_wrap=True, max_width=18)
    table.add_column(no_wrap=True, max_width=28)
    table.add_column(ratio=1, overflow="ellipsis", no_wrap=True)
    for ev in events[:limit]:
        icon, style = EVENT_STYLE.get(ev["kind"], ("•", "white"))
        ts = datetime.fromisoformat(ev["ts"]).astimezone().strftime("%H:%M:%S")
        row: list[RenderableType] = [ts, Text(icon, style=style)]
        if show_node:
            row.append(ev["node_id"])
        row += [Text(ev.get("job_id") or "", style="bold"), Text(ev.get("message", ""), style=style)]
        table.add_row(*row)
    return table


def queue_table(queue: list[dict[str, Any]], limit: int) -> Table:
    table = Table(box=box.SIMPLE_HEAD, expand=True, header_style="bold grey70", pad_edge=False)
    table.add_column("#", style="grey50", width=3, justify="right")
    table.add_column("priorytet", width=10, no_wrap=True)
    table.add_column("zadanie", style="bold", no_wrap=True, max_width=30)
    table.add_column("próba", justify="center", width=5)
    table.add_column("wiek", justify="right", width=7, style="grey62")
    table.add_column("komenda", ratio=1, no_wrap=True, overflow="ellipsis", style="grey70")
    for i, job in enumerate(queue[:limit], 1):
        name = Text(job["job_id"], style="bold magenta" if not job.get("valid", True) else "bold")
        table.add_row(
            str(i), priority_badge(job["priority"]), name, str(job["attempt"]),
            _age(job.get("created_at")), job.get("command", ""),
        )
    if len(queue) > limit:
        table.caption = f"… i {len(queue) - limit} więcej"
    if not queue:
        table.add_row("", "", Text("kolejka pusta ✨", style="grey50"), "", "", "")
    return table


def nodes_table(nodes: list[dict[str, Any]], me: str | None = None) -> Table:
    table = Table(box=box.SIMPLE_HEAD, expand=True, header_style="bold grey70", pad_edge=False)
    table.add_column("", width=1)
    table.add_column("węzeł", no_wrap=True, ratio=1, overflow="ellipsis")
    table.add_column("stan", no_wrap=True, width=8)
    table.add_column("✔", justify="right", style="green", width=4, no_wrap=True)
    table.add_column("✖", justify="right", style="red", width=3, no_wrap=True)
    table.add_column("⚡", justify="right", style="yellow", width=3, no_wrap=True)
    table.add_column("cisza", justify="right", style="grey62", width=5, no_wrap=True)
    for node in nodes:
        icon, style = HEALTH_STYLE.get(node["health"], ("?", "white"))
        name = Text(node["node_id"], style="bold " + ACCENT if node["node_id"] == me else "")
        state = node["health"] if node["health"] in ("dead", "stopped") else node["state"]
        silence = "-" if node.get("silence") is None else f"{node['silence']:.0f}s"
        table.add_row(
            Text(icon, style=style), name, Text(state, style=style),
            str(node["jobs_done"]), str(node["jobs_failed"]), str(node["takeovers"]), silence,
        )
    return table


# --------------------------------------------------------------------- węzeł


class NodeDashboard:
    """Panel na żywo dla jednego węzła (``scheduler node --ui tui``)."""

    def __init__(self, node: Node) -> None:
        self.node = node

    def _header(self) -> Panel:
        node = self.node
        lease = node.lease_remaining()
        lease_ratio = max(0.0, lease / node.settings.lease_timeout)
        beat = "♥" if int(time.time() * 2) % 2 else "♡"
        beat_style = "bold red" if lease_ratio < 0.35 else "bold bright_magenta"
        state_style = {"busy": "bold yellow", "idle": "bold green", "draining": "bold cyan"}.get(
            node.state.value, "white")

        title = Text.assemble(
            ("⬢ SCATTERED SCHEDULER", f"bold {ACCENT}"), ("  │  ", "grey37"),
            ("węzeł ", "grey62"), (node.node_id, "bold white"),
            ("  inkarnacja ", "grey62"), (f"#{node.incarnation}", "bold"),
            ("  │  ", "grey37"), (node.state.value.upper(), state_style),
        )
        if node.fenced:
            title.append("  ⛔ FENCED", style="bold white on red")
        right = Text.assemble(
            (beat, beat_style), (f" seq {node.heartbeat.seq}", "grey70"),
            ("   lease ", "grey62"), (f"{max(0.0, lease):4.1f}s", beat_style),
        )
        grid = Table.grid(expand=True)
        grid.add_column(ratio=1)
        grid.add_column(justify="right")
        grid.add_row(title, right)
        bar = ProgressBar(total=1.0, completed=lease_ratio, width=None,
                          complete_style="bright_magenta" if lease_ratio >= 0.35 else "red",
                          finished_style="bright_magenta")
        return Panel(Group(grid, bar), box=box.HEAVY, border_style=ACCENT, padding=(0, 1))

    def _running(self) -> Panel:
        rows: list[RenderableType] = []
        for rj in self.node.running_jobs():
            elapsed = time.monotonic() - rj.started_mono
            ratio = min(1.0, elapsed / rj.job.timeout)
            head = Text.assemble(
                ("▶ ", "bright_blue"), (rj.job_id, "bold"), ("  próba ", "grey62"),
                (f"{rj.attempt}/{rj.max_attempts}", "bold"), ("  ", ""),
            )
            head += priority_badge(rj.job.priority)
            head += Text(f"   {elapsed:5.1f}s / {rj.job.timeout:.0f}s", "grey70")
            rows += [
                head,
                ProgressBar(total=1.0, completed=ratio, width=None, complete_style="bright_blue"),
                Text(f"  $ {_short(rj.job.command, 200)}", style="grey62", no_wrap=True, overflow="ellipsis"),
            ]
        free = self.node.free_slots()
        for _ in range(max(0, free)):
            rows.append(Text("○ wolny slot, czekam na zadanie…", style="grey42"))
        return Panel(Group(*rows), title="[bold]Wykonywane[/]", title_align="left",
                     border_style="bright_blue", box=box.ROUNDED)

    def _queue(self) -> Panel:
        queue = [
            {"job_id": c.entry.job_id, "attempt": c.meta.failures + 1, "priority": c.meta.priority,
             "created_at": c.meta.created_at, "command": c.meta.command, "valid": c.meta.valid}
            for c in self.node.selector.last_snapshot
        ]
        return Panel(queue_table(queue, 8), title=f"[bold]Kolejka[/] [grey62]({len(queue)})[/]",
                     title_align="left", border_style="magenta", box=box.ROUNDED)

    def _peers(self) -> Panel:
        nodes = []
        for status in self.node.monitor.statuses.values():
            hb = status.heartbeat
            if hb is None:
                continue
            nodes.append({
                "node_id": status.node_id, "health": status.health.value, "state": hb.state.value,
                "jobs_done": hb.jobs_done, "jobs_failed": hb.jobs_failed, "takeovers": hb.takeovers,
                "silence": status.silence,
            })
        nodes.sort(key=lambda n: n["node_id"])
        return Panel(nodes_table(nodes, self.node.node_id), title="[bold]Węzły klastra[/]",
                     title_align="left", border_style="green", box=box.ROUNDED)

    def _stats(self) -> Panel:
        s = self.node.stats
        uptime = _age(self.node.started_at)
        grid = Table.grid(expand=True, padding=(0, 2))
        for _ in range(4):
            grid.add_column(justify="center", ratio=1)
        grid.add_row(
            Text.assemble((f"{s.jobs_done}\n", "bold bright_green"), ("wykonane", "grey62")),
            Text.assemble((f"{s.jobs_failed}\n", "bold bright_red"), ("błędy", "grey62")),
            Text.assemble((f"{s.takeovers}\n", "bold yellow"), ("przejęcia", "grey62")),
            Text.assemble((f"{uptime}\n", "bold"), ("uptime", "grey62")),
        )
        return Panel(grid, border_style="grey37", box=box.ROUNDED)

    def _events(self) -> Panel:
        events = [e.model_dump(mode="json") for e in reversed(self.node.events.recent)]
        return Panel(events_table(events, 12, show_node=False), title="[bold]Zdarzenia[/]",
                     title_align="left", border_style="yellow", box=box.ROUNDED)

    def __rich__(self) -> Layout:
        layout = Layout()
        layout.split_column(
            Layout(self._header(), name="header", size=4),
            Layout(name="body", ratio=1),
            Layout(self._events(), name="events", size=14),
        )
        layout["body"].split_row(Layout(name="left", ratio=3), Layout(name="right", ratio=2))
        slots = self.node.settings.slots
        layout["left"].split_column(
            Layout(self._running(), size=3 * slots + 2), Layout(self._queue(), ratio=1)
        )
        layout["right"].split_column(Layout(self._stats(), size=4), Layout(self._peers(), ratio=1))
        return layout


# --------------------------------------------------------------------- klaster


class ClusterDashboard:
    """Monitor całego klastra w terminalu (``scheduler monitor``)."""

    def __init__(self, view: ClusterView, refresh_every: float = 1.0) -> None:
        self.view = view
        self.refresh_every = refresh_every
        self._snap: dict[str, Any] | None = None
        self._taken = 0.0

    def snapshot(self) -> dict[str, Any]:
        if self._snap is None or time.monotonic() - self._taken > self.refresh_every:
            self._snap = self.view.snapshot()
            self._taken = time.monotonic()
        return self._snap

    def _tiles(self, totals: dict[str, int]) -> Table:
        grid = Table.grid(expand=True, padding=(0, 1))
        spec = [
            ("węzły", totals["nodes_alive"], "bright_green"), ("w kolejce", totals["queued"], "magenta"),
            ("wykonywane", totals["running"], "bright_blue"), ("gotowe", totals["done"], "green"),
            ("błędy", totals["failed"], "bright_red"), ("przejęcia", totals["takeovers"], "yellow"),
        ]
        for _ in spec:
            grid.add_column(ratio=1)
        grid.add_row(*[
            Panel(Text.assemble((f"{value}\n", f"bold {color}"), (label, "grey62"), justify="center"),
                  border_style=color, box=box.ROUNDED)
            for label, value, color in spec
        ])
        return grid

    def _running(self, running: list[dict[str, Any]]) -> Table:
        table = Table(box=box.SIMPLE_HEAD, expand=True, header_style="bold grey70", pad_edge=False)
        table.add_column("zadanie", style="bold", no_wrap=True, max_width=30)
        table.add_column("węzeł", no_wrap=True, max_width=22)
        table.add_column("priorytet", width=10)
        table.add_column("czas", justify="right", width=7)
        table.add_column("komenda", ratio=1, no_wrap=True, overflow="ellipsis", style="grey70")
        for job in running:
            node = Text(job["node_id"], style="bold red" if job["orphaned"] else ACCENT)
            if job["orphaned"]:
                node.append(" ☠")
            table.add_row(job["job_id"], node, priority_badge(job["priority"]),
                          _age(job["started_at"]), job["command"])
        if not running:
            table.add_row(Text("nic się nie wykonuje", style="grey50"), "", "", "", "")
        return table

    def _recent(self, recent: list[dict[str, Any]]) -> Table:
        table = Table(box=box.SIMPLE_HEAD, expand=True, header_style="bold grey70", pad_edge=False)
        table.add_column("", width=2)
        table.add_column("zadanie", no_wrap=True, max_width=30)
        table.add_column("węzeł", no_wrap=True, max_width=22, style="grey70")
        table.add_column("próba", justify="center")
        table.add_column("czas", justify="right")
        table.add_column("info", ratio=1, no_wrap=True, overflow="ellipsis", style="grey62")
        for r in recent[:12]:
            ok = r["status"] == "done"
            table.add_row(
                Text("✔" if ok else "✖", style="bright_green" if ok else "bright_red"),
                r["job_id"], r["node_id"] or "-", str(r["attempt"]),
                f"{r['duration']:.1f}s" if r["duration"] is not None else "-",
                r["error"] or f"exit {r['exit_code']}",
            )
        return table

    def __rich__(self) -> Layout:
        snap = self.snapshot()
        header = Panel(
            Text.assemble(
                ("⬢ SCATTERED SCHEDULER", f"bold {ACCENT}"), ("  │  monitor klastra  │  ", "grey50"),
                (snap["shared_dir"], "grey70"),
            ),
            box=box.HEAVY, border_style=ACCENT,
        )
        layout = Layout()
        layout.split_column(
            Layout(header, size=3), Layout(self._tiles(snap["totals"]), size=4),
            Layout(name="body", ratio=1), Layout(name="bottom", size=14),
        )
        layout["body"].split_row(Layout(name="left", ratio=3), Layout(name="right", ratio=2))
        layout["left"].split_column(
            Layout(Panel(self._running(snap["running"]), title="[bold]Wykonywane[/]", title_align="left",
                         border_style="bright_blue", box=box.ROUNDED), ratio=1),
            Layout(Panel(queue_table(snap["queue"], 10), title="[bold]Kolejka[/]", title_align="left",
                         border_style="magenta", box=box.ROUNDED), ratio=1),
        )
        layout["right"].split_column(
            Layout(Panel(nodes_table(snap["nodes"]), title="[bold]Węzły[/]", title_align="left",
                         border_style="green", box=box.ROUNDED), ratio=1),
            Layout(Panel(self._recent(snap["recent"]), title="[bold]Zakończone[/]", title_align="left",
                         border_style="grey50", box=box.ROUNDED), ratio=1),
        )
        layout["bottom"].update(Panel(events_table(snap["events"], 12), title="[bold]Zdarzenia klastra[/]",
                                      title_align="left", border_style="yellow", box=box.ROUNDED))
        return layout
