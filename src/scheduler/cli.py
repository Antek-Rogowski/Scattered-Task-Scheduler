"""Interfejs wiersza poleceń: ``python -m scheduler <komenda>``."""

from __future__ import annotations

import argparse
import logging
import os
import random
import sys
import time
from pathlib import Path

from pydantic import ValidationError
from rich.console import Console
from rich.highlighter import NullHighlighter
from rich.live import Live
from rich.logging import RichHandler

from scheduler import __version__
from scheduler.client import demo_job, submit_file, submit_job
from scheduler.config import Settings
from scheduler.models import Job
from scheduler.storage import SharedDir

console = Console()


def setup_logging(level: str, rich_console: Console | None = None) -> None:
    handler = RichHandler(
        console=rich_console or console, show_path=False, rich_tracebacks=True,
        log_time_format="%H:%M:%S", markup=False, highlighter=NullHighlighter(),
    )
    logging.basicConfig(level=level.upper(), format="%(message)s", handlers=[handler], force=True)


# ---------------------------------------------------------------- komendy


def cmd_node(args: argparse.Namespace) -> int:
    from scheduler.node import Node
    from scheduler.tui import NodeDashboard

    # Argumenty CLI nadpisują zmienne środowiskowe; brakujące pola biorą wartości z env.
    overrides = {"shared_dir": Path(args.shared), "node_name": args.name, "slots": args.slots, "ui": args.ui}
    settings = Settings(**{k: v for k, v in overrides.items() if v is not None})
    use_tui = settings.ui == "tui" and console.is_terminal
    node = Node(settings)
    node.install_signal_handlers()

    if not use_tui:
        setup_logging(settings.log_level)
        logging.getLogger("scheduler").info(
            "Węzeł %s startuje, katalog %s", settings.node_id, settings.shared_dir.resolve()
        )
        node.run()
        return 0

    # W trybie TUI zwykłe logi tylko przeszkadzają, bo zdarzenia widać na panelu.
    setup_logging("WARNING")
    with Live(NodeDashboard(node), console=console, screen=True, refresh_per_second=4):
        node.run()
    console.print(f"[bold cyan]Węzeł {node.node_id} zatrzymany.[/] "
                  f"Wykonane: {node.stats.jobs_done}, błędy: {node.stats.jobs_failed}")
    return 0


def cmd_submit(args: argparse.Namespace) -> int:
    shared = SharedDir(args.shared).ensure()
    submitted = 0
    try:
        for file in args.files:
            job_id = submit_file(shared, Path(file))
            console.print(f"[green]✔[/] {file} → [bold]{job_id}[/]")
            submitted += 1
        if args.command:
            job = Job(command=args.command, priority=args.priority, timeout=args.timeout,
                      max_retries=args.retries, name=args.name)
            for _ in range(args.count):
                job_id = submit_job(shared, job, args.name)
                console.print(f"[green]✔[/] [bold]{job_id}[/] (priorytet {job.priority})")
                submitted += 1
    except (ValidationError, ValueError, OSError) as exc:
        console.print(f"[red]✖ Błąd:[/] {exc}")
        return 1
    if not submitted:
        console.print("[yellow]Nic nie zgłoszono. Podaj pliki .job albo --command.[/]")
        return 1
    return 0


def cmd_demo_producer(args: argparse.Namespace) -> int:
    setup_logging("INFO")
    shared = SharedDir(args.shared).ensure()
    rng = random.Random()
    log = logging.getLogger("scheduler.producer")
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            name, job = demo_job(rng, args.fail_ratio)
            job_id = submit_job(shared, job, name)
            sent += 1
            log.info("➕ %s (priorytet %d)", job_id, job.priority)
            time.sleep(rng.expovariate(args.rate) if args.rate > 0 else 0)
    except KeyboardInterrupt:
        pass
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    from scheduler.cluster import ClusterView
    from scheduler.tui import ClusterDashboard

    view = ClusterView(SharedDir(args.shared).ensure())
    dashboard = ClusterDashboard(view)
    if args.watch:
        try:
            with Live(dashboard, console=console, screen=True, refresh_per_second=2):
                while True:
                    time.sleep(0.5)
        except KeyboardInterrupt:
            return 0
    console.print(dashboard.__rich__(), height=console.height)
    return 0


def cmd_events(args: argparse.Namespace) -> int:
    from scheduler.cluster import ClusterView
    from scheduler.tui import events_table

    view = ClusterView(SharedDir(args.shared).ensure())
    events = view.snapshot(events_limit=500)["events"]
    if args.kinds:
        wanted = set(args.kinds.split(","))
        events = [e for e in events if e["kind"] in wanted]
    console.print(events_table(events[: args.limit][::-1], args.limit))
    return 0


def cmd_dashboard(args: argparse.Namespace) -> int:
    try:
        import uvicorn

        from dashboard.app import create_app
    except ImportError:
        console.print("[red]Brak zależności dashboardu:[/] pip install -e .[dashboard]")
        return 1
    setup_logging("INFO")
    uvicorn.run(create_app(Path(args.shared)), host=args.host, port=args.port, log_config=None)
    return 0


# ---------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scheduler", description="Rozproszony scheduler zadań bez serwera centralnego",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    default_shared = os.environ.get("SCHED_SHARED_DIR", "./shared")
    sub = parser.add_subparsers(dest="command_name", required=True)

    def add_shared(p: argparse.ArgumentParser) -> None:
        p.add_argument("--shared", default=default_shared,
                       help="katalog współdzielony (domyślnie $SCHED_SHARED_DIR lub ./shared)")

    p = sub.add_parser("node", help="uruchom węzeł wykonujący zadania")
    add_shared(p)
    p.add_argument("--name", help="nazwa węzła (domyślnie hostname)")
    p.add_argument("--slots", type=int, help="ile zadań naraz (domyślnie 1)")
    p.add_argument("--ui", choices=["tui", "plain"], help="panel na żywo albo zwykłe logi")
    p.set_defaults(func=cmd_node)

    p = sub.add_parser("submit", help="zgłoś zadania")
    add_shared(p)
    p.add_argument("files", nargs="*", help="pliki .job do zgłoszenia")
    p.add_argument("-c", "--command", help="komenda shell zamiast pliku")
    p.add_argument("-p", "--priority", type=int, default=5)
    p.add_argument("-t", "--timeout", type=float, default=300)
    p.add_argument("-r", "--retries", type=int, default=2)
    p.add_argument("-n", "--count", type=int, default=1)
    p.add_argument("--name", help="nazwa zadania (prefiks identyfikatora)")
    p.set_defaults(func=cmd_submit)

    p = sub.add_parser("status", help="stan klastra (jednorazowo albo --watch)")
    add_shared(p)
    p.add_argument("-w", "--watch", action="store_true", help="odświeżaj na żywo")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("monitor", help="monitor klastra na żywo (= status --watch)")
    add_shared(p)
    p.set_defaults(func=cmd_status, watch=True)

    p = sub.add_parser("events", help="ostatnie zdarzenia klastra")
    add_shared(p)
    p.add_argument("-n", "--limit", type=int, default=25)
    p.add_argument("-k", "--kinds", help="np. takeover,fenced,node_dead,released")
    p.set_defaults(func=cmd_events)

    p = sub.add_parser("dashboard", help="uruchom dashboard webowy")
    add_shared(p)
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=8080)
    p.set_defaults(func=cmd_dashboard)

    p = sub.add_parser("demo-producer", help="generuj losowe zadania demonstracyjne")
    add_shared(p)
    p.add_argument("--rate", type=float, default=0.5, help="średnio zadań na sekundę")
    p.add_argument("--count", type=int, default=0, help="ile zadań (0 = bez końca)")
    p.add_argument("--fail-ratio", type=float, default=0.1)
    p.set_defaults(func=cmd_demo_producer)
    return parser


def _force_utf8_output() -> None:
    """Konsola Windows przy przekierowaniu wyjścia używa np. cp1250, a my rysujemy symbole Unicode."""
    for stream in (sys.stdout, sys.stderr):
        encoding = (getattr(stream, "encoding", "") or "").lower().replace("-", "")
        if encoding != "utf8" and hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def main(argv: list[str] | None = None) -> int:
    _force_utf8_output()
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
