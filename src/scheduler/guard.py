"""Strażnik procesu zadania, czyli „dead man's switch”.

Węzeł nie uruchamia komendy bezpośrednio, tylko przez ten mały program::

    węzeł ──pipe(stdin)──▶ guard ──▶ /bin/sh -c "<komenda>" ──▶ ...

Węzeł trzyma otwarty koniec pipe'a do zapisu. Jeśli proces węzła zginie
w dowolny sposób (``kill -9``, crash, OOM), system operacyjny zamknie ten
pipe, a strażnik dostanie EOF i natychmiast zabije całe drzewo zadania.
Bez tego osierocone zadanie mogłoby dalej działać, gdy inny węzeł po
przejęciu uruchomi je drugi raz, i mielibyśmy podwójne wykonanie.

Użycie (wewnętrzne): ``python -m scheduler.guard "<komenda>"``
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading

EXIT_ORPHANED = 137


def _kill_tree(proc: subprocess.Popen[bytes]) -> None:
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False,
        )
    else:
        # Powłoka jest w tej samej grupie procesów co strażnik (grupę założył węzeł).
        os.killpg(os.getpgid(0), signal.SIGKILL)


def _watch_parent(proc: subprocess.Popen[bytes]) -> None:
    """Blokuje się na stdin. EOF oznacza, że węzeł-rodzic już nie żyje."""
    try:
        # Surowy deskryptor zamiast sys.stdin: buforowany obiekt ma blokadę, która
        # przeszkadzałaby przy zamykaniu interpretera.
        while os.read(0, 1024):
            pass
    except OSError:
        pass
    if proc.poll() is None:
        sys.stderr.buffer.write("\n[guard] węzeł-rodzic zniknął, przerywam zadanie\n".encode())
        sys.stderr.flush()
        _kill_tree(proc)
        os._exit(EXIT_ORPHANED)


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        sys.stderr.write("użycie: python -m scheduler.guard '<komenda>'\n")
        return 2
    proc = subprocess.Popen(argv[0], shell=True, stdin=subprocess.DEVNULL)
    threading.Thread(target=_watch_parent, args=(proc,), daemon=True).start()
    code = proc.wait()
    return 128 - code if code < 0 else code  # zabity sygnałem N daje kod 128+N


if __name__ == "__main__":
    exit_code = main(sys.argv[1:])
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(exit_code)  # bez sprzątania interpretera, bo wątek strażnika wciąż czeka na stdin
