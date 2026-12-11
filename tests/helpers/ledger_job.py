"""Zadanie testowe zapisujące „ślad wykonania” do księgi (ledger).

Każde wykonanie ma własny plik, do którego co ~20 ms dopisuje znacznik czasu.
Test sprawdza potem, że przedziały [pierwszy, ostatni] różnych wykonań tego
samego zadania nigdy się nie nakładają.

Użycie: python ledger_job.py <katalog_ledger> <czas_trwania_s>
"""

import os
import sys
import time
import uuid
from pathlib import Path

ledger = Path(sys.argv[1])
duration = float(sys.argv[2])
gen = os.environ["SCHED_FENCING_TOKEN"].rsplit(":", 1)[-1]
name = f"{os.environ['SCHED_JOB_ID']}__g{gen}__{os.environ['SCHED_NODE_ID']}__{uuid.uuid4().hex[:6]}.log"

with open(ledger / name, "a", encoding="utf-8") as handle:
    deadline = time.time() + duration
    while True:
        handle.write(f"{time.time():.4f}\n")
        handle.flush()
        if time.time() >= deadline:
            break
        time.sleep(0.02)
    handle.write("END\n")
print("ledger ok")
