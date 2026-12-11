#!/usr/bin/env bash
# Scenariusze awarii dla klastra z docker-compose.yml.
# Obserwuj dashboard (http://localhost:${DASHBOARD_PORT:-8080}) podczas działania skryptu.
set -euo pipefail
cd "$(dirname "$0")/.."

step() { printf '\n\033[1;36m▶ %s\033[0m\n' "$*"; }
wait_s() { printf '  … czekam %ss\n' "$1"; sleep "$1"; }

step "Zgłaszam 6 długich zadań o najwyższym priorytecie"
docker compose exec -T node-1 scheduler submit --name long --priority 10 --count 6 \
  --command "python -c \"import time; [print('krok', i, flush=True) or time.sleep(1) for i in range(20)]\""
wait_s 4

step "1/3 CRASH: kill -9 węzła node-2 (bez szansy na sprzątanie)"
docker compose kill -s SIGKILL node-2
echo "  Inne węzły zauważą brak heartbeatu po ~10 s i przejmą jego zadania (⚡ takeover)."
wait_s 15
docker compose start node-2

step "2/3 ZAWIESZENIE: docker pause node-3 na 15 s (symulacja zamrożonej maszyny / partycji sieci)"
docker compose pause node-3
wait_s 15
docker compose unpause node-3
echo "  Po odmrożeniu node-3 sam wykrywa wygasły lease (⛔ fenced), zabija swoje zadania"
echo "  i wraca jako NOWA inkarnacja z nowym ID. Stare ID nigdy już niczego nie przejmie."
wait_s 6

step "3/3 ŁAGODNE ZATRZYMANIE: docker compose stop node-1"
echo "  Węzeł przestaje brać zadania, czeka na bieżące, a resztę oddaje do kolejki (⏏ released)."
docker compose stop -t 30 node-1
docker compose start node-1

step "Zdarzenia awaryjne w klastrze"
docker compose exec -T node-1 scheduler events -n 20 -k takeover,node_dead,fenced,node_up,released,lost
