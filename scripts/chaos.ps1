# Scenariusze awarii dla klastra z docker-compose.yml (PowerShell).
# Obserwuj dashboard (http://localhost:8080, albo port z $env:DASHBOARD_PORT) podczas działania skryptu.
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

function Step($text) { Write-Host "`n▶ $text" -ForegroundColor Cyan }
function Wait-Seconds($s) { Write-Host "  … czekam ${s}s"; Start-Sleep -Seconds $s }

Step "Zgłaszam 6 długich zadań o najwyższym priorytecie"
docker compose exec -T node-1 scheduler submit --name long --priority 10 --count 6 `
  --command "python -c `"import time; [print('krok', i, flush=True) or time.sleep(1) for i in range(20)]`""
Wait-Seconds 4

Step "1/3 CRASH: kill -9 węzła node-2 (bez szansy na sprzątanie)"
docker compose kill -s SIGKILL node-2
Write-Host "  Inne węzły zauważą brak heartbeatu po ~10 s i przejmą jego zadania (takeover)."
Wait-Seconds 15
docker compose start node-2

Step "2/3 ZAWIESZENIE: docker pause node-3 na 15 s (zamrożona maszyna / partycja sieci)"
docker compose pause node-3
Wait-Seconds 15
docker compose unpause node-3
Write-Host "  Po odmrożeniu node-3 sam wykrywa wygasły lease (fenced), zabija swoje zadania"
Write-Host "  i wraca jako NOWA inkarnacja z nowym ID."
Wait-Seconds 6

Step "3/3 ŁAGODNE ZATRZYMANIE: docker compose stop node-1"
docker compose stop -t 30 node-1
docker compose start node-1

Step "Zdarzenia awaryjne w klastrze"
docker compose exec -T node-1 scheduler events -n 20 -k takeover,node_dead,fenced,node_up,released,lost
