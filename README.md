# ⬢ Scattered Scheduler

**Rozproszony scheduler zadań bez serwera centralnego.** Kilka równorzędnych węzłów
(okna terminala, kontenery albo różne maszyny) współdzieli jeden katalog, np. udział SMB.
Węzły bezkolizyjnie przejmują pliki zadań `.job`, wykonują je, raportują wynik, wysyłają
heartbeat i przejmują zadania po węzłach, które przestały odpowiadać.

![Dashboard](docs/dashboard.png)

| Wymaganie | Jak jest spełnione |
|---|---|
| Brak serwera centralnego | Jedynym wspólnym zasobem jest katalog. Dashboard jest tylko obserwatorem i klaster działa bez niego. |
| Brak podwójnego wykonania | Tokeny własności `O_CREAT \| O_EXCL`, lease z self-fencingiem, strażnik procesu (dead man's switch). |
| Brak zakleszczeń | Żadnych blokujących locków. Każda operacja koordynacyjna kończy się natychmiast sukcesem albo porażką. |
| Heartbeat i przejmowanie | Licznik `seq` oceniany zegarem monotonicznym obserwatora (odporny na rozjazd zegarów). |
| Priorytety | Priorytet 0–10 z agingiem (brak zagłodzenia) i tasowaniem czołówki (mniej rywalizacji). |

---

## Spis treści
1. [Szybki start](#szybki-start)
2. [Format zadania](#format-zadania)
3. [Architektura](#architektura)
4. [Gwarancje i ich uzasadnienie](#gwarancje-i-ich-uzasadnienie)
5. [Scenariusze awarii (demo)](#scenariusze-awarii-demo)
6. [Konfiguracja](#konfiguracja)
7. [Testy](#testy)
8. [Struktura projektu](#struktura-projektu)
9. [Ograniczenia](#ograniczenia)

---

## Szybki start

### Docker (zalecane)

```bash
docker compose up --build          # 3 węzły + dashboard + generator zadań demo
```

* Dashboard: <http://localhost:8080>. Jeśli port jest zajęty: `DASHBOARD_PORT=8099 docker compose up`.
* Logi węzła: `docker compose logs -f node-1`.
* Monitor klastra w terminalu: `docker compose run --rm monitor`.
* Więcej węzłów: `docker compose --profile extra up -d --scale node-extra=3`.
* Scenariusze awarii: `./scripts/chaos.sh` albo `.\scripts\chaos.ps1`.
* Sprzątanie: `docker compose down -v`.

### Lokalnie (kilka okien terminala)

```bash
python -m venv .venv && . .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -e ".[dashboard,dev]"

scheduler node --shared ./shared                  # okno 1  (panel TUI na żywo)
scheduler node --shared ./shared                  # okno 2
scheduler node --shared ./shared --slots 2        # okno 3
scheduler dashboard --shared ./shared             # okno 4, http://localhost:8080
scheduler submit --shared ./shared examples/jobs/*.job
scheduler submit --shared ./shared -c "python -c \"print(42)\"" -p 9 -n 10
scheduler monitor --shared ./shared               # monitor całego klastra w terminalu
scheduler events --shared ./shared -k takeover,fenced
```

### Wiele maszyn (udział SMB)

Na każdej maszynie, z plikiem `.env` zawierającym `SMB_HOST`, `SMB_SHARE`, `SMB_USER` i `SMB_PASSWORD`:

```bash
docker compose -f docker-compose.yml -f docker-compose.smb.yml up -d node-1
```

Bez Dockera wystarczy zamontować udział (`mount -t cifs ... -o vers=3.0,actimeo=1`
albo mapowanie dysku w Windows) i uruchomić `scheduler node --shared /mnt/udzial`.

---

## Format zadania

Plik `*.job` w formacie JSON. Wymagane jest tylko pole `command`.

```json
{
  "command": "python -c \"import time; time.sleep(5); print('gotowe')\"",
  "priority": 8,
  "timeout": 60,
  "max_retries": 2,
  "env": {"GREETING": "cześć"}
}
```

| Pole | Domyślnie | Opis |
|---|---|---|
| `command` | (wymagane) | komenda powłoki (`/bin/sh` lub `cmd.exe`) |
| `priority` | `5` | 0–10, większa liczba = ważniejsze |
| `timeout` | `300` | sekundy, po nich proces jest zabijany |
| `max_retries` | `2` | ile razy ponowić po błędzie, timeoucie lub awarii węzła |
| `env` | `{}` | dodatkowe zmienne środowiskowe |
| `created_at` | teraz | używane przez aging |

Zadanie dostaje też zmienne `SCHED_JOB_ID`, `SCHED_NODE_ID`, `SCHED_ATTEMPT` oraz
`SCHED_FENCING_TOKEN`. Ten ostatni jest unikalny dla każdej generacji zadania, więc
zasoby zewnętrzne mogą po nim odrzucać spóźnione zapisy.

Pliki zgłasza się poleceniem `scheduler submit` (zapis atomowy), formularzem w
dashboardzie albo kopiując je do `queue/`. Przy kopiowaniu najlepiej najpierw zapisać
`.nazwa.tmp`, a potem zmienić nazwę: pliki ukryte i `*.tmp` są ignorowane.
Niepoprawny plik (np. `examples/jobs/broken.job`) trafia do `failed/` jako `INVALID`
i nie blokuje kolejki.

---

## Architektura

### Katalog współdzielony

```
shared/
├── queue/     X.job, X__g2.job              oczekujące (g = generacja)
├── running/   X__g1__<node>.job             wykonywane (właściciel w nazwie)
├── done/      X.job + X.json                zakończone + raport
├── failed/    X.job + X.json                błędy po wyczerpaniu prób / INVALID
├── locks/     X__g1.claim, X__g1.end        tokeny własności (O_EXCL)
├── logs/      X.log                         stdout+stderr wszystkich prób
├── nodes/     <node>.json                   heartbeat (jeden pisarz na plik)
│   └── _dead/                               archiwum martwych węzłów
└── events/    <node>.jsonl                  dziennik zdarzeń (jeden pisarz na plik)
```

Zasada: **każdy plik ma jednego pisarza**, a każde przejście stanu zadania wykonuje
dokładnie jeden węzeł, posiadacz odpowiedniego tokenu.

### Maszyna stanów zadania

```mermaid
stateDiagram-v2
    [*] --> queue: submit (zapis atomowy)
    queue --> running: token .claim (O_EXCL) + rename
    running --> done: token .end + rename (exit 0)
    running --> queue: token .end, nowa generacja g+1<br/>(błąd / timeout / awaria węzła / zamknięcie)
    running --> failed: token .end (limit prób wyczerpany)
    queue --> failed: niepoprawny JSON (INVALID)
    done --> [*]
    failed --> [*]
```

### Przejęcie zadania (claim)

```mermaid
sequenceDiagram
    participant A as Węzeł A
    participant FS as Katalog współdzielony
    participant B as Węzeł B
    A->>FS: open(locks/X__g1.claim, O_CREAT|O_EXCL)
    B->>FS: open(locks/X__g1.claim, O_CREAT|O_EXCL)
    FS-->>A: OK (token jest nasz)
    FS-->>B: FileExistsError (przegrana, następny kandydat)
    A->>FS: rename(queue/X.job → running/X__g1__A.job)
    A->>A: uruchom komendę (przez strażnika)
    A->>FS: open(locks/X__g1.end, O_EXCL), rename → done/X.job, zapis X.json
```

### Węzeł od środka

```mermaid
flowchart LR
    subgraph Węzeł
        M[Pętla główna<br/>claim, recovery, backoff]
        H[Wątek heartbeat<br/>co 2 s: seq++]
        W[Lease watchdog<br/>bez IO na udziale]
        O[Ownership monitor<br/>czy zadanie wciąż nasze?]
        J1[Wątek zadania] --> G1[guard] --> P1[sh -c komenda]
    end
    H -- zapis --> N[(nodes/*.json)]
    M -- odczyt --> N
    W -. lease wygasł: kill + nowa inkarnacja .-> J1
    O -. utrata tokenu: kill .-> J1
```

### Najważniejsze decyzje projektowe

**1. Tokeny `O_EXCL` zamiast samego `rename`.** Klasyczny wzorzec Maildir zakłada, że
z dwóch jednoczesnych `rename` tego samego pliku uda się jeden. Test pokazał, że na
**NTFS (i SMB) to nieprawda**: rename działa przez uchwyt pliku, więc dwa procesy, które
otworzyły plik jednocześnie, mogą oba „wygrać” (plik zmieni nazwę dwa razy).
Tworzenie pliku z `O_CREAT|O_EXCL` jest natomiast atomowe na NTFS, ext4, SMB2+
(`FILE_CREATE`) i NFSv3+. Dlatego token rozstrzyga **kto**, a `rename` tylko
przenosi plik, i robi to zawsze jeden węzeł.

**2. Generacje.** Każdy powrót zadania do kolejki tworzy nową generację (`X__g2.job`)
z nowymi tokenami. Nazwy nigdy się nie powtarzają, więc tokeny zamkniętej generacji
można bezpiecznie usuwać, a spóźniony węzeł po prostu nie znajdzie pliku. Numer
generacji służy też jako fencing token.

**3. Heartbeat odporny na zegary.** Obserwator nie porównuje znaczników czasu z innych
maszyn. Pamięta `(seq, kiedy_się_zmienił)` według **własnego** `time.monotonic()`.
Węzeł jest martwy, gdy jego `seq` nie zmienił się przez `NODE_TIMEOUT`.

**4. Lease i self-fencing.** Węzeł, który od `NODE_TIMEOUT/2` nie zdołał zapisać
heartbeatu, sam zabija swoje zadania, zanim ktokolwiek uzna go za martwego. Watchdog
nie dotyka dysku, więc działa nawet przy zawieszonym SMB. Po utracie lease'a węzeł
**wycofuje swoje ID** i wraca jako nowa inkarnacja (`node-3-55fd` zamiast `node-3-eae3`).

**5. Strażnik procesu.** Komenda nie jest dzieckiem węzła, tylko strażnika
(`scheduler.guard`), który trzyma pipe od węzła. Gdy węzeł zginie (`kill -9`, crash,
OOM), system zamyka pipe, strażnik dostaje EOF i zabija całe drzewo zadania. Bez tego
osierocone zadanie działałoby dalej, gdy inny węzeł uruchomi je ponownie.

**6. Wydajność.** `os.scandir` zamiast `listdir` + `stat`; cache metadanych kolejki (pliki
w `queue/` są niezmienne); wykładniczy backoff z jitterem przy pustej kolejce (inotify
nie działa na SMB); tasowanie top-K kandydatów, żeby węzły nie biły się o ten sam plik;
jeden snapshot dashboardu na sekundę niezależnie od liczby kart przeglądarki.

---

## Gwarancje i ich uzasadnienie

### Brak jednoczesnego wykonania tego samego zadania

1. **Jeden zwycięzca claimu.** Dla generacji `g` istnieje jeden token `X__g.claim`, a
   `O_EXCL` gwarantuje, że utworzy go dokładnie jeden węzeł.
2. **Jeden zamykający.** Wynik, ponowienie i przejęcie po martwym węźle wymagają tokenu
   `X__g.end`. Jeśli właściciel i sprzątający konkurują, wygra jeden. Przegrany właściciel
   nie publikuje wyniku i zabija proces (ownership monitor).
3. **Przejęcie tylko od węzła bez ważnego lease'a.** Obserwator B uznaje A za martwego,
   gdy `seq` A stoi przez `T = NODE_TIMEOUT`. A przerywa zadania już po `T/2` bez udanego
   heartbeatu i wycofuje swoje ID. Każdy claim A odbywa się więc najpóźniej `T/2` po
   ostatnim heartbeacie, a B listuje `running/` dopiero po odczycie heartbeatów. W
   chwili przejęcia procesy A nie żyją od co najmniej `T/2`. Margines pokrywa dryf
   zegarów i czas zabijania procesu.
4. **Śmierć węzła oznacza śmierć zadania.** Strażnik zabija drzewo procesów w
   milisekundy po śmierci węzła, a przejęcie następuje dopiero po `T` (10 s).

Uwaga: przy awariach system daje gwarancję **at-least-once bez współbieżności**.
Zadanie przerwane w połowie (np. przez awarię węzła) zostanie wykonane ponownie,
ale nigdy równolegle z poprzednim wykonaniem. Dokładnie jednego wykonania nie da się
zagwarantować przy awariach procesu bez transakcyjnego zasobu docelowego. Dlatego
zadania dostają `SCHED_FENCING_TOKEN`.

### Brak zakleszczeń

Zakleszczenie wymaga jednocześnie czterech warunków Coffmana. System łamie dwa z nich:

* **Brak „hold and wait”.** Żadna operacja nie czeka na zasób trzymany przez inny węzeł.
  `O_EXCL`, `rename` i `replace` natychmiast zwracają sukces albo błąd. Jedyne
  ponawianie to krótka, **ograniczona** pętla przy chwilowych blokadach plików w Windows
  (maks. 8 prób, poniżej 1 s).
* **Wywłaszczanie („no preemption” złamane).** Własność zadania to lease z terminem
  ważności. Martwemu lub zawieszonemu węzłowi zadanie jest odbierane przez recovery.

Nie może więc powstać cykl oczekiwania. Testy mają globalny timeout, więc zawieszenie
się czegokolwiek oznacza porażkę testu.

---

## Scenariusze awarii (demo)

`./scripts/chaos.sh` (albo `.\scripts\chaos.ps1`) na działającym `docker compose up`:

| Scenariusz | Co się dzieje | Zdarzenia |
|---|---|---|
| `docker compose kill -s SIGKILL node-2` | węzeł ginie bez sprzątania; po ~10 s inni przejmują jego zadania | 💀 `node_dead`, ⚡ `takeover` |
| `docker compose pause node-3` (15 s) | inni przejmują zadania; po odmrożeniu node-3 sam wykrywa wygasły lease, zabija zadania i wraca z nowym ID | ⚡ `takeover`, ⛔ `fenced`, 🟢 `node_up (inkarnacja #2)` |
| `docker compose stop node-1` | łagodne zamknięcie: czeka na bieżące zadania do `SHUTDOWN_GRACE`, resztę oddaje do kolejki | ⏏ `released` |
| plik z błędnym JSON w `queue/` | trafia do `failed/` jako INVALID | ⚠ `invalid` |

Przykładowy przebieg (z `scheduler events -k takeover,node_dead,fenced,node_up`):

```
22:24:16  ⚡  node-3-116a  long-222400-98d8  odzyskane od node-2-eac4, próba 2/3
22:24:16  ☠   node-3-116a                    node-2-eac4 milczy od 12s
22:24:30  ⚡  node-2-71c3  long-222400-c4d8  odzyskane od node-3-116a, próba 2/3
22:24:34  ⛔  node-3-116a                    lease wygasł, przerwano 2 zadań, ID node-3-116a wycofane
22:24:34  ▲   node-3-f103                    nowa inkarnacja #2 (poprzednie ID node-3-116a wygasło)
```

---

## Konfiguracja

Zmienne środowiskowe (argumenty CLI mają pierwszeństwo):

| Zmienna | Domyślnie | Opis |
|---|---|---|
| `SCHED_SHARED_DIR` | `./shared` | katalog współdzielony |
| `SCHED_NODE_NAME` | hostname | prefiks ID węzła (sufiks losowy = inkarnacja) |
| `SCHED_SLOTS` | `1` | ile zadań naraz na węźle |
| `SCHED_HEARTBEAT_INTERVAL` | `2` | co ile sekund heartbeat |
| `SCHED_NODE_TIMEOUT` | `10` | po ilu sekundach ciszy węzeł jest martwy (lease = połowa) |
| `SCHED_POLL_INTERVAL` / `SCHED_MAX_POLL_INTERVAL` | `0.5` / `5` | backoff przy pustej kolejce |
| `SCHED_AGING_PER_MINUTE` | `1` | o ile rośnie priorytet za minutę czekania |
| `SCHED_TOP_K` | `3` | ilu najlepszych kandydatów tasować (`1` = ściśle priorytetowo) |
| `SCHED_RECOVERY_INTERVAL` | `3` | co ile sekund szukać porzuconych zadań |
| `SCHED_SHUTDOWN_GRACE` | `20` | ile czekać na zadania przy zamykaniu |
| `SCHED_UI` | `tui` | `tui` (panel Rich) albo `plain` (logi) |

Walidacja pilnuje, żeby `NODE_TIMEOUT > 2 × HEARTBEAT_INTERVAL` (lease musi obejmować kilka heartbeatów).
Na SMB warto montować z `actimeo=1`, żeby heartbeaty innych węzłów były widoczne szybko.

---

## Testy

```bash
pytest -q              # 54 testy, ~45 s
ruff check src dashboard tests
mypy src dashboard     # tryb strict
```

| Plik | Co sprawdza |
|---|---|
| `test_storage.py` | nazwy plików, zapis atomowy, **wyłączność tokenów przy 8 wątkach** |
| `test_models_and_queue.py` | walidacja `.job`, priorytety, aging, cache, tasowanie top-K |
| `test_heartbeat.py` | alive → suspect → dead, odporność na zegar ścienny, cisza po utracie lease'a |
| `test_node.py` | wykonanie, retry, timeout, INVALID, kolejność, utrata własności, graceful shutdown, **self-fencing**, przejęcie |
| `test_cluster_race.py` | **5 prawdziwych procesów × 80 zadań: każde dokładnie raz**; **chaos: `kill -9` dwóch węzłów w trakcie pracy, żadne wykonania tego samego zadania nie nakładają się w czasie** |
| `test_dashboard.py` | API, walidacja, ochrona przed path traversal |

Test chaosu korzysta z „księgi”: każde wykonanie zadania co 20 ms zapisuje znacznik
czasu do własnego pliku, a test sprawdza, że przedziały wykonań się nie przecinają.

CI (`.github/workflows/ci.yml`) uruchamia lint, typy i testy na Ubuntu i Windows
(Python 3.11/3.12), buduje obraz Dockera i robi smoke test z 3 kontenerami.

---

## Struktura projektu

```
src/scheduler/
  config.py       ustawienia (env + CLI) i ich walidacja
  models.py       Job, JobResult, Heartbeat, Event (pydantic)
  storage.py      katalog współdzielony: tokeny O_EXCL, zapis atomowy, nazwy plików
  transitions.py  przejścia stanu zadania (finalize / requeue / acquire_end)
  job_queue.py    wybór zadań: priorytet + aging + top-K
  heartbeat.py    HeartbeatWriter + PeerMonitor
  watchdog.py     LeaseWatchdog (self-fencing) + OwnershipMonitor
  recovery.py     przejmowanie zadań martwych węzłów
  executor.py     uruchamianie procesów, timeout, zabijanie drzewa procesów
  guard.py        strażnik procesu (dead man's switch)
  node.py         węzeł: pętla główna, sloty, shutdown, nowa inkarnacja
  events.py       dziennik zdarzeń węzła
  cluster.py      widok klastra z plików (dashboard / status / monitor)
  client.py       zgłaszanie zadań, generator demo
  tui.py          panele Rich: węzeł i klaster
  cli.py          polecenia: node, submit, status, monitor, events, dashboard, demo-producer
dashboard/        FastAPI + frontend (HTML/CSS/JS bez zależności, wykres SVG, SSE)
tests/            testy jednostkowe, integracyjne i wieloprocesowe
docker/           Dockerfile (multi-stage, użytkownik bez roota)
scripts/          chaos.sh / chaos.ps1
examples/jobs/    przykładowe zadania
```

---

## Ograniczenia

* **Zamrożenie całej maszyny lub kontenera** (`docker pause`, wstrzymana maszyna wirtualna)
  zatrzymuje również proces zadania. Po odmrożeniu istnieje okno rzędu milisekund,
  zanim watchdog go zabije, a w tym czasie zadanie mogło już wystartować na innym
  węźle. Pełną ochronę w tym modelu awarii daje dopiero weryfikacja
  `SCHED_FENCING_TOKEN` po stronie zasobu, który zadanie modyfikuje.
* Węzeł, który zginie dokładnie między utworzeniem tokenu `.claim` a przeniesieniem pliku
  (ułamek milisekundy), zostawia „zablokowane” zadanie. Recovery wykrywa to po
  `NODE_TIMEOUT` i przenosi zadanie do nowej generacji.
* Wymagany jest system plików z atomowym `O_EXCL`: NTFS, ext4/xfs, SMB2/3, NFSv3+.
  Stare NFSv2 się nie nadaje.
* Komendy są wykonywane w powłoce z uprawnieniami węzła. Każdy, kto może pisać do
  katalogu współdzielonego, może uruchamiać komendy na węzłach. Katalog trzeba
  więc chronić tak jak dostęp do samych maszyn.
