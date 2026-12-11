# syntax=docker/dockerfile:1

# ---------- etap 1: budowanie kół (wheels) z zależnościami ----------
FROM python:3.12-slim AS build
WORKDIR /src
COPY pyproject.toml README.md ./
COPY src ./src
COPY dashboard ./dashboard
RUN pip wheel --no-cache-dir --wheel-dir /wheels ".[dashboard]"

# ---------- etap 2: lekki obraz uruchomieniowy ----------
FROM python:3.12-slim

LABEL org.opencontainers.image.title="scattered-scheduler" \
      org.opencontainers.image.description="Rozproszony scheduler zadań bez serwera centralnego"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SCHED_SHARED_DIR=/shared \
    SCHED_UI=plain \
    COLUMNS=140

# Użytkownik bez uprawnień roota. UID 1000 pasuje do opcji montowania SMB (uid=1000).
RUN useradd --create-home --uid 1000 scheduler \
    && mkdir /shared && chown scheduler:scheduler /shared

COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir /wheels/* && rm -rf /wheels

USER scheduler
WORKDIR /home/scheduler
VOLUME ["/shared"]
EXPOSE 8080

ENTRYPOINT ["scheduler"]
CMD ["node"]
