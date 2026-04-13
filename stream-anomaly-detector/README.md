# Stream Anomaly Detector

Hackathon MVP: **fake transactions → Kafka → rule-based scoring → live dashboard**. No database; everything is in-memory or on the wire so you can demo in minutes.

**First time running it?** Use **[RUNNING.md](RUNNING.md)** for step-by-step instructions (including **Kafka via Docker** with `docker-compose.yml` in this repo).

---

## Overview

| Piece | Role |
|--------|------|
| **Spring Boot** | REST API, Kafka producer/consumer, scheduled fake data |
| **Apache Kafka** | Topics `raw-transactions` and `anomaly-results` |
| **React (Vite)** | Single-page dashboard polling the API every 2s |

**Stack:** Java 17, Maven, Spring Web + Spring for Kafka, Lombok · React 18.

---

## Architecture

```
┌─────────────────────┐     raw-transactions      ┌──────────────────────┐
│ TransactionProducer │ ────────────────────────► │ TransactionConsumer  │
│ (@Scheduled 1s)     │         (JSON)          │ + AnomalyScoringService│
└─────────┬───────────┘                         └──────────┬─────────────┘
          │                                                │
          │ appendRaw()                                    │ score() → publish
          ▼                                                ▼
┌─────────────────────┐                         anomaly-results (JSON)
│     EventStore      │ ◄── appendAnomalyAlert()  ┌──────────────────────┐
│ (last 100 raw /     │      if anomaly          │ DashboardController  │
│  alerts + totals)   │                          │ GET /api/metrics     │
└─────────┬───────────┘                          │ GET /api/events      │
          │                                      │ GET /api/alerts      │
          └──────────────────────────────────────┴──────────┬───────────┘
                                                              │
                                                              ▼
                                                    ┌─────────────────┐
                                                    │ React dashboard │
                                                    │ (proxy → :8080) │
                                                    └─────────────────┘
```

- **Producer** also pushes each event to **EventStore** (raw buffer + `totalEventCount`).
- **Consumer** scores every message, publishes a **ScoredEvent** to `anomaly-results`, and on **anomaly** only updates **EventStore** (`totalAnomalyCount` + alert buffer).

---

## Anomaly scoring

`AnomalyScoringService` keeps **per-user** in-memory state (last location, timestamps in a rolling **60s** window). Each transaction gets a **score** and a list of **human-readable reasons**. **`anomaly`** is `true` when **score ≥ 0.7**.

| Rule | Points |
|------|--------|
| Amount > $1,000 | +0.4 |
| Amount > $2,000 (extra) | +0.2 |
| Location ≠ previous location for that user | +0.3 |
| More than 3 txs in the last 60s for that user (4th+ in window) | +0.3 |
| Local time between **1:00–5:00 AM** (`ZoneId.systemDefault()`) | +0.1 |

The scheduled producer injects **high amounts**, **location jumps**, and **bursts** so anomalies show up during the demo.

---

## Setup

**Prerequisites:** JDK **17**, **Kafka** on `localhost:9092` (easiest: `docker compose up -d` in this repo — see **RUNNING.md**), **Node 18+** for the UI.

1. **Kafka** — from the project root: `docker compose up -d`. Override bootstrap if needed:
   ```bash
   set KAFKA_BOOTSTRAP_SERVERS=localhost:9092   # Windows CMD
   # or export on macOS/Linux
   ```

2. **Backend** (from repo root `stream-anomaly-detector/`):
   ```bash
   ./mvnw.cmd spring-boot:run    # Windows
   # ./mvnw spring-boot:run      # Unix
   ```
   API: **http://localhost:8080** (see `application.yml`).

3. **Frontend** (optional, for the dashboard):
   ```bash
   cd frontend
   npm install
   npm run dev
   ```
   UI: **http://localhost:5173** (Vite proxies `/api` → `:8080`).

> **Topics:** Kafka auto-creates topics on first produce/consume in many dev setups. If your cluster forbids that, create `raw-transactions` and `anomaly-results` manually.

---

## Demo flow (2-minute pitch)

1. Start **Kafka**, then **Spring Boot** — logs show consumer group joining and scheduled sends.
2. Open **`npm run dev`** dashboard — **metrics** tick up; **Live events** fills every second with varied merchants/locations.
3. Point out **bursts / high $ / location jumps** from the producer → **Anomaly alerts** and **rose-highlighted** rows when score crosses **0.7**.
4. Mention **Kafka topic** as the integration boundary and **REST** as the read model for the UI.

---

## Future improvements

- **Persistence** (Postgres / Redis) for replay, audits, and multi-instance scoring state  
- **ML or statistical models** next to or instead of hand-tuned rules  
- **Schema registry** + Avro/Protobuf for production Kafka contracts  
- **Tests & CI**, Docker Compose (Kafka + app + UI) for one-command demos  
- **Auth / multi-tenant** APIs if this grows beyond a hackathon slice  

---

Built for a **fast, visual demo** — extend the rules or swap the producer for real card streams when you are ready.
