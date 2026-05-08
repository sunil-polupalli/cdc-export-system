# CDC Export System

A production-ready, containerized **Change Data Capture (CDC)** data export service built with FastAPI and PostgreSQL. It supports full, incremental, and delta exports using timestamp-based watermarking for stateful, incremental synchronization.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Environment Variables](#environment-variables)
- [API Reference](#api-reference)
- [Export Types](#export-types)
- [Watermarking](#watermarking)
- [Running Tests](#running-tests)
- [Project Structure](#project-structure)
- [Design Decisions](#design-decisions)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                     Docker Network                      │
│                                                         │
│  ┌──────────────────┐         ┌──────────────────────┐  │
│  │   app (FastAPI)  │─────────│   db (PostgreSQL 13) │  │
│  │   port 8080      │         │   port 5432          │  │
│  └────────┬─────────┘         └──────────────────────┘  │
│           │                                             │
│  ┌────────▼─────────┐                                   │
│  │  ./output volume │  (CSV export files)               │
│  └──────────────────┘                                   │
└─────────────────────────────────────────────────────────┘
```

**Key components:**

| Component | Technology | Purpose |
|-----------|-----------|---------|
| API Server | FastAPI + Uvicorn | REST API, async job dispatch |
| Database | PostgreSQL 13 | User data + watermark state |
| Async Jobs | `asyncio.create_task` | Non-blocking background exports |
| CDC Pattern | Timestamp watermarking | Tracks last exported record |
| Output | CSV files on volume | Portable export format |

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) ≥ 20.10
- [Docker Compose](https://docs.docker.com/compose/install/) ≥ 1.29

---

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/sunil-polupalli/cdc-export-system.git
cd cdc-export-system

# 2. Copy environment template
cp .env.example .env

# 3. Start all services (builds image, seeds DB, starts API)
docker-compose up --build

# The API will be available at http://localhost:8080
# DB seeding (~110,000 rows) happens automatically on first startup
```

> **Note:** First startup takes 1–3 minutes while PostgreSQL seeds 110,000 user records. Subsequent starts are instant.

### Verify everything is working

```bash
# Health check
curl http://localhost:8080/health

# Trigger a full export
curl -X POST http://localhost:8080/exports/full \
  -H "X-Consumer-ID: my-service"

# Check watermark after export completes
curl http://localhost:8080/exports/watermark \
  -H "X-Consumer-ID: my-service"
```

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `postgresql://user:password@db:5432/mydatabase` | PostgreSQL DSN |
| `PORT` | `8080` | Application listen port |
| `LOG_LEVEL` | `INFO` | Logging verbosity (DEBUG/INFO/WARNING/ERROR) |
| `OUTPUT_DIR` | `/app/output` | Directory for generated CSV files |

Copy `.env.example` to `.env` and adjust as needed.

---

## API Reference

### `GET /health`

Returns service health status.

**Response 200:**
```json
{
  "status": "ok",
  "timestamp": "2024-01-15T10:30:00.000000+00:00"
}
```

---

### `POST /exports/full`

Triggers an asynchronous full export of all non-deleted users.

**Headers:**
- `X-Consumer-ID: <string>` *(required)*

**Response 202:**
```json
{
  "jobId": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "started",
  "exportType": "full",
  "outputFilename": "full_my-service_20240115_103000_123456.csv"
}
```

**CSV columns:** `id, name, email, created_at, updated_at, is_deleted`

---

### `POST /exports/incremental`

Triggers an asynchronous incremental export — only records changed since the consumer's last watermark.

**Headers:**
- `X-Consumer-ID: <string>` *(required)*

**Response 202:** same shape as full export.

**CSV columns:** `id, name, email, created_at, updated_at, is_deleted`

> Soft-deleted records are **excluded** from incremental exports.

---

### `POST /exports/delta`

Same as incremental, but includes an `operation` column classifying each change.

**Headers:**
- `X-Consumer-ID: <string>` *(required)*

**Response 202:** same shape as full export.

**CSV columns:** `operation, id, name, email, created_at, updated_at, is_deleted`

| `operation` value | Condition |
|-------------------|-----------|
| `INSERT` | `created_at == updated_at` |
| `UPDATE` | `created_at < updated_at` and `is_deleted = FALSE` |
| `DELETE` | `is_deleted = TRUE` |

---

### `GET /exports/watermark`

Returns the current watermark for a consumer.

**Headers:**
- `X-Consumer-ID: <string>` *(required)*

**Response 200:**
```json
{
  "consumerId": "my-service",
  "lastExportedAt": "2024-01-15T09:45:23.000000+00:00"
}
```

**Response 404:** No watermark found for the given consumer.

---

## Export Types

```
Timeline →  Day 0      Day 5       Day 10      Now
            │          │           │           │
Users:      ████████████████████████████████████  (110k rows)
                   ↑ updated      ↑ updated

Full:       ════════════════════════════════════  (all non-deleted)

Incremental:              ══════════════════════  (since watermark)
            watermark ───┘

Delta:                    ══════════════════════  (with operation type)
```

---

## Watermarking

Each consumer tracks its own watermark independently:

1. **First export** – watermark set to the `MAX(updated_at)` of exported rows.
2. **Subsequent exports** – only rows with `updated_at > watermark` are included.
3. **Atomic update** – watermark update happens inside the same database transaction as the data read. If the export file write fails, the transaction rolls back and the watermark is not updated.
4. **Multi-consumer** – each `X-Consumer-ID` maintains its own `watermarks` row.

### Database Schema

```sql
-- CDC-ready users table
CREATE TABLE users (
    id          BIGSERIAL PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    email       VARCHAR(255) NOT NULL UNIQUE,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    is_deleted  BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX idx_users_updated_at ON users(updated_at);

-- Per-consumer watermarks
CREATE TABLE watermarks (
    id              SERIAL PRIMARY KEY,
    consumer_id     VARCHAR(255) NOT NULL UNIQUE,
    last_exported_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at      TIMESTAMP WITH TIME ZONE NOT NULL
);
```

---

## Running Tests

### Run all tests (inside the container)

```bash
# Start services first
docker-compose up -d

# Run unit + integration tests with coverage report
docker exec $(docker-compose ps -q app) \
  pytest tests/ -v \
  --cov=app \
  --cov-report=term-missing \
  --cov-report=html:/app/output/coverage_html \
  --cov-fail-under=70
```

### Run unit tests only (no DB required, runs locally)

```bash
pip install -r requirements.txt
pytest tests/test_unit.py -v --cov=app --cov-report=term-missing
```

### Run integration tests only (requires running DB)

```bash
export TEST_DATABASE_URL=postgresql://user:password@localhost:5432/mydatabase
pytest tests/test_integration.py -v
```

### View HTML coverage report

After running with `--cov-report=html`, open `./output/coverage_html/index.html` in your browser.

---

## Project Structure

```
cdc-export-system/
├── app/
│   ├── __init__.py
│   ├── main.py           # FastAPI app factory + lifespan
│   ├── config.py         # Pydantic settings
│   ├── database.py       # asyncpg connection pool
│   ├── export_service.py # CDC export logic + watermarking
│   ├── routes.py         # API endpoint handlers
│   ├── schemas.py        # Pydantic request/response models
│   └── logger.py         # JSON structured logger
├── seeds/
│   └── 01_schema.sql     # DB schema + 110k row seed (idempotent)
├── tests/
│   ├── __init__.py
│   ├── conftest.py       # Shared fixtures (mock pool + real pool)
│   ├── test_unit.py      # Unit tests (mocked DB, ~30 tests)
│   └── test_integration.py # Integration tests (real DB)
├── output/               # Generated CSV files (git-ignored)
│   └── .gitkeep
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── pytest.ini
├── .env.example
├── .gitignore
└── README.md
```

---

## Design Decisions

### Async job dispatch

Export jobs are dispatched via `asyncio.create_task()`. The API returns `202 Accepted` immediately with a `jobId`, while the export runs in the background. This prevents HTTP timeout for large (100k+ row) exports.

### Atomic watermark updates

The watermark `upsert` and data `SELECT` run inside the **same database transaction**. If the file write fails after data is fetched, the exception propagates, the transaction rolls back, and the watermark is left unchanged — guaranteeing at-least-once delivery semantics.

### Soft deletes

Records are never physically deleted. Instead, `is_deleted = TRUE` marks them as logically deleted. Delta exports include these rows with `operation = DELETE`, enabling downstream systems to replicate deletions without needing log-based CDC.

### Idempotent seeding

The seed script uses `IF NOT EXISTS` for schema and a `DO $$ ... END $$` PL/pgSQL block that checks `COUNT(*) >= 100000` before inserting, making re-runs safe.

### Index on `updated_at`

`CREATE INDEX idx_users_updated_at ON users(updated_at)` ensures incremental queries (`WHERE updated_at > $watermark`) use an index scan instead of a sequential scan, keeping exports fast even at 100k+ rows.

### Structured JSON logging

All log output is emitted as JSON for easy ingestion by log aggregators (Datadog, CloudWatch, Loki). Key fields: `timestamp`, `level`, `jobId`, `consumerId`, `exportType`, `rowsExported`, `duration`.
