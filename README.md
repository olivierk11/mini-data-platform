# Mini Data Platform (Dockerized)

[![CI/CD](https://github.com/olivierk11/mini-data-platform/actions/workflows/main.yml/badge.svg)](https://github.com/olivierk11/mini-data-platform/actions/workflows/main.yml)

An end-to-end data platform that runs entirely in Docker Compose and covers the full data lifecycle:
**collection → processing → storage → visualisation**.

Synthetic sales data is generated as CSV files and dropped into **MinIO**. **Apache Airflow** detects new files,
cleans and transforms them, and loads them into **PostgreSQL**. **Metabase** reads from PostgreSQL to show a
KPI dashboard. A **GitHub Actions** pipeline lints, builds, deploys and tests the whole stack on every commit.

---

## Table of contents
1. [Architecture](#architecture)
2. [Tech stack](#tech-stack)
3. [Repository structure](#repository-structure)
4. [Getting started](#getting-started)
5. [Using the platform](#using-the-platform)
6. [Data pipeline](#data-pipeline)
7. [Data model](#data-model)
8. [Dashboard](#dashboard)
9. [Testing](#testing)
10. [CI/CD](#cicd)
11. [Design decisions](#design-decisions)
12. [Troubleshooting](#troubleshooting)

---

## Architecture

```mermaid
flowchart LR
    G[Data generator<br/>Python] -->|CSV upload| M[(MinIO<br/>raw-data/sales/)]
    subgraph Airflow [Apache Airflow - sales_pipeline DAG]
        direction TB
        T1[create_tables] --> T2[create_views] --> S[detect_new_files<br/>sensor]
        S --> P[process_file<br/>mapped, one per file] --> Q[data_quality_check]
    end
    M -->|new files| S
    P -->|clean rows| DB[(PostgreSQL<br/>analytics)]
    DB --> MB[Metabase<br/>dashboard]
```

All services run in isolated containers on one Docker bridge network (`data-platform`) and talk to each
other by service name (`minio:9000`, `postgres:5432`). Data is kept in named Docker volumes.

| Service | Container(s) | Purpose | URL | Login |
|---|---|---|---|---|
| **PostgreSQL 16** | `postgres` | Stores processed data (`analytics` DB) plus Airflow and Metabase metadata | `localhost:5432` | `platform` / `platform123` |
| **MinIO** | `minio` | S3-compatible object storage for raw CSV files | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| **Apache Airflow 2.10** | `airflow-webserver`, `airflow-scheduler`, `airflow-init` | Orchestrates the pipeline | http://localhost:8081 | `admin` / `admin` |
| **Metabase** | `metabase` | BI dashboards | http://localhost:3000 | created on first visit |
| Data generator | `data-generator` (on demand) | Creates synthetic sales CSVs | - | - |
| Test runner | `tests` (on demand) | Unit and integration tests | - | - |

> Default credentials are for local development only. Change them in `.env`.

---

## Tech stack

Docker Compose · PostgreSQL 16 · MinIO · Apache Airflow 2.10.5 (LocalExecutor) · Metabase ·
Python 3.11 (pandas, minio, psycopg2) · pytest · GitHub Actions (flake8, hadolint)

---

## Repository structure

```
├── .github/workflows/
│   └── main.yml                 # CI/CD pipeline
├── config/
│   ├── airflow/                 # Custom Airflow image (Dockerfile + requirements)
│   └── postgres/init.sql        # Creates the airflow and metabase databases
├── dags/
│   ├── sales_pipeline.py        # The Airflow DAG
│   ├── sales_etl/transform.py   # Cleaning and transformation logic (pure pandas)
│   └── sql/                     # Table and reporting-view definitions
├── data_generator/
│   ├── generate_sales.py        # Synthetic sales data generator
│   └── Dockerfile
├── tests/
│   ├── unit/                    # Tests for the transformation logic
│   ├── integration/             # End-to-end data flow tests
│   └── Dockerfile               # Test runner image
├── docs/images/                 # Screenshots
├── docker-compose.yml           # Platform orchestration
├── .env.example                 # Environment variable template
├── .gitignore                   # Excludes .env, logs, caches
└── README.md
```

---

## Getting started

### Prerequisites
- Docker Desktop (Windows/macOS) or Docker Engine with the Compose v2 plugin (Linux)
- Git
- At least 4 GB of RAM allocated to Docker

### 1. Clone and configure
```bash
git clone https://github.com/olivierk11/mini-data-platform.git
cd mini-data-platform
cp .env.example .env          # Windows PowerShell: Copy-Item .env.example .env
```

### 2. Start the platform
```bash
docker compose up -d --build
docker compose ps
```
The first start takes a few minutes. When it is ready, `airflow-init` shows **Exited (0)** and all other
services are **running/healthy**.

### 3. Generate data
```bash
docker compose run --rm data-generator --files 3 --rows 1000
```
The files appear in MinIO under `raw-data/sales/`. Airflow picks them up within 5 minutes, or straight away
if you trigger the DAG:
```bash
docker exec airflow-scheduler airflow dags trigger sales_pipeline
```

### 4. Check the results
```bash
docker exec postgres psql -U platform -d analytics -c "SELECT * FROM vw_kpi_summary;"
```

### 5. Set up Metabase (first time only)
Open http://localhost:3000, create your admin account and add a **PostgreSQL** database:

| Field | Value |
|---|---|
| Host | `postgres` (the Docker service name, not `localhost`) |
| Port | `5432` |
| Database name | `analytics` |
| Username / Password | `platform` / `platform123` |

Then set `MB_ADMIN_EMAIL` and `MB_ADMIN_PASSWORD` in `.env` to your Metabase login, so the integration
tests can use the Metabase API.

### Stop / reset
```bash
docker compose down        # stop, keep data
docker compose down -v     # stop and DELETE all data (volumes)
```

---

## Using the platform

### Data generator options
```bash
docker compose run --rm data-generator --files 5 --rows 2000      # more data
docker compose run --rm data-generator --dirty-rate 0.1           # 10% bad rows
docker compose run --rm data-generator --seed 42                  # reproducible output
docker compose run --rm data-generator --days 30                  # orders from the last 30 days
```

Each row is a sales order: `order_id, order_date, customer_id, product, category, quantity, unit_price,
discount, region, channel, payment_method`. About 5% of rows are deliberately **dirty** (missing customer,
negative quantity, messy text, bad date, missing price), and some rows are **duplicated**, so the pipeline
has real cleaning work to do.

---

## Data pipeline

DAG **`sales_pipeline`** runs every 5 minutes (`max_active_runs=1`, no catch-up).

| Task | What it does |
|---|---|
| `create_tables` | Creates `sales` and `etl_file_log` if they do not exist (idempotent) |
| `create_views` | Recreates the reporting views used by Metabase |
| `detect_new_files` | **Sensor** (reschedule mode): lists CSVs in MinIO and compares them with `etl_file_log`. Continues only when there are unprocessed files; otherwise the run is skipped cleanly. |
| `process_file` | **Dynamically mapped**: one task per new file, up to 4 in parallel. Downloads, cleans, transforms and loads the file. The rows and the `etl_file_log` entry are written in **one transaction**. |
| `data_quality_check` | Fails the run if the table is empty or contains non-positive quantities, negative amounts or net > gross |

### Cleaning and transformation rules (`dags/sales_etl/transform.py`)
1. **Normalise text:** trim spaces, title-case names (`"  laptop "` → `Laptop`, `NORTH` → `North`), upper-case customer IDs
2. **Cast types:** parse dates and numbers; invalid values become null
3. **Deduplicate** on `order_id`
4. **Repair:** a missing `unit_price` is filled with the median price of the same product
5. **Reject** rows with a missing ID, customer or product, an invalid date, or quantity ≤ 0. Rejections are counted per file in `etl_file_log`.
6. **Derive:** `order_day`, `gross_amount = quantity × unit_price`, `net_amount = gross × (1 − discount)`

**Idempotency:** `etl_file_log` records every processed file, so files are never processed twice.
`INSERT ... ON CONFLICT (order_id) DO NOTHING` also guards against duplicate orders.

---

## Data model

**`sales`**: one row per clean order (primary key `order_id`; indexed on `order_day` and `category`)

**`etl_file_log`**: one row per ingested file: `rows_raw`, `rows_duplicate`, `rows_rejected`, `rows_loaded`, `status`, `processed_at`

**Reporting views** (`dags/sql/create_views.sql`):

| View | Content |
|---|---|
| `vw_kpi_summary` | Total revenue, orders, average order value, unique customers, units sold, discount given |
| `vw_daily_sales` / `vw_monthly_sales` | Revenue and order trends |
| `vw_sales_by_category` | Category performance |
| `vw_sales_by_region_channel` | Region × channel performance |
| `vw_product_performance` | Product ranking |
| `vw_payment_mix` | Payment-method split |
| `vw_data_quality` | Reject rate per ingested file |

---

## Dashboard

**Sales Performance Dashboard** (Metabase):
- **KPIs:** total revenue, total orders, average order value, unique customers
- **Trends:** daily revenue (line), monthly revenue and orders (bar)
- **Breakdowns:** revenue by category; revenue by region and channel
- **Detail:** top 10 products; payment-method mix
- **Pipeline health:** loaded vs rejected rows per file

![Metabase dashboard](docs/images/metabase_dashboard.png)

| Airflow DAG | MinIO raw bucket |
|---|---|
| ![Airflow DAG](docs/images/airflow_dag.png) | ![MinIO bucket](docs/images/minio_bucket.png) |

---

## Testing

All tests run inside a container on the Docker network, so no local Python is needed.

```bash
docker compose run --rm tests pytest -v tests/unit          # 7 unit tests, no services needed
docker compose run --rm tests pytest -v tests/integration   # 5 end-to-end tests, stack must be running
docker compose run --rm tests                               # everything
```

**Unit tests** (`tests/unit/test_transform.py`) cover deduplication, rejection rules, text normalisation,
price imputation and derived amounts.

**Integration test** (`tests/integration/test_data_flow.py`) uploads a CSV with **known** contents (7 rows:
3 valid, 1 duplicate, 3 invalid) and checks every hop:

| Step | Check |
|---|---|
| Health | Postgres, MinIO, Airflow and Metabase respond |
| **MinIO** (ingestion) | The file is uploaded and readable |
| **Airflow** (processing) | The DAG is triggered through the REST API, the file is processed and no runs fail |
| **PostgreSQL** (storage) | Exactly 3 rows are loaded with correct values, normalised text, imputed price and expected total |
| **Metabase** (API) | Logs in to the Metabase API (running first-time setup if needed) and queries the same rows and the KPI view |

---

## CI/CD

`.github/workflows/main.yml` runs on every push, on pull requests to `main`, and on manual dispatch.

```mermaid
flowchart LR
    L[Lint<br/>flake8 · hadolint · compose config] --> B[Build images<br/>airflow · data-generator · tests]
    L --> SI[Pull service images<br/>postgres · minio · metabase]
    U[Unit tests]
    B --> D[Deploy to test environment]
    SI --> D
    U --> D
    D --> V[Data flow validation<br/>MinIO → Airflow → Postgres → Metabase API]
    V --> T[Tear down]
```

| Requirement | Implementation |
|---|---|
| **CI**: build and lint Docker images on every commit | `lint` (flake8 for Python, hadolint for every Dockerfile, `docker compose config`) and `build` (matrix build of each custom image with layer caching), plus `service-images` |
| **CD**: deploy to a test environment | `deploy-test` runs in the GitHub **`test` environment**: deploys the whole stack with `docker compose up` on a fresh runner and waits for every service to be healthy |
| **Data flow validation** | DAG smoke test, then the integration tests. Logs are printed on failure and the environment is always torn down. |

![GitHub Actions](docs/images/github_actions.png)

![CI data flow tests](docs/images/ci_data_flow_tests.png)

---

## Design decisions

- **MinIO image:** MinIO stopped publishing official community Docker images in October 2025, so this
  project uses Chainguard's free, maintained image `cgr.dev/chainguard/minio`. It has no shell, so buckets
  are created by the Python code instead of an `mc` init container.
- **One Postgres server, three databases:** `analytics` (data), `airflow` and `metabase` (app metadata)
  keep the stack light while separating concerns.
- **Logic separate from orchestration:** cleaning rules live in `sales_etl/transform.py` with no Airflow
  imports, so they can be unit-tested quickly.
- **Views for BI:** KPI definitions are versioned SQL in the repo, not hidden inside Metabase.
- **On-demand services:** `data-generator` and `tests` use a Compose profile, so they only run when called.
- **Airflow on port 8081:** the host port was changed from 8080 to avoid a local conflict.

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `port is already allocated` | Change the left-hand port in `docker-compose.yml`, e.g. `"5433:5432"` |
| `airflow` or `metabase` database missing | `init.sql` only runs on an empty volume: `docker compose down -v` then `up -d` |
| DAG not visible | `docker exec airflow-scheduler airflow dags list-import-errors` |
| DAG runs show as skipped (pink) | Normal: no new files in MinIO. Generate data and trigger the DAG. |
| Metabase cannot connect to Postgres | Use host `postgres`, not `localhost` |
| Integration test: Metabase login failed | Set `MB_ADMIN_EMAIL` / `MB_ADMIN_PASSWORD` in `.env` to your Metabase login |
| Containers slow or restarting | Give Docker more memory (at least 4 GB) |
