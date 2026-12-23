# Smartup ETL

An ETL pipeline that pulls data from the **Smartup ERP API**, cleans it with
**pandas**, and loads it into **PostgreSQL** (with optional Excel exports).
Runs stand-alone (`python main.py`) or on a schedule via **Apache Airflow**.
The final data is visualised in a **Power BI** dashboard.

---

## Architecture

```
Smartup API ──▶ client.py ──▶ pipelines/*.py ──▶ loader.py ──▶ PostgreSQL ──▶ Power BI
                (fetch,        (clean, cast,       (transactional   (warehouse)    (dashboard)
                 retry)         split children)     upsert)
```

Shared building blocks live at the project root; one pipeline per Smartup entity
lives in **`pipelines/`** and imports the shared helpers.

| Module | Role |
| --- | --- |
| `config.py` | Env-driven settings: credentials, project/filial, DB URL, retry & history window. Builds auth headers. No secrets in source. |
| `client.py` | `post_fetch` / `get_fetch` — pooled `requests.Session` with retry/backoff; JSON → pandas DataFrame. Raises `SmartupAPIError`. |
| `pipelines/common.py` | Vectorised cleaning helpers: `normalize_empty`, `cast_int/numeric/datetime/bool`, `strip_strings`, `deduplicate`, `child_rows`. |
| `pipelines/date_utils.py` | `fetch_history_in_chunks` — splits history into the API-allowed 7-day windows. |
| `pipelines/<entity>.py` | One file per table: fetch → clean parent → split nested lists into child tables → load. |
| `loader.py` | Transactional **upsert** to PostgreSQL (`upsert_to_db`, `sync_child_to_db`); auto-adds new columns. |
| `main.py` | CLI entry point — runs every pipeline with per-pipeline failure isolation. |
| `dags/smartup_etl_dag.py` | Airflow DAG (reference pipelines → barrier → document pipelines, daily at 02:00). |

---

## Quick start (local, without Airflow)

```bash
python -m venv ETL_env
ETL_env\Scripts\activate           # Windows  (source ETL_env/bin/activate on Linux/Mac)
pip install -r requirements.txt
```

Create a `.env` file (see `Configuration` below), then run:

```bash
python main.py                     # run all pipelines
python main.py --list              # list pipeline names
python main.py --group reference   # only reference (snapshot) pipelines
python main.py --only products     # run a single pipeline
python main.py --skip return_reasons
```

### Configuration (`.env`)

| Variable | Default | Purpose |
| --- | --- | --- |
| `SMARTUP_USERNAME` / `SMARTUP_PASSWORD` | — | Smartup API credentials (Basic Auth) |
| `SMARTUP_PROJECT_CODE` | `trade` | Project identifier sent in headers |
| `SMARTUP_FILIAL_ID` | `86401` | Organization (filial) id |
| `DATABASE_URL` | — | Target PostgreSQL, e.g. `postgresql://postgres:pass@localhost:5432/smartup` |
| `HISTORY_START_DATE` | `2026-01-01` | Backfill start date for document pipelines |
| `HISTORY_CHUNK_DAYS` | `7` | API-allowed window size (max 7) |
| `SMARTUP_TIMEOUT` / `SMARTUP_MAX_RETRIES` / `SMARTUP_RETRY_BACKOFF` | `60` / `4` / `1` | HTTP timeout & retry tuning |
| `OUTPUT_DIR` | `CleanedData` | Folder for Excel exports |

A local `.env` is loaded automatically. **Secrets stay out of git** (see `.gitignore`).

---

## Load strategy & idempotency

Loading uses a transactional **upsert**: within one transaction it deletes the
rows whose key appears in the incoming batch and re-inserts them. This makes the
ETL:

- **Idempotent** — re-running produces the same result, no duplicates.
- **History-preserving** — rows not in the batch are left untouched (tables are
  never dropped and recreated).
- **Atomic** — a mid-run failure rolls back instead of leaving a half-written table.

Reference tables key on their own id (e.g. `product_id`); child/bridge tables
refresh by their parent id (e.g. `deal_id`).

---

## Pipelines and tables

Pipelines are split into two groups. **Reference** pipelines load full snapshots;
**document** pipelines use 7-day history chunking.

| Group | Pipeline | Main tables |
| --- | --- | --- |
| reference | `products` | products, product_group, product_inventory_kind, product_sector |
| reference | `product_groups` | product_groups, product_groups_product_group_types |
| reference | `price_types` | price_types |
| reference | `inventory_prices` | inventory_prices |
| reference | `producers` | producers |
| reference | `services` | services, services_groups |
| reference | `return_reasons` | return_reasons |
| reference | `legal_persons` | legal_persons, legal_persons_groups, legal_persons_rooms, legal_persons_bank_accounts |
| reference | `natural_persons` | natural_persons, natural_persons_groups, natural_persons_rooms |
| reference | `person_groups` | person_groups, person_groups_person_group_types |
| reference | `rooms` | rooms |
| reference | `equipment_balances` | equipment_balances |
| document | `sales_orders` | sales_orders, sales_orders_order_products |
| document | `sales_returns` | sales_returns |
| document | `logistics` | logistics, logistics_deals |
| document | `visits` | visits, visits_comments, visits_quizzes, visits_stocks, visits_visit_headers |
| document | `warehouse_inputs` | warehouse_inputs, warehouse_inputs_items |
| document | `writeoffs` | writeoffs, writeoffs_writeoff_items |
| document | `stocktakings` | stocktakings |
| document | `purchases` | purchases, purchases_items |
| document | `inventory_balances` | inventory_balances, inventory_balances_groups |
| document | `internal_movements` / `cross_org_movements` | movements |
| document | `supplier_returns` | supplier_returns |
| document | `cashins` / `cash_operations` / `bank_operations` | finance documents |
| document | `contracts` | contracts, contracts_sub_contracts |
| document | `equipment_movements` / `equipment_requests` | equipment documents |

> **API limits:** Smartup allows only the **last 7 days** per request, with a
> daily request quota (references 100/day, documents 300–500/day). Large
> historical backfills must therefore run across multiple days.

---

## Running on Airflow

Create `.env.airflow` from `.env.airflow.example` (and `.env` with `SMARTUP_DB_PASSWORD` for Compose variable substitution), then start the stack:

```bash
cp .env.airflow.example .env.airflow
docker compose build       # builds the Airflow image with the ETL deps baked in
docker compose up -d
```

The DAG `smartup_etl` runs **daily at 02:00 (Asia/Tashkent)**: reference
pipelines in parallel, a barrier, then document pipelines in parallel. Each task
retries with backoff and fails in isolation.

- Airflow UI: `http://localhost:8080` (admin / admin)
- Celery Flower: `http://localhost:5555`

The ETL writes to the warehouse DB from `DATABASE_URL` — not the Airflow
metadata database.

---

## Tech stack

Python 3.11 · pandas · SQLAlchemy · requests · PostgreSQL 16 ·
Apache Airflow 2.9 (CeleryExecutor) · Docker Compose · Power BI

---

## Security

Credentials live in `.env` and `.env.airflow` (both gitignored) and are read from environment variables in `config.py`. Secrets are never committed. Rotate any credential that was previously exposed.

For a detailed status breakdown and continuation checklist, see [PROJECT_STATUS.md](PROJECT_STATUS.md).
