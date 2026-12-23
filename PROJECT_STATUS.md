# Smartup ETL — Project Status & Continuation Guide

*Last reviewed: 2026-12-23*  
*Repository:* <https://github.com/otaboyev-adam/smartup-etl>

---

## 1. What This Project Is

**Smartup ETL** is an end-to-end data pipeline built to extract ERP data from the **Smartup API**, clean and normalize nested JSON responses with **pandas**, load parent and child tables idempotently into **PostgreSQL**, schedule daily runs with **Apache Airflow (CeleryExecutor)**, and visualize the warehouse in **Power BI**.

```text
Smartup API ──▶ client.py ──▶ pipelines/*.py ──▶ loader.py ──▶ PostgreSQL ──▶ Power BI
                (retry/auth)   (clean + split)    (upsert)      (warehouse)    (dashboard — TODO)
```

---

## 2. What Is Already Done

### Core ETL Engine
- **`config.py`**: Loads `.env` variables, builds Basic Auth + Smartup headers (`project_code`, `filial_id`), and validates required settings (`SMARTUP_USERNAME`, `SMARTUP_PASSWORD`, `DATABASE_URL`).
- **`client.py`**: Pooled `requests.Session` with automatic retry/backoff (`429`, `500`, `502`, `503`, `504`), JSON root validation, and `pd.json_normalize` conversion (`get_fetch`, `post_fetch`).
- **`pipelines/common.py`**: Vectorized cleaning helpers (`normalize_empty`, `cast_int`, `cast_numeric`, `cast_datetime`, `cast_bool`, `strip_strings`, `deduplicate`, `child_rows`, `detect_list_columns`, `save_excel`).
- **`pipelines/date_utils.py`**: `fetch_history_in_chunks` splits date-range queries into max **7-day windows** to comply with Smartup API limits.
- **`loader.py`**: Transactional PostgreSQL loaders:
  - `upsert_to_db`: Deletes matching `unique_keys` inside a transaction and re-inserts incoming rows, auto-creating indexes and adding any new columns via `_add_missing_columns`.
  - `sync_child_to_db`: Refreshes nested child/bridge tables scoped by `parent_keys` present in the current batch.
- **`main.py`**: CLI runner supporting `--list`, `--group reference|document`, `--only ...`, `--skip ...`, and `--fail-fast` with per-pipeline failure isolation.

### All 30 Entity Pipelines Implemented
- **12 Reference (snapshot) pipelines:** `products`, `product_groups`, `price_types`, `inventory_prices`, `producers`, `services`, `return_reasons`, `legal_persons`, `natural_persons`, `person_groups`, `rooms`, `equipment_balances`.
- **18 Document (7-day chunked) pipelines:** `sales_orders`, `sales_returns`, `logistics`, `visits`, `warehouse_inputs`, `writeoffs`, `stocktakings`, `purchases`, `inventory_balances`, `internal_movements`, `cross_org_movements`, `supplier_returns`, `cashins`, `cash_operations`, `bank_operations`, `contracts`, `equipment_movements`, `equipment_requests`.

### Orchestration & Containers
- **`dags/smartup_etl_dag.py`**: Daily `02:00` (`Asia/Tashkent`) Airflow DAG running all 12 `reference` tasks in parallel → `reference_done` barrier → all 18 `document` tasks in parallel (2 retries, exponential backoff).
- **`Dockerfile` & `docker-compose.yml`**: Airflow `2.9.3` (`CeleryExecutor`) with `airflow-postgres`, `smartup-db` (PostgreSQL 16), `airflow-redis`, `airflow-init`, `airflow-webserver` (`:8080`), `airflow-scheduler`, `airflow-worker`, and `airflow-flower` (`:5555`).

---

## 3. Where You Left Off (Exact Timeline & Current State)

1. **`2026-06-12` – `2026-06-15`**: Core modules (`client.py`, `loader.py`, `main.py`, `config.py`) were written and the **`products` pipeline** was run locally, producing Excel files in `CleanedData/` (`products.xlsx`, `product_group.xlsx`, `product_inv_kind.xlsx`, `product_sector.xlsx`).
2. **`2026-06-19`**: Commit `c9c9f5d` (`"Smartup ETL: API -> PostgreSQL -> Airflow -> Power BI"`) pushed the complete 30-pipeline codebase, Airflow DAG, and Docker stack to GitHub.
3. **`2026-06-22`**: `logs/scheduler/` was created/touched locally (`01:33 AM`), indicating Airflow scheduler testing began, with no saved task execution logs.
4. **`2026-12-23` (Today's Recovery & Cleanup)**:
   - Restored missing local repo files (`pipelines/`, `dags/`, `Dockerfile`, `docker-compose.yml`, `.env.example`, `requirements.txt`) and repaired the local `.git` repository from GitHub.
   - Added `.dockerignore` and `.env.airflow.example` (previously missing).
   - Aligned `config.py` default `HISTORY_START_DATE` (`2026-01-01`) with `.env.example` and `README.md`.
   - Added `return_reasons` to the `README.md` pipeline table.

---

## 4. Remaining Work & Known Gaps

| Area | Current Status | What Needs To Be Done |
| --- | --- | --- |
| **Local Python venv (`ETL_env/`)** | Created on an older Windows user path (`C:\Users\otabo\...`) | Recreate `ETL_env` on this PC before running locally |
| **Environment secrets (`.env`, `.env.airflow`)** | Not present locally | Create `.env` from `.env.example` and `.env.airflow` from `.env.airflow.example` with real credentials |
| **Warehouse backfill & verification** | Only `products*.xlsx` exists in `CleanedData/` | Run reference pipelines first, then document pipelines in controlled chunks respecting Smartup daily quotas (100/day ref, 300–500/day doc) |
| **Airflow Docker stack** | Never completed a logged production run | Verify `docker compose build` & `docker compose up -d` (especially `pandas==3.0.3` with `SQLAlchemy<2.0` inside Python 3.11) |
| **Power BI Dashboard** | **Not started** (no `.pbix` file exists in this repo) | Connect Power BI Desktop to PostgreSQL `smartup` database, build star schema / relationships, DAX measures, and save `.pbix` (e.g. under `powerbi/`) |
| **Automated tests** | None (`0` test files) | Add `pytest` unit tests for `pipelines/common.py`, `date_utils.py`, and key `build_*` transforms using sample JSON payloads |

---

## 5. Step-by-Step Guide to Resume Work

### Step A — Recreate local Python environment
Open PowerShell inside `D:\Najot ta'lim\projects\smartup-etl`:

```powershell
Remove-Item -Recurse -Force .\ETL_env
python -m venv ETL_env
.\ETL_env\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Step B — Configure `.env` (for standalone CLI)
```powershell
Copy-Item .env.example .env
# Edit .env with your SMARTUP_USERNAME, SMARTUP_PASSWORD, and DATABASE_URL
```

Test without touching the API first:
```powershell
python main.py --list
```

Then run reference snapshots first, followed by one document pipeline to verify PostgreSQL upsert:
```powershell
python main.py --group reference
python main.py --only sales_orders
```

### Step C — Run via Docker + Airflow (optional / scheduled runs)
```powershell
Copy-Item .env.airflow.example .env.airflow
# Fill in AIRFLOW__CORE__FERNET_KEY, SMARTUP_USERNAME, SMARTUP_PASSWORD, DATABASE_URL
# Also set SMARTUP_DB_PASSWORD in .env for docker-compose.yml

docker compose build
docker compose up -d
```
- Airflow UI: `http://localhost:8080` (`admin` / `admin`)
- Celery Flower: `http://localhost:5555`

### Step D — Build the Power BI Dashboard
1. Open Power BI Desktop → **Get Data → PostgreSQL database**.
2. Connect to your `smartup` database (`localhost:5432`).
3. Import reference dimension tables (`products`, `product_groups`, `legal_persons`, `natural_persons`, `rooms`, `price_types`) and fact tables (`sales_orders`, `sales_orders_order_products`, `sales_returns`, `purchases`, `visits`, `cashins`, `inventory_balances`).
4. Build a Date table, relate child tables (`deal_id`, `product_id`, `visit_id`), add core KPIs (Net Sales, Returns %, Collection/Cash-in, Stock Balance, Visit Conversion), and save the report inside a new `dashboard/` or `powerbi/` folder in this repo.
