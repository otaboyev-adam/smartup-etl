"""
Smartup ETL — Apache Airflow DAG
=================================
Jadval: har kecha soat 02:00 (Asia/Tashkent)

Arxitektura:
  1. Reference pipeline'lar PARALLEL bajariladi (products, legal_persons, ...)
  2. Document pipeline'lar reference tugagandan keyin PARALLEL bajariladi
  3. Har bir pipeline alohida Airflow task — xatolik faqat o'sha taskni to'xtatadi

Monitoring:
  - Airflow UI: http://localhost:8080
  - Celery Flower: http://localhost:5555
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from typing import Callable

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

# ETL kodini Python path ga qo'shamiz
ETL_ROOT = "/opt/airflow/smartup_etl"
if ETL_ROOT not in sys.path:
    sys.path.insert(0, ETL_ROOT)

# ── Pipeline modullari ─────────────────────────────────────────────────────

# Reference (snapshot) pipeline'lar — sana oynasiz, to'liq yuklanadi
REFERENCE_PIPELINES: list[tuple[str, str]] = [
    ("products",           "pipelines.products"),
    ("product_groups",     "pipelines.product_groups"),
    ("price_types",        "pipelines.price_types"),
    ("inventory_prices",   "pipelines.inventory_prices"),
    ("producers",          "pipelines.producers"),
    ("services",           "pipelines.services"),
    ("return_reasons",     "pipelines.return_reasons"),
    ("legal_persons",      "pipelines.legal_persons"),
    ("natural_persons",    "pipelines.natural_persons"),
    ("person_groups",      "pipelines.person_groups"),
    ("rooms",              "pipelines.rooms"),
    ("equipment_balances", "pipelines.equipment_balances"),
]

# Document (transactional) pipeline'lar — history chunking bilan yuklanadi
DOCUMENT_PIPELINES: list[tuple[str, str]] = [
    ("sales_orders",        "pipelines.sales_orders"),
    ("sales_returns",       "pipelines.sales_returns"),
    ("logistics",           "pipelines.logistics"),
    ("visits",              "pipelines.visits"),
    ("warehouse_inputs",    "pipelines.warehouse_inputs"),
    ("writeoffs",           "pipelines.writeoffs"),
    ("stocktakings",        "pipelines.stocktakings"),
    ("purchases",           "pipelines.purchases"),
    ("inventory_balances",  "pipelines.inventory_balances"),
    ("internal_movements",  "pipelines.internal_movements"),
    ("cross_org_movements", "pipelines.cross_org_movements"),
    ("supplier_returns",    "pipelines.supplier_returns"),
    ("cashins",             "pipelines.cashins"),
    ("cash_operations",     "pipelines.cash_operations"),
    ("bank_operations",     "pipelines.bank_operations"),
    ("contracts",           "pipelines.contracts"),
    ("equipment_movements", "pipelines.equipment_movements"),
    ("equipment_requests",  "pipelines.equipment_requests"),
]


# ── Task factory ──────────────────────────────────────────────────────────────

def _make_runner(module_path: str) -> Callable:
    """Pipeline module run() funksiyasini chaqiruvchi callable qaytaradi."""
    def run_pipeline(**context):
        import importlib
        module = importlib.import_module(module_path)
        module.run()
    run_pipeline.__name__ = module_path.split(".")[-1]
    return run_pipeline


# ── DAG ta'rifi ───────────────────────────────────────────────────────────────

default_args = {
    "owner": "smartup-etl",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="smartup_etl",
    description="Smartup API → PostgreSQL ETL (reference + document pipeline'lar)",
    schedule="0 2 * * *",          # har kecha 02:00 Asia/Tashkent
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,              # bir vaqtda faqat bitta run
    tags=["smartup", "etl"],
) as dag:

    start = EmptyOperator(task_id="start")
    reference_done = EmptyOperator(task_id="reference_done")
    end = EmptyOperator(task_id="end")

    # ── Reference pipeline'lar (parallel) ────────────────────────────────────
    with TaskGroup("reference", tooltip="Snapshot ma'lumotlar") as ref_group:
        for name, module in REFERENCE_PIPELINES:
            PythonOperator(
                task_id=name,
                python_callable=_make_runner(module),
                execution_timeout=timedelta(hours=1),
            )

    # ── Document pipeline'lar (parallel, reference dan keyin) ─────────────────
    with TaskGroup("document", tooltip="Transaksiyali hujjatlar") as doc_group:
        for name, module in DOCUMENT_PIPELINES:
            PythonOperator(
                task_id=name,
                python_callable=_make_runner(module),
                execution_timeout=timedelta(hours=3),
            )

    # ── Bog'liqlik zanjiri ────────────────────────────────────────────────────
    start >> ref_group >> reference_done >> doc_group >> end
