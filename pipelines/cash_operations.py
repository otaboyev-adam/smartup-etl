import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkcs/cash_operation$export"


def make_payload_template() -> dict:
    return {
        "filial_codes":          [{"filial_code": ""}],
        "filial_code":           "",
        "external_id":           "",
        "begin_created_on":      "",
        "end_created_on":        "",
        "begin_modified_on":     "",
        "end_modified_on":       "",
        "operation_id":          "",
        # begin_operation_date and end_operation_date injected by fetch_history_in_chunks
    }


def build_cash_operations(raw: pd.DataFrame) -> pd.DataFrame:
    columns = [
        "filial_code", "external_id", "operation_id", "operation_date",
        "operation_number", "subfilial_code", "posted", "cashbox_code",
        "cashflow_reason_code", "cashflow_kind", "corr_coa_code",
        "corr_person_code", "currency_code", "amount",
        "responsible_person_code", "collector_code", "note",
        "ref_codes",   # kept here for child building; dropped before save
    ]
    df = raw[[c for c in columns if c in raw.columns]].copy()

    # normalize only non-list columns
    scalar_cols = [c for c in df.columns if c != "ref_codes"]
    for col in scalar_cols:
        df[col] = df[col].apply(
            lambda v: pd.NA if isinstance(v, str) and str(v).strip().lower() in {"", " ", "null", "none", "nan", "n/a"} else v
        )

    df = cast_int(df, ["operation_id"])
    df = cast_numeric(df, ["amount"])
    df = cast_datetime(df, ["operation_date"])
    df = cast_bool(df, ["posted"])
    df = strip_strings(df, [
        "filial_code", "external_id", "operation_number", "subfilial_code",
        "cashbox_code", "cashflow_reason_code", "cashflow_kind",
        "corr_coa_code", "corr_person_code", "currency_code",
        "responsible_person_code", "collector_code",
    ])
    return deduplicate(df, ["operation_id", "external_id"])


def build_cash_operations_ref_codes(dim: pd.DataFrame) -> pd.DataFrame:
    if "ref_codes" not in dim.columns:
        return pd.DataFrame(columns=["operation_id", "line_no", "ref_type", "ref_id"])

    rows = []
    for _, row in dim[["operation_id", "ref_codes"]].iterrows():
        items = row["ref_codes"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "operation_id": row["operation_id"],
                "line_no":      i,
                "ref_type":     item.get("ref_type"),
                "ref_id":       item.get("ref_id"),
            })

    if not rows:
        return pd.DataFrame(columns=["operation_id", "line_no", "ref_type", "ref_id"])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["operation_id", "ref_id", "line_no"])
    df = strip_strings(df, ["ref_type"])
    return deduplicate(df, ["operation_id", "line_no"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== cash_operations pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="cash_operation",
        payload_template=make_payload_template(),
        date_begin_key="begin_operation_date",
        date_end_key="end_operation_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["operation_id"])

    dim       = build_cash_operations(raw)
    ref_codes = build_cash_operations_ref_codes(dim) if "ref_codes" in dim.columns else \
                pd.DataFrame(columns=["operation_id", "line_no", "ref_type", "ref_id"])

    nested_cols = ["ref_codes"]
    parent = dim.drop(columns=[c for c in nested_cols if c in dim.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent.to_excel(os.path.join(OUTPUT_DIR, "cash_operations.xlsx"),           index=False)
    ref_codes.to_excel(os.path.join(OUTPUT_DIR, "cash_operations_ref_codes.xlsx"), index=False)

    upsert_to_db(parent,    "cash_operations",           unique_keys=["operation_id", "external_id"])
    sync_child_to_db(ref_codes, "cash_operations_ref_codes", parent,
                     ["operation_id"], ["operation_id", "line_no"])

    print("=== cash_operations pipeline tugadi ===")


if __name__ == "__main__":
    run()
