import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate, detect_list_columns,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkcs/bank_operation$export"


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


def build_bank_operations(raw: pd.DataFrame) -> pd.DataFrame:
    list_cols = detect_list_columns(raw)
    scalar_cols = [c for c in raw.columns if c not in list_cols]
    df = raw[scalar_cols].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["operation_id"])
    df = cast_numeric(df, ["amount"])
    df = cast_datetime(df, ["operation_date"])
    df = cast_bool(df, ["posted"])
    df = strip_strings(df, [
        "filial_code", "external_id", "operation_number", "subfilial_code",
        "currency_code", "cashflow_reason_code", "cashflow_kind",
        "corr_coa_code", "corr_person_code", "bank_account_code",
        "responsible_person_code", "collector_code",
    ])
    df = df.drop(columns=["parent_row_id"], errors="ignore")
    return deduplicate(df, ["operation_id", "external_id"])


def build_bank_operations_items(dim: pd.DataFrame, list_cols: list[str]) -> pd.DataFrame:
    """Flatten all detected list columns into a single child table."""
    rows = []
    key_cols = ["operation_id"] + list_cols
    available = [c for c in key_cols if c in dim.columns]

    for _, row in dim[available].iterrows():
        op_id = row["operation_id"]
        for list_col in list_cols:
            if list_col not in row.index:
                continue
            items = row[list_col]
            if not isinstance(items, list):
                continue
            for i, item in enumerate(items, start=1):
                if not isinstance(item, dict):
                    continue
                entry = {
                    "operation_id": op_id,
                    "list_col":     list_col,
                    "line_no":      i,
                }
                entry.update({k: v for k, v in item.items()})
                rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=["operation_id", "list_col", "line_no"])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["operation_id", "line_no"])
    return deduplicate(df, ["operation_id", "list_col", "line_no"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== bank_operations pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="bank_operation",
        payload_template=make_payload_template(),
        date_begin_key="begin_operation_date",
        date_end_key="end_operation_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["operation_id"])

    list_cols = detect_list_columns(raw)
    print(f"[INFO] Nested list columns: {list_cols}")

    dim   = build_bank_operations(raw)
    items = build_bank_operations_items(raw, list_cols) if list_cols else \
            pd.DataFrame(columns=["operation_id", "list_col", "line_no"])

    parent = dim.drop(columns=[c for c in list_cols if c in dim.columns], errors="ignore")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent.to_excel(os.path.join(OUTPUT_DIR, "bank_operations.xlsx"),       index=False)
    items.to_excel(os.path.join(OUTPUT_DIR, "bank_operations_items.xlsx"),  index=False)

    upsert_to_db(parent, "bank_operations",       unique_keys=["operation_id", "external_id"])
    sync_child_to_db(items, "bank_operations_items", parent,
                     ["operation_id"], ["operation_id", "list_col", "line_no"])

    print("=== bank_operations pipeline tugadi ===")


if __name__ == "__main__":
    run()
