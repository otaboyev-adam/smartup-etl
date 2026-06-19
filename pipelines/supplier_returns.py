import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate, detect_list_columns,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkw/return$export"


def make_payload_template() -> dict:
    return {
        "filial_codes": [{"filial_code": ""}],
        "filial_code": "",
        "external_id": "",
        "begin_created_on": "",
        "end_created_on": "",
        "begin_modified_on": "",
        "end_modified_on": "",
        "return_id": "",
        # begin_return_date and end_return_date injected by fetch_history_in_chunks
    }


def build_parent(raw: pd.DataFrame) -> pd.DataFrame:
    list_cols = detect_list_columns(raw)
    scalar_df = raw.drop(columns=list_cols, errors="ignore").copy()

    scalar_df = normalize_empty(scalar_df)

    int_cols = [c for c in scalar_df.columns
                if c.endswith("_id") or c.endswith("_no") or c.endswith("_count") or c.endswith("_quant")]
    scalar_df = cast_int(scalar_df, int_cols)

    num_keywords = ("amount", "price", "weight", "total", "quantity", "litr",
                    "latitude", "longitude", "percent", "value")
    num_cols = [c for c in scalar_df.columns
                if any(kw in c for kw in num_keywords) and c not in int_cols]
    scalar_df = cast_numeric(scalar_df, num_cols)

    date_cols = [c for c in scalar_df.columns
                 if c.endswith("_date") or c.endswith("_time") or c in ("birthday", "expiry_date")]
    scalar_df = cast_datetime(scalar_df, date_cols)

    bool_cols = [c for c in scalar_df.columns
                 if c.startswith(("is_", "has_", "with_")) or c in ("posted", "on_balance", "self_shipment")]
    scalar_df = cast_bool(scalar_df, bool_cols)

    code_cols = [c for c in scalar_df.columns
                 if c == "code" or c.endswith(("_code", "_barcode", "_number"))]
    scalar_df = strip_strings(scalar_df, code_cols)

    scalar_df = scalar_df.drop(columns=["parent_row_id"], errors="ignore")
    return deduplicate(scalar_df, ["return_id", "external_id"])


def build_items(raw: pd.DataFrame) -> pd.DataFrame:
    """Process ALL list columns, not just list_cols[0]."""
    list_cols = detect_list_columns(raw)
    if not list_cols:
        return pd.DataFrame(columns=["return_id", "line_no"])

    rows = []
    for list_col in list_cols:
        for _, row in raw[["return_id", list_col]].iterrows():
            items = row[list_col]
            if not isinstance(items, list):
                continue
            for i, item in enumerate(items, start=1):
                if not isinstance(item, dict):
                    continue
                entry = {"return_id": row["return_id"], "line_no": i}
                entry.update({k: v for k, v in item.items()})
                rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=["return_id", "line_no"])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)

    int_cols = [c for c in df.columns
                if c.endswith("_id") or c.endswith("_no") or c.endswith("_count") or c.endswith("_quant")]
    df = cast_int(df, int_cols)

    num_keywords = ("amount", "price", "weight", "total", "quantity", "litr",
                    "latitude", "longitude", "percent", "value")
    num_cols = [c for c in df.columns
                if any(kw in c for kw in num_keywords) and c not in int_cols]
    df = cast_numeric(df, num_cols)

    date_cols = [c for c in df.columns
                 if c.endswith("_date") or c.endswith("_time") or c in ("birthday", "expiry_date")]
    df = cast_datetime(df, date_cols)

    bool_cols = [c for c in df.columns
                 if c.startswith(("is_", "has_", "with_")) or c in ("posted", "on_balance", "self_shipment")]
    df = cast_bool(df, bool_cols)

    code_cols = [c for c in df.columns
                 if c == "code" or c.endswith(("_code", "_barcode", "_number"))]
    df = strip_strings(df, code_cols)

    df = df.drop(columns=["parent_row_id"], errors="ignore")
    return deduplicate(df, ["return_id", "line_no"])


def run():
    print("=== supplier_returns pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="return",
        payload_template=make_payload_template(),
        date_begin_key="begin_return_date",
        date_end_key="end_return_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["return_id"])

    list_cols = detect_list_columns(raw)

    parent = build_parent(raw)
    items  = build_items(raw)

    parent_clean = parent.drop(columns=[c for c in list_cols if c in parent.columns], errors="ignore")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "supplier_returns.xlsx"), index=False)
    if not items.empty:
        items.to_excel(os.path.join(OUTPUT_DIR, "supplier_returns_items.xlsx"), index=False)

    upsert_to_db(parent_clean, "supplier_returns",       unique_keys=["return_id", "external_id"])
    sync_child_to_db(items, "supplier_returns_items", parent_clean,
                     ["return_id"], ["return_id", "line_no"])

    print(f"  Parent rows : {len(parent_clean)}")
    print(f"  Items  rows : {len(items)}")
    print("=== supplier_returns pipeline tugadi ===")


if __name__ == "__main__":
    run()
