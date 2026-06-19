import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate, detect_list_columns,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkw/movement$export"


def make_payload_template() -> dict:
    return {
        "filial_codes": [{"filial_code": ""}],
        "filial_code": "",
        "external_id": "",
        "begin_created_on": "",
        "end_created_on": "",
        "begin_modified_on": "",
        "end_modified_on": "",
        "movement_id": "",
        # begin_from_movement_date and end_from_movement_date injected by fetch_history_in_chunks
    }


def _build_generic(df: pd.DataFrame) -> pd.DataFrame:
    """Apply standard type coercions to a dataframe."""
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

    return df.drop(columns=["parent_row_id"], errors="ignore")


def build_parent(raw: pd.DataFrame) -> pd.DataFrame:
    list_cols = detect_list_columns(raw)
    scalar_df = raw.drop(columns=list_cols, errors="ignore").copy()
    scalar_df = _build_generic(scalar_df)
    return deduplicate(scalar_df, ["movement_id", "external_id"])


def build_items(raw: pd.DataFrame) -> pd.DataFrame:
    """Process ALL list columns, not just list_cols[0]."""
    list_cols = detect_list_columns(raw)
    if not list_cols:
        return pd.DataFrame(columns=["movement_id", "line_no"])

    rows = []
    for list_col in list_cols:
        for _, row in raw[["movement_id", list_col]].iterrows():
            items = row[list_col]
            if not isinstance(items, list):
                continue
            for i, item in enumerate(items, start=1):
                if not isinstance(item, dict):
                    continue
                entry = {"movement_id": row["movement_id"], "line_no": i}
                entry.update({k: v for k, v in item.items()})
                rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=["movement_id", "line_no"])

    df = pd.DataFrame(rows)
    df = _build_generic(df)
    return deduplicate(df, ["movement_id", "line_no"])


def run():
    print("=== internal_movements pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="movement",
        payload_template=make_payload_template(),
        date_begin_key="begin_from_movement_date",
        date_end_key="end_from_movement_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["movement_id"])

    list_cols = detect_list_columns(raw)

    parent = build_parent(raw)
    items  = build_items(raw)

    parent_clean = parent.drop(columns=[c for c in list_cols if c in parent.columns], errors="ignore")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "internal_movements.xlsx"), index=False)
    if not items.empty:
        items.to_excel(os.path.join(OUTPUT_DIR, "internal_movements_items.xlsx"), index=False)

    upsert_to_db(parent_clean, "internal_movements",       unique_keys=["movement_id", "external_id"])
    sync_child_to_db(items, "internal_movements_items", parent_clean,
                     ["movement_id"], ["movement_id", "line_no"])

    print(f"  Parent rows : {len(parent_clean)}")
    print(f"  Items  rows : {len(items)}")
    print("=== internal_movements pipeline tugadi ===")


if __name__ == "__main__":
    run()
