import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate, detect_list_columns,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mqpf/equipment_movement$export"


def make_payload_template() -> dict:
    return {
        "filial_codes": [{"filial_code": ""}],
        "movement_id": "",
        "external_id": "",
        "begin_created_on": "",
        "end_created_on": "",
        "begin_modified_on": "",
        "end_modified_on": "",
        # begin_movement_date and end_movement_date injected by fetch_history_in_chunks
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


def build_child_table(raw: pd.DataFrame, parent_key: str, items_col: str) -> pd.DataFrame:
    """Generic child table builder for a given list column."""
    if items_col not in raw.columns:
        return pd.DataFrame(columns=[parent_key, "line_no"])

    rows = []
    for _, row in raw[[parent_key, items_col]].iterrows():
        items = row[items_col]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            entry = {parent_key: row[parent_key], "line_no": i}
            entry.update({k: v for k, v in item.items()})
            rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=[parent_key, "line_no"])

    df = pd.DataFrame(rows)
    df = _build_generic(df)
    return deduplicate(df, [parent_key, "line_no"])


def run():
    print("=== equipment_movements pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="equipment_movement",
        payload_template=make_payload_template(),
        date_begin_key="begin_movement_date",
        date_end_key="end_movement_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["movement_id"])

    list_cols = detect_list_columns(raw)

    parent = build_parent(raw)
    parent_clean = parent.drop(columns=[c for c in list_cols if c in parent.columns], errors="ignore")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "equipment_movements.xlsx"), index=False)

    upsert_to_db(parent_clean, "equipment_movements", unique_keys=["movement_id", "external_id"])
    print(f"  Parent rows : {len(parent_clean)}")

    # Process each nested list column as a separate child table
    for items_col in list_cols:
        table_suffix = items_col.replace(".", "_").replace(" ", "_")
        child_table_name = f"equipment_movements_{table_suffix}"
        child = build_child_table(raw, "movement_id", items_col)
        child.to_excel(os.path.join(OUTPUT_DIR, f"{child_table_name}.xlsx"), index=False)
        sync_child_to_db(child, child_table_name, parent_clean,
                         ["movement_id"], ["movement_id", "line_no"])
        print(f"  Child [{child_table_name}] rows : {len(child)}")

    print("=== equipment_movements pipeline tugadi ===")


if __name__ == "__main__":
    run()
