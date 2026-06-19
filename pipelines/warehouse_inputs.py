import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate, detect_list_columns,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkw/input$export"


def make_payload_template() -> dict:
    return {
        "filial_codes": [{"filial_code": ""}],
        "filial_code": "",
        "external_id": "",
        "begin_created_on": "",
        "end_created_on": "",
        "begin_modified_on": "",
        "end_modified_on": "",
        "input_id": "",
        # begin_input_date and end_input_date injected by fetch_history_in_chunks
    }


def build_warehouse_inputs(raw: pd.DataFrame) -> pd.DataFrame:
    list_cols = detect_list_columns(raw)
    flat_cols = [c for c in raw.columns if c not in list_cols]
    df = raw[flat_cols].copy()

    df = normalize_empty(df)

    # Explicit int columns (no generic loop to avoid double coercion)
    int_cols = [
        "input_id", "filial_id", "room_id", "warehouse_id",
        "supplier_id", "responsible_person_id", "modified_id",
    ]
    df = cast_int(df, int_cols)

    # _quant columns must be numeric not int
    num_keywords = ("amount", "price", "weight", "total", "quant", "quantity",
                    "litr", "latitude", "longitude", "percent", "value")
    num_cols = [c for c in df.columns
                if any(kw in c.lower() for kw in num_keywords)]
    df = cast_numeric(df, num_cols)

    df = cast_datetime(df, ["input_date", "input_time", "delivery_date"])

    bool_cols = [c for c in df.columns
                 if c.lower().startswith(("is_", "has_", "with_")) or
                 c.lower() in ("posted", "on_balance", "self_shipment")]
    df = cast_bool(df, bool_cols)

    code_cols = [c for c in df.columns
                 if c.lower() in ("code",) or c.lower().endswith(("_code", "_barcode", "_number"))]
    df = strip_strings(df, code_cols)

    df = df.drop(columns=[c for c in ["parent_row_id"] if c in df.columns])
    return deduplicate(df, ["input_id", "external_id"])


def build_warehouse_inputs_items(raw: pd.DataFrame) -> pd.DataFrame:
    list_cols = detect_list_columns(raw)
    if not list_cols:
        return pd.DataFrame(columns=["input_id", "line_no"])

    id_col = "input_id"
    rows = []
    for list_col in list_cols:
        for _, row in raw[[id_col, list_col]].iterrows():
            items = row[list_col]
            if not isinstance(items, list):
                continue
            for i, item in enumerate(items, start=1):
                if not isinstance(item, dict):
                    continue
                entry = {id_col: row[id_col], "line_no": i}
                entry.update(item)
                rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=["input_id", "line_no"])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, [id_col, "line_no"])

    int_cols = ["product_id", "product_unit_id"]
    df = cast_int(df, int_cols)

    # _quant columns must be numeric not int
    num_keywords = ("amount", "price", "weight", "total", "quant", "quantity",
                    "litr", "latitude", "longitude", "percent", "value")
    num_cols = [c for c in df.columns
                if c not in (id_col, "line_no") and
                any(kw in c.lower() for kw in num_keywords)]
    df = cast_numeric(df, num_cols)

    date_cols = [c for c in df.columns
                 if c.lower().endswith(("_date", "_time")) or c.lower() in ("birthday", "expiry_date")]
    df = cast_datetime(df, date_cols)

    code_cols = [c for c in df.columns
                 if c.lower() in ("code",) or c.lower().endswith(("_code", "_barcode", "_number"))]
    df = strip_strings(df, code_cols)

    df = df.drop(columns=[c for c in ["parent_row_id"] if c in df.columns])
    return deduplicate(df, ["input_id", "line_no"])


def run():
    print("=== warehouse_inputs pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="input",
        payload_template=make_payload_template(),
        date_begin_key="begin_input_date",
        date_end_key="end_input_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["input_id"])

    parent = build_warehouse_inputs(raw)
    child  = build_warehouse_inputs_items(raw)

    list_cols = detect_list_columns(raw)
    parent_clean = parent.drop(columns=[c for c in list_cols if c in parent.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "warehouse_inputs.xlsx"), index=False)
    child.to_excel(os.path.join(OUTPUT_DIR, "warehouse_inputs_items.xlsx"), index=False)

    upsert_to_db(parent_clean, "warehouse_inputs",       unique_keys=["input_id", "external_id"])
    sync_child_to_db(child, "warehouse_inputs_items", parent_clean,
                     ["input_id"], ["input_id", "line_no"])

    print(f"  warehouse_inputs rows:       {len(parent_clean)}")
    print(f"  warehouse_inputs_items rows: {len(child)}")
    print("=== warehouse_inputs pipeline tugadi ===")


if __name__ == "__main__":
    run()
