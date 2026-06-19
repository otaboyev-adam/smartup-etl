import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkw/balance$export"


def build_inventory_balances(raw: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "inventory_kind", "date", "warehouse_id", "warehouse_code",
        "product_code", "product_barcode", "product_id", "card_code",
        "expiry_date", "serial_number", "batch_number", "quantity",
        "measure_code", "input_price",
    ]
    available = [c for c in cols if c in raw.columns]
    df = raw[available].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["warehouse_id", "product_id"])
    df = cast_numeric(df, ["quantity", "input_price"])
    df = cast_datetime(df, ["date", "expiry_date"])
    df = strip_strings(df, [
        "warehouse_code", "product_code", "product_barcode",
        "card_code", "serial_number", "batch_number", "measure_code", "inventory_kind",
    ])
    df = df.drop(columns=[c for c in ["parent_row_id"] if c in df.columns])

    unique_keys = [
        "date", "warehouse_id", "product_id", "card_code",
        "expiry_date", "serial_number", "batch_number", "inventory_kind",
    ]
    available_unique = [c for c in unique_keys if c in df.columns]
    return df.drop_duplicates(subset=available_unique).reset_index(drop=True)


def build_inventory_balances_groups(raw: pd.DataFrame) -> pd.DataFrame:
    """Build groups child table from the cleaned parent df."""
    if "groups" not in raw.columns:
        return pd.DataFrame(columns=[
            "date", "warehouse_id", "product_id", "card_code", "expiry_date",
            "serial_number", "batch_number", "inventory_kind",
            "line_no", "group_code", "type_code",
        ])

    rows = []
    parent_cols = [
        "date", "warehouse_id", "product_id", "card_code", "expiry_date",
        "serial_number", "batch_number", "inventory_kind", "groups",
    ]
    available = [col for col in parent_cols if col in raw.columns]
    for _, row in raw[available].iterrows():
        items = row["groups"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "date": row.get("date"),
                "warehouse_id": row.get("warehouse_id"),
                "product_id": row.get("product_id"),
                "card_code": row.get("card_code"),
                "expiry_date": row.get("expiry_date"),
                "serial_number": row.get("serial_number"),
                "batch_number": row.get("batch_number"),
                "inventory_kind": row.get("inventory_kind"),
                "line_no": i,
                "group_code": item.get("group_code"),
                "type_code": item.get("type_code"),
            })

    if not rows:
        return pd.DataFrame(columns=[
            "date", "warehouse_id", "product_id", "card_code", "expiry_date",
            "serial_number", "batch_number", "inventory_kind",
            "line_no", "group_code", "type_code",
        ])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["warehouse_id", "product_id", "line_no"])
    df = cast_datetime(df, ["date", "expiry_date"])
    df = strip_strings(df, ["group_code", "type_code"])

    unique_keys = [
        "date", "warehouse_id", "product_id", "card_code", "expiry_date",
        "serial_number", "batch_number", "inventory_kind", "line_no",
    ]
    return df.drop_duplicates(subset=unique_keys).reset_index(drop=True)


def run():
    print("=== inventory_balances pipeline ===")

    payload_template = {
        "warehouse_codes": [{"warehouse_code": ""}],
        "filial_code": "",
    }

    raw = fetch_history_in_chunks(
        url=URL,
        headers=get_headers(),
        key="balance",
        payload_template=payload_template,
        date_begin_key="begin_date",
        date_end_key="end_date",
        max_days=7,
    )

    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    # Build child from raw (contains groups), then clean parent
    child  = build_inventory_balances_groups(raw)
    parent = build_inventory_balances(raw)

    nested_cols = ["groups"]
    parent_clean = parent.drop(columns=[c for c in nested_cols if c in parent.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "inventory_balances.xlsx"), index=False)
    child.to_excel(os.path.join(OUTPUT_DIR, "inventory_balances_groups.xlsx"), index=False)

    upsert_to_db(
        parent_clean,
        "inventory_balances",
        unique_keys=[
            "date", "warehouse_id", "product_id", "card_code",
            "expiry_date", "serial_number", "batch_number", "inventory_kind",
        ],
    )
    balance_scope_keys = [
        "date", "warehouse_id", "product_id", "card_code", "expiry_date",
        "serial_number", "batch_number", "inventory_kind",
    ]
    sync_child_to_db(
        child, "inventory_balances_groups", parent_clean,
        balance_scope_keys,
        [
            "date", "warehouse_id", "product_id", "card_code", "expiry_date",
            "serial_number", "batch_number", "inventory_kind", "line_no",
        ],
    )

    print(f"  inventory_balances rows:        {len(parent_clean)}")
    print(f"  inventory_balances_groups rows: {len(child)}")
    print("=== inventory_balances pipeline tugadi ===")


if __name__ == "__main__":
    run()
