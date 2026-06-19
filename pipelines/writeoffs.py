import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkw/writeoff$export"


def make_payload_template() -> dict:
    return {
        "filial_codes": [{"filial_code": ""}],
        "filial_code": "",
        "external_id": "",
        "begin_created_on": "",
        "end_created_on": "",
        "begin_modified_on": "",
        "end_modified_on": "",
        "writeoff_id": "",
        # begin_writeoff_date and end_writeoff_date injected by fetch_history_in_chunks
    }


def build_writeoffs(raw: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "filial_code", "external_id", "writeoff_id", "status",
        "writeoff_number", "writeoff_date", "currency_code",
        "warehouse_code", "reason_code", "note", "barcode",
        "c_amount", "c_amount_base",
    ]
    available = [c for c in cols if c in raw.columns]
    df = raw[available].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["writeoff_id"])
    df = cast_numeric(df, ["c_amount", "c_amount_base"])
    df = cast_datetime(df, ["writeoff_date"])
    df = strip_strings(df, [
        "filial_code", "currency_code", "warehouse_code", "reason_code",
        "barcode", "writeoff_number", "external_id",
    ])
    return deduplicate(df, ["writeoff_id", "external_id"])


def build_writeoffs_writeoff_items(raw: pd.DataFrame) -> pd.DataFrame:
    if "writeoff_items" not in raw.columns:
        return pd.DataFrame(columns=[
            "writeoff_id", "line_no", "external_id", "writeoff_item_id",
            "inventory_kind", "product_code", "product_article_code",
            "serial_number", "card_code", "expiry_date", "quantity",
            "batch_number",
        ])

    rows = []
    for _, row in raw[["writeoff_id", "writeoff_items"]].iterrows():
        items = row["writeoff_items"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "writeoff_id":           row["writeoff_id"],
                "line_no":               i,
                "external_id":           item.get("external_id"),
                "writeoff_item_id":      item.get("writeoff_item_id"),
                "inventory_kind":        item.get("inventory_kind"),
                "product_code":          item.get("product_code"),
                "product_article_code":  item.get("product_article_code"),
                "serial_number":         item.get("serial_number"),
                "card_code":             item.get("card_code"),
                "expiry_date":           item.get("expiry_date"),
                "quantity":              item.get("quantity"),
                "batch_number":          item.get("batch_number"),
            })

    if not rows:
        return pd.DataFrame(columns=[
            "writeoff_id", "line_no", "external_id", "writeoff_item_id",
            "inventory_kind", "product_code", "product_article_code",
            "serial_number", "card_code", "expiry_date", "quantity",
            "batch_number",
        ])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["writeoff_id", "writeoff_item_id"])
    df = cast_numeric(df, ["quantity"])
    df = cast_datetime(df, ["expiry_date"])
    df = strip_strings(df, [
        "product_code", "product_article_code", "serial_number",
        "card_code", "batch_number", "inventory_kind", "external_id",
    ])
    return deduplicate(df, ["writeoff_id", "line_no"])


def run():
    print("=== writeoffs pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="writeoff",
        payload_template=make_payload_template(),
        date_begin_key="begin_writeoff_date",
        date_end_key="end_writeoff_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["writeoff_id"])

    parent = build_writeoffs(raw)
    child  = build_writeoffs_writeoff_items(raw)

    nested_cols = ["writeoff_items"]
    parent_clean = parent.drop(columns=[c for c in nested_cols if c in parent.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "writeoffs.xlsx"), index=False)
    child.to_excel(os.path.join(OUTPUT_DIR, "writeoffs_writeoff_items.xlsx"), index=False)

    upsert_to_db(parent_clean, "writeoffs",                unique_keys=["writeoff_id", "external_id"])
    sync_child_to_db(child, "writeoffs_writeoff_items", parent_clean,
                     ["writeoff_id"], ["writeoff_id", "line_no"])

    print(f"  writeoffs rows:       {len(parent_clean)}")
    print(f"  writeoff_items rows:  {len(child)}")
    print("=== writeoffs pipeline tugadi ===")


if __name__ == "__main__":
    run()
