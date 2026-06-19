import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/api/v2/mkf/product_price$export"

PAYLOAD = {"price_type_codes": []}


# ── Transform funksiyalari ────────────────────────────────────────────────────

def build_inventory_prices(raw: pd.DataFrame) -> pd.DataFrame:
    columns = [
        "product_id", "inventory_code", "inventory_barcode",
        "price_types",
    ]
    df = raw[[c for c in columns if c in raw.columns]].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["product_id"])
    df = strip_strings(df, ["inventory_code", "inventory_barcode"])
    return deduplicate(df, ["product_id"])


def build_inventory_prices_price_type(dim: pd.DataFrame) -> pd.DataFrame:
    if "price_types" not in dim.columns:
        return pd.DataFrame(columns=[
            "product_id", "line_no", "price_type_code", "card_code", "price",
        ])

    rows = []
    for _, row in dim[["product_id", "price_types"]].iterrows():
        items = row["price_types"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "product_id":      row["product_id"],
                "line_no":         i,
                "price_type_code": item.get("price_type_code"),
                "card_code":       item.get("card_code"),
                "price":           item.get("price"),
            })

    if not rows:
        return pd.DataFrame(columns=[
            "product_id", "line_no", "price_type_code", "card_code", "price",
        ])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["product_id", "line_no"])
    df = cast_numeric(df, ["price"])
    df = strip_strings(df, ["price_type_code", "card_code"])
    return deduplicate(df, ["product_id", "price_type_code", "card_code"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== inventory_prices pipeline ===")

    raw = post_fetch(URL, get_headers(), key="product_price", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    dim        = build_inventory_prices(raw)
    price_type = build_inventory_prices_price_type(dim)

    nested_cols = ["price_types"]
    parent_clean = dim.drop(columns=[c for c in nested_cols if c in dim.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "inventory_prices.xlsx"),              index=False)
    price_type.to_excel(os.path.join(OUTPUT_DIR, "inventory_prices_price_type.xlsx"),     index=False)

    upsert_to_db(parent_clean, "inventory_prices",            unique_keys=["product_id"])
    sync_child_to_db(price_type, "inventory_prices_price_type", parent_clean,
                     ["product_id"], ["product_id", "price_type_code", "card_code"])

    print("=== inventory_prices pipeline tugadi ===")


if __name__ == "__main__":
    run()
