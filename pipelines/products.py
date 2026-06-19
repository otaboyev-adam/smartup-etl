import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mr/inventory$export"

INV_KIND_LABELS = {
    "G": "Goods (tovar)",
    "M": "Material (material)",
    "P": "Product (tayyor mahsulot)",
    "E": "Equipment (asbob-uskuna)",
    "S": "Service (xizmat)",
}


# ── Transform funksiyalari ────────────────────────────────────────────────────

def build_products(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    columns = [
        "product_id", "code", "name", "short_name", "weight_netto",
        "weight_brutto", "litr", "box_type_code", "box_quant", "producer_code",
        "measure_code", "order_no", "article_code", "barcodes", "gtin",
        "ikpu", "tnved", "marking_group_code", "state",
        "groups", "inventory_kinds", "sector_codes",
    ]
    df = df[[c for c in columns if c in df.columns]]

    # BUG FIX: add normalize_empty call
    df = normalize_empty(df)

    df = cast_int(df, ["product_id"])
    df = cast_numeric(df, ["weight_netto", "weight_brutto", "litr", "box_quant", "order_no"])
    return deduplicate(df, ["product_id"])


def build_product_group(dim: pd.DataFrame) -> pd.DataFrame:
    if not {"product_id", "groups"}.issubset(dim.columns):
        return pd.DataFrame(columns=["product_id", "group_id", "group_code", "type_id", "type_code"])

    rows = []
    for _, row in dim[["product_id", "groups"]].iterrows():
        groups = row["groups"]
        if not isinstance(groups, list):
            continue
        for g in groups:
            rows.append({
                "product_id": row["product_id"],
                "group_id":   g.get("group_id"),
                "group_code": g.get("group_code"),
                "type_id":    g.get("type_id"),
                "type_code":  g.get("type_code"),
            })

    if not rows:
        return pd.DataFrame(columns=["product_id", "group_id", "group_code", "type_id", "type_code"])

    df = pd.DataFrame(rows)
    df = cast_int(df, ["product_id", "group_id", "type_id"])
    df = df.dropna(subset=["product_id", "group_id", "type_id"])
    return deduplicate(df, ["product_id", "group_id", "type_id"])


def build_product_inv_kind(dim: pd.DataFrame) -> pd.DataFrame:
    if not {"product_id", "inventory_kinds"}.issubset(dim.columns):
        return pd.DataFrame(columns=["product_id", "inventory_kind", "label"])

    rows = []
    for _, row in dim[["product_id", "inventory_kinds"]].iterrows():
        kinds = row["inventory_kinds"]
        if not isinstance(kinds, list):
            continue
        for item in kinds:
            ik = item.get("inventory_kind")
            if ik:
                rows.append({
                    "product_id":     row["product_id"],
                    "inventory_kind": ik.strip().upper(),
                })

    if not rows:
        return pd.DataFrame(columns=["product_id", "inventory_kind", "label"])

    df = pd.DataFrame(rows)
    df = cast_int(df, ["product_id"])
    df = deduplicate(df, ["product_id", "inventory_kind"])
    df["label"] = df["inventory_kind"].map(INV_KIND_LABELS)
    return df


def build_product_sector(dim: pd.DataFrame) -> pd.DataFrame:
    if not {"product_id", "sector_codes"}.issubset(dim.columns):
        return pd.DataFrame(columns=["product_id", "sector_code"])

    rows = []
    for _, row in dim[["product_id", "sector_codes"]].iterrows():
        sectors = row["sector_codes"]
        if not isinstance(sectors, list):
            continue
        for item in sectors:
            sc = item.get("sector_code")
            if sc:
                rows.append({
                    "product_id":  row["product_id"],
                    "sector_code": str(sc).strip(),
                })

    if not rows:
        return pd.DataFrame(columns=["product_id", "sector_code"])

    df = pd.DataFrame(rows)
    df = cast_int(df, ["product_id"])
    return deduplicate(df, ["product_id", "sector_code"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== Products pipeline ===")

    payload = {
        "code": "",
        "begin_created_on": "",
        "end_created_on": "",
        "begin_modified_on": "",
        "end_modified_on": "",
    }
    raw = post_fetch(URL, get_headers(), key="inventory", payload=payload)
    if raw.empty:
        return

    # Transform
    dim            = build_products(raw)           # nested columns retained
    product_group  = build_product_group(dim)
    product_inv    = build_product_inv_kind(dim)
    product_sector = build_product_sector(dim)

    # Drop nested columns before save
    nested = ["groups", "inventory_kinds", "sector_codes"]
    products = dim.drop(columns=[c for c in nested if c in dim.columns])

    # Load — Excel
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    products.to_excel(os.path.join(OUTPUT_DIR, "products.xlsx"),               index=False)
    product_group.to_excel(os.path.join(OUTPUT_DIR, "product_group.xlsx"),     index=False)
    product_inv.to_excel(os.path.join(OUTPUT_DIR, "product_inv_kind.xlsx"),    index=False)
    product_sector.to_excel(os.path.join(OUTPUT_DIR, "product_sector.xlsx"),   index=False)

    # Load — PostgreSQL
    upsert_to_db(products,       "products",               unique_keys=["product_id"])
    sync_child_to_db(product_group, "product_group", products, ["product_id"],
                     ["product_id", "group_id", "type_id"])
    sync_child_to_db(product_inv, "product_inventory_kind", products, ["product_id"],
                     ["product_id", "inventory_kind"])
    sync_child_to_db(product_sector, "product_sector", products, ["product_id"],
                     ["product_id", "sector_code"])

    print("=== Products pipeline tugadi ===")


if __name__ == "__main__":
    run()
