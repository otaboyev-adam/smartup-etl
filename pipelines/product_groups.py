import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mr/product_group$export"

PAYLOAD = {
    "code": "",
    "begin_created_on": "",
    "end_created_on": "",
    "begin_modified_on": "",
    "end_modified_on": "",
}


# ── Transform funksiyalari ────────────────────────────────────────────────────

def build_product_groups(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    columns = [
        "product_group_id", "code", "name", "product_kind", "state",
        "product_group_types",
    ]
    df = df[[c for c in columns if c in df.columns]]

    df = normalize_empty(df)
    df = cast_int(df, ["product_group_id"])
    df = strip_strings(df, ["code", "name", "product_kind", "state"])
    return deduplicate(df, ["product_group_id"])


def build_product_groups_types(dim: pd.DataFrame) -> pd.DataFrame:
    if "product_group_types" not in dim.columns:
        return pd.DataFrame(columns=[
            "product_group_id", "line_no", "product_type_id",
            "code", "name", "state", "order_no",
        ])

    rows = []
    for _, row in dim[["product_group_id", "product_group_types"]].iterrows():
        items = row["product_group_types"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "product_group_id": row["product_group_id"],
                "line_no":          i,
                "product_type_id":  item.get("product_type_id"),
                "code":             item.get("code"),
                "name":             item.get("name"),
                "state":            item.get("state"),
                "order_no":         item.get("order_no"),
            })

    if not rows:
        return pd.DataFrame(columns=[
            "product_group_id", "line_no", "product_type_id",
            "code", "name", "state", "order_no",
        ])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["product_group_id", "product_type_id", "order_no", "line_no"])
    df = strip_strings(df, ["code", "name", "state"])
    return deduplicate(df, ["product_group_id", "product_type_id"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== product_groups pipeline ===")

    raw = post_fetch(URL, get_headers(), key="product_group", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    dim    = build_product_groups(raw)
    types  = build_product_groups_types(dim)

    nested_cols = ["product_group_types"]
    parent_clean = dim.drop(columns=[c for c in nested_cols if c in dim.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "product_groups.xlsx"),                        index=False)
    types.to_excel(os.path.join(OUTPUT_DIR, "product_groups_product_group_types.xlsx"),            index=False)

    upsert_to_db(parent_clean, "product_groups",                       unique_keys=["product_group_id"])
    sync_child_to_db(types, "product_groups_product_group_types", parent_clean,
                     ["product_group_id"], ["product_group_id", "product_type_id"])

    print("=== product_groups pipeline tugadi ===")


if __name__ == "__main__":
    run()
