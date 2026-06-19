import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mr/person_group$export"

PAYLOAD = {
    "code": "",
    "begin_created_on": "",
    "end_created_on": "",
    "begin_modified_on": "",
    "end_modified_on": "",
}


def build_person_groups(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    cols = ["person_group_id", "code", "name", "person_kind", "state"]
    for c in cols:
        if c not in df.columns:
            df[c] = pd.NA
    df = df[cols].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["person_group_id"])
    df = strip_strings(df, ["code"])
    return deduplicate(df, ["person_group_id"])


def build_person_groups_person_group_types(raw: pd.DataFrame) -> pd.DataFrame:
    if "person_group_types" not in raw.columns:
        return pd.DataFrame(columns=[
            "person_type_id", "code", "name", "state", "order_no",
            "person_group_id", "line_no",
        ])

    rows = []
    for _, row in raw[["person_group_id", "person_group_types"]].iterrows():
        items = row["person_group_types"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "person_group_id": row["person_group_id"],
                "line_no":         i,
                "person_type_id":  item.get("person_type_id"),
                "code":            item.get("code"),
                "name":            item.get("name"),
                "state":           item.get("state"),
                "order_no":        item.get("order_no"),
            })
    if not rows:
        return pd.DataFrame(columns=[
            "person_type_id", "code", "name", "state", "order_no",
            "person_group_id", "line_no",
        ])
    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["person_group_id", "person_type_id", "order_no"])
    df = strip_strings(df, ["code"])
    return deduplicate(df, ["person_group_id", "person_type_id"])


def run():
    print("=== person_groups pipeline ===")
    raw = post_fetch(URL, get_headers(), key="person_group", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    parent = build_person_groups(raw)
    types  = build_person_groups_person_group_types(raw)

    nested_cols = ["person_group_types"]
    parent_clean = parent.drop(columns=[c for c in nested_cols if c in parent.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "person_groups.xlsx"),                       index=False)
    types.to_excel(os.path.join(OUTPUT_DIR, "person_groups_person_group_types.xlsx"),            index=False)

    upsert_to_db(parent_clean, "person_groups",                    unique_keys=["person_group_id"])
    sync_child_to_db(types, "person_groups_person_group_types", parent_clean,
                     ["person_group_id"], ["person_group_id", "person_type_id"])

    print("=== person_groups pipeline tugadi ===")


if __name__ == "__main__":
    run()
