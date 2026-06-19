import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mr/service$export"

PAYLOAD = {
    "code": "",
    "begin_created_on": "",
    "end_created_on": "",
    "begin_modified_on": "",
    "end_modified_on": "",
}


# ── Transform funksiyalari ────────────────────────────────────────────────────

def build_services(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    columns = [
        "service_id", "code", "name", "short_name", "order_no",
        "measure_code", "state",
        "groups",
    ]
    df = df[[c for c in columns if c in df.columns]]

    df = normalize_empty(df)
    df = cast_int(df, ["service_id", "order_no"])
    df = strip_strings(df, ["code", "name", "short_name", "measure_code", "state"])
    return deduplicate(df, ["service_id"])


def build_services_groups(dim: pd.DataFrame) -> pd.DataFrame:
    if "groups" not in dim.columns:
        return pd.DataFrame(columns=[
            "service_id", "line_no", "group_id", "group_code", "type_id", "type_code",
        ])

    rows = []
    for _, row in dim[["service_id", "groups"]].iterrows():
        items = row["groups"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "service_id": row["service_id"],
                "line_no":    i,
                "group_id":   item.get("group_id"),
                "group_code": item.get("group_code"),
                "type_id":    item.get("type_id"),
                "type_code":  item.get("type_code"),
            })

    if not rows:
        return pd.DataFrame(columns=[
            "service_id", "line_no", "group_id", "group_code", "type_id", "type_code",
        ])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["service_id", "line_no", "group_id", "type_id"])
    df = strip_strings(df, ["group_code", "type_code"])
    return deduplicate(df, ["service_id", "group_id"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== services pipeline ===")

    raw = post_fetch(URL, get_headers(), key="service", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    dim    = build_services(raw)
    groups = build_services_groups(dim)

    nested_cols = ["groups"]
    parent_clean = dim.drop(columns=[c for c in nested_cols if c in dim.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "services.xlsx"),        index=False)
    groups.to_excel(os.path.join(OUTPUT_DIR, "services_groups.xlsx"),        index=False)

    upsert_to_db(parent_clean, "services",        unique_keys=["service_id"])
    sync_child_to_db(groups, "services_groups", parent_clean,
                     ["service_id"], ["service_id", "group_id"])

    print("=== services pipeline tugadi ===")


if __name__ == "__main__":
    run()
