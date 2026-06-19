import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int, cast_datetime, cast_bool,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mr/natural_person$export"

PAYLOAD = {
    "rooms": [{"room_code": ""}],
    "code": "",
    "begin_created_on": "",
    "end_created_on": "",
    "begin_modified_on": "",
    "end_modified_on": "",
}


def build_natural_persons(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    cols = [
        "person_id", "first_name", "last_name", "middle_name", "gender",
        "birthday", "latlng", "code", "main_phone", "web", "address",
        "post_address", "region_code", "region_name", "legal_person_code",
        "telegram", "email", "is_budgetarian", "is_client", "is_supplier",
        "tin", "passport_number", "state",
    ]
    for c in cols:
        if c not in df.columns:
            df[c] = pd.NA
    df = df[cols].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["person_id"])
    df = cast_datetime(df, ["birthday"])
    df = strip_strings(df, ["code", "tin", "passport_number", "region_code", "legal_person_code"])
    df = cast_bool(df, ["is_budgetarian", "is_client", "is_supplier"])
    return deduplicate(df, ["person_id"])


def build_natural_persons_rooms(raw: pd.DataFrame) -> pd.DataFrame:
    if "rooms" not in raw.columns:
        return pd.DataFrame(columns=["room_id", "room_code", "room_type_code", "person_id", "line_no"])

    rows = []
    for _, row in raw[["person_id", "rooms"]].iterrows():
        items = row["rooms"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "person_id":      row["person_id"],
                "line_no":        i,
                "room_id":        item.get("room_id"),
                "room_code":      item.get("room_code"),
                "room_type_code": item.get("room_type_code"),
            })
    if not rows:
        return pd.DataFrame(columns=["room_id", "room_code", "room_type_code", "person_id", "line_no"])
    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["person_id", "room_id"])
    df = strip_strings(df, ["room_code", "room_type_code"])
    return deduplicate(df, ["person_id", "room_id"])


def build_natural_persons_groups(raw: pd.DataFrame) -> pd.DataFrame:
    if "groups" not in raw.columns:
        return pd.DataFrame(columns=["group_code", "type_code", "person_id", "line_no"])

    rows = []
    for _, row in raw[["person_id", "groups"]].iterrows():
        items = row["groups"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "person_id":  row["person_id"],
                "line_no":    i,
                "group_code": item.get("group_code"),
                "type_code":  item.get("type_code"),
            })
    if not rows:
        return pd.DataFrame(columns=["group_code", "type_code", "person_id", "line_no"])
    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["person_id"])
    df = strip_strings(df, ["group_code", "type_code"])
    return deduplicate(df, ["person_id", "group_code", "type_code"])


def run():
    print("=== natural_persons pipeline ===")
    raw = post_fetch(URL, get_headers(), key="natural_person", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    parent = build_natural_persons(raw)
    rooms  = build_natural_persons_rooms(raw)
    groups = build_natural_persons_groups(raw)

    nested_cols = ["rooms", "groups"]
    parent_clean = parent.drop(columns=[c for c in nested_cols if c in parent.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "natural_persons.xlsx"),       index=False)
    rooms.to_excel(os.path.join(OUTPUT_DIR, "natural_persons_rooms.xlsx"),         index=False)
    groups.to_excel(os.path.join(OUTPUT_DIR, "natural_persons_groups.xlsx"),       index=False)

    upsert_to_db(parent_clean, "natural_persons",        unique_keys=["person_id"])
    sync_child_to_db(rooms, "natural_persons_rooms", parent_clean,
                     ["person_id"], ["person_id", "room_id"])
    sync_child_to_db(groups, "natural_persons_groups", parent_clean,
                     ["person_id"], ["person_id", "group_code", "type_code"])

    print("=== natural_persons pipeline tugadi ===")


if __name__ == "__main__":
    run()
