import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int, cast_bool,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mr/legal_person$export"

PAYLOAD = {
    "rooms": [{"room_code": ""}],
    "state": "",
    "code": "",
    "begin_created_on": "",
    "end_created_on": "",
    "begin_modified_on": "",
    "end_modified_on": "",
}


def build_legal_persons(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    cols = [
        "person_id", "name", "short_name", "code", "latlng", "tin", "cea",
        "main_phone", "web", "address", "post_address", "address_guide",
        "region_id", "region_code", "primary_person_code", "parent_person_code",
        "allow_owner", "vat_code", "barcode", "zip_code", "email",
        "is_budgetarian", "is_client", "is_supplier", "state",
    ]
    for c in cols:
        if c not in df.columns:
            df[c] = pd.NA
    df = df[cols].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["person_id", "region_id"])
    df = strip_strings(df, [
        "code", "tin", "vat_code", "barcode", "zip_code", "region_code",
        "primary_person_code", "parent_person_code", "cea",
    ])
    df = cast_bool(df, ["is_budgetarian", "is_client", "is_supplier", "allow_owner"])
    return deduplicate(df, ["person_id"])


def build_legal_persons_rooms(raw: pd.DataFrame) -> pd.DataFrame:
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


def build_legal_persons_bank_accounts(raw: pd.DataFrame) -> pd.DataFrame:
    if "bank_accounts" not in raw.columns:
        return pd.DataFrame(columns=[
            "bank_account_id", "bank_account_code", "bank_account_name",
            "is_main", "state", "currency_code", "note", "mfo", "bank_name",
            "person_id", "line_no",
        ])

    rows = []
    for _, row in raw[["person_id", "bank_accounts"]].iterrows():
        items = row["bank_accounts"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "person_id":        row["person_id"],
                "line_no":          i,
                "bank_account_id":  item.get("bank_account_id"),
                "bank_account_code": item.get("bank_account_code"),
                "bank_account_name": item.get("bank_account_name"),
                "is_main":          item.get("is_main"),
                "state":            item.get("state"),
                "currency_code":    item.get("currency_code"),
                "note":             item.get("note"),
                "mfo":              item.get("mfo"),
                "bank_name":        item.get("bank_name"),
            })
    if not rows:
        return pd.DataFrame(columns=[
            "bank_account_id", "bank_account_code", "bank_account_name",
            "is_main", "state", "currency_code", "note", "mfo", "bank_name",
            "person_id", "line_no",
        ])
    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["person_id", "bank_account_id"])
    df = strip_strings(df, ["bank_account_code", "currency_code", "mfo"])
    # cast_bool covers A/P correctly (A=True/active, P=False/passive)
    df = cast_bool(df, ["is_main"])
    return deduplicate(df, ["person_id", "bank_account_id"])


def build_legal_persons_groups(raw: pd.DataFrame) -> pd.DataFrame:
    if "groups" not in raw.columns:
        return pd.DataFrame(columns=["group_id", "group_code", "type_id", "type_code", "person_id", "line_no"])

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
                "group_id":   item.get("group_id"),
                "group_code": item.get("group_code"),
                "type_id":    item.get("type_id"),
                "type_code":  item.get("type_code"),
            })
    if not rows:
        return pd.DataFrame(columns=["group_id", "group_code", "type_id", "type_code", "person_id", "line_no"])
    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["person_id", "group_id", "type_id"])
    df = strip_strings(df, ["group_code", "type_code"])
    return deduplicate(df, ["person_id", "group_id", "type_id"])


def run():
    print("=== legal_persons pipeline ===")
    raw = post_fetch(URL, get_headers(), key="legal_person", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    parent        = build_legal_persons(raw)
    rooms         = build_legal_persons_rooms(raw)
    bank_accounts = build_legal_persons_bank_accounts(raw)
    groups        = build_legal_persons_groups(raw)

    nested_cols = ["rooms", "bank_accounts", "groups"]
    parent_clean = parent.drop(columns=[c for c in nested_cols if c in parent.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(os.path.join(OUTPUT_DIR, "legal_persons.xlsx"),               index=False)
    rooms.to_excel(os.path.join(OUTPUT_DIR, "legal_persons_rooms.xlsx"),                index=False)
    bank_accounts.to_excel(os.path.join(OUTPUT_DIR, "legal_persons_bank_accounts.xlsx"), index=False)
    groups.to_excel(os.path.join(OUTPUT_DIR, "legal_persons_groups.xlsx"),              index=False)

    upsert_to_db(parent_clean,  "legal_persons",               unique_keys=["person_id"])
    sync_child_to_db(rooms, "legal_persons_rooms", parent_clean,
                     ["person_id"], ["person_id", "room_id"])
    sync_child_to_db(bank_accounts, "legal_persons_bank_accounts", parent_clean,
                     ["person_id"], ["person_id", "bank_account_id"])
    sync_child_to_db(groups, "legal_persons_groups", parent_clean,
                     ["person_id"], ["person_id", "group_id", "type_id"])

    print("=== legal_persons pipeline tugadi ===")


if __name__ == "__main__":
    run()
