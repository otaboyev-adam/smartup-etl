import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int,
    strip_strings, deduplicate,
)
from loader import upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mrf/room$export"

PAYLOAD = {
    "code": "",
    "begin_created_on": "",
    "end_created_on": "",
    "begin_modified_on": "",
    "end_modified_on": "",
}


def build_rooms(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    cols = [
        "room_code", "room_id", "filial_code", "room_name",
        "room_kind", "room_type_code", "state", "order_no",
    ]
    for c in cols:
        if c not in df.columns:
            df[c] = pd.NA
    df = df[cols].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["room_id", "order_no"])
    df = strip_strings(df, ["room_code", "filial_code", "room_type_code"])
    return deduplicate(df, ["room_id", "room_code"])


def run():
    print("=== rooms pipeline ===")
    raw = post_fetch(URL, get_headers(), key="room", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    rooms = build_rooms(raw)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    rooms.to_excel(os.path.join(OUTPUT_DIR, "rooms.xlsx"), index=False)

    upsert_to_db(rooms, "rooms", unique_keys=["room_id", "room_code"])

    print("=== rooms pipeline tugadi ===")


if __name__ == "__main__":
    run()
