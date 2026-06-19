import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int,
    strip_strings, deduplicate,
)
from loader import upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mr/producer$export"

PAYLOAD = {
    "code": "",
    "begin_created_on": "",
    "end_created_on": "",
    "begin_modified_on": "",
    "end_modified_on": "",
}


# ── Transform funksiyalari ────────────────────────────────────────────────────

def build_producers(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    columns = ["person_code", "order_no", "state", "code"]
    df = df[[c for c in columns if c in df.columns]]

    df = normalize_empty(df)
    df = cast_int(df, ["order_no"])
    df = strip_strings(df, ["person_code", "state", "code"])
    return deduplicate(df, ["code"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== producers pipeline ===")

    raw = post_fetch(URL, get_headers(), key="producer", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    df = build_producers(raw)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df.to_excel(os.path.join(OUTPUT_DIR, "producers.xlsx"), index=False)

    upsert_to_db(df, "producers", unique_keys=["code"])

    print("=== producers pipeline tugadi ===")


if __name__ == "__main__":
    run()
