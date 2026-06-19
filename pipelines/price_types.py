import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_bool,
    strip_strings, deduplicate,
)
from loader import upsert_to_db

URL = "https://smartup.online/b/anor/api/v2/mkr/price_type$export"

PAYLOAD = {
    "column_list": ["code", "name", "short_name", "with_card", "state", "price_type_kind", "currency_code"],
    "limit": "1000",
    "offset": "0",
}


# ── Transform funksiyalari ────────────────────────────────────────────────────

def build_price_types(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    columns = ["code", "name", "short_name", "with_card", "state", "price_type_kind", "currency_code"]
    df = df[[c for c in columns if c in df.columns]]

    df = normalize_empty(df)
    df = cast_bool(df, ["with_card"])
    df = strip_strings(df, ["code", "name", "short_name", "state", "price_type_kind", "currency_code"])
    return deduplicate(df, ["code"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== price_types pipeline ===")

    raw = post_fetch(URL, get_headers(), key="price_type", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    df = build_price_types(raw)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df.to_excel(os.path.join(OUTPUT_DIR, "price_types.xlsx"), index=False)

    upsert_to_db(df, "price_types", unique_keys=["code"])

    print("=== price_types pipeline tugadi ===")


if __name__ == "__main__":
    run()
