import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int,
    strip_strings, deduplicate,
)
from loader import upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mdeal/return_reason$export"

PAYLOAD = {}


# ── Transform funksiyalari ────────────────────────────────────────────────────

def build_return_reasons(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()

    # Drop any list/dict columns (nested objects not needed)
    flat_cols = [c for c in df.columns if not df[c].apply(lambda v: isinstance(v, (list, dict))).any()]
    df = df[flat_cols]

    df = normalize_empty(df)
    df = cast_int(df, ["return_reason_id"])
    df = strip_strings(df, ["code"])
    return deduplicate(df, ["return_reason_id", "code"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== return_reasons pipeline ===")

    raw = post_fetch(URL, get_headers(), key="return_reason", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    df = build_return_reasons(raw)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df.to_excel(os.path.join(OUTPUT_DIR, "return_reasons.xlsx"), index=False)

    upsert_to_db(df, "return_reasons", unique_keys=["return_reason_id", "code"])

    print("=== return_reasons pipeline tugadi ===")


if __name__ == "__main__":
    run()
