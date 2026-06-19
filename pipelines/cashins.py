import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate,
)
from loader import upsert_to_db

URL = "https://smartup.online/b/trade/txs/tcs/cashin$export"


def make_payload_template() -> dict:
    return {
        "filial_codes":      [{"filial_code": ""}],
        "filial_code":       "",
        "external_id":       "",
        "begin_created_on":  "",
        "end_created_on":    "",
        "begin_modified_on": "",
        "end_modified_on":   "",
        "cashin_id":         "",
        # begin_cashin_date and end_cashin_date injected by fetch_history_in_chunks
    }


def build_cashins(raw: pd.DataFrame) -> pd.DataFrame:
    columns = [
        "filial_code", "external_id", "cashin_id", "cashin_time",
        "cashin_date", "cashin_number", "bill_collector_code", "client_code",
        "client_id", "client_name", "client_tin", "subfilial_code",
        "contract_code", "payment_type_code", "currency_code", "cashbox_code",
        "bank_account_code", "amount", "posted", "bank_trans_number",
        "bank_trans_date", "purpose", "note",
    ]
    df = raw[[c for c in columns if c in raw.columns]].copy()

    df = normalize_empty(df)
    df = cast_int(df, ["cashin_id", "client_id"])
    df = cast_numeric(df, ["amount"])
    df = cast_datetime(df, ["cashin_date", "cashin_time", "bank_trans_date"])
    df = cast_bool(df, ["posted"])
    df = strip_strings(df, [
        "filial_code", "external_id", "subfilial_code", "cashin_number",
        "bill_collector_code", "client_code", "client_tin",
        "contract_code", "payment_type_code", "currency_code",
        "cashbox_code", "bank_account_code", "bank_trans_number",
    ])
    return deduplicate(df, ["cashin_id", "external_id"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== cashins pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="cashin",
        payload_template=make_payload_template(),
        date_begin_key="begin_cashin_date",
        date_end_key="end_cashin_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["cashin_id"])

    df = build_cashins(raw)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df.to_excel(os.path.join(OUTPUT_DIR, "cashins.xlsx"), index=False)

    upsert_to_db(df, "cashins", unique_keys=["cashin_id", "external_id"])

    print("=== cashins pipeline tugadi ===")


if __name__ == "__main__":
    run()
