import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_datetime,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

# ── Endpoint ──────────────────────────────────────────────────────────────────

URL = "https://smartup.online/b/trade/txs/tdeal/logistics$export"

# ── Payload ───────────────────────────────────────────────────────────────────

def make_payload_template() -> dict:
    return {
        "logistics": [
            {
                "logistics_id":  "",
                "external_id":   "",
                # delivery_date injected via begin_delivery_date/end_delivery_date by chunker
            }
        ]
    }

# ── Parent table: logistics ───────────────────────────────────────────────────

PARENT_COLS = [
    "logistics_id", "external_id", "delivery_date",
    "expeditor_code", "expeditor_name",
    "van_code", "van_name",
    "lap",
    "begin_location", "end_location",
    "cash_register_id", "cash_register_name",
    # nested — retained for child extraction, dropped before save
    "deals",
]


def build_logistics(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw[[c for c in PARENT_COLS if c in raw.columns]].copy()
    df = normalize_empty(df)
    df = cast_int(df, ["logistics_id", "cash_register_id"])
    df = cast_datetime(df, ["delivery_date"])
    df = strip_strings(df, ["external_id", "expeditor_code", "van_code"])
    df = df.drop(columns=[c for c in ["parent_row_id"] if c in df.columns])
    return deduplicate(df, ["logistics_id", "external_id"])


# ── Child table: logistics_deals ─────────────────────────────────────────────

def build_logistics_deals(dim: pd.DataFrame) -> pd.DataFrame:
    """Expand the deals nested list into logistics_deals child table."""
    if "deals" not in dim.columns:
        return pd.DataFrame(
            columns=["logistics_id", "line_no", "deal_id", "status", "external_id"]
        )

    rows = []
    for _, row in dim[["logistics_id", "deals"]].iterrows():
        deals = row["deals"]
        if not isinstance(deals, list):
            continue
        for i, item in enumerate(deals, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "logistics_id": row["logistics_id"],
                "line_no":      i,
                "deal_id":      item.get("deal_id"),
                "status":       item.get("status"),
                "external_id":  item.get("external_id"),
            })

    if not rows:
        return pd.DataFrame(
            columns=["logistics_id", "line_no", "deal_id", "status", "external_id"]
        )

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["logistics_id", "line_no", "deal_id"])
    df = strip_strings(df, ["external_id"])
    return deduplicate(df, ["logistics_id", "deal_id"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== logistics pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="logistics",
        payload_template=make_payload_template(),
        date_begin_key="begin_delivery_date",
        date_end_key="end_delivery_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["logistics_id"])

    # Build tables
    dim      = build_logistics(raw)
    deals_df = build_logistics_deals(dim)

    # Drop nested column from parent before save
    parent_clean = dim.drop(
        columns=[c for c in ["deals"] if c in dim.columns]
    )

    # Excel output
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(
        os.path.join(OUTPUT_DIR, "logistics.xlsx"), index=False
    )
    deals_df.to_excel(
        os.path.join(OUTPUT_DIR, "logistics_deals.xlsx"), index=False
    )

    # DB upsert
    upsert_to_db(
        parent_clean, "logistics",
        unique_keys=["logistics_id", "external_id"]
    )
    sync_child_to_db(deals_df, "logistics_deals", parent_clean,
                     ["logistics_id"], ["logistics_id", "deal_id"])

    print(f"  logistics rows:       {len(parent_clean)}")
    print(f"  logistics_deals rows: {len(deals_df)}")
    print("=== logistics pipeline tugadi ===")


if __name__ == "__main__":
    run()
