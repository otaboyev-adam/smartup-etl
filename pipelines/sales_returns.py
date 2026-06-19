import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate, detect_list_columns,
)
from loader import sync_child_to_db, upsert_to_db

# ── Endpoint ──────────────────────────────────────────────────────────────────

URL = "https://smartup.online/b/anor/mxsx/mdeal/return$export"

# ── Payload ───────────────────────────────────────────────────────────────────

def make_payload_template() -> dict:
    return {
        "filial_codes":       [{"filial_code": ""}],
        "filial_code":        "",
        "external_id":        "",
        "begin_created_on":   "",
        "end_created_on":     "",
        "begin_modified_on":  "",
        "end_modified_on":    "",
        "deal_id":            "",
        # begin_return_date and end_return_date injected by fetch_history_in_chunks
    }

# ── Helper: detect nested list columns ───────────────────────────────────────

def _find_nested_list_cols(raw: pd.DataFrame) -> list[str]:
    """Return column names whose first non-null value is a list."""
    return detect_list_columns(raw)

# ── Parent table ──────────────────────────────────────────────────────────────

def build_sales_returns(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()
    df = normalize_empty(df)

    df = cast_int(df, [
        "return_id", "deal_id", "person_id", "filial_id",
        "sales_manager_id", "expeditor_id", "driver_id",
        "room_id", "visit_id", "modified_id", "responsible_person_id",
    ])
    df = cast_numeric(df, [
        "total_amount", "total_weight_netto", "total_weight_brutto",
        "total_litre", "person_latitude", "person_longitude",
        "deal_margin_value",
    ])
    df = cast_datetime(df, [
        "return_date", "deal_time", "delivery_date", "booked_date", "return_time",
    ])
    df = cast_bool(df, ["with_marking", "self_shipment", "on_balance", "posted"])

    code_cols = [c for c in df.columns
                 if any(c.lower().endswith(sfx) for sfx in ("_code", "_barcode", "_number", "code"))]
    df = strip_strings(df, code_cols)

    # BUG FIX: dedup by return_id only
    return deduplicate(df, ["return_id"])


# ── Child table: return items ─────────────────────────────────────────────────

def build_sales_returns_items(dim: pd.DataFrame, items_col: str) -> pd.DataFrame:
    """Expand the nested items list column into sales_returns_items."""
    if items_col not in dim.columns:
        return pd.DataFrame(columns=["return_id", "line_no"])

    rows = []
    for _, row in dim[["return_id", items_col]].iterrows():
        items = row[items_col]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            entry = {"return_id": row["return_id"], "line_no": i}
            entry.update({k: v for k, v in item.items()})
            rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=["return_id", "line_no"])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)

    df = cast_int(df, ["return_id", "line_no", "product_id", "product_unit_id", "price_type_id"])
    df = cast_numeric(df, [
        "return_quant", "product_price", "amount", "total_amount",
        "vat_amount", "vat_percent", "excise_amount", "excise_value",
        "margin_amount", "margin_value", "sold_quant", "sold_amount",
        "order_quant", "weight_netto", "weight_brutto", "litr",
    ])
    df = cast_datetime(df, ["expiry_date", "return_date"])
    df = cast_bool(df, ["on_balance"])

    code_cols = [c for c in df.columns
                 if any(c.lower().endswith(sfx) for sfx in ("_code", "_barcode", "_number"))]
    df = strip_strings(df, code_cols)

    # Drop any sub-nested list columns that slipped in
    sub_nested = [c for c in df.columns
                  if df[c].apply(lambda v: isinstance(v, (list, dict))).any()]
    if sub_nested:
        df = df.drop(columns=sub_nested)

    return deduplicate(df, ["return_id", "line_no"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== sales_returns pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="return",
        payload_template=make_payload_template(),
        date_begin_key="begin_return_date",
        date_end_key="end_return_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    # BUG FIX: dedup by return_id only
    raw = deduplicate(raw, ["return_id"])

    # Detect which column holds the nested items list
    nested_cols = _find_nested_list_cols(raw)
    items_col = None
    for candidate in ["return_items", "items"]:
        if candidate in nested_cols:
            items_col = candidate
            break
    if items_col is None and nested_cols:
        items_col = nested_cols[0]

    # Build parent (includes nested column for child extraction)
    dim = build_sales_returns(raw)

    # Build child
    if items_col and items_col in dim.columns:
        items_df = build_sales_returns_items(dim, items_col)
    else:
        print("[WARN] Nested items column not found; child table will be empty.")
        items_df = pd.DataFrame(columns=["return_id", "line_no"])

    # Drop ALL nested list columns from parent before saving
    all_nested = _find_nested_list_cols(dim)
    parent_clean = dim.drop(
        columns=[c for c in all_nested if c in dim.columns]
    )
    parent_clean = parent_clean.drop(
        columns=[c for c in ["parent_row_id"] if c in parent_clean.columns]
    )

    # Excel output
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(
        os.path.join(OUTPUT_DIR, "sales_returns.xlsx"), index=False
    )
    items_df.to_excel(
        os.path.join(OUTPUT_DIR, "sales_returns_items.xlsx"), index=False
    )

    # DB upsert — BUG FIX: unique_keys=["return_id"]
    upsert_to_db(
        parent_clean, "sales_returns",
        unique_keys=["return_id"]
    )
    sync_child_to_db(items_df, "sales_returns_items", parent_clean,
                     ["return_id"], ["return_id", "line_no"])

    print(f"  sales_returns rows:       {len(parent_clean)}")
    print(f"  sales_returns_items rows: {len(items_df)}")
    print("=== sales_returns pipeline tugadi ===")


if __name__ == "__main__":
    run()
