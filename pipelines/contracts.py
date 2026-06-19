import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate, detect_list_columns,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/anor/mxsx/mkf/contract$export"


def make_payload_template() -> dict:
    return {
        "filial_codes":      [{"filial_code": ""}],   # BUG FIX: list not dict
        "contract_id":       "",
        "code":              "",
        "begin_created_on":  "",
        "end_created_on":    "",
        "begin_modified_on": "",
        "end_modified_on":   "",
        # begin_contract_date and end_contract_date injected by fetch_history_in_chunks
    }


def build_contracts(raw: pd.DataFrame) -> pd.DataFrame:
    list_cols = detect_list_columns(raw)
    df = raw.copy()

    # normalize only scalar columns
    for col in df.columns:
        if col in list_cols:
            continue
        df[col] = df[col].apply(
            lambda v: pd.NA if isinstance(v, str) and v.strip().lower() in {"", " ", "null", "none", "nan", "n/a"} else v
        )

    df = cast_int(df, ["contract_id", "person_id"])
    df = cast_numeric(df, ["amount"])
    df = cast_datetime(df, ["contract_date", "begin_date", "end_date", "created_on", "modified_on"])
    df = cast_bool(df, ["posted"])
    df = strip_strings(df, [
        "code", "filial_code", "external_id", "subfilial_code",
        "currency_code", "person_code", "contract_type_code",
        "payment_type_code", "responsible_person_code",
    ])
    df = df.drop(columns=["parent_row_id"], errors="ignore")
    return deduplicate(df, ["contract_id", "code"])


def build_contracts_child(dim: pd.DataFrame, list_col: str) -> pd.DataFrame:
    """Flatten a single list column into a child table keyed by contract_id + line_no."""
    if list_col not in dim.columns:
        return pd.DataFrame(columns=["contract_id", "line_no"])

    rows = []
    for _, row in dim[["contract_id", list_col]].iterrows():
        items = row[list_col]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            entry = {
                "contract_id": row["contract_id"],
                "line_no":     i,
            }
            entry.update({k: v for k, v in item.items()})
            rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=["contract_id", "line_no"])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["contract_id", "line_no"])
    return deduplicate(df, ["contract_id", "line_no"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== contracts pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="contract",
        payload_template=make_payload_template(),
        date_begin_key="begin_contract_date",
        date_end_key="end_contract_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["contract_id"])

    list_cols = detect_list_columns(raw)
    print(f"[INFO] Nested list columns: {list_cols}")

    dim = build_contracts(raw)

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # Save each list column as its own child table
    child_tables: dict[str, pd.DataFrame] = {}
    for list_col in list_cols:
        if list_col not in dim.columns:
            continue
        child_df = build_contracts_child(dim, list_col)
        table_name = f"contracts_{list_col}"
        child_tables[table_name] = child_df
        child_df.to_excel(os.path.join(OUTPUT_DIR, f"{table_name}.xlsx"), index=False)
        sync_child_to_db(child_df, table_name, dim,
                         ["contract_id"], ["contract_id", "line_no"])

    # Clean parent — drop all nested list columns
    parent = dim.drop(columns=[c for c in list_cols if c in dim.columns])
    parent.to_excel(os.path.join(OUTPUT_DIR, "contracts.xlsx"), index=False)
    upsert_to_db(parent, "contracts", unique_keys=["contract_id", "code"])

    print("=== contracts pipeline tugadi ===")


if __name__ == "__main__":
    run()
