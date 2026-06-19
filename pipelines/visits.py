import os
import json
import warnings

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

URL = "https://smartup.online/b/trade/txs/tvt/visit$export"


def make_payload_template() -> dict:
    return {
        "filial_codes":      [{"filial_code": ""}],
        "filial_code":       "",
        "external_id":       "",
        "begin_created_on":  "",
        "end_created_on":    "",
        "begin_modified_on": "",
        "end_modified_on":   "",
        "visit_id":          "",
        # begin_visit_date and end_visit_date injected by fetch_history_in_chunks
    }


# ── Helpers ───────────────────────────────────────────────────────────────────

def _skip_normalize(df: pd.DataFrame, skip_cols: list[str] | None = None) -> pd.DataFrame:
    """Replace empty-string variants with pd.NA for all scalar (non-list) columns."""
    skip = set(skip_cols or [])
    for col in df.columns:
        if col in skip:
            continue
        if df[col].apply(lambda v: isinstance(v, list)).any():
            continue
        df[col] = df[col].apply(
            lambda v: pd.NA if isinstance(v, str) and v.strip().lower() in {"", " ", "null", "none", "nan", "n/a"} else v
        )
    return df


# ── Parent table ──────────────────────────────────────────────────────────────

def build_visits(raw: pd.DataFrame) -> pd.DataFrame:
    """Build the wrapper table with a stable Smartup visit_id."""
    nested_cols = ["visit_headers", "comments", "quizzes", "stocks"]
    df = raw.copy()

    def extract_visit_id(headers):
        if not isinstance(headers, list):
            return pd.NA
        for header in headers:
            if isinstance(header, dict) and header.get("visit_id") not in (None, ""):
                return header["visit_id"]
        return pd.NA

    if "visit_headers" not in df.columns:
        # Graceful warning instead of hard raise
        warnings.warn("[WARN] visit response ichida visit_headers topilmadi")
        return pd.DataFrame()

    df["visit_id"] = df["visit_headers"].map(extract_visit_id)
    df["visit_id"] = pd.to_numeric(df["visit_id"], errors="coerce").astype("Int64")
    df = _skip_normalize(df, skip_cols=nested_cols)
    df = df.drop(columns=["parent_row_id"], errors="ignore")
    df = df.dropna(subset=["visit_id"])
    return deduplicate(df, ["visit_id"])


# ── Child: visits_visit_headers ───────────────────────────────────────────────

def build_visits_visit_headers(dim: pd.DataFrame) -> pd.DataFrame:
    if "visit_headers" not in dim.columns:
        return pd.DataFrame(columns=["visit_id", "line_no"])

    columns = [
        "visit_id", "filial_code", "visit_date", "visit_start_time",
        "visit_end_time", "time_at_retail_outlet_sec", "person_name",
        "person_code", "person_id", "person_types", "room_id", "room_name",
        "room_code", "supervisor_id", "sales_manager_id", "sales_manager_name",
        "sales_manager_code", "visit_start_location", "visit_end_location",
        "is_planned", "visit_status", "spent_time", "parent_visit_id",
    ]

    rows = []
    for _, row in dim[["visit_id", "visit_headers"]].iterrows():
        items = row["visit_headers"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            entry = {"line_no": i}
            for col in columns:
                entry[col] = item.get(col)
            entry["visit_id"] = item.get("visit_id") or row["visit_id"]
            rows.append(entry)

    if not rows:
        return pd.DataFrame(columns=["line_no"] + columns)

    df = pd.DataFrame(rows)
    df = cast_int(df, [
        "visit_id", "person_id", "room_id", "supervisor_id",
        "sales_manager_id", "parent_visit_id", "line_no",
    ])
    df = cast_numeric(df, ["time_at_retail_outlet_sec", "spent_time"])
    df = cast_datetime(df, ["visit_date", "visit_start_time", "visit_end_time"])
    df = cast_bool(df, ["is_planned"])
    df = strip_strings(df, [
        "filial_code", "person_name", "person_code", "room_name",
        "room_code", "sales_manager_name", "sales_manager_code",
        "visit_status", "person_types",
    ])
    df = normalize_empty(df)
    return deduplicate(df, ["visit_id"])


# ── Child: visits_comments ────────────────────────────────────────────────────

def build_visits_comments(dim: pd.DataFrame) -> pd.DataFrame:
    if "comments" not in dim.columns:
        return pd.DataFrame(columns=["visit_id", "line_no", "comment_name",
                                     "comment_created_by_name"])

    rows = []
    for _, row in dim[["visit_id", "comments"]].iterrows():
        items = row["comments"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "visit_id":               row["visit_id"],
                "line_no":                i,
                "comment_name":           item.get("comment_name"),
                "comment_created_by_name": item.get("comment_created_by_name"),
            })

    if not rows:
        return pd.DataFrame(columns=["visit_id", "line_no", "comment_name",
                                     "comment_created_by_name"])

    df = pd.DataFrame(rows)
    df = cast_int(df, ["visit_id", "line_no"])
    df = strip_strings(df, ["comment_name", "comment_created_by_name"])
    df = normalize_empty(df)
    return deduplicate(df, ["visit_id", "line_no"])


# ── Child: visits_quizzes ─────────────────────────────────────────────────────

def build_visits_quizzes(dim: pd.DataFrame) -> pd.DataFrame:
    if "quizzes" not in dim.columns:
        return pd.DataFrame(columns=["visit_id", "line_no", "quiz_sets"])

    rows = []
    for _, row in dim[["visit_id", "quizzes"]].iterrows():
        items = row["quizzes"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            quiz_sets_raw = item.get("quiz_sets")
            if isinstance(quiz_sets_raw, (list, dict)):
                quiz_sets_str = json.dumps(quiz_sets_raw, ensure_ascii=False)
            elif quiz_sets_raw is None:
                quiz_sets_str = None
            else:
                quiz_sets_str = str(quiz_sets_raw)

            rows.append({
                "visit_id":  row["visit_id"],
                "line_no":   i,
                "quiz_sets": quiz_sets_str,
            })

    if not rows:
        return pd.DataFrame(columns=["visit_id", "line_no", "quiz_sets"])

    df = pd.DataFrame(rows)
    df = cast_int(df, ["visit_id", "line_no"])
    return deduplicate(df, ["visit_id", "line_no"])


# ── Child: visits_stocks ──────────────────────────────────────────────────────

def build_visits_stocks(dim: pd.DataFrame) -> pd.DataFrame:
    if "stocks" not in dim.columns:
        return pd.DataFrame(columns=["visit_id", "line_no", "stock_product_code",
                                     "stock_quant", "stock_expiry_date", "stock_card_code"])

    rows = []
    for _, row in dim[["visit_id", "stocks"]].iterrows():
        items = row["stocks"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "visit_id":          row["visit_id"],
                "line_no":           i,
                "stock_product_code": item.get("stock_product_code"),
                "stock_quant":        item.get("stock_quant"),
                "stock_expiry_date":  item.get("stock_expiry_date"),
                "stock_card_code":    item.get("stock_card_code"),
            })

    if not rows:
        return pd.DataFrame(columns=["visit_id", "line_no", "stock_product_code",
                                     "stock_quant", "stock_expiry_date", "stock_card_code"])

    df = pd.DataFrame(rows)
    df = cast_int(df, ["visit_id", "line_no"])
    df = cast_numeric(df, ["stock_quant"])
    df = cast_datetime(df, ["stock_expiry_date"])
    df = strip_strings(df, ["stock_product_code", "stock_card_code"])
    df = normalize_empty(df)
    return deduplicate(df, ["visit_id", "line_no"])


# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== visits pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="visit",
        payload_template=make_payload_template(),
        date_begin_key="begin_visit_date",
        date_end_key="end_visit_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    nested_cols = ["visit_headers", "comments", "quizzes", "stocks"]

    # Build parent while retaining nested columns for child builders.
    dim = build_visits(raw)
    if dim.empty:
        print("[WARN] visit_headers topilmadi, pipeline o'tkazib yuborildi")
        return

    raw = deduplicate(raw, ["visit_id"]) if "visit_id" in raw.columns else raw

    # Build child tables
    visit_headers = build_visits_visit_headers(dim) \
        if "visit_headers" in dim.columns else \
        pd.DataFrame(columns=["visit_id", "line_no"])

    comments = build_visits_comments(dim) \
        if "comments" in dim.columns else \
        pd.DataFrame(columns=["visit_id", "line_no", "comment_name",
                               "comment_created_by_name"])

    quizzes = build_visits_quizzes(dim) \
        if "quizzes" in dim.columns else \
        pd.DataFrame(columns=["visit_id", "line_no", "quiz_sets"])

    stocks = build_visits_stocks(dim) \
        if "stocks" in dim.columns else \
        pd.DataFrame(columns=["visit_id", "line_no", "stock_product_code",
                               "stock_quant", "stock_expiry_date", "stock_card_code"])

    # Clean parent
    parent_drop = nested_cols
    parent = dim.drop(columns=[c for c in parent_drop if c in dim.columns])

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent.to_excel(os.path.join(OUTPUT_DIR, "visits.xlsx"),                    index=False)
    visit_headers.to_excel(os.path.join(OUTPUT_DIR, "visits_visit_headers.xlsx"), index=False)
    comments.to_excel(os.path.join(OUTPUT_DIR, "visits_comments.xlsx"),         index=False)
    quizzes.to_excel(os.path.join(OUTPUT_DIR, "visits_quizzes.xlsx"),           index=False)
    stocks.to_excel(os.path.join(OUTPUT_DIR, "visits_stocks.xlsx"),             index=False)

    upsert_to_db(parent,        "visits",               unique_keys=["visit_id"])
    sync_child_to_db(visit_headers, "visits_visit_headers", parent,
                     ["visit_id"], ["visit_id"])
    sync_child_to_db(comments, "visits_comments", parent,
                     ["visit_id"], ["visit_id", "line_no"])
    sync_child_to_db(quizzes, "visits_quizzes", parent,
                     ["visit_id"], ["visit_id", "line_no"])
    sync_child_to_db(stocks, "visits_stocks", parent,
                     ["visit_id"], ["visit_id", "line_no"])

    print("=== visits pipeline tugadi ===")


if __name__ == "__main__":
    run()
