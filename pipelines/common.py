import os
from collections.abc import Iterable
from typing import Any

import pandas as pd

from config import OUTPUT_DIR


EMPTY_STRINGS = {"", " ", "null", "none", "nan", "n/a"}
BOOL_MAP = {
    "Y": True,
    "YES": True,
    "TRUE": True,
    "1": True,
    "A": True,
    "N": False,
    "NO": False,
    "FALSE": False,
    "0": False,
    "P": False,
}


def normalize_empty(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in df.columns:
        df[col] = df[col].map(
            lambda value: pd.NA
            if isinstance(value, str) and value.strip().lower() in EMPTY_STRINGS
            else value
        )
    return df


def select_columns(
    df: pd.DataFrame,
    columns: Iterable[str],
    add_missing: bool = False,
) -> pd.DataFrame:
    columns = list(columns)
    result = df.copy()
    if add_missing:
        for col in columns:
            if col not in result.columns:
                result[col] = pd.NA
        return result[columns].copy()
    return result[[col for col in columns if col in result.columns]].copy()


def cast_int(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    return df


def cast_numeric(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def cast_datetime(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_datetime(
                df[col],
                errors="coerce",
                dayfirst=True,
                format="mixed",
            )
    return df


def cast_bool(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    for col in columns:
        if col in df.columns:
            df[col] = df[col].map(
                lambda value: BOOL_MAP.get(str(value).strip().upper(), pd.NA)
                if pd.notna(value)
                else pd.NA
            ).astype("boolean")
    return df


def strip_strings(df: pd.DataFrame, columns: Iterable[str]) -> pd.DataFrame:
    for col in columns:
        if col in df.columns:
            df[col] = df[col].map(
                lambda value: str(value).strip() if pd.notna(value) else pd.NA
            )
    return df


def deduplicate(df: pd.DataFrame, keys: Iterable[str]) -> pd.DataFrame:
    available = [key for key in keys if key in df.columns]
    if not available:
        raise ValueError(f"Dedup key topilmadi: {list(keys)}")
    return df.drop_duplicates(subset=available, keep="last").reset_index(drop=True)


def child_rows(
    raw: pd.DataFrame,
    parent_keys: Iterable[str],
    list_column: str,
) -> list[dict[str, Any]]:
    parent_keys = list(parent_keys)
    required = parent_keys + [list_column]
    missing = [col for col in required if col not in raw.columns]
    if missing:
        return []

    rows: list[dict[str, Any]] = []
    for _, parent in raw[required].iterrows():
        items = parent[list_column]
        if not isinstance(items, list):
            continue
        for line_no, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            row = {key: parent[key] for key in parent_keys}
            row["line_no"] = line_no
            row.update(item)
            rows.append(row)
    return rows


def save_excel(tables: dict[str, pd.DataFrame]) -> None:
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    for name, df in tables.items():
        df.to_excel(os.path.join(OUTPUT_DIR, f"{name}.xlsx"), index=False)


def detect_list_columns(df: pd.DataFrame) -> list[str]:
    """Return names of columns that contain list values."""
    return [col for col in df.columns if df[col].apply(lambda v: isinstance(v, list)).any()]
