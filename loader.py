import re
import uuid

import pandas as pd
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Connection, Engine

from config import DB_URL


_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ENGINE: Engine | None = None


def get_engine() -> Engine:
    global _ENGINE
    if _ENGINE is None:
        if not DB_URL:
            raise RuntimeError("DATABASE_URL sozlanmagan")
        _ENGINE = create_engine(DB_URL, pool_pre_ping=True)
    return _ENGINE


def _identifier(name: str) -> str:
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"Noto'g'ri SQL identifier: {name!r}")
    return f'"{name}"'


def _validate_keys(df: pd.DataFrame, unique_keys: list[str]) -> list[str]:
    missing = [key for key in unique_keys if key not in df.columns]
    if missing:
        raise ValueError(f"Unique key ustunlari topilmadi: {missing}")
    return unique_keys


def _ensure_lookup_index(conn: Connection, table: str, unique_keys: list[str]) -> None:
    index_name = f"ix_{table}_{'_'.join(unique_keys)}"
    if len(index_name) > 60:
        index_name = f"ix_{table}_{uuid.uuid5(uuid.NAMESPACE_DNS, index_name).hex[:12]}"
    columns = ", ".join(_identifier(key) for key in unique_keys)
    conn.execute(
        text(
            f"CREATE INDEX IF NOT EXISTS {_identifier(index_name)} "
            f"ON {_identifier(table)} ({columns})"
        )
    )


def _add_missing_columns(conn: Connection, target: str, staging: str) -> None:
    rows = conn.execute(
        text(
            """
            SELECT s.column_name, s.data_type, s.udt_name
            FROM information_schema.columns s
            LEFT JOIN information_schema.columns t
              ON t.table_schema = 'public'
             AND t.table_name = :target
             AND t.column_name = s.column_name
            WHERE s.table_schema = 'public'
              AND s.table_name = :staging
              AND t.column_name IS NULL
            ORDER BY s.ordinal_position
            """
        ),
        {"target": target, "staging": staging},
    )
    for column_name, data_type, udt_name in rows:
        sql_type = {
            "int8": "BIGINT",
            "int4": "INTEGER",
            "float8": "DOUBLE PRECISION",
            "bool": "BOOLEAN",
            "timestamp": "TIMESTAMP",
            "timestamptz": "TIMESTAMP WITH TIME ZONE",
            "date": "DATE",
            "text": "TEXT",
        }.get(udt_name, data_type.upper())
        conn.execute(
            text(
                f"ALTER TABLE {_identifier(target)} "
                f"ADD COLUMN {_identifier(column_name)} {sql_type}"
            )
        )


def upsert_to_db(df: pd.DataFrame, table: str, unique_keys: list[str]) -> None:
    """Transactionally replace matching keys and append new rows."""
    if df.empty:
        print(f"[SKIP] '{table}' bo'sh, o'tkazib yuborildi.")
        return

    table = table.lower()
    _identifier(table)
    unique_keys = _validate_keys(df, unique_keys)
    df = df.drop_duplicates(subset=unique_keys, keep="last").reset_index(drop=True)
    engine = get_engine()

    if not inspect(engine).has_table(table):
        df.to_sql(table, engine, if_exists="fail", index=False, method="multi", chunksize=1000)
        with engine.begin() as conn:
            _ensure_lookup_index(conn, table, unique_keys)
        print(f"[DB]  '{table}' - {len(df)} ta yangi qator")
        return

    staging = f"_stg_{table}_{uuid.uuid4().hex[:8]}"
    _identifier(staging)

    with engine.begin() as conn:
        df.to_sql(staging, conn, if_exists="fail", index=False, method="multi", chunksize=1000)
        _add_missing_columns(conn, table, staging)

        columns = list(df.columns)
        quoted_columns = ", ".join(_identifier(col) for col in columns)
        match = " AND ".join(
            f"target.{_identifier(key)} IS NOT DISTINCT FROM source.{_identifier(key)}"
            for key in unique_keys
        )

        conn.execute(
            text(
                f"DELETE FROM {_identifier(table)} AS target "
                f"USING {_identifier(staging)} AS source WHERE {match}"
            )
        )
        conn.execute(
            text(
                f"INSERT INTO {_identifier(table)} ({quoted_columns}) "
                f"SELECT {quoted_columns} FROM {_identifier(staging)}"
            )
        )
        conn.execute(text(f"DROP TABLE {_identifier(staging)}"))
        _ensure_lookup_index(conn, table, unique_keys)

    print(f"[DB]  '{table}' - {len(df)} qator upsert qilindi")


def sync_child_to_db(
    df: pd.DataFrame,
    table: str,
    parent_df: pd.DataFrame,
    parent_keys: list[str],
    unique_keys: list[str],
) -> None:
    """Replace child rows for every parent present in the current API batch."""
    table = table.lower()
    _identifier(table)
    missing_parent = [key for key in parent_keys if key not in parent_df.columns]
    if missing_parent:
        raise ValueError(f"Parent scope key topilmadi: {missing_parent}")

    scope = parent_df[parent_keys].drop_duplicates().dropna(how="all")
    if scope.empty:
        print(f"[SKIP] '{table}' uchun parent scope bo'sh.")
        return

    engine = get_engine()
    target_exists = inspect(engine).has_table(table)
    if not target_exists and df.empty:
        print(f"[SKIP] '{table}' bo'sh, target table hali yo'q.")
        return

    scope_table = f"_scope_{table}_{uuid.uuid4().hex[:8]}"
    _identifier(scope_table)

    with engine.begin() as conn:
        scope.to_sql(scope_table, conn, if_exists="fail", index=False, method="multi", chunksize=1000)

        if target_exists:
            match = " AND ".join(
                f"target.{_identifier(key)} IS NOT DISTINCT FROM scope.{_identifier(key)}"
                for key in parent_keys
            )
            conn.execute(
                text(
                    f"DELETE FROM {_identifier(table)} AS target "
                    f"USING {_identifier(scope_table)} AS scope WHERE {match}"
                )
            )

        if not df.empty:
            unique_keys = _validate_keys(df, unique_keys)
            df = df.drop_duplicates(subset=unique_keys, keep="last").reset_index(drop=True)
            if not target_exists:
                df.to_sql(table, conn, if_exists="fail", index=False, method="multi", chunksize=1000)
            else:
                staging = f"_stg_{table}_{uuid.uuid4().hex[:8]}"
                _identifier(staging)
                df.to_sql(staging, conn, if_exists="fail", index=False, method="multi", chunksize=1000)
                _add_missing_columns(conn, table, staging)
                columns = ", ".join(_identifier(col) for col in df.columns)
                conn.execute(
                    text(
                        f"INSERT INTO {_identifier(table)} ({columns}) "
                        f"SELECT {columns} FROM {_identifier(staging)}"
                    )
                )
                conn.execute(text(f"DROP TABLE {_identifier(staging)}"))
            _ensure_lookup_index(conn, table, unique_keys)

        conn.execute(text(f"DROP TABLE {_identifier(scope_table)}"))

    print(f"[DB]  '{table}' - {len(scope)} parent uchun {len(df)} child qator sync qilindi")


def save_to_db(df: pd.DataFrame, table: str) -> None:
    if df.empty:
        print(f"[SKIP] '{table}' bo'sh, o'tkazib yuborildi.")
        return
    df.to_sql(
        table,
        get_engine(),
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=1000,
    )
    print(f"[DB]  '{table}' - {len(df)} ta qator yuklandi.")
