import time
from datetime import date, datetime, timedelta

import pandas as pd

from client import post_fetch
from config import HISTORY_CHUNK_DAYS, HISTORY_START_DATE


def _parse_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    return datetime.strptime(value, "%Y-%m-%d").date()


def fetch_history_in_chunks(
    url: str,
    headers: dict[str, str],
    key: str,
    payload_template: dict,
    date_begin_key: str,
    date_end_key: str,
    max_days: int = HISTORY_CHUNK_DAYS,
    start_date: str | date = HISTORY_START_DATE,
    end_date: str | date | None = None,
    pause_seconds: float = 0.2,
) -> pd.DataFrame:
    """Fetch history without exceeding Smartup's documented 7-day window."""
    if max_days < 1 or max_days > 7:
        raise ValueError("max_days 1..7 oralig'ida bo'lishi kerak")

    current = _parse_date(start_date)
    final_date = _parse_date(end_date) if end_date else date.today()
    if current > final_date:
        raise ValueError("start_date end_date dan katta")

    chunks: list[pd.DataFrame] = []
    while current <= final_date:
        chunk_end = min(current + timedelta(days=max_days - 1), final_date)
        payload = dict(payload_template)
        payload[date_begin_key] = current.strftime("%d.%m.%Y")
        payload[date_end_key] = chunk_end.strftime("%d.%m.%Y")
        print(f"[CHUNK] {current} -> {chunk_end}")

        chunk = post_fetch(url, headers, key=key, payload=payload)
        if not chunk.empty:
            chunks.append(chunk)

        current = chunk_end + timedelta(days=1)
        if current <= final_date:
            time.sleep(pause_seconds)

    return pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame()
