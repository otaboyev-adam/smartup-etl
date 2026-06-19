from typing import Any

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config import MAX_RETRIES, RETRY_BACKOFF, TIMEOUT


class SmartupAPIError(RuntimeError):
    def __init__(self, url: str, status_code: int, message: str):
        self.url = url
        self.status_code = status_code
        self.message = message
        super().__init__(f"Smartup API {status_code}: {url} - {message}")


def _build_session() -> requests.Session:
    retry = Retry(
        total=MAX_RETRIES,
        connect=MAX_RETRIES,
        read=MAX_RETRIES,
        status=MAX_RETRIES,
        backoff_factor=RETRY_BACKOFF,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "POST"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


_SESSION = _build_session()


def request_json(
    url: str,
    headers: dict[str, str],
    method: str = "POST",
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    method = method.upper()
    if method not in {"GET", "POST"}:
        raise ValueError(f"Qo'llab-quvvatlanmaydigan HTTP method: {method}")

    response = _SESSION.request(
        method=method,
        url=url,
        headers=headers,
        json=payload if method == "POST" else None,
        timeout=TIMEOUT,
    )

    if not response.ok:
        message = response.text[:500].encode("ascii", errors="backslashreplace").decode("ascii")
        raise SmartupAPIError(url, response.status_code, message)

    try:
        data = response.json()
    except ValueError as error:
        raise SmartupAPIError(url, response.status_code, "Javob JSON formatida emas") from error

    if not isinstance(data, dict):
        raise SmartupAPIError(url, response.status_code, "JSON root object emas")
    return data


def _records(data: dict[str, Any], key: str) -> list[dict[str, Any]]:
    value = data.get(key)
    if value is None:
        candidates = [
            item for name, item in data.items()
            if name not in {"limits", "errors", "successes"}
            and isinstance(item, list)
            and all(isinstance(row, dict) for row in item)
        ]
        if len(candidates) == 1:
            value = candidates[0]
        else:
            available = ", ".join(sorted(data.keys()))
            raise KeyError(f"Response key '{key}' topilmadi. Mavjud keylar: {available}")

    if not isinstance(value, list):
        raise TypeError(f"Response key '{key}' list emas: {type(value).__name__}")
    return value


def fetch(
    url: str,
    headers: dict[str, str],
    key: str,
    method: str = "POST",
    payload: dict[str, Any] | None = None,
) -> pd.DataFrame:
    print(f"[{method.upper()}] {url}")
    records = _records(request_json(url, headers, method, payload), key)
    print(f"[OK]  {len(records)} ta yozuv olindi")
    return pd.json_normalize(records) if records else pd.DataFrame()


def get_fetch(url: str, headers: dict[str, str], key: str) -> pd.DataFrame:
    return fetch(url, headers, key, method="GET")


def post_fetch(
    url: str,
    headers: dict[str, str],
    key: str,
    payload: dict[str, Any],
) -> pd.DataFrame:
    return fetch(url, headers, key, method="POST", payload=payload)
