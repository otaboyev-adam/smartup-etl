import base64
import os
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent


def _load_dotenv(path: Path) -> None:
    """Load simple KEY=VALUE pairs without adding a runtime dependency."""
    if not path.exists():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("'\"")
        os.environ.setdefault(key, value)


_load_dotenv(BASE_DIR / ".env")

PROJECT_CODE = os.getenv("SMARTUP_PROJECT_CODE", "trade")
FILIAL_ID = os.getenv("SMARTUP_FILIAL_ID", "86401")
TIMEOUT = int(os.getenv("SMARTUP_TIMEOUT", "60"))
MAX_RETRIES = int(os.getenv("SMARTUP_MAX_RETRIES", "4"))
RETRY_BACKOFF = float(os.getenv("SMARTUP_RETRY_BACKOFF", "1"))

DB_URL = os.getenv("DATABASE_URL", "")
OUTPUT_DIR = str(BASE_DIR / os.getenv("OUTPUT_DIR", "CleanedData"))

HISTORY_START_DATE = os.getenv("HISTORY_START_DATE", "2026-01-01")
HISTORY_CHUNK_DAYS = min(int(os.getenv("HISTORY_CHUNK_DAYS", "7")), 7)


def _credentials() -> tuple[str, str]:
    username = os.getenv("SMARTUP_USERNAME")
    password = os.getenv("SMARTUP_PASSWORD")
    if username and password:
        return username, password

    raise RuntimeError(
        "Smartup credentials topilmadi. .env faylida "
        "SMARTUP_USERNAME va SMARTUP_PASSWORD ni sozlang."
    )


def get_headers() -> dict[str, str]:
    username, password = _credentials()
    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    return {
        "Authorization": f"Basic {token}",
        "project_code": PROJECT_CODE,
        "filial_id": FILIAL_ID,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }


def validate_config(require_database: bool = True) -> None:
    _credentials()
    if require_database and not DB_URL:
        raise RuntimeError(
            "DATABASE_URL sozlanmagan. .env faylida DATABASE_URL ni sozlang."
        )
