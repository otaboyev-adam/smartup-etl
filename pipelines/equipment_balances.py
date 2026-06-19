import os

import pandas as pd

from config import get_headers, OUTPUT_DIR
from client import post_fetch
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate,
)
from loader import upsert_to_db

URL = "https://smartup.online/b/trade/txs/tvt/equipment_balance$export_data"

PAYLOAD = {
    "offset": "0",
    "limit": "5000",
    "filial_code": "",
    "room_codes": [],
    "product_type_codes": [],
    "product_codes": [],
}

COLUMNS = [
    "filial_name",
    "installed_date",
    "equipment_name",
    "equipment_group_name",
    "serial_number",
    "equipment_status_name",
    "warehouse_name",
    "contract_name",
    "person_id",
    "person_code",
    "person_name",
    "person_address",
    "person_region_name",
    "room_name",
    "person_current_room_names",
    "sales_manager_name",
    "installed_by_name",
    "has_barcode_name",
    "equipment_note",
    "supervisor_robot_name",
    "last_visit_date",
    "equipment_has_photo",
    "last_inventory_date",
    "last_inventory_user_name",
    "latlng",
]


def build_equipment_balances(raw: pd.DataFrame) -> pd.DataFrame:
    available = [c for c in COLUMNS if c in raw.columns]
    df = raw[available].copy()

    df = normalize_empty(df)

    int_cols = [c for c in df.columns
                if c.endswith("_id") or c.endswith("_no") or c.endswith("_count") or c.endswith("_quant")]
    df = cast_int(df, int_cols)

    num_keywords = ("amount", "price", "weight", "total", "quantity", "litr",
                    "latitude", "longitude", "percent", "value")
    num_cols = [c for c in df.columns
                if any(kw in c for kw in num_keywords) and c not in int_cols]
    df = cast_numeric(df, num_cols)

    date_cols = [c for c in df.columns
                 if c.endswith("_date") or c.endswith("_time") or c in ("birthday", "expiry_date")]
    df = cast_datetime(df, date_cols)

    bool_cols = [c for c in df.columns
                 if c.startswith(("is_", "has_", "with_")) or c in ("posted", "on_balance", "self_shipment")]
    df = cast_bool(df, bool_cols)

    code_cols = [c for c in df.columns
                 if c == "code" or c.endswith(("_code", "_barcode", "_number"))]
    df = strip_strings(df, code_cols)

    df = df.drop(columns=["parent_row_id"], errors="ignore")
    return deduplicate(df, ["serial_number", "person_id", "installed_date"])


def run():
    print("=== equipment_balances pipeline ===")
    raw = post_fetch(URL, get_headers(), key="data", payload=PAYLOAD)
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    if len(raw) >= 5000:
        print("[WARN] equipment_balances: 5000 ta limit ga yetdi, ma'lumot to'liq bo'lmasligi mumkin")

    df = build_equipment_balances(raw)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df.to_excel(os.path.join(OUTPUT_DIR, "equipment_balances.xlsx"), index=False)

    upsert_to_db(df, "equipment_balances", unique_keys=["serial_number", "person_id", "installed_date"])

    print(f"  Rows : {len(df)}")
    print("=== equipment_balances pipeline tugadi ===")


if __name__ == "__main__":
    run()
