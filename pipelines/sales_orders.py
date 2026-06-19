import os

import pandas as pd

from config import get_headers, OUTPUT_DIR, HISTORY_START_DATE
from pipelines.date_utils import fetch_history_in_chunks
from pipelines.common import (
    normalize_empty, cast_int, cast_numeric, cast_datetime, cast_bool,
    strip_strings, deduplicate,
)
from loader import sync_child_to_db, upsert_to_db

# ── Endpoint ──────────────────────────────────────────────────────────────────

URL = "https://smartup.online/b/trade/txs/tdeal/order$export"

# ── Payload ───────────────────────────────────────────────────────────────────

def make_payload_template() -> dict:
    return {
        "filial_codes":      [{"filial_code": ""}],
        "filial_code":       "",
        "external_id":       "",
        "begin_created_on":  "",
        "end_created_on":    "",
        "begin_modified_on": "",
        "end_modified_on":   "",
        "deal_id":           "",
        "delivery_date":     "",
        # begin_deal_date and end_deal_date injected by fetch_history_in_chunks
    }

# ── Parent table ──────────────────────────────────────────────────────────────

PARENT_COLS = [
    "filial_id", "filial_code", "external_id", "deal_id",
    "invoice_external_id", "subfilial_code", "deal_time", "delivery_number",
    "delivery_date", "booked_date", "total_amount", "room_id", "room_code",
    "room_name", "robot_code", "lap_code", "sales_manager_id",
    "sales_manager_code", "sales_manager_name", "expeditor_id",
    "expeditor_code", "expeditor_name", "driver_id", "driver_code",
    "driver_name", "person_id", "person_code", "person_name",
    "person_local_code", "person_latitude", "person_longitude", "person_tin",
    "currency_code", "owner_person_code", "manager_code", "van_code",
    "contract_code", "contract_number", "invoice_number", "payment_type_code",
    "deal_margin_kind", "deal_margin_value", "visit_payment_type_code",
    "note", "deal_note", "status", "with_marking", "self_shipment",
    "delivery_address_short", "delivery_address_full",
    "marking_attaching_method", "visit_id", "modified_id",
    "responsible_person_id", "total_weight_netto", "total_weight_brutto",
    "total_litre", "return_reason_code",
    # nested list — kept here only so the splitter can access it; dropped before save
    "order_products",
]


def build_sales_orders(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw[[c for c in PARENT_COLS if c in raw.columns]].copy()
    df = normalize_empty(df)
    df = cast_int(df, [
        "filial_id", "deal_id", "room_id", "sales_manager_id",
        "expeditor_id", "driver_id", "person_id", "visit_id",
        "modified_id", "responsible_person_id",
    ])
    df = cast_numeric(df, [
        "total_amount", "deal_margin_value", "total_weight_netto",
        "total_weight_brutto", "total_litre",
        "person_latitude", "person_longitude",
    ])
    df = cast_datetime(df, ["deal_time", "delivery_date", "booked_date"])
    df = cast_bool(df, ["with_marking", "self_shipment"])
    df = strip_strings(df, [
        "filial_code", "external_id", "subfilial_code",
        "room_code", "robot_code", "lap_code", "sales_manager_code",
        "expeditor_code", "driver_code", "person_code",
        "person_local_code", "person_tin", "currency_code",
        "owner_person_code", "manager_code", "van_code",
        "contract_code", "contract_number", "invoice_number",
        "invoice_external_id", "payment_type_code",
        "visit_payment_type_code", "return_reason_code",
        "marking_attaching_method",
    ])
    return deduplicate(df, ["deal_id"])

# ── Child table: order_products ───────────────────────────────────────────────

CHILD_COLS = [
    "external_id", "product_unit_id", "product_id", "product_code",
    "product_article_code", "product_barcode", "product_local_code",
    "product_name", "serial_number", "inventory_kind", "on_balance",
    "warehouse_code", "order_quant", "return_quant", "product_price",
    "margin_amount", "margin_value", "margin_kind", "vat_amount",
    "vat_percent", "excise_kind", "excise_value", "excise_amount",
    "price_type_code", "price_type_id", "expiry_date", "card_code",
    "batch_number", "sold_quant", "sold_amount",
]


def build_sales_orders_order_products(dim: pd.DataFrame) -> pd.DataFrame:
    """Expand the order_products nested list into a child table."""
    if "order_products" not in dim.columns:
        return pd.DataFrame(columns=["deal_id", "line_no"] + CHILD_COLS + ["details", "action_margins"])

    rows = []
    for _, row in dim[["deal_id", "order_products"]].iterrows():
        items = row["order_products"]
        if not isinstance(items, list):
            continue
        for i, item in enumerate(items, start=1):
            if not isinstance(item, dict):
                continue
            rows.append({
                "deal_id":               row["deal_id"],
                "line_no":               i,
                "external_id":           item.get("external_id"),
                "product_unit_id":       item.get("product_unit_id"),
                "product_id":            item.get("product_id"),
                "product_code":          item.get("product_code"),
                "product_article_code":  item.get("product_article_code"),
                "product_barcode":       item.get("product_barcode"),
                "product_local_code":    item.get("product_local_code"),
                "product_name":          item.get("product_name"),
                "serial_number":         item.get("serial_number"),
                "inventory_kind":        item.get("inventory_kind"),
                "on_balance":            item.get("on_balance"),
                "warehouse_code":        item.get("warehouse_code"),
                "order_quant":           item.get("order_quant"),
                "return_quant":          item.get("return_quant"),
                "product_price":         item.get("product_price"),
                "margin_amount":         item.get("margin_amount"),
                "margin_value":          item.get("margin_value"),
                "margin_kind":           item.get("margin_kind"),
                "vat_amount":            item.get("vat_amount"),
                "vat_percent":           item.get("vat_percent"),
                "excise_kind":           item.get("excise_kind"),
                "excise_value":          item.get("excise_value"),
                "excise_amount":         item.get("excise_amount"),
                "price_type_code":       item.get("price_type_code"),
                "price_type_id":         item.get("price_type_id"),
                "expiry_date":           item.get("expiry_date"),
                "card_code":             item.get("card_code"),
                "batch_number":          item.get("batch_number"),
                "sold_quant":            item.get("sold_quant"),
                "sold_amount":           item.get("sold_amount"),
                "details":              str(item.get("details")),
                "action_margins":       str(item.get("action_margins")),
            })

    if not rows:
        return pd.DataFrame(columns=["deal_id", "line_no"] + CHILD_COLS + ["details", "action_margins"])

    df = pd.DataFrame(rows)
    df = normalize_empty(df)
    df = cast_int(df, ["deal_id", "line_no", "product_unit_id", "product_id", "price_type_id"])
    df = cast_numeric(df, [
        "order_quant", "return_quant", "product_price", "margin_amount",
        "margin_value", "vat_amount", "vat_percent", "excise_value",
        "excise_amount", "sold_quant", "sold_amount",
    ])
    df = cast_datetime(df, ["expiry_date"])
    df = cast_bool(df, ["on_balance"])
    df = strip_strings(df, [
        "external_id", "product_code", "product_article_code",
        "product_barcode", "product_local_code", "warehouse_code",
        "price_type_code", "card_code", "batch_number", "serial_number",
    ])
    return deduplicate(df, ["deal_id", "line_no"])

# ── Run ───────────────────────────────────────────────────────────────────────

def run():
    print("=== sales_orders pipeline ===")

    raw = fetch_history_in_chunks(
        URL, get_headers(),
        key="order",
        payload_template=make_payload_template(),
        date_begin_key="begin_deal_date",
        date_end_key="end_deal_date",
    )
    if raw.empty:
        print("[SKIP] Ma'lumot yo'q")
        return

    raw = deduplicate(raw, ["deal_id"])

    # Build tables (dim keeps nested column for child extraction)
    dim           = build_sales_orders(raw)
    order_products = build_sales_orders_order_products(dim)

    # Drop nested column from parent before save
    parent_clean = dim.drop(
        columns=[c for c in ["order_products"] if c in dim.columns]
    )

    # Excel output
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    parent_clean.to_excel(
        os.path.join(OUTPUT_DIR, "sales_orders.xlsx"), index=False
    )
    order_products.to_excel(
        os.path.join(OUTPUT_DIR, "sales_orders_order_products.xlsx"), index=False
    )

    # DB upsert
    upsert_to_db(parent_clean,   "sales_orders",               unique_keys=["deal_id"])
    sync_child_to_db(order_products, "sales_orders_order_products", parent_clean,
                     ["deal_id"], ["deal_id", "line_no"])

    print(f"  sales_orders rows:          {len(parent_clean)}")
    print(f"  order_products rows:        {len(order_products)}")
    print("=== sales_orders pipeline tugadi ===")


if __name__ == "__main__":
    run()
