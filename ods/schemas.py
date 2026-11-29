"""Table key definitions for ODS deduplication -- no PySpark schemas needed."""
from __future__ import annotations

TABLE_KEYS: dict[str, str] = {
    "od_order": "order_id",
    "od_order_item": "order_item_id",
    "od_payment": "payment_id",
    "od_refund": "refund_id",
    "od_logistics": "logistics_id",
}

BUSINESS_TABLES = ["od_order", "od_order_item", "od_payment", "od_refund", "od_logistics"]
