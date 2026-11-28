"""PySpark StructType schemas for every ODS table."""
from __future__ import annotations

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType,
    DoubleType, TimestampType, DateType, BooleanType,
)

_META_COLS = [
    StructField("ingest_time", TimestampType(), True),
    StructField("source", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("op_type", StringType(), True),
]


def _merge(source_cols: list[StructField]) -> StructType:
    return StructType(source_cols + _META_COLS)


ODS_ORDER = _merge([
    StructField("order_id", StringType(), False),
    StructField("user_id", IntegerType(), True),
    StructField("store_id", IntegerType(), True),
    StructField("channel_id", IntegerType(), True),
    StructField("region_id", IntegerType(), True),
    StructField("order_time", TimestampType(), True),
    StructField("order_amount", DoubleType(), True),
    StructField("discount_amount", DoubleType(), True),
    StructField("order_status", StringType(), True),
    StructField("payment_status", StringType(), True),
    StructField("cdc_source_batch", StringType(), True),
    StructField("cdc_timestamp", TimestampType(), True),
])

ODS_ORDER_ITEM = _merge([
    StructField("order_item_id", LongType(), False),
    StructField("order_id", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("original_price", DoubleType(), True),
    StructField("discount_amount", DoubleType(), True),
    StructField("item_amount", DoubleType(), True),
    StructField("cdc_source_batch", StringType(), True),
    StructField("cdc_timestamp", TimestampType(), True),
])

ODS_PAYMENT = _merge([
    StructField("payment_id", StringType(), False),
    StructField("order_id", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("payment_amount", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("payment_time", TimestampType(), True),
    StructField("payment_status", StringType(), True),
    StructField("cdc_source_batch", StringType(), True),
    StructField("cdc_timestamp", TimestampType(), True),
])

ODS_REFUND = _merge([
    StructField("refund_id", StringType(), False),
    StructField("order_id", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("refund_amount", DoubleType(), True),
    StructField("refund_reason", StringType(), True),
    StructField("refund_type", StringType(), True),
    StructField("apply_time", TimestampType(), True),
    StructField("refund_status", StringType(), True),
    StructField("finish_time", TimestampType(), True),
    StructField("cdc_source_batch", StringType(), True),
    StructField("cdc_timestamp", TimestampType(), True),
])

ODS_LOGISTICS = _merge([
    StructField("logistics_id", LongType(), False),
    StructField("order_id", StringType(), True),
    StructField("node_code", StringType(), True),
    StructField("node_description", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("operator", StringType(), True),
    StructField("remark", StringType(), True),
    StructField("cdc_source_batch", StringType(), True),
    StructField("cdc_timestamp", TimestampType(), True),
])

ODS_BEHAVIOR_LOG = _merge([
    StructField("event_id", StringType(), False),
    StructField("user_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("keyword", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("session_id", StringType(), True),
    StructField("device", StringType(), True),
])

ODS_USER = _merge([
    StructField("user_id", IntegerType(), False),
    StructField("user_name", StringType(), True),
    StructField("user_level", StringType(), True),
    StructField("region_id", IntegerType(), True),
    StructField("address", StringType(), True),
    StructField("status", StringType(), True),
    StructField("register_date", DateType(), True),
    StructField("cdc_source_batch", StringType(), True),
    StructField("cdc_timestamp", TimestampType(), True),
])

ODS_SCHEMAS: dict[str, StructType] = {
    "ods_order": ODS_ORDER,
    "ods_order_item": ODS_ORDER_ITEM,
    "ods_payment": ODS_PAYMENT,
    "ods_refund": ODS_REFUND,
    "ods_logistics": ODS_LOGISTICS,
    "ods_behavior_log": ODS_BEHAVIOR_LOG,
    "ods_user": ODS_USER,
}
