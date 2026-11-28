"""Date dimension table — generated, not sourced from ODS."""
from __future__ import annotations

import logging
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType

from config import DWD_DIR

logger = logging.getLogger(__name__)

DIM_DATE_SCHEMA = StructType([
    StructField("date_key", IntegerType(), False),
    StructField("full_date", DateType(), False),
    StructField("year", IntegerType(), False),
    StructField("quarter", IntegerType(), False),
    StructField("month", IntegerType(), False),
    StructField("day", IntegerType(), False),
    StructField("day_of_week", IntegerType(), False),
    StructField("week_of_year", IntegerType(), False),
    StructField("is_weekend", StringType(), False),
    StructField("month_name", StringType(), False),
])


def build(spark: SparkSession, start: str = "2024-01-01", end: str = "2027-12-31") -> DataFrame:
    """Build dim_date covering *start* through *end*."""
    s = date.fromisoformat(start)
    e = date.fromisoformat(end)
    rows: list[dict] = []
    cur = s
    while cur <= e:
        rows.append({
            "date_key": int(cur.strftime("%Y%m%d")),
            "full_date": cur,
            "year": cur.year,
            "quarter": (cur.month - 1) // 3 + 1,
            "month": cur.month,
            "day": cur.day,
            "day_of_week": cur.isoweekday(),
            "week_of_year": int(cur.strftime("%U")) + 1,
            "is_weekend": "Y" if cur.isoweekday() >= 6 else "N",
            "month_name": cur.strftime("%B"),
        })
        cur += timedelta(days=1)

    df = spark.createDataFrame(rows, DIM_DATE_SCHEMA)
    out = DWD_DIR / "dim_date"
    df.write.mode("overwrite").parquet(str(out))
    logger.info("[dwd] dim_date: %d rows -> %s", len(rows), out)
    return df

# alias for pipeline compatibility
build_dim_date = build
