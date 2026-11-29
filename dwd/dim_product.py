"""Product dimension - SCD Type 2 on product_name, category_id, brand, unit_price, status.

Business key: product_id.
"""
from __future__ import annotations

import logging
from datetime import date, datetime

import pandas as pd
import numpy as np

from config import DATA_DIR, DWD_DIR

logger = logging.getLogger(__name__)

_END_OF_TIME = "9999-12-31"
_TRACKED_COLS = ["product_name", "category_id", "brand", "unit_price", "status"]


def _safe_eq(a, b) -> bool:
    if pd.isna(a) and pd.isna(b):
        return True
    return a == b


def _read_existing(path) -> pd.DataFrame | None:
    f = path / "data.parquet"
    if f.exists():
        return pd.read_parquet(f)
    return None


def _read_source() -> pd.DataFrame:
    src = DATA_DIR / "dim_product.parquet"
    if not src.exists():
        raise FileNotFoundError(f"Source product data not found: {src}")
    raw = pd.read_parquet(src)
    raw = raw.dropna(subset=["product_id"])
    return raw


def build() -> pd.DataFrame:
    """Run SCD Type 2 merge for dim_product."""
    today = date.today()
    yesterday = today if today.day == 1 else today.replace(day=today.day - 1)
    etl_now = datetime.now()

    incoming = _read_source()
    out_dir = DWD_DIR / "dim_product"
    existing = _read_existing(out_dir)

    if existing is None:
        logger.info("[dim_product] first load - inserting all")
        rows: list[dict] = []
        for idx, (_, row) in enumerate(incoming.iterrows(), start=1):
            rows.append({
                "product_sk": idx,
                "product_id": str(row["product_id"]),
                "product_name": row.get("product_name"),
                "category_id": row.get("category_id"),
                "category_name": row.get("category_name"),
                "brand": row.get("brand"),
                "unit_price": row.get("unit_price"),
                "cost_price": row.get("cost_price"),
                "status": row.get("status"),
                "created_time": row.get("created_time"),
                "eff_start_date": today,
                "eff_end_date": date.fromisoformat(_END_OF_TIME),
                "is_current": True,
                "etl_time": etl_now,
            })
        result = pd.DataFrame(rows)
        out_dir.mkdir(parents=True, exist_ok=True)
        result.to_parquet(out_dir / "data.parquet", index=False, engine="pyarrow", compression="snappy")
        logger.info("[dim_product] first load: %d rows -> %s", len(rows), out_dir)
        return result

    existing_current = existing[existing["is_current"] == True].copy()

    joined = existing_current.merge(
        incoming, on="product_id", how="outer", suffixes=("_old", "_new"), indicator=True,
    )

    def _classify(row):
        if row["_merge"] == "right_only":
            return "new_insert"
        for col in _TRACKED_COLS:
            old_val = row.get(f"{col}_old")
            new_val = row.get(f"{col}_new")
            if not _safe_eq(old_val, new_val):
                return "changed"
        return "unchanged"

    joined["row_type"] = joined.apply(_classify, axis=1)

    unchanged_ids = set(joined.loc[joined["row_type"] == "unchanged", "product_id"])
    unchanged = existing[existing["product_id"].isin(unchanged_ids)].copy()

    changed_ids = set(joined.loc[joined["row_type"] == "changed", "product_id"])
    closed_old_mask = (existing["product_id"].isin(changed_ids)) & (existing["is_current"] == True)
    closed_old = existing.loc[closed_old_mask].copy()
    closed_old["eff_end_date"] = yesterday
    closed_old["is_current"] = False
    closed_old["etl_time"] = etl_now

    insert_rows: list[dict] = []
    max_sk = int(existing["product_sk"].max()) if not existing.empty else 0
    next_sk = max_sk + 1

    for _, row in joined[joined["row_type"].isin(["changed", "new_insert"])].iterrows():
        insert_rows.append({
            "product_sk": next_sk,
            "product_id": str(row["product_id"]),
            "product_name": row.get("product_name_new", row.get("product_name_old")),
            "category_id": row.get("category_id_new", row.get("category_id_old")),
            "category_name": row.get("category_name_new", row.get("category_name_old")),
            "brand": row.get("brand_new", row.get("brand_old")),
            "unit_price": row.get("unit_price_new", row.get("unit_price_old")),
            "cost_price": row.get("cost_price_new", row.get("cost_price_old")),
            "status": row.get("status_new", row.get("status_old")),
            "created_time": row.get("created_time_new", row.get("created_time_old")),
            "eff_start_date": today,
            "eff_end_date": date.fromisoformat(_END_OF_TIME),
            "is_current": True,
            "etl_time": etl_now,
        })
        next_sk += 1

    new_inserts = pd.DataFrame(insert_rows)
    result = pd.concat([unchanged, closed_old, new_inserts], ignore_index=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out_dir / "data.parquet", index=False, engine="pyarrow", compression="snappy")
    logger.info("[dim_product] SCD2 merge -> %s", out_dir)
    return result


build_dim_product = build
