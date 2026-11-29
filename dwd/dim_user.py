"""User dimension - SCD Type 2 on user_level, default_region_id, default_address, status.

Business key: user_id.
Tracked attributes: user_level, default_region_id, default_address, status.
"""
from __future__ import annotations

import logging
from datetime import date, datetime

import pandas as pd
import numpy as np

from config import DATA_DIR, DWD_DIR

logger = logging.getLogger(__name__)

_END_OF_TIME = "9999-12-31"
_TRACKED_COLS = ["user_level", "default_region_id", "default_address", "status"]


def _safe_eq(a, b) -> bool:
    """Compare two values, treating NaN == NaN as equal."""
    if pd.isna(a) and pd.isna(b):
        return True
    return a == b


def _read_existing(path) -> pd.DataFrame | None:
    """Read existing dim_user from DWD_DIR, or return None."""
    f = path / "data.parquet"
    if f.exists():
        return pd.read_parquet(f)
    return None


def _read_source() -> pd.DataFrame:
    """Read source user data from DATA_DIR."""
    src = DATA_DIR / "dim_user.parquet"
    if not src.exists():
        raise FileNotFoundError(f"Source user data not found: {src}")
    raw = pd.read_parquet(src)
    count_before = len(raw)
    raw = raw.dropna(subset=["user_id"])
    null_count = count_before - len(raw)
    if null_count > 0:
        logger.warning("[dim_user] %d rows with null user_id excluded", null_count)
    return raw


def build() -> pd.DataFrame:
    """Run SCD Type 2 merge for dim_user."""
    today = date.today()
    yesterday = today if today.day == 1 else today.replace(day=today.day - 1)
    etl_now = datetime.now()

    incoming = _read_source()
    out_dir = DWD_DIR / "dim_user"
    existing = _read_existing(out_dir)

    # --- first load: insert all as current ---
    if existing is None:
        logger.info("[dim_user] first load - inserting all")
        rows: list[dict] = []
        for idx, (_, row) in enumerate(incoming.iterrows(), start=1):
            rows.append({
                "user_sk": idx,
                "user_id": str(row["user_id"]),
                "user_name": row.get("user_name"),
                "user_level": row.get("user_level"),
                "phone": row.get("phone"),
                "email": row.get("email"),
                "default_region_id": row.get("default_region_id"),
                "default_address": row.get("default_address"),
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
        logger.info("[dim_user] first load: %d rows -> %s", len(rows), out_dir)
        return result

    # --- SCD2 merge ---
    existing_current = existing[existing["is_current"] == True].copy()

    joined = existing_current.merge(
        incoming, on="user_id", how="outer", suffixes=("_old", "_new"), indicator=True,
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

    unchanged_ids = set(joined.loc[joined["row_type"] == "unchanged", "user_id"])
    unchanged = existing[existing["user_id"].isin(unchanged_ids)].copy()

    changed_ids = set(joined.loc[joined["row_type"] == "changed", "user_id"])
    closed_old_mask = (existing["user_id"].isin(changed_ids)) & (existing["is_current"] == True)
    closed_old = existing.loc[closed_old_mask].copy()
    closed_old["eff_end_date"] = yesterday
    closed_old["is_current"] = False
    closed_old["etl_time"] = etl_now

    insert_rows: list[dict] = []
    max_sk = int(existing["user_sk"].max()) if not existing.empty else 0
    next_sk = max_sk + 1

    for _, row in joined[joined["row_type"].isin(["changed", "new_insert"])].iterrows():
        insert_rows.append({
            "user_sk": next_sk,
            "user_id": str(row["user_id"]),
            "user_name": row.get("user_name_new", row.get("user_name")),
            "user_level": row.get("user_level_new", row.get("user_level")),
            "phone": row.get("phone_new", row.get("phone")),
            "email": row.get("email_new", row.get("email")),
            "default_region_id": row.get("default_region_id_new", row.get("default_region_id")),
            "default_address": row.get("default_address_new", row.get("default_address")),
            "status": row.get("status_new", row.get("status")),
            "created_time": row.get("created_time_new", row.get("created_time")),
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

    counts = result["is_current"].value_counts().to_dict()
    logger.info("[dim_user] SCD2 merge: %s -> %s", counts, out_dir)
    return result


build_dim_user = build
