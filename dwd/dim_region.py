"""Region dimension - Type 1 (overwrite), sourced from generated data."""
from __future__ import annotations

import logging
from datetime import datetime

import pandas as pd

from config import DATA_DIR, DWD_DIR

logger = logging.getLogger(__name__)


def build() -> pd.DataFrame:
    """Build dim_region from generated data in DATA_DIR."""
    src = DATA_DIR / "dim_region.parquet"
    if not src.exists():
        logger.error("[dim_region] source not found: %s", src)
        return pd.DataFrame()

    df = pd.read_parquet(src)
    result = df[["region_id", "region_name", "parent_region_id", "region_level"]].copy()
    result["etl_time"] = pd.Timestamp(datetime.now())

    out = DWD_DIR / "dim_region"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out / "data.parquet", index=False, engine="pyarrow", compression="snappy")
    logger.info("[dim_region] %d rows -> %s", len(result), out)
    return result


build_dim_region = build
