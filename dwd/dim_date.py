"""Date dimension - generated, not sourced from ODS."""
from __future__ import annotations

import logging
from datetime import date, timedelta

import pandas as pd

from config import DWD_DIR

logger = logging.getLogger(__name__)


def build(start: str = "2024-01-01", end: str = "2027-12-31") -> pd.DataFrame:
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
            "is_weekend": cur.isoweekday() >= 6,
            "is_holiday": False,
        })
        cur += timedelta(days=1)

    df = pd.DataFrame(rows)
    out = DWD_DIR / "dim_date"
    out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / "data.parquet", index=False, engine="pyarrow", compression="snappy")
    logger.info("[dim_date] %d rows -> %s", len(rows), out)
    return df


build_dim_date = build
