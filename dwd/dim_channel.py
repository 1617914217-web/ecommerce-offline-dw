"""Channel dimension - Type 1 (overwrite), static reference."""
from __future__ import annotations

import logging
from datetime import datetime

import pandas as pd

from config import DWD_DIR

logger = logging.getLogger(__name__)

_CHANNELS = [
    ("CH01", "App", "online"),
    ("CH02", "MiniProgram", "online"),
    ("CH03", "Web", "online"),
    ("CH04", "H5", "online"),
    ("CH05", "Offline", "offline"),
]


def build() -> pd.DataFrame:
    """Build dim_channel from hardcoded lookup."""
    etl_now = datetime.now()
    rows = [
        {"channel_id": cid, "channel_name": cname, "channel_type": ctype, "etl_time": etl_now}
        for cid, cname, ctype in _CHANNELS
    ]
    df = pd.DataFrame(rows)
    out = DWD_DIR / "dim_channel"
    out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / "data.parquet", index=False, engine="pyarrow", compression="snappy")
    logger.info("[dim_channel] %d rows -> %s", len(rows), out)
    return df


build_dim_channel = build
