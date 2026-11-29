"""ADS daily refund rate.

Metric: refund_rate = completed_refund_amount / successful_payment_amount.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from config import DWD_DIR, ADS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build daily refund rate."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    pay_df = _read_partition(DWD_DIR / "dwd_payment", dt)
    refund_df = _read_partition(DWD_DIR / "dwd_refund", dt)

    dt_date = pd.Timestamp(dt).date()

    payment_amount = 0.0
    if not pay_df.empty:
        day_pay = pay_df[
            (pay_df["payment_status"] == "success") &
            (pd.to_datetime(pay_df["payment_time"]).dt.date == dt_date)
        ]
        payment_amount = day_pay["payment_amount"].sum()

    refund_amount = 0.0
    if not refund_df.empty:
        day_refund = refund_df[
            (refund_df["refund_status"] == "completed") &
            (pd.to_datetime(refund_df["complete_time"]).dt.date == dt_date)
        ]
        refund_amount = day_refund["refund_amount"].sum()

    refund_rate = round(refund_amount / payment_amount, 4) if payment_amount > 0 else 0.0

    result = pd.DataFrame([{
        "dt": dt,
        "payment_amount": round(float(payment_amount), 2),
        "refund_amount": round(float(refund_amount), 2),
        "refund_rate": refund_rate,
        "etl_time": pd.Timestamp.now(),
    }])

    out = ADS_DIR / "ads_refund_rate"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out, partition_cols=["dt"], engine="pyarrow", compression="snappy")
    return result


def _read_partition(path, dt):
    if not list(path.glob("*.parquet")) and not list(path.glob("dt=*")):
        return pd.DataFrame()
    try:
        return pd.read_parquet(path, filters=[("dt", "==", dt)])
    except Exception:
        return pd.DataFrame()


build_refund_rate = build
build_ads_refund_rate = build
