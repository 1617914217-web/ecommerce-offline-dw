"""Pipeline orchestrator - runs the full ETL flow end to end.

Usage:
    python pipeline/run_pipeline.py              # full run (today)
    python pipeline/run_pipeline.py --date 2024-03-15   # specific date
    python pipeline/run_pipeline.py --skip       # skip data generation
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import argparse
import logging
import time
import traceback
from datetime import datetime

from data_generator.business_data import BusinessDataGenerator
from data_generator.behavior_logs import BehaviorLogGenerator
from data_generator.cdc_simulator import CDCSimulator

from ods.loader import ODSLoader

from dwd.dim_date import build as build_dim_date
from dwd.dim_region import build as build_dim_region
from dwd.dim_user import build as build_dim_user
from dwd.dim_product import build as build_dim_product
from dwd.dim_store import build as build_dim_store
from dwd.dim_channel import build as build_dim_channel
from dwd.order_detail import build as build_dwd_order_detail
from dwd.payment import build as build_dwd_payment
from dwd.refund import build as build_dwd_refund
from dwd.logistics import build as build_dwd_logistics

from dws.user_daily import build as build_dws_user_daily
from dws.product_daily import build as build_dws_product_daily
from dws.store_daily import build as build_dws_store_daily
from dws.region_daily import build as build_dws_region_daily

from ads.gmv_daily import build as build_ads_gmv_daily
from ads.payment_conversion import build as build_ads_payment_conversion
from ads.refund_rate import build as build_ads_refund_rate
from ads.shipment_timeliness import build as build_ads_shipment_timeliness
from ads.customer_unit_price import build as build_ads_customer_unit_price

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pipeline")


def _timed_step(name: str, fn, *args, **kwargs):
    """Run a pipeline step with timing and error handling."""
    logger.info("  -> %s ...", name)
    start = time.perf_counter()
    try:
        result = fn(*args, **kwargs)
        elapsed = time.perf_counter() - start
        logger.info("  <- %s done in %.1fs", name, elapsed)
        return result
    except Exception:
        elapsed = time.perf_counter() - start
        logger.error("  <- %s FAILED after %.1fs\n%s", name, elapsed, traceback.format_exc())
        return None


def run_full_pipeline(date_str: str | None = None, skip_data_gen: bool = False):
    """Run the complete ETL pipeline."""
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")

    logger.info("=== Pipeline start: %s ===", date_str)

    # ---- 1. Raw data generation ----
    if not skip_data_gen:
        gen = BusinessDataGenerator()
        tables = _timed_step("Gen business data", gen.generate_all)
        _timed_step("Gen behaviour logs", BehaviorLogGenerator().generate)
        cdc = CDCSimulator(tables)
        _timed_step("CDC simulation", cdc.run)
    else:
        logger.info("Skipping data generation (--skip)")

    # ---- 2. ODS layer ----
    _timed_step("ODS load", ODSLoader().load_all)

    # ---- 3. DWD dimensions ----
    _timed_step("DWD dim_date", build_dim_date)
    _timed_step("DWD dim_region", build_dim_region)
    _timed_step("DWD dim_user (SCD2)", build_dim_user)
    _timed_step("DWD dim_product (SCD2)", build_dim_product)
    _timed_step("DWD dim_store (SCD2)", build_dim_store)
    _timed_step("DWD dim_channel", build_dim_channel)

    # ---- 4. DWD facts ----
    _timed_step("DWD order_detail", build_dwd_order_detail, date_str)
    _timed_step("DWD payment", build_dwd_payment, date_str)
    _timed_step("DWD refund", build_dwd_refund, date_str)
    _timed_step("DWD logistics", build_dwd_logistics, date_str)

    # ---- 5. DWS daily aggregates ----
    _timed_step("DWS user_daily", build_dws_user_daily, date_str)
    _timed_step("DWS product_daily", build_dws_product_daily, date_str)
    _timed_step("DWS store_daily", build_dws_store_daily, date_str)
    _timed_step("DWS region_daily", build_dws_region_daily, date_str)

    # ---- 6. ADS reports ----
    _timed_step("ADS gmv_daily", build_ads_gmv_daily, date_str)
    _timed_step("ADS payment_conversion", build_ads_payment_conversion, date_str)
    _timed_step("ADS refund_rate", build_ads_refund_rate, date_str)
    _timed_step("ADS shipment_timeliness", build_ads_shipment_timeliness, date_str)
    _timed_step("ADS customer_unit_price", build_ads_customer_unit_price, date_str)

    logger.info("=== Pipeline finished: %s ===", date_str)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E-commerce offline DW pipeline")
    parser.add_argument("--date", default=None, help="Business date (YYYY-MM-DD), defaults to today")
    parser.add_argument("--skip", action="store_true", help="Skip raw data generation")
    args = parser.parse_args()
    run_full_pipeline(date_str=args.date, skip_data_gen=args.skip)
