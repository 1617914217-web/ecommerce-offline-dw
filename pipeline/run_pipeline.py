"""Pipeline orchestrator — runs the full ETL flow end to end.

Usage:
    python pipeline/run_pipeline.py          # full run
    python pipeline/run_pipeline.py --skip   # skip data generation, ETL only
"""
from __future__ import annotations

import argparse
import logging
import time
import traceback
from pathlib import Path

from config import get_spark_session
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

from dws.user_daily import build_user_daily as build_dws_user_daily
from dws.product_daily import build_product_daily as build_dws_product_daily
from dws.store_daily import build_store_daily as build_dws_store_daily
from dws.region_daily import build_region_daily as build_dws_region_daily

from ads.gmv_daily import build_gmv_daily as build_ads_gmv_daily
from ads.payment_conversion import build_payment_conversion as build_ads_payment_conversion
from ads.refund_rate import build_refund_rate as build_ads_refund_rate
from ads.shipment_timeliness import build_shipment_timeliness as build_ads_shipment_timeliness
from ads.customer_unit_price import build_customer_unit_price as build_ads_customer_unit_price

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pipeline")


def _timed_step(name: str, fn, *args, **kwargs):
    """Run a pipeline step with timing and error handling."""
    logger.info("▶  %s ...", name)
    start = time.perf_counter()
    try:
        result = fn(*args, **kwargs)
        elapsed = time.perf_counter() - start
        logger.info("✓  %s — done in %.1fs", name, elapsed)
        return result
    except Exception:
        elapsed = time.perf_counter() - start
        logger.error("✗  %s — FAILED after %.1fs\n%s", name, elapsed, traceback.format_exc())
        return None


def run_full_pipeline(spark=None, skip_data_gen: bool = False):
    """Run the complete ETL pipeline.

    Parameters
    ----------
    spark : SparkSession, optional
        Reuse an existing session; otherwise create one locally.
    skip_data_gen : bool
        Skip raw data generation (useful when re-running only the ETL layers).
    """
    own_spark = spark is None
    if own_spark:
        spark = get_spark_session()
        logger.info("Spark session created (local[*])")

    # ── 1. Raw data generation ──────────────────────────────────────
    if not skip_data_gen:
        _timed_step("Raw business data", BusinessDataGenerator().generate_all)
        _timed_step("Behaviour logs", BehaviorLogGenerator().generate)
        _timed_step("CDC simulation batches", CDCSimulator().run)
    else:
        logger.info("⏭  Skipping data generation (--skip)")

    # ── 2. ODS layer ────────────────────────────────────────────────
    _timed_step("ODS load", ODSLoader().load_all, spark)

    # ── 3. DWD — dimensions (SCD2 where applicable) ─────────────────
    _timed_step("DWD dim_date", build_dim_date, spark)
    _timed_step("DWD dim_region", build_dim_region, spark)
    _timed_step("DWD dim_user (SCD2)", build_dim_user, spark)
    _timed_step("DWD dim_product (SCD2)", build_dim_product, spark)
    _timed_step("DWD dim_store (SCD2)", build_dim_store, spark)
    _timed_step("DWD dim_channel", build_dim_channel, spark)

    # ── 4. DWD — facts ──────────────────────────────────────────────
    _timed_step("DWD order_detail", build_dwd_order_detail, spark)
    _timed_step("DWD payment", build_dwd_payment, spark)
    _timed_step("DWD refund", build_dwd_refund, spark)
    _timed_step("DWD logistics", build_dwd_logistics, spark)

    # ── 5. DWS — daily aggregates ───────────────────────────────────
    _timed_step("DWS user_daily", build_dws_user_daily, spark)
    _timed_step("DWS product_daily", build_dws_product_daily, spark)
    _timed_step("DWS store_daily", build_dws_store_daily, spark)
    _timed_step("DWS region_daily", build_dws_region_daily, spark)

    # ── 6. ADS — application-ready datasets ─────────────────────────
    _timed_step("ADS gmv_daily", build_ads_gmv_daily, spark)
    _timed_step("ADS payment_conversion", build_ads_payment_conversion, spark)
    _timed_step("ADS refund_rate", build_ads_refund_rate, spark)
    _timed_step("ADS shipment_timeliness", build_ads_shipment_timeliness, spark)
    _timed_step("ADS customer_unit_price", build_ads_customer_unit_price, spark)

    if own_spark:
        spark.stop()
        logger.info("Spark session stopped")

    logger.info("✅ Pipeline finished")


# ── CLI ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Offline e-commerce data warehouse pipeline")
    parser.add_argument("--skip", action="store_true", help="Skip raw data generation")
    args = parser.parse_args()

    run_full_pipeline(skip_data_gen=args.skip)
