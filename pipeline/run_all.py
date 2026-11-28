"""Full pipeline: generate data -> CDC simulate -> ODS -> DWD -> DWS -> ADS.

Usage:
    python pipeline/run_all.py                    # default date
    python pipeline/run_all.py --date 2025-06-01   # specific date
    python pipeline/run_all.py --skip-generate      # if data already exists
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pipeline")

from config import get_spark_session
from data_generator import BusinessDataGenerator, CDCSimulator
from ods import ODSLoader
from dwd import dim_date, dim_region, dim_user, dim_product, dim_store, dim_channel
from dwd import order_detail, payment, refund, logistics


def run_full_pipeline(date_str: str, skip_generate: bool = False) -> dict[str, int]:
    """Execute the complete pipeline end-to-end."""
    spark = get_spark_session()
    results: dict[str, int] = {}

    # ==================================================================
    # Step 1: Generate business data
    # ==================================================================
    if not skip_generate:
        logger.info("=== Step 1: Generating business data for %s ===", date_str)
        gen = BusinessDataGenerator()
        paths = gen.generate(date_str)
        results["tables_generated"] = len(paths)
        logger.info("Generated %d tables under data/%s/", len(paths), date_str)

        logger.info("=== Step 2: Simulating CDC batches ===")
        cdc = CDCSimulator()
        cdc_paths = cdc.run(date_str)
        total_batches = sum(len(v) for v in cdc_paths.values())
        results["cdc_batches"] = total_batches
        logger.info("CDC batches generated: %d files across %d tables",
                    total_batches, len(cdc_paths))
    else:
        logger.info("Skipping data generation (--skip-generate)")

    # ==================================================================
    # Step 3: ODS — ingest
    # ==================================================================
    logger.info("=== Step 3: Loading ODS ===")
    loader = ODSLoader()
    ods_counts = loader.load_all(spark, date_str)
    results.update({f"ods_{k}": v for k, v in ods_counts.items()})
    total_ods = sum(ods_counts.values())
    logger.info("ODS loaded: %d rows across %d tables", total_ods, len(ods_counts))

    # ==================================================================
    # Step 4: DWD — dimensions
    # ==================================================================
    logger.info("=== Step 4: Building DWD dimensions ===")
    dim_date.build(spark)
    dim_region.build(spark)
    dim_user.build(spark)
    dim_product.build(spark)
    dim_store.build(spark)
    dim_channel.build(spark)
    logger.info("DWD dimensions built")

    # ==================================================================
    # Step 5: DWD — facts
    # ==================================================================
    logger.info("=== Step 5: Building DWD fact tables ===")
    od_df = order_detail.build(spark, date_str)
    pay_df = payment.build(spark, date_str)
    ref_df = refund.build(spark, date_str)
    log_df = logistics.build(spark, date_str)
    results["dwd_order_detail"] = od_df.count()
    results["dwd_payment"] = pay_df.count()
    results["dwd_refund"] = ref_df.count()
    results["dwd_logistics"] = log_df.count()
    logger.info("DWD facts built")

    # ==================================================================
    # Step 6-7: DWS + ADS (from separate modules when ready)
    # ==================================================================
    logger.info("=== Step 6-7: DWS + ADS — see dws/ and ads/ modules ===")
    # DWS and ADS are built by their own scripts; call them here when ready.
    try:
        from dws.aggregates import build_all as build_dws
        dws_counts = build_dws(spark, date_str)
        results.update(dws_counts)
    except Exception as e:
        logger.warning("DWS not built: %s", e)

    try:
        from ads.reports import build_all as build_ads
        ads_counts = build_ads(spark, date_str)
        results.update(ads_counts)
    except Exception as e:
        logger.warning("ADS not built: %s", e)

    spark.stop()
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E-commerce offline DW pipeline")
    parser.add_argument(
        "--date", default=datetime.now().strftime("%Y-%m-%d"),
        help="Business date to process (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--skip-generate", action="store_true",
        help="Skip data generation if already present",
    )
    args = parser.parse_args()

    logger.info("Starting pipeline for %s", args.date)
    results = run_full_pipeline(args.date, skip_generate=args.skip_generate)
    logger.info("Pipeline complete. Summary: %s", results)
