"""CDC simulator -- splits source tables into incremental batches.

Simulates Change Data Capture ingestion with:
- date-based batching (10 batches, one day each)
- intentional duplicates (3 %) for dedup testing
- null business keys (1 %) for edge-case handling
- batch metadata: batch_id, ingest_time, source, op_type
- parent-table join for tables without their own timestamp column
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from config import DATA_DIR

_rng = np.random.default_rng(42)

_BUSINESS_TABLES: list[str] = [
    "od_order", "od_order_item", "od_payment",
    "od_refund", "od_logistics",
]

# Tables without their own timestamp -- resolved via parent join.
_PARENT_MAP: dict[str, tuple[str, str]] = {
    "od_order_item": ("od_order", "order_id"),
}


class CDCSimulator:
    """Splits source fact tables into incremental CDC batches.

    Usage::

        sim = CDCSimulator(tables)
        batch_info = sim.run(n_batches=10)

    Parameters
    ----------
    tables : dict[str, pd.DataFrame]
        Dictionary from BusinessDataGenerator.generate_all().
    base_dir : Path, optional
        Root directory for batch output.
        Defaults to DATA_DIR / "cdc_batches".
    """

    def __init__(
        self,
        tables: dict[str, pd.DataFrame],
        base_dir: Path | None = None,
    ) -> None:
        self._tables = tables
        self._base_dir = base_dir or (DATA_DIR / "cdc_batches")

    # ------------------------------------------------------------------
    #  public API
    # ------------------------------------------------------------------

    def run(self, n_batches: int = 10) -> list[dict[str, Any]]:
        """Execute CDC simulation for *n_batches* day-sized windows.

        Returns a list of batch-metadata dicts for downstream tracking.
        """
        print("=" * 60)
        print("  CDC Batch Simulator")
        print("=" * 60)

        date_range = self._compute_date_window(n_batches)
        batch_records: list[dict[str, Any]] = []

        for i, (batch_date, next_date) in enumerate(date_range, start=1):
            batch_id = str(uuid.uuid4())
            ingest_time = datetime.now()

            print(
                f"\n--- Batch {i}/{n_batches}  [{batch_date.date()}]"
                f"  batch_id={batch_id[:8]}... ---"
            )

            for tbl_name in _BUSINESS_TABLES:
                if tbl_name not in self._tables:
                    print(f"  skip {tbl_name}: not found")
                    continue

                df_src = self._tables[tbl_name]
                df_day = self._filter_by_date(
                    df_src, batch_date, next_date,
                    table_name=tbl_name,
                    tables=self._tables,
                )

                if len(df_day) == 0:
                    continue

                df_batch = self._enrich_batch(
                    df_day, batch_id, ingest_time
                )
                self._write_batch(df_batch, tbl_name, i, batch_id)
                print(f"  {tbl_name:20s}  {len(df_batch):,d} rows")

            batch_records.append({
                "batch_index": i,
                "batch_date": str(batch_date.date()),
                "batch_id": batch_id,
                "ingest_time": ingest_time.isoformat(),
            })

        print(
            f"\nDone. {n_batches} batches written to {self._base_dir}\n"
        )
        return batch_records

    # ------------------------------------------------------------------
    #  internals
    # ------------------------------------------------------------------

    def _compute_date_window(
        self, n: int
    ) -> list[tuple[datetime, datetime]]:
        """Return *n* day boundaries spanning the data range."""
        all_ts: list[pd.Timestamp] = []
        for tbl_name in _BUSINESS_TABLES:
            if tbl_name not in self._tables:
                continue
            df = self._tables[tbl_name]
            ts_cols = [
                c for c in df.columns
                if "time" in c.lower()
                and pd.api.types.is_datetime64_any_dtype(df[c])
            ]
            for col in ts_cols:
                all_ts.extend(df[col].dropna().tolist())

        if not all_ts:
            start = datetime(2024, 1, 1)
            end = datetime(2025, 11, 28)
            step = (end - start) / n
            return [
                (start + step * i, start + step * (i + 1))
                for i in range(n)
            ]

        global_start = min(all_ts).to_pydatetime()
        global_end = max(all_ts).to_pydatetime()
        step = (global_end - global_start) / n
        return [
            (global_start + step * i, global_start + step * (i + 1))
            for i in range(n)
        ]

    @staticmethod
    def _filter_by_date(
        df: pd.DataFrame,
        start: datetime,
        end: datetime,
        table_name: str = "",
        tables: dict[str, pd.DataFrame] | None = None,
    ) -> pd.DataFrame:
        """Pick rows whose primary timestamp falls in [start, end).

        For tables without a timestamp column (e.g. od_order_item),
        resolves batch membership by joining with a parent table
        configured in _PARENT_MAP.
        """
        ts_col = CDCSimulator._pick_timestamp_column(df)
        if ts_col is not None:
            mask = (df[ts_col] >= pd.Timestamp(start)) & (
                df[ts_col] < pd.Timestamp(end)
            )
            return df.loc[mask].copy()

        # No timestamp -- try parent join
        if table_name in _PARENT_MAP and tables is not None:
            parent_name, join_key = _PARENT_MAP[table_name]
            parent_df = tables.get(parent_name)
            if parent_df is not None:
                parent_ts = CDCSimulator._pick_timestamp_column(parent_df)
                if parent_ts is not None:
                    parent_mask = (
                        (parent_df[parent_ts] >= pd.Timestamp(start))
                        & (parent_df[parent_ts] < pd.Timestamp(end))
                    )
                    parent_ids = (
                        parent_df.loc[parent_mask, join_key].unique()
                    )
                    return df.loc[
                        df[join_key].isin(parent_ids)
                    ].copy()

        return df.iloc[:0]

    @staticmethod
    def _pick_timestamp_column(df: pd.DataFrame) -> str | None:
        """Heuristic: find the most representative time column."""
        priority = [
            "order_time", "payment_time", "apply_time",
            "node_time", "created_time",
        ]
        ts_cols = [
            c for c in df.columns
            if pd.api.types.is_datetime64_any_dtype(df[c])
        ]
        for col in priority:
            if col in ts_cols:
                return col
        return ts_cols[0] if ts_cols else None

    def _enrich_batch(
        self,
        df: pd.DataFrame,
        batch_id: str,
        ingest_time: datetime,
    ) -> pd.DataFrame:
        """Add CDC metadata columns and inject edge-case rows."""
        df = df.copy()
        n = len(df)

        # ---- base metadata ----
        df["batch_id"] = batch_id
        df["ingest_time"] = pd.Timestamp(ingest_time)
        df["source"] = "cdc_simulator"
        df["op_type"] = "insert"

        # ---- 3 % intentional duplicates ----
        n_dup = max(1, int(n * 0.03))
        dup_idx = _rng.choice(df.index, size=n_dup, replace=False)
        dup_rows = df.loc[dup_idx].copy()
        dup_rows["op_type"] = "insert"  # tests dedup logic
        df = pd.concat([df, dup_rows], ignore_index=True)

        # ---- 1 % null business keys ----
        n_null = max(1, int(n * 0.01))
        id_cols = [
            c for c in df.columns
            if c.endswith("_id") and df[c].dtype == object
        ]
        if id_cols:
            null_idx = _rng.choice(
                df.index[:n], size=min(n_null, n), replace=False
            )
            df.loc[null_idx, id_cols[0]] = None

        return df

    def _write_batch(
        self,
        df: pd.DataFrame,
        table_name: str,
        batch_idx: int,
        batch_id: str,
    ) -> None:
        """Write a single batch to its partitioned directory."""
        out_dir = (
            self._base_dir / table_name /
            f"batch_{batch_idx:02d}_{batch_id[:8]}"
        )
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{table_name}.parquet"
        df.to_parquet(out_path, index=False, engine="pyarrow")


if __name__ == "__main__":
    from data_generator.business_data import BusinessDataGenerator
    gen = BusinessDataGenerator()
    tables = gen.generate_all()
    sim = CDCSimulator(tables)
    sim.run(n_batches=10)
