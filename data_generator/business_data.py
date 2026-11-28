"""Business data generator -- dimension and fact tables for the e-commerce DW.

Generates 11 tables (6 dimensions + 4 fact sources + 1 log) as Parquet files
under DATA_DIR.  All timestamps, IDs, amounts, and Chinese text are synthetic
but realistic.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any

import numpy as np
import pandas as pd
from faker import Faker

from config import DATA_DIR

_fake = Faker("zh_CN")
_fake.seed_instance(42)
_rng = np.random.default_rng(42)

# ---------------------------------------------------------------------------
#  helpers
# ---------------------------------------------------------------------------

_PROVINCES: list[dict[str, str]] = [
    {"region_id": "BJ",  "region_name": "\u5317\u4eac"},
    {"region_id": "TJ",  "region_name": "\u5929\u6d25"},
    {"region_id": "HEB", "region_name": "\u6cb3\u5317"},
    {"region_id": "SX",  "region_name": "\u5c71\u897f"},
    {"region_id": "NM",  "region_name": "\u5185\u8499\u53e4"},
    {"region_id": "LN",  "region_name": "\u8fbd\u5b81"},
    {"region_id": "JL",  "region_name": "\u5409\u6797"},
    {"region_id": "HLJ", "region_name": "\u9ed1\u9f99\u6c5f"},
    {"region_id": "SH",  "region_name": "\u4e0a\u6d77"},
    {"region_id": "JS",  "region_name": "\u6c5f\u82cf"},
    {"region_id": "ZJ",  "region_name": "\u6d59\u6c5f"},
    {"region_id": "AH",  "region_name": "\u5b89\u5fbd"},
    {"region_id": "FJ",  "region_name": "\u798f\u5efa"},
    {"region_id": "JX",  "region_name": "\u6c5f\u897f"},
    {"region_id": "SD",  "region_name": "\u5c71\u4e1c"},
    {"region_id": "HEN", "region_name": "\u6cb3\u5357"},
    {"region_id": "HUB", "region_name": "\u6e56\u5317"},
    {"region_id": "HUN", "region_name": "\u6e56\u5357"},
    {"region_id": "GD",  "region_name": "\u5e7f\u4e1c"},
    {"region_id": "GX",  "region_name": "\u5e7f\u897f"},
    {"region_id": "HAN", "region_name": "\u6d77\u5357"},
    {"region_id": "CQ",  "region_name": "\u91cd\u5e86"},
    {"region_id": "SC",  "region_name": "\u56db\u5ddd"},
    {"region_id": "GZ",  "region_name": "\u8d35\u5dde"},
    {"region_id": "YN",  "region_name": "\u4e91\u5357"},
    {"region_id": "XZ",  "region_name": "\u897f\u85cf"},
    {"region_id": "SAX", "region_name": "\u9655\u897f"},
    {"region_id": "GS",  "region_name": "\u7518\u8083"},
    {"region_id": "QH",  "region_name": "\u9752\u6d77"},
    {"region_id": "NX",  "region_name": "\u5b81\u590f"},
    {"region_id": "XJ",  "region_name": "\u65b0\u7586"},
    {"region_id": "TW",  "region_name": "\u53f0\u6e7e"},
    {"region_id": "HK",  "region_name": "\u9999\u6e2f"},
    {"region_id": "MO",  "region_name": "\u6fb3\u95e8"},
]

_CARRIERS: list[str] = ["\u987a\u4e30\u901f\u8fd0", "\u5706\u901a\u901f\u9012",
                       "\u4e2d\u901a\u5feb\u9012", "\u7533\u901a\u5feb\u9012",
                       "EMS"]
_CARRIER_CODES: list[str] = ["SF", "YTO", "ZTO", "STO", "EMS"]

_CATEGORIES: list[dict[str, Any]] = [
    {"category_id": "C01", "category_name": "\u624b\u673a\u6570\u7801"},
    {"category_id": "C02", "category_name": "\u7535\u8111\u529e\u516c"},
    {"category_id": "C03", "category_name": "\u5bb6\u7528\u7535\u5668"},
    {"category_id": "C04", "category_name": "\u670d\u9970\u978b\u5305"},
    {"category_id": "C05", "category_name": "\u7f8e\u5986\u4e2a\u62a4"},
    {"category_id": "C06", "category_name": "\u98df\u54c1\u751f\u9c9c"},
    {"category_id": "C07", "category_name": "\u5bb6\u5c45\u5bb6\u88c5"},
    {"category_id": "C08", "category_name": "\u8fd0\u52a8\u6237\u5916"},
    {"category_id": "C09", "category_name": "\u56fe\u4e66\u6587\u5a31"},
    {"category_id": "C10", "category_name": "\u6bcd\u5a74\u73a9\u5177"},
]

_REFUND_REASONS: list[str] = [
    "\u5546\u54c1\u4e0e\u63cf\u8ff0\u4e0d\u7b26",
    "\u8d28\u91cf\u95ee\u9898",
    "\u53d1\u8d27\u5ef6\u8fdf",
    "\u4e0d\u60f3\u8981\u4e86",
    "\u5546\u54c1\u7834\u635f",
    "\u6f0f\u53d1/\u9519\u53d1",
    "\u4ef7\u683c\u6ce2\u52a8",
    "\u91cd\u590d\u4e0b\u5355",
]

_ORDER_STATUSES: list[str] = [
    "pending", "paid", "shipped", "delivered", "cancelled", "refunded",
]
_STATUS_WEIGHTS: list[float] = [0.05, 0.25, 0.20, 0.35, 0.10, 0.05]

_USER_LEVELS: list[str] = ["bronze", "silver", "gold", "platinum", "diamond"]
_LEVEL_WEIGHTS: list[float] = [0.35, 0.30, 0.20, 0.10, 0.05]


def _rand_ts(start: datetime, end: datetime) -> datetime:
    """Random datetime between *start* and *end*."""
    delta = (end - start).total_seconds()
    return start + timedelta(seconds=_rng.uniform(0, delta))


def _order_id(ts: datetime) -> str:
    """Build an order ID like ORD20240315142033a1b2."""
    suffix = _rng.integers(1000, 9999)
    return f"ORD{ts.strftime('%Y%m%d%H%M%S')}{suffix}"


def _uid(i: int) -> str:
    """User ID: U + 5-digit zero-padded number."""
    return f"U{i:05d}"


# ---------------------------------------------------------------------------
#  BusinessDataGenerator
# ---------------------------------------------------------------------------

class BusinessDataGenerator:
    """Generate all dimension and source-fact tables for the e-commerce DW.

    Usage::

        gen = BusinessDataGenerator()
        tables = gen.generate_all()          # dict of {table_name: DataFrame}

    Tables produced:
        dim_date, dim_region, dim_user, dim_product, dim_store, dim_channel,
        od_order, od_order_item, od_payment, od_refund, od_logistics
    """

    # ------------------------------------------------------------------
    #  dimensions
    # ------------------------------------------------------------------

    @staticmethod
    def _gen_dim_date(start_date: str = "2024-01-01",
                      end_date: str = "2025-12-31") -> pd.DataFrame:
        """Date dimension with Chinese-friendly fields."""
        dates = pd.date_range(start_date, end_date, freq="D")
        df = pd.DataFrame({"date": dates})
        df["date_key"] = df["date"].dt.strftime("%Y%m%d").astype(int)
        df["year"] = df["date"].dt.year
        df["month"] = df["date"].dt.month
        df["day"] = df["date"].dt.day
        df["quarter"] = df["date"].dt.quarter
        df["week_of_year"] = (
            df["date"].dt.isocalendar().week.astype(int)
        )
        df["day_of_week"] = df["date"].dt.dayofweek + 1  # Mon=1
        df["is_weekend"] = df["day_of_week"].isin([6, 7])
        df["is_holiday"] = _rng.choice(
            [True, False], size=len(df), p=[0.05, 0.95]
        )
        return df

    @staticmethod
    def _gen_dim_region() -> pd.DataFrame:
        """Two-level region dimension: 34 provinces + ~3 cities each."""
        rows: list[dict[str, Any]] = []
        for p in _PROVINCES:
            rows.append({
                "region_id": p["region_id"],
                "region_name": p["region_name"],
                "parent_region_id": None,
                "region_level": "province",
            })
            for _ in range(3):
                city_name = _fake.city()
                city_id = f"{p['region_id']}_C{_rng.integers(100, 999)}"
                rows.append({
                    "region_id": city_id,
                    "region_name": city_name,
                    "parent_region_id": p["region_id"],
                    "region_level": "city",
                })
        return pd.DataFrame(rows)

    @staticmethod
    def _gen_dim_user(n: int = 500,
                      region_ids: np.ndarray | None = None) -> pd.DataFrame:
        """User dimension with Chinese names and addresses."""
        records: list[dict[str, Any]] = []
        for i in range(1, n + 1):
            created = _rand_ts(datetime(2023, 1, 1), datetime(2025, 6, 30))
            records.append({
                "user_id": _uid(i),
                "user_name": _fake.name(),
                "user_level": _rng.choice(_USER_LEVELS, p=_LEVEL_WEIGHTS),
                "phone": _fake.phone_number(),
                "email": _fake.email(),
                "default_region_id": (
                    _rng.choice(region_ids)
                    if region_ids is not None
                    else None
                ),
                "default_address": _fake.address(),
                "status": _rng.choice(
                    ["active", "inactive"], p=[0.85, 0.15]
                ),
                "created_time": created,
            })
        return pd.DataFrame(records)

    @staticmethod
    def _gen_dim_product(n: int = 200) -> pd.DataFrame:
        """Product dimension with categories and prices."""
        records: list[dict[str, Any]] = []
        for i in range(1, n + 1):
            cat = _CATEGORIES[i % len(_CATEGORIES)]
            unit_price = round(float(_rng.uniform(9.9, 9999.0)), 2)
            cost_price = round(unit_price * float(_rng.uniform(0.3, 0.7)), 2)
            created = _rand_ts(datetime(2023, 6, 1), datetime(2025, 6, 30))
            records.append({
                "product_id": f"P{i:06d}",
                "product_name": (
                    f"{cat['category_name']}-"
                    f"{_fake.word().capitalize()}-"
                    f"{_fake.word().capitalize()}"
                ),
                "category_id": cat["category_id"],
                "category_name": cat["category_name"],
                "brand": _fake.company(),
                "unit_price": unit_price,
                "cost_price": cost_price,
                "status": _rng.choice(
                    ["on_sale", "off_sale"], p=[0.80, 0.20]
                ),
                "created_time": created,
            })
        return pd.DataFrame(records)

    @staticmethod
    def _gen_dim_store(n: int = 20,
                       region_ids: np.ndarray | None = None) -> pd.DataFrame:
        """Store dimension with types and regions."""
        store_types = ["self_run", "franchise"]
        records: list[dict[str, Any]] = []
        for i in range(1, n + 1):
            created = _rand_ts(datetime(2022, 1, 1), datetime(2025, 6, 30))
            records.append({
                "store_id": f"S{i:04d}",
                "store_name": f"{_fake.company()}\u65d7\u8230\u5e97",
                "region_id": (
                    _rng.choice(region_ids)
                    if region_ids is not None
                    else None
                ),
                "store_type": _rng.choice(store_types),
                "status": _rng.choice(
                    ["active", "inactive"], p=[0.90, 0.10]
                ),
                "created_time": created,
            })
        return pd.DataFrame(records)

    @staticmethod
    def _gen_dim_channel() -> pd.DataFrame:
        """Fixed channel dimension."""
        return pd.DataFrame([
            {"channel_id": "CH01", "channel_name": "app",
             "channel_type": "online"},
            {"channel_id": "CH02", "channel_name": "mini_program",
             "channel_type": "online"},
            {"channel_id": "CH03", "channel_name": "web",
             "channel_type": "online"},
            {"channel_id": "CH04", "channel_name": "h5",
             "channel_type": "online"},
            {"channel_id": "CH05", "channel_name": "offline",
             "channel_type": "offline"},
        ])

    # ------------------------------------------------------------------
    #  source fact tables (ODS shape)
    # ------------------------------------------------------------------

    def _gen_od_order(
        self,
        n: int,
        user_ids: np.ndarray,
        store_ids: np.ndarray,
        channel_ids: np.ndarray,
    ) -> pd.DataFrame:
        """Order header -- one row per order."""
        records: list[dict[str, Any]] = []
        start = datetime(2024, 1, 1)
        end = datetime(2025, 11, 28, 23, 59, 59)
        for _ in range(n):
            ts = _rand_ts(start, end)
            total = round(float(_rng.uniform(30.0, 5000.0)), 2)
            discount = round(float(_rng.uniform(0.0, total * 0.3)), 2)
            coupon = round(float(_rng.uniform(0.0, 50.0)), 2)
            actual = round(max(total - discount - coupon, 0.01), 2)
            records.append({
                "order_id": _order_id(ts),
                "user_id": _rng.choice(user_ids),
                "store_id": _rng.choice(store_ids),
                "channel_id": _rng.choice(channel_ids),
                "order_status": _rng.choice(
                    _ORDER_STATUSES, p=_STATUS_WEIGHTS
                ),
                "order_time": ts,
                "total_amount": total,
                "discount_amount": discount,
                "coupon_amount": coupon,
                "actual_amount": actual,
            })
        return pd.DataFrame(records)

    def _gen_od_order_item(
        self,
        orders: pd.DataFrame,
        product_ids: np.ndarray,
    ) -> pd.DataFrame:
        """Order items -- avg 2 items per order."""
        records: list[dict[str, Any]] = []
        for _, row in orders.iterrows():
            n_items = int(_rng.integers(1, 6))
            for j in range(n_items):
                qty = int(_rng.integers(1, 6))
                unit = round(float(_rng.uniform(9.9, 2000.0)), 2)
                orig = round(unit * float(_rng.uniform(1.0, 1.3)), 2)
                disc = round(float(_rng.uniform(0.0, unit * 0.2)), 2)
                item_amt = round(max(qty * unit - disc, 0.01), 2)
                records.append({
                    "order_item_id": (
                        f"OI{row['order_id'][3:]}{j:02d}"
                    ),
                    "order_id": row["order_id"],
                    "product_id": _rng.choice(product_ids),
                    "quantity": qty,
                    "unit_price": unit,
                    "original_price": orig,
                    "discount_amount": disc,
                    "item_amount": item_amt,
                })
        return pd.DataFrame(records)

    def _gen_od_payment(
        self, orders: pd.DataFrame
    ) -> pd.DataFrame:
        """Payments -- paid/shipped/delivered/refunded orders get paid."""
        paid_mask = orders["order_status"].isin(
            ["paid", "shipped", "delivered", "refunded"]
        )
        paid_orders = orders.loc[paid_mask]
        methods = ["alipay", "wechat", "card"]
        pay_statuses = ["success", "failed"]
        records: list[dict[str, Any]] = []
        for _, row in paid_orders.iterrows():
            ts = row["order_time"] + timedelta(
                seconds=int(_rng.uniform(10, 1800))
            )
            records.append({
                "payment_id": (
                    f"PAY{ts.strftime('%Y%m%d%H%M%S')}"
                    f"{_rng.integers(1000, 9999)}"
                ),
                "order_id": row["order_id"],
                "user_id": row["user_id"],
                "payment_amount": row["actual_amount"],
                "payment_method": _rng.choice(methods),
                "payment_status": _rng.choice(
                    pay_statuses, p=[0.95, 0.05]
                ),
                "payment_time": ts,
            })
        return pd.DataFrame(records)

    def _gen_od_refund(
        self,
        payments: pd.DataFrame,
        items: pd.DataFrame,
    ) -> pd.DataFrame:
        """Refunds -- ~15% of paid orders get refunded."""
        paid_ids = payments["order_id"].unique()
        n_refund = max(1, int(len(paid_ids) * 0.15))
        refund_order_ids = _rng.choice(
            paid_ids, size=n_refund, replace=False
        )
        refund_statuses = ["pending", "approved", "rejected", "completed"]
        records: list[dict[str, Any]] = []
        for oid in refund_order_ids:
            order_items = items.loc[items["order_id"] == oid]
            if order_items.empty:
                continue
            chosen = order_items.sample(
                n=1, random_state=_rng.integers(0, 2**31)
            ).iloc[0]
            pay_row = payments.loc[
                payments["order_id"] == oid
            ].iloc[0]
            refund_amt = round(
                float(chosen["item_amount"] * _rng.uniform(0.3, 1.0)), 2
            )
            apply_ts = pay_row["payment_time"] + timedelta(
                days=int(_rng.integers(1, 15))
            )
            complete_ts = (
                apply_ts + timedelta(days=int(_rng.integers(1, 7)))
                if _rng.random() < 0.7
                else None
            )
            records.append({
                "refund_id": (
                    f"RFD{apply_ts.strftime('%Y%m%d%H%M%S')}"
                    f"{_rng.integers(1000, 9999)}"
                ),
                "order_id": oid,
                "order_item_id": chosen["order_item_id"],
                "user_id": pay_row["user_id"],
                "refund_amount": refund_amt,
                "refund_reason": _rng.choice(_REFUND_REASONS),
                "refund_status": _rng.choice(
                    refund_statuses, p=[0.10, 0.20, 0.10, 0.60]
                ),
                "apply_time": apply_ts,
                "complete_time": (
                    pd.NaT if complete_ts is None else complete_ts
                ),
            })
        return pd.DataFrame(records)

    def _gen_od_logistics(
        self, orders: pd.DataFrame
    ) -> pd.DataFrame:
        """Logistics events for shipped/delivered orders."""
        shipped_mask = orders["order_status"].isin(
            ["shipped", "delivered"]
        )
        shipped = orders.loc[shipped_mask]
        nodes = ["shipped", "in_transit", "delivered"]
        records: list[dict[str, Any]] = []
        for _, row in shipped.iterrows():
            c_idx = _rng.integers(0, len(_CARRIERS))
            tracking = (
                f"{_CARRIER_CODES[c_idx]}"
                f"{_rng.integers(100000000000, 999999999999)}"
            )
            base_ts = row["order_time"] + timedelta(
                hours=int(_rng.integers(1, 48))
            )
            for j, node in enumerate(nodes):
                node_ts = base_ts + timedelta(
                    hours=int(j * _rng.integers(6, 36))
                )
                records.append({
                    "logistics_id": (
                        f"LOG{node_ts.strftime('%Y%m%d%H%M%S')}"
                        f"{_rng.integers(1000, 9999)}"
                    ),
                    "order_id": row["order_id"],
                    "user_id": row["user_id"],
                    "logistics_node": node,
                    "logistics_status": (
                        "completed" if node == "delivered"
                        else "in_progress"
                    ),
                    "carrier": _CARRIERS[c_idx],
                    "tracking_no": tracking,
                    "node_time": node_ts,
                })
        return pd.DataFrame(records)

    # ------------------------------------------------------------------
    #  main entry
    # ------------------------------------------------------------------

    def generate_all(self) -> dict[str, pd.DataFrame]:
        """Generate all tables and write Parquet files to DATA_DIR.

        Returns a dict mapping table_name -> DataFrame.
        """
        print("=" * 60)
        print("  E-Commerce Data Generator")
        print("=" * 60)

        tables: dict[str, pd.DataFrame] = {}

        # ---- dimensions (no dependencies) ----
        print("\n[1/10] Generating dim_date ...")
        tables["dim_date"] = self._gen_dim_date()

        print("[2/10] Generating dim_region ...")
        tables["dim_region"] = self._gen_dim_region()

        region_ids = tables["dim_region"]["region_id"].values

        print("[3/10] Generating dim_user (500 users) ...")
        tables["dim_user"] = self._gen_dim_user(
            n=500, region_ids=region_ids
        )

        print("[4/10] Generating dim_product (200 products) ...")
        tables["dim_product"] = self._gen_dim_product(n=200)

        print("[5/10] Generating dim_store (20 stores) ...")
        tables["dim_store"] = self._gen_dim_store(
            n=20, region_ids=region_ids
        )

        print("[6/10] Generating dim_channel ...")
        tables["dim_channel"] = self._gen_dim_channel()

        user_ids = tables["dim_user"]["user_id"].values
        store_ids = tables["dim_store"]["store_id"].values
        channel_ids = tables["dim_channel"]["channel_id"].values
        product_ids = tables["dim_product"]["product_id"].values

        # ---- fact source tables ----
        print("[7/10] Generating od_order (3,000 orders) ...")
        tables["od_order"] = self._gen_od_order(
            3000, user_ids, store_ids, channel_ids
        )

        print("[8/10] Generating od_order_item ...")
        tables["od_order_item"] = self._gen_od_order_item(
            tables["od_order"], product_ids
        )

        print("[9/10] Generating od_payment ...")
        tables["od_payment"] = self._gen_od_payment(
            tables["od_order"]
        )

        print("[10/10] Generating od_refund & od_logistics ...")
        tables["od_refund"] = self._gen_od_refund(
            tables["od_payment"], tables["od_order_item"]
        )
        tables["od_logistics"] = self._gen_od_logistics(
            tables["od_order"]
        )

        # ---- write parquet ----
        print(f"\nWriting Parquet files to {DATA_DIR} ...")
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        for name, df in tables.items():
            path = DATA_DIR / f"{name}.parquet"
            df.to_parquet(path, index=False, engine="pyarrow")
            print(f"  {name:20s} -> {path}  ({len(df):,d} rows)")

        print("\nDone. All tables generated.\n")
        return tables


# ---------------------------------------------------------------------------
#  quick CLI entry (python -m data_generator.business_data)
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    gen = BusinessDataGenerator()
    gen.generate_all()
