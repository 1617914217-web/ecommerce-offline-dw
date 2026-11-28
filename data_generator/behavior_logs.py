"""Behavior log generator -- user clickstream / event logs as JSONL.

Produces 20 000 synthetic log entries in DATA_DIR / behavior_logs.jsonl.
Each line is a JSON object with fields suitable for log-collection pipelines.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta

import numpy as np
from faker import Faker

from config import DATA_DIR

_fake = Faker("zh_CN")
_rng = np.random.default_rng(42)

_EVENT_TYPES: list[str] = [
    "page_view", "product_view", "add_cart", "search", "order_confirm",
]

_DEVICES: list[str] = ["ios", "android", "web"]

_PAGES: list[str] = [
    "/home",
    "/category/\u624b\u673a\u6570\u7801",
    "/category/\u7535\u8111\u529e\u516c",
    "/category/\u670d\u9970\u978b\u5305",
    "/category/\u98df\u54c1\u751f\u9c9c",
    "/product/detail",
    "/cart",
    "/order/confirm",
    "/user/center",
    "/search",
]

_REFERRERS: list[str] = [
    "direct",
    "https://www.baidu.com",
    "https://m.weibo.cn",
    "https://www.douyin.com",
    "https://www.xiaohongshu.com",
    "https://m.jd.com",
]


class BehaviorLogGenerator:
    """Generate synthetic user behaviour logs and write them as JSONL.

    Usage::

        gen = BehaviorLogGenerator(user_ids=["U00001", ...])
        path = gen.generate()
    """

    def __init__(
        self,
        user_ids: list[str] | None = None,
        n_logs: int = 20_000,
    ) -> None:
        self._user_ids = user_ids or [
            f"U{i:05d}" for i in range(1, 501)
        ]
        self._n_logs = n_logs

    def generate(self) -> str:
        """Generate logs and return the output file path."""
        print(f"Generating {self._n_logs:,d} behavior log entries ...")

        start = datetime(2024, 1, 1)
        end = datetime(2025, 11, 28, 23, 59, 59)
        delta_secs = (end - start).total_seconds()

        out_path = DATA_DIR / "behavior_logs.jsonl"
        DATA_DIR.mkdir(parents=True, exist_ok=True)

        with open(out_path, "w", encoding="utf-8") as fh:
            for i in range(self._n_logs):
                event_ts = start + timedelta(
                    seconds=float(_rng.uniform(0, delta_secs))
                )
                event_type = _rng.choice(_EVENT_TYPES)
                product_id = (
                    f"P{int(_rng.integers(1, 201)):06d}"
                    if event_type in ("product_view", "add_cart")
                    else None
                )
                log_entry = {
                    "log_id": f"LOG{i:08d}",
                    "user_id": _rng.choice(self._user_ids),
                    "event_type": event_type,
                    "product_id": product_id,
                    "session_id": f"SES{_rng.integers(100000, 999999)}",
                    "page": _rng.choice(_PAGES),
                    "referrer": _rng.choice(_REFERRERS),
                    "duration_ms": int(_rng.integers(100, 120_000)),
                    "event_time": event_ts.isoformat(),
                    "device": _rng.choice(_DEVICES),
                    "ip": _fake.ipv4(),
                }
                fh.write(
                    json.dumps(log_entry, ensure_ascii=False) + "\n"
                )

                if (i + 1) % 5_000 == 0:
                    print(f"  ... {i + 1:,d} logs written")

        print(
            f"Behavior logs saved -> {out_path}"
            f"  ({self._n_logs:,d} lines)"
        )
        return str(out_path)


if __name__ == "__main__":
    gen = BehaviorLogGenerator()
    gen.generate()
