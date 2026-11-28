"""Data generation module for the e-commerce offline data warehouse.

Exports:
    BusinessDataGenerator -- dimension and fact tables as Parquet
    BehaviorLogGenerator  -- user behavior logs as JSONL
    CDCSimulator          -- CDC incremental batch simulation
"""

from data_generator.business_data import BusinessDataGenerator
from data_generator.behavior_logs import BehaviorLogGenerator
from data_generator.cdc_simulator import CDCSimulator

__all__ = ["BusinessDataGenerator", "BehaviorLogGenerator", "CDCSimulator"]
