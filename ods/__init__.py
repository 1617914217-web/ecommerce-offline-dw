"""ODS layer: Operational Data Store.

Retains source data shape; adds ingest_time, source, batch_id, op_type, dt.
No business meaning transformation happens here.
"""
from .loader import ODSLoader

__all__ = ["ODSLoader"]
