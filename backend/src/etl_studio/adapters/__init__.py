"""Target adapters: one per kind of database the app can build pipelines on."""

from etl_studio.adapters.base import (
    ColumnInfo,
    ConnectionCheck,
    TableInfo,
    TableRef,
    TargetAdapter,
)
from etl_studio.adapters.registry import build_adapter

__all__ = [
    "ColumnInfo",
    "ConnectionCheck",
    "TableInfo",
    "TableRef",
    "TargetAdapter",
    "build_adapter",
]
