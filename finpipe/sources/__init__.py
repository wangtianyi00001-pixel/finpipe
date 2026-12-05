"""数据源注册中心：新增源在这里挂一行即可。"""

from __future__ import annotations

from .akshare import AkShareSource
from .baostock import BaoStockSource
from .base import RawBatch, Source
from .demo import DemoSource
from .tushare import TuShareSource

REGISTRY: dict[str, type] = {
    "demo": DemoSource,
    "akshare": AkShareSource,
    "baostock": BaoStockSource,
    "tushare": TuShareSource,
}


def get_source(name: str):
    if name not in REGISTRY:
        raise ValueError(f"未知数据源 {name!r}，可选: {list(REGISTRY)}")
    return REGISTRY[name]()

__all__ = ["REGISTRY", "get_source", "Source", "RawBatch"]
