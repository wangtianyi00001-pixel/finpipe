"""数据源抽象契约。任何新源只需实现 fetch_daily，其余四层不动。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol


@dataclass
class RawBatch:
    """一次拉取的结果。

    payload: 原始响应，原样进 L0，永不修改（上游改版时可重放）
    rows:    已归一的标准字段，进 L1
    """

    payload: list[dict] = field(default_factory=list)
    rows: list[dict] = field(default_factory=list)
    fetched_at: str = ""
    data_version: str = ""
    source: str = ""


class Source(Protocol):
    name: str

    def fetch_daily(self, symbol: str, start: str, end: str) -> RawBatch:
        """拉取单票日线。start/end 为 YYYY-MM-DD。"""
        ...
