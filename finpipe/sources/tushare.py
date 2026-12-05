"""Tushare 校验/补数源存根。

合规约束（写死在代码里，别删）：
- token 只从环境变量 TUSHARE_TOKEN 读，用户自带
- 只做本地缓存，禁止二次分发
- 积分墙：约 200 次/分钟，分钟线另计费
"""

from __future__ import annotations

import os

from .base import RawBatch


class TuShareSource:
    name = "tushare"

    def __init__(self):
        self.token = os.environ.get("TUSHARE_TOKEN")
        if not self.token:
            raise RuntimeError("请设置环境变量 TUSHARE_TOKEN（用户自带，不内置）")

    def fetch_daily(self, symbol: str, start: str, end: str) -> RawBatch:
        raise NotImplementedError(
            "v0.2 接入：pro.daily(ts_code=..., start_date=..., end_date=...)"
            "；仅用于跨源校验与缺口补数，结果只落本地缓存"
        )
