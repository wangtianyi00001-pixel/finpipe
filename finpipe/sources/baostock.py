"""Baostock 备源适配器。

定位：akshare 上游改版或被限流时的降级源。免注册、只有历史、没有实时。
更新节奏（上游固定）：日K 17:30 / 复权因子 18:00 / 分钟K 20:00。

契约与 akshare 一致：返回未复权原始价，成交量单位「股」
（normalize 层 SOURCE_VOLUME_SCALE['baostock']=1.0，不再乘 100）。
"""

from __future__ import annotations

import atexit
from datetime import datetime, timezone

from .base import RawBatch

# 不复权（复权留给 L2/L3 派生），和 akshare 适配器保持同一口径
_ADJUST_FLAG = "3"
_FIELDS = "date,code,open,high,low,close,volume,amount,tradestatus"


def to_bs_code(symbol: str) -> str:
    """600519.SH → sh.600519；000001.SZ → sz.000001；830799.BJ → bj.830799。"""
    code, _, market = symbol.partition(".")
    prefix = {"SH": "sh", "SZ": "sz", "BJ": "bj"}.get(market.upper(), "sh")
    return f"{prefix}.{code}"


class BaoStockSource:
    name = "baostock"

    def __init__(self):
        try:
            import baostock as bs
        except ImportError as e:
            raise RuntimeError(
                "未安装 baostock，请执行: pip install 'baostock>=0.8'；"
                "或改用 --source akshare / --source demo"
            ) from e
        self.bs = bs
        self._logged_in = False
        atexit.register(self._logout)

    # ─── 会话 ────────────────────────────────────────────────

    def _login(self) -> None:
        if self._logged_in:
            return
        res = self.bs.login()
        if getattr(res, "error_code", "1") != "0":
            raise RuntimeError(f"baostock 登录失败: {getattr(res, 'error_msg', '未知错误')}")
        self._logged_in = True

    def _logout(self) -> None:
        if not self._logged_in:
            return
        try:
            self.bs.logout()
        except Exception:  # noqa: BLE001
            pass
        finally:
            self._logged_in = False

    # ─── 拉取 ────────────────────────────────────────────────

    def fetch_daily(self, symbol: str, start: str, end: str) -> RawBatch:
        self._login()
        rs = self.bs.query_history_k_data_plus(
            to_bs_code(symbol), _FIELDS,
            start_date=start, end_date=end,
            frequency="d", adjustflag=_ADJUST_FLAG,
        )
        if getattr(rs, "error_code", "1") != "0":
            raise RuntimeError(f"baostock 查询失败: {getattr(rs, 'error_msg', '未知错误')}")

        payload: list[dict] = []
        while rs.next():
            payload.append(dict(zip(rs.fields, rs.get_row_data())))

        # 停牌日（tradestatus=0）价格为空：不进 L1，但 raw 仍原样保留
        rows = [
            r for r in payload
            if r.get("tradestatus", "1") == "1" and r.get("close")
        ]
        return RawBatch(
            payload=payload,
            rows=rows,
            fetched_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            data_version=f"baostock-{getattr(self.bs, '__version__', 'unknown')}",
            source=self.name,
        )
