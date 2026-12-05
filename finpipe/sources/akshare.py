"""AKShare 主源适配器。lazy import：未安装 akshare 时其余功能仍可用。

两个真实后端：
  - 东方财富（stock_zh_a_hist_em，1.20.46 起由 stock_zh_a_hist 更名）：字段是中文列名，
    成交量单位「手」，normalize 层按 SOURCE_VOLUME_SCALE['akshare']=100 换算成股。
  - 腾讯（stock_zh_a_hist_tx）：备用。东财 push2 对本机 IP 限流很凶（几分钟到几十分钟），
    限流期间直接走腾讯，避免整条链路卡死。腾讯成交量是「股」，所以返回前先 /100 成「手」，
    保持和主源同一契约。

限流状态记在模块里：命中一次就 5 分钟内不再碰东财，直接走备用源。
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

from .base import RawBatch

# 东财限流窗口：命中后这段时间内直接走备用源，别把限流时间越拖越长
_BAN_SECONDS = 300
_banned_until = 0.0


def _tx_symbol(symbol: str) -> str:
    code, _, market = symbol.partition(".")
    prefix = {"SH": "sh", "SZ": "sz", "BJ": "bj"}.get(market.upper(), "sh")
    return f"{prefix}{code}"


class AkShareSource:
    name = "akshare"

    def __init__(self):
        try:
            import akshare as ak  # noqa: F401
        except ImportError as e:
            raise RuntimeError(
                "未安装 akshare，请执行: pip install -e '.[sources]'；"
                "或改用 --source demo 离线跑通骨架"
            ) from e
        self.ak = ak

    def _hist(self):
        """akshare 1.20.46 起 stock_zh_a_hist 更名为 stock_zh_a_hist_em；两个都试，避免被版本锁死。"""
        fn = getattr(self.ak, "stock_zh_a_hist_em", None) or getattr(self.ak, "stock_zh_a_hist", None)
        if fn is None:
            raise RuntimeError(
                "当前 akshare 版本既没有 stock_zh_a_hist_em 也没有 stock_zh_a_hist；"
                "用 ak.interface_info('stock_zh_a_hist_em') 查新名字后更新适配器"
            )
        return fn

    def _fetch_em(self, code: str, start: str, end: str):
        df = self._hist()(
            symbol=code, period="daily",
            start_date=start.replace("-", ""), end_date=end.replace("-", ""),
            adjust="",  # 关键：拉未复权原始价，复权留给 L2/L3 派生
        )
        return df, "em"

    def _fetch_tx(self, symbol: str, start: str, end: str):
        df = self.ak.stock_zh_a_hist_tx(
            symbol=_tx_symbol(symbol),
            start_date=start.replace("-", ""), end_date=end.replace("-", ""),
            adjust="",
        )
        # 腾讯成交量单位是「股」；主源契约是「手」，这里先换算，避免 normalize 再乘 100
        if "volume" in df.columns:
            df = df.copy()
            df["volume"] = df["volume"] / 100.0
        return df, "tx"

    def fetch_daily(self, symbol: str, start: str, end: str) -> RawBatch:
        global _banned_until
        code = symbol.split(".")[0]
        backend = "em"
        if time.monotonic() >= _banned_until:
            try:
                df, backend = self._fetch_em(code, start, end)
            except Exception as em_error:  # noqa: BLE001
                # 东财限流/改版都走备用源；把原因留在 data_version 里，别静默
                _banned_until = time.monotonic() + _BAN_SECONDS
                df, backend = self._fetch_tx(symbol, start, end)
                backend = f"tx(em失败:{type(em_error).__name__})"
        else:
            df, backend = self._fetch_tx(symbol, start, end)

        payload = df.to_dict(orient="records")
        # 腾讯/东财的行里不一定带代码列；补一个 code（别名到 symbol），
        # 否则 normalize_rows 会因为缺 symbol 静默跳过全部行
        for r in payload:
            r.setdefault("code", symbol)
        rows = [dict(r) for r in payload]
        return RawBatch(
            payload=payload,
            rows=rows,
            fetched_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            data_version=f"akshare-{getattr(self.ak, '__version__', 'unknown')}[{backend}]",
            source=self.name,
        )
