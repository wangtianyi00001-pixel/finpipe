"""合成数据源：无网络、无第三方依赖即可跑通 L0→L1→复权→Universe 全链路。

两个真实性模拟：
- configs/demo_actions.yaml 配的除权日，按标准除权比例让未复权价真实跳价，
  因此复权后价格应恢复连续——验证复权因子算得对不对。
- configs/demo_universe.yaml 配的退市日，之后不再生成行情——模拟上游退市后
  返回空，同时让 coverage_ledger 能区分「缺失」与「本就不该存在」。
"""

from __future__ import annotations

import random
from datetime import date, datetime, timedelta, timezone

from ..config import Config
from .base import RawBatch
from .corporate_actions import action_ratio, load_action_config


class DemoSource:
    name = "demo"

    def __init__(self, seed: int = 42, cfg: Config | None = None):
        self.seed = seed
        self.cfg = cfg or Config()

    def _delist_date(self, symbol: str) -> date | None:
        """读 Universe 配置拿退市日；配置缺失时返回 None（不影响离线跑通）。"""
        try:
            data = self.cfg.load_yaml(self.cfg.universe_file)
            for i in data.get("instruments", []):
                if i["symbol"] == symbol and i.get("delist_date"):
                    v = i["delist_date"]
                    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])
        except (OSError, KeyError, ValueError):
            pass
        return None

    def fetch_daily(self, symbol: str, start: str, end: str) -> RawBatch:
        rng = random.Random(self.seed + sum(map(ord, symbol)))
        d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
        base = 100.0 + rng.random() * 50
        delist = self._delist_date(symbol)
        # 退市前通常伴随下跌：合成数据给一个明确的负漂移，
        # 让「被剔除的往往是表现最差的标的」在演示里可直接观测。
        drift_mu = -0.012 if delist else 0.0004

        actions = {
            date.fromisoformat(str(a["ex_date"])): a
            for a in load_action_config(self.cfg)
            if a["symbol"] == symbol
        }

        rows, payload = [], []
        cur, px = d0, base
        while cur <= d1:
            if delist and cur >= delist:
                break  # 上游退市后不再返回行情
            if cur.weekday() < 5:  # 简化交易日历：跳过周末
                if cur in actions:
                    px = px * action_ratio(actions[cur], px)

                drift = rng.gauss(drift_mu, 0.018)
                close = round(px * (1 + drift), 2)
                op = round(px * (1 + rng.gauss(0, 0.004)), 2)
                hi, lo = max(op, close, px), min(op, close, px)
                high = round(hi * (1 + abs(rng.gauss(0, 0.006))), 2)
                low = round(lo * (1 - abs(rng.gauss(0, 0.006))), 2)
                vol = int(rng.uniform(2e5, 2e6))

                # 模拟上游中文字段名 + 单位漂移，交给 normalize 层处理
                payload.append({
                    "代码": symbol, "日期": cur.isoformat(),
                    "开盘": op, "最高": high, "最低": low, "收盘": close,
                    "成交量(手)": vol / 100, "成交额": vol * close,
                })
                rows.append(dict(payload[-1]))
                px = close
            cur += timedelta(days=1)

        return RawBatch(
            payload=payload,
            rows=rows,
            fetched_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            data_version="demo-2026-12",
            source=self.name,
        )
