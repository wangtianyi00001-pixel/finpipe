"""除权事件契约与数据源。

两条来源，统一喂给 AdjFactorComputer：
- DemoActionSource   读 configs/demo_actions.yaml，走标准除权公式算 r（可审计、可教学）
- AKShareRatioSource 用 AKShare 的未复权/后复权价反推 r（真实可用，不依赖分红接口）

CorporateAction.single_factor 若已给出，引擎跳过公式直接采用。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Protocol

from ..config import Config


@dataclass
class CorporateAction:
    """一次除权除息事件。"""

    symbol: str
    ex_date: date
    event_type: str = "mixed"
    cash_div: float = 0.0
    bonus_ratio: float = 0.0
    right_ratio: float = 0.0
    right_price: float = 0.0
    prev_close: float | None = None      # 不给则引擎用事件前一交易日收盘价
    single_factor: float | None = None   # 直接给 r（反推路径用）
    implied: bool = False                # 是否由复权价反推而非真实公告
    source: str = ""
    data_version: str = ""
    fetched_at: str = ""


class ActionSource(Protocol):
    name: str

    def fetch_actions(self, symbol: str, start: str, end: str) -> list[CorporateAction]:
        ...


def load_action_config(cfg: Config) -> list[dict]:
    """读合成事件配置，DemoSource 与 DemoActionSource 共用。"""
    data = cfg.load_yaml(cfg.actions_file)
    return data.get("events", []) or []


def action_ratio(act: dict, prev_close: float) -> float:
    """标准除权比例 r。

    r = (prev_close - cash_div + right_ratio * right_price)
        / (prev_close * (1 + bonus_ratio + right_ratio))

    F 在除权日乘以 1/r。r < 1 时后复权把除权后的价调回除权前的量级。
    """
    if prev_close <= 0:
        return 1.0
    num = prev_close - float(act.get("cash_div", 0)) \
        + float(act.get("right_ratio", 0)) * float(act.get("right_price", 0))
    den = prev_close * (1 + float(act.get("bonus_ratio", 0))
                        + float(act.get("right_ratio", 0)))
    if den <= 0:
        return 1.0
    r = num / den
    return r if r > 0 else 1.0


class DemoActionSource:
    """合成除权事件源：无网络，供验证与教学。"""

    name = "demo_actions"

    def __init__(self, cfg: Config):
        self.cfg = cfg

    def fetch_actions(self, symbol: str, start: str, end: str) -> list[CorporateAction]:
        d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
        out = []
        for raw in load_action_config(self.cfg):
            ex = date.fromisoformat(str(raw["ex_date"]))
            if raw["symbol"] != symbol or not (d0 <= ex <= d1):
                continue
            out.append(CorporateAction(
                symbol=symbol,
                ex_date=ex,
                event_type=str(raw.get("event_type", "mixed")),
                cash_div=float(raw.get("cash_div", 0)),
                bonus_ratio=float(raw.get("bonus_ratio", 0)),
                right_ratio=float(raw.get("right_ratio", 0)),
                right_price=float(raw.get("right_price", 0)),
                implied=False,
                source=self.name,
                data_version="demo-actions-2026-12",
                fetched_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            ))
        return sorted(out, key=lambda a: a.ex_date)


class AKShareRatioSource:
    """从 AKShare 未复权 / 后复权价反推累积因子（真实源路径）。

    优点：只依赖 stock_zh_a_hist 的 adjust 参数，不需要分红配股接口，
    也不需要自己维护除权公告。缺点：事件是「隐含」的，不是公告级可审计。
    """

    name = "akshare_ratio"

    def fetch_actions(self, symbol: str, start: str, end: str) -> list[CorporateAction]:
        try:
            import akshare as ak
        except ImportError as e:
            raise RuntimeError(
                "未安装 akshare，请执行: pip install -e '.[sources]'；"
                "或改用 --action-source demo_actions 离线跑通复权层"
            ) from e

        code = symbol.split(".")[0]
        kw = dict(symbol=code, period="daily",
                  start_date=start.replace("-", ""), end_date=end.replace("-", ""))
        raw = ak.stock_zh_a_hist(**kw, adjust="")
        hfq = ak.stock_zh_a_hist(**kw, adjust="hfq")

        dcol = _pick(raw.columns, "日期", "date", "trade_date")
        ccol = _pick(raw.columns, "收盘", "收盘价", "close")
        hdcol = _pick(hfq.columns, "日期", "date", "trade_date")
        hccol = _pick(hfq.columns, "收盘", "收盘价", "close")

        raw_map = {str(r[dcol])[:10]: float(r[ccol])
                   for _, r in raw.iterrows() if float(r[ccol]) > 0}
        hfq_map = {str(r[hdcol])[:10]: float(r[hccol])
                   for _, r in hfq.iterrows() if float(r[hccol]) > 0}

        common = sorted(set(raw_map) & set(hfq_map))
        if len(common) < 2:
            return []

        # 相对因子 → 归一化到首日 F=1
        rel = {d: hfq_map[d] / raw_map[d] for d in common}
        base = rel[common[0]] or 1.0
        cum = {d: rel[d] / base for d in common}

        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        out: list[CorporateAction] = []
        for prev_d, d in zip(common, common[1:]):
            f_prev, f_cur = cum[prev_d], cum[d]
            if f_cur <= 0 or abs(f_cur / f_prev - 1) < 1e-6:
                continue
            # F_cur = F_prev / r  ⇒  r = F_prev / F_cur
            out.append(CorporateAction(
                symbol=symbol,
                ex_date=date.fromisoformat(d),
                event_type="ratio_implied",
                single_factor=f_prev / f_cur,
                implied=True,
                source=self.name,
                data_version=f"akshare-{getattr(ak, '__version__', 'unknown')}",
                fetched_at=now,
            ))
        return out


def _pick(columns, *candidates) -> str:
    for c in candidates:
        if c in columns:
            return c
    raise KeyError(f"上游字段不匹配，期望之一 {candidates}，实际 {list(columns)}")


REGISTRY: dict[str, type] = {
    "demo_actions": DemoActionSource,
    "akshare_ratio": AKShareRatioSource,
}


def get_action_source(name: str, cfg: Config | None = None):
    if name not in REGISTRY:
        raise ValueError(f"未知除权事件源 {name!r}，可选: {list(REGISTRY)}")
    if name == "demo_actions":
        return DemoActionSource(cfg or Config())
    return REGISTRY[name]()

__all__ = [
    "CorporateAction", "ActionSource", "DemoActionSource", "AKShareRatioSource",
    "REGISTRY", "get_action_source", "load_action_config", "action_ratio",
]
