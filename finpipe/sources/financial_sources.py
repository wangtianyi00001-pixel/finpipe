"""财务披露数据源契约与合成源。

PIT 的关键前提：每次披露（含追溯调整）都是一条独立记录，绝不 UPDATE 覆盖。
真实接入（巨潮 PDF / XBRL）的落地步骤写在 CninfoXbrlSource 的文档字符串里。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Protocol

from ..config import Config


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _d(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


@dataclass
class Disclosure:
    """一次披露中的一条科目。

    report_period 是「报告期」（如 2023Q4），disclose_date 是「市场第一次
    能看到这个数字的日子」。PIT 按后者过滤，与前者无关——这是整个设计的锚点。
    """

    symbol: str
    report_period: str
    disclose_date: date
    statement_type: str          # annual / semi / q1 / q3
    item: str                    # net_profit / revenue / total_assets / equity ...
    value: float
    note: str = ""               # 首版 / 修正原因，仅审计用


class FinancialSource(Protocol):
    name: str

    def fetch_disclosures(self) -> list[Disclosure]: ...


class DemoFinancialSource:
    """合成披露源：无网络，含追溯调整、退市股财报、无修正基线。"""

    name = "demo_financial"

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()

    def fetch_disclosures(self) -> list[Disclosure]:
        data = self.cfg.load_yaml(self.cfg.financial_file)
        return [
            Disclosure(
                symbol=r["symbol"],
                report_period=r["report_period"],
                disclose_date=_d(r["disclose_date"]),
                statement_type=r.get("statement_type", "annual"),
                item=r["item"],
                value=float(r["value"]),
                note=r.get("note", ""),
            )
            for r in (data.get("disclosures") or [])
        ]

    def expected_versions(self) -> dict[str, int]:
        data = self.cfg.load_yaml(self.cfg.financial_file)
        return {str(k): int(v) for k, v in (data.get("expected_versions") or {}).items()}


def _cninfo_factory(cfg: Config):
    """延迟导入：cninfo.py 依赖本文件的 Disclosure，避免循环导入。"""
    from .cninfo import CninfoXbrlSource
    return CninfoXbrlSource(cfg)


# 巨潮真实源已在 v0.9 落盘（finpipe/sources/cninfo.py）。接入指南 §5
# 从 📐 改为 ✅；这里用工厂函数挂进分派，避免模块级循环导入。
CninfoXbrlSource = None  # 兼容旧名；实际类请用 from finpipe.sources.cninfo import

REGISTRY: dict[str, object] = {
    "demo_financial": DemoFinancialSource,
    "cninfo_xbrl": _cninfo_factory,
}


def get_financial_source(name: str, cfg: Config | None = None) -> FinancialSource:
    if name not in REGISTRY:
        raise KeyError(f"未知财务源 {name}，可选: {', '.join(REGISTRY)}")
    entry = REGISTRY[name]
    return entry(cfg or Config())
