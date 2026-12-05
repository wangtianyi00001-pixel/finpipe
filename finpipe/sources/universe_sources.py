"""Universe 数据源契约与合成源。

与除权事件不同，退市股名单**无法从行情反推**——退市后上游直接不再返回，
缺失本身不携带「何时退市、为何退市」的信息。因此这里只提供公告/配置级的
事件源，不提供「反推源」；接入真实数据时挂一条新源进 REGISTRY 即可。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Protocol

from ..config import Config


@dataclass
class InstrumentRecord:
    symbol: str
    name: str
    market: str
    industry: str
    list_date: date
    delist_date: date | None = None
    delist_reason: str = ""


@dataclass
class LifecycleEvent:
    symbol: str
    event_type: str
    event_date: date
    detail: str = ""


@dataclass
class IndexConstituent:
    index_code: str
    symbol: str
    effective_date: date
    expiry_date: date | None = None
    weight: float = 0.0
    adjust_reason: str = ""


class UniverseSource(Protocol):
    name: str

    def fetch_instruments(self) -> list[InstrumentRecord]: ...
    def fetch_events(self) -> list[LifecycleEvent]: ...
    def fetch_constituents(self) -> list[IndexConstituent]: ...


def _d(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


class DemoUniverseSource:
    """合成 Universe 源：无网络，含退市股 / ST 股 / 指数成分调整。"""

    name = "demo_universe"

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()

    def _load(self) -> dict:
        return self.cfg.load_yaml(self.cfg.universe_file)

    def fetch_instruments(self) -> list[InstrumentRecord]:
        return [
            InstrumentRecord(
                symbol=r["symbol"], name=r.get("name", ""),
                market=r.get("market", ""), industry=r.get("industry", ""),
                list_date=_d(r["list_date"]),
                delist_date=_d(r["delist_date"]) if r.get("delist_date") else None,
                delist_reason=r.get("delist_reason", ""),
            )
            for r in self._load().get("instruments", [])
        ]

    def fetch_events(self) -> list[LifecycleEvent]:
        return [
            LifecycleEvent(
                symbol=r["symbol"], event_type=r["event_type"],
                event_date=_d(r["event_date"]), detail=r.get("detail", ""),
            )
            for r in self._load().get("events", [])
        ]

    def fetch_constituents(self) -> list[IndexConstituent]:
        return [
            IndexConstituent(
                index_code=r["index_code"], symbol=r["symbol"],
                effective_date=_d(r["effective_date"]),
                expiry_date=_d(r["expiry_date"]) if r.get("expiry_date") else None,
                weight=float(r.get("weight", 0.0)),
                adjust_reason=r.get("adjust_reason", ""),
            )
            for r in self._load().get("index_constituents", [])
        ]


REGISTRY: dict[str, type] = {"demo_universe": DemoUniverseSource}


def get_universe_source(name: str, cfg: Config | None = None):
    if name not in REGISTRY:
        raise ValueError(
            f"未知 Universe 源 {name!r}，可选: {list(REGISTRY)}。"
            "真实数据请实现 UniverseSource 后挂进 REGISTRY"
        )
    return REGISTRY[name](cfg) if name == "demo_universe" else REGISTRY[name]()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


__all__ = [
    "InstrumentRecord", "LifecycleEvent", "IndexConstituent", "UniverseSource",
    "DemoUniverseSource", "REGISTRY", "get_universe_source", "_now",
]
