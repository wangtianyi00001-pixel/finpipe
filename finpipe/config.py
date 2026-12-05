"""全局路径与配置加载。所有落盘位置集中在这里，方便用户改到 NAS / 移动硬盘。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = ROOT / "configs"


@dataclass
class Config:
    root: Path = field(default_factory=lambda: Path(os.environ.get("FINPIPE_HOME", ROOT / "data")))
    sources_file: Path = CONFIG_DIR / "sources.yaml"
    alias_file: Path = CONFIG_DIR / "field_alias.yaml"
    actions_file: Path = CONFIG_DIR / "demo_actions.yaml"
    calendar_file: Path = CONFIG_DIR / "trade_calendar.yaml"
    universe_file: Path = CONFIG_DIR / "demo_universe.yaml"
    financial_file: Path = CONFIG_DIR / "demo_financial.yaml"
    coverage_file: Path = CONFIG_DIR / "coverage_thresholds.yaml"
    backtest_file: Path = CONFIG_DIR / "backtest.yaml"
    schedule_file: Path = CONFIG_DIR / "schedule.yaml"
    paper_file: Path = CONFIG_DIR / "paper.yaml"
    cninfo_file: Path = CONFIG_DIR / "cninfo.yaml"
    item_alias_file: Path = CONFIG_DIR / "financial_item_alias.yaml"

    @property
    def raw(self) -> Path:
        return self.root / "raw"

    @property
    def bronze(self) -> Path:
        return self.root / "bronze"

    @property
    def silver(self) -> Path:
        return self.root / "silver"

    @property
    def gold(self) -> Path:
        return self.root / "gold"

    @property
    def meta(self) -> Path:
        return self.root / "meta"

    def layer(self, name: str) -> Path:
        return {"raw": self.raw, "bronze": self.bronze,
                "silver": self.silver, "gold": self.gold}[name]

    def init_dirs(self) -> None:
        for p in (self.raw, self.bronze, self.silver, self.gold, self.meta):
            p.mkdir(parents=True, exist_ok=True)

    def load_yaml(self, path: Path) -> dict:
        with path.open("r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}


CFG = Config()
