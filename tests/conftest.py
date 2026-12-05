"""pytest 公共夹具：把项目加进 path，并把数据根指到临时目录。"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from finpipe.config import Config  # noqa: E402


@pytest.fixture()
def cfg(tmp_path: Path) -> Config:
    """每个用例独立的数据根，绝不碰仓库里的 data/。"""
    c = Config(root=tmp_path / "data")
    c.init_dirs()
    return c


@pytest.fixture(scope="session")
def seeded(tmp_path_factory):
    """一个 session 级的小数仓：demo 行情 + 复权 + universe + PIT。

    回测/调度/模拟盘都依赖这套派生层，建一次给所有用例复用。
    """
    from finpipe.adj_factor import AdjFactorComputer
    from finpipe.financial_pit import PITComputer
    from finpipe.pipeline import DailyPipeline
    from finpipe.universe import UniverseComputer

    root = tmp_path_factory.mktemp("seeded") / "data"
    c = Config(root=root)
    c.init_dirs()
    symbols = ["600519.SH", "000001.SZ"]
    DailyPipeline(c, "demo").run(symbols, "2024-01-02", "2024-01-31")
    AdjFactorComputer(c).run(symbols, "2024-01-02", "2024-01-31")
    UniverseComputer(c).run("2024-01-02", "2024-01-31")
    PITComputer(c).run(end="2025-12-31")
    return c
