"""端到端（离线）：demo 源跑通 L0→L1，PIT 物化后按 as_of 取值。"""
from __future__ import annotations

from datetime import date

from finpipe.financial_pit import PITComputer, PITFinancialQuery
from finpipe.pipeline import DailyPipeline
from finpipe.store import Catalog


def test_demo_pipeline_writes_raw_and_bronze(cfg):
    r = DailyPipeline(cfg, "demo").run(["600519.SH"], "2024-01-02", "2024-01-31")
    assert r.rows > 0
    assert r.report.errors == 0
    assert r.raw_files and r.bronze_files
    rows = Catalog(cfg).query("SELECT symbol, close FROM bronze_daily WHERE symbol = '600519.SH'")
    assert len(rows) == r.rows
    assert all(row["close"] > 0 for row in rows)


def test_pit_materialization_and_as_of_lookup(cfg):
    PITComputer(cfg).run(end="2025-12-31")
    q = PITFinancialQuery(cfg)
    # demo 数据：2023Q4 net_profit 三版 747 / 735 / 730，最早披露 2024-04-15
    v = q.pit_value("600519.SH", "net_profit", date(2024, 6, 30))
    assert v == 747.0
    # 披露前不能偷看
    assert q.pit_value("600519.SH", "net_profit", date(2024, 4, 14)) is None
    # 覆盖式（错误）口径会拿到最新值，说明 PIT 真的按披露日过滤
    naive = q.naive_latest("600519.SH", "net_profit", "2023Q4")
    assert naive != v
