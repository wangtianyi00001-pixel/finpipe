"""回测引擎：前视偏差物理防线、三策略跑通、订单/成交落盘。"""
from __future__ import annotations

import pytest

from finpipe.backtest import BacktestConfig, BacktestEngine, BacktestQuery


def test_zero_delay_without_lookahead_is_rejected(seeded):
    """delay=0 没有显式 allow_lookahead 时必须直接 ValueError，不能只是警告。"""
    with pytest.raises(ValueError):
        BacktestConfig.load(seeded, execution_delay=0)


def test_equal_weight_backtest_produces_orders_and_performance(seeded):
    conf = BacktestConfig.load(seeded)
    r = BacktestEngine(seeded).run("equal_weight", "2024-01-02", "2024-01-31", conf=conf)
    assert r.report.errors == 0
    assert len(r.orders) > 0
    assert len(r.fills) > 0
    assert r.performance.total_return is not None


def test_backtest_persists_and_is_queryable(seeded):
    conf = BacktestConfig.load(seeded)
    r = BacktestEngine(seeded).run("momentum_topn", "2024-01-02", "2024-01-31", conf=conf)
    q = BacktestQuery(seeded)
    rows = q._q("SELECT * FROM gold_backtest_performance WHERE run_id = ?", [r.run_id])
    assert rows and rows[0]["run_id"] == r.run_id
    equity = q.equity(r.run_id)
    assert equity


def test_walkforward_does_not_leak_between_train_and_test(seeded):
    from finpipe.backtest import WalkForwardRunner

    conf = BacktestConfig.load(seeded, train_days=10, test_days=5)
    out = WalkForwardRunner(seeded).run("momentum_topn", "2024-01-02", "2024-01-31", conf=conf)
    assert out.folds
    # 每个 fold 的 test 段必须晚于 train 段（样本外）
    for fold in out.folds:
        assert fold["test_start"] > fold["train_end"]
        assert fold["fold"] >= 1
