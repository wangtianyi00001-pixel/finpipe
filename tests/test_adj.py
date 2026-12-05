"""复权层：事件因子、累积因子、空输入与越界事件的防御。"""
from __future__ import annotations

from datetime import date

from finpipe.adj_factor import AdjFactorComputer
from finpipe.sources.corporate_actions import CorporateAction


def _bars(n=3, base=100.0):
    return [
        {
            "symbol": "600519.SH",
            "trade_date": date(2024, 1, 2 + i),
            "open": base + i,
            "high": base + i + 1,
            "low": base + i - 1,
            "close": base + i,
            "volume": 1000.0,
            "amount": 100_000.0,
        }
        for i in range(n)
    ]


def test_empty_bars_returns_empty_result(cfg):
    r = AdjFactorComputer(cfg).compute("600519.SH", [], [])
    assert r.n_events == 0
    assert r.gold_rows == []
    assert r.cum_latest == 1.0


def test_single_cash_dividend_produces_factor(cfg):
    bars = _bars(3)
    action = CorporateAction(symbol="600519.SH", ex_date=bars[1]["trade_date"], cash_div=10.0)
    r = AdjFactorComputer(cfg).compute("600519.SH", bars, [action])
    assert len(r.gold_rows) == 3
    assert r.n_events == 1
    assert r.cum_latest != 1.0
    assert r.report.errors == 0
    # gold 层只放 *_bwd 列；除息日后后复权价应被抬高
    assert "close_bwd" in r.gold_rows[-1]
    assert r.gold_rows[-1]["close_bwd"] > bars[-1]["close"]


def test_event_after_last_bar_is_noted_but_harmless(cfg):
    bars = _bars(2)
    action = CorporateAction(symbol="600519.SH", ex_date=date(2024, 12, 31), cash_div=5.0)
    r = AdjFactorComputer(cfg).compute("600519.SH", bars, [action])
    assert r.gold_rows  # 仍然算得出价格
    assert any("事件" in n.detail or "末日" in n.detail for n in r.notes)


def test_gold_rows_only_carry_bwd_price_columns(cfg):
    bars = _bars(3)
    action = CorporateAction(symbol="600519.SH", ex_date=bars[1]["trade_date"], cash_div=10.0)
    r = AdjFactorComputer(cfg).compute("600519.SH", bars, [action])
    price_cols = [k for k in r.gold_rows[0] if k in ("open", "high", "low", "close")]
    assert price_cols == []          # 不允许原始价混进 gold
    assert "close_bwd" in r.gold_rows[0]
