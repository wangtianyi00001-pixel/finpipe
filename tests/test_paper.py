"""模拟盘：增量推进、末日重算、历史不可改写、实盘红线。"""
from __future__ import annotations

import pytest

from finpipe.paper import (
    ComplianceGate,
    LiveTradingDisabled,
    PaperHistoryImmutable,
    PaperQuery,
    PaperRunner,
    QMTBroker,
)


def test_incremental_run_advances_one_day(seeded):
    first = PaperRunner(seeded).run(end="2024-01-10", reset=True)
    assert len(first.steps) > 0
    assert first.report.errors == 0

    second = PaperRunner(seeded).run(end="2024-01-11")
    assert len(second.steps) == 1
    assert second.report.errors == 0


def test_earlier_day_cannot_be_rewritten(seeded):
    PaperRunner(seeded).run(end="2024-01-11", reset=True)
    with pytest.raises(PaperHistoryImmutable):
        PaperRunner(seeded).run(end="2024-01-05", force=True)


def test_account_state_is_queryable(seeded):
    PaperRunner(seeded).run(end="2024-01-15", reset=True)
    q = PaperQuery(seeded)
    rows = q._q("SELECT * FROM gold_paper_equity WHERE account_id = 'paper-001' ORDER BY trade_date", [])
    assert rows
    assert rows[-1]["equity"] > 0


def test_stub_broker_always_refuses(seeded):
    with pytest.raises(LiveTradingDisabled):
        QMTBroker().place_orders([{"symbol": "600519.SH", "amount": 10000}])


def test_gate_reports_all_reasons_and_never_allows(seeded):
    why = ComplianceGate(seeded).check(
        orders=[{"symbol": "600519.SH", "amount": 10000.0}], paper_days=999)
    assert why
    # 恒定硬底线：即使其他闸门都满足，存根适配器仍然拒绝
    assert any("存根" in w or "未实现" in w for w in why)
