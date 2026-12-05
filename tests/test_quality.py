"""质量层：OHLC 逻辑、覆盖率、PIT 三条硬约束。"""
from __future__ import annotations

from datetime import date

from finpipe.quality import check_ohlc, check_pit, coverage_ledger, run_checks


def _bar(**kw):
    row = {
        "symbol": "600519.SH",
        "trade_date": date(2024, 1, 2),
        "open": 10.0,
        "high": 11.0,
        "low": 9.0,
        "close": 10.5,
        "volume": 1000.0,
        "amount": 10_500.0,
    }
    row.update(kw)
    return row


def test_ohlc_clean_row_has_no_issue():
    assert check_ohlc([_bar()]) == []


def test_ohlc_high_below_low_is_error():
    issues = check_ohlc([_bar(high=8.0)])
    rules = {i.rule for i in issues}
    assert "high_lt_low" in rules
    assert all(i.level == "ERROR" for i in issues)


def test_ohlc_negative_volume_is_error():
    rules = {i.rule for i in check_ohlc([_bar(volume=-1.0)])}
    assert "negative" in rules


def test_coverage_full_and_missing():
    days = [date(2024, 1, 2), date(2024, 1, 3)]
    full = coverage_ledger([_bar(), _bar(trade_date=date(2024, 1, 3))], ["600519.SH"], "2024-01-02", "2024-01-03", days)
    assert full["600519.SH"] == 1.0

    partial = coverage_ledger([_bar()], ["600519.SH"], "2024-01-02", "2024-01-03", days)
    assert partial["600519.SH"] == 0.5


def test_run_checks_counts_rows_and_errors():
    report = run_checks([_bar(), _bar(high=1.0), _bar(close=11.0)], ["600519.SH"], "2024-01-02", "2024-01-31")
    assert report.checked_rows == 3
    assert report.errors >= 2


def _pit(**kw):
    row = {
        "symbol": "600519.SH",
        "report_period": "2023Q4",
        "item": "net_profit",
        "disclose_date": date(2024, 4, 15),
        "value": 747.0,
        "version": 1,
        "restated": False,
    }
    row.update(kw)
    return row


def test_pit_clean_row_passes():
    assert check_pit([_pit()]).errors == 0


def test_pit_future_disclosure_is_error():
    report = check_pit([_pit(disclose_date=date(2024, 8, 1))], as_of_end=date(2024, 6, 30))
    assert any(i.rule == "pit_future_disclosure" for i in report.issues)


def test_pit_null_value_is_error():
    report = check_pit([_pit(value=None)])
    assert any(i.rule == "pit_value_null" for i in report.issues)


def test_pit_version_sequence_must_be_contiguous():
    rows = [_pit(version=1), _pit(version=3, restated=True)]
    report = check_pit(rows)
    assert any("version" in i.rule for i in report.issues)
