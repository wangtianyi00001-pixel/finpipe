"""normalize 层：代码归一、字段别名、单位换算、脏行丢弃。"""
from __future__ import annotations

from datetime import date

import pytest

from finpipe.normalize import normalize_rows, normalize_symbol


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("600519", "600519.SH"),
        ("600519.SH", "600519.SH"),
        ("sh600519", "600519.SH"),
        ("000001", "000001.SZ"),
        ("000001.SZ", "000001.SZ"),
        ("830799", "830799.BJ"),
        (" 600519.sh ", "600519.SH"),
        ("BADCODE", "BADCODE"),
    ],
)
def test_normalize_symbol(raw, expected):
    assert normalize_symbol(raw) == expected


def _row(**kw):
    base = {
        "代码": "600519.SH",
        "日期": "2024-01-02",
        "开盘": 1715.0,
        "最高": 1718.19,
        "最低": 1678.1,
        "收盘": 1685.01,
        "成交量": 26485,      # 手
        "成交额": 5440082500,
    }
    base.update(kw)
    return base


def test_normalize_rows_maps_aliases_and_units(cfg):
    rows = normalize_rows([_row()], "akshare", cfg)
    assert len(rows) == 1
    r = rows[0]
    assert r["symbol"] == "600519.SH"
    assert r["trade_date"] == date(2024, 1, 2)
    assert r["close"] == 1685.01
    # 手 → 股：26485 手 × 100
    assert r["volume"] == pytest.approx(2_648_500)


def test_normalize_rows_skips_rows_without_symbol(cfg):
    assert normalize_rows([_row(代码="")], "akshare", cfg) == []


def test_normalize_rows_skips_rows_with_missing_ohlc(cfg):
    assert normalize_rows([_row(收盘=None)], "akshare", cfg) == []


def test_normalize_rows_ignores_unknown_columns(cfg):
    rows = normalize_rows([_row(换手率=0.0026)], "akshare", cfg)
    assert "换手率" not in rows[0]
    assert "turnover" not in rows[0]


def test_normalize_rows_honours_english_columns(cfg):
    rows = normalize_rows(
        [{"code": "000001.SZ", "date": "2024-01-03", "open": 9.6, "high": 9.7,
          "low": 9.5, "close": 9.55, "volume": 1000, "amount": 955000}],
        "baostock",
        cfg,
    )
    assert rows and rows[0]["symbol"] == "000001.SZ"
    assert rows[0]["volume"] == pytest.approx(1000)
