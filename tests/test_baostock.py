"""Baostock 备源：代码映射、停牌过滤、错误处理。全部用假模块，不联网。"""
from __future__ import annotations

import sys
import types

import pytest

from finpipe.sources.baostock import BaoStockSource, to_bs_code

FIELDS = "date,code,open,high,low,close,volume,amount,tradestatus".split(",")


class _RS:
    def __init__(self, rows, error_code="0", error_msg=""):
        self.fields = FIELDS
        self._rows = rows
        self._i = 0
        self.error_code = error_code
        self.error_msg = error_msg

    def next(self):
        if self._i >= len(self._rows):
            return False
        self._i += 1
        return True

    def get_row_data(self):
        return self._rows[self._i - 1]


def _fake_module(rows, login_code="0", query_code="0"):
    mod = types.SimpleNamespace()

    def login():
        return types.SimpleNamespace(error_code=login_code, error_msg="boom")

    def query_history_k_data_plus(code, fields, start_date=None, end_date=None,
                                  frequency="d", adjustflag="3"):
        mod.last_query = dict(code=code, fields=fields, start=start_date,
                              end=end_date, adjust=adjustflag, frequency=frequency)
        return _RS(rows, query_code, "query boom" if query_code != "0" else "")

    mod.login = login
    mod.logout = lambda: types.SimpleNamespace(error_code="0")
    mod.query_history_k_data_plus = query_history_k_data_plus
    mod.__version__ = "0.8.9"
    return mod


def _rows():
    return [
        ["2024-02-01", "sh.600519", "1605.5", "1623.89", "1601.0", "1610.03", "2648515", "4272298575.76", "1"],
        ["2024-02-02", "sh.600519", "", "", "", "", "", "", "0"],   # 停牌
        ["2024-02-05", "sh.600519", "1610.0", "1637.44", "1595.25", "1630.01", "5313036", "8590683100.0", "1"],
    ]


@pytest.fixture()
def fake_bs(monkeypatch):
    mod = _fake_module(_rows())
    monkeypatch.setitem(sys.modules, "baostock", mod)
    return mod


def test_to_bs_code_mapping():
    assert to_bs_code("600519.SH") == "sh.600519"
    assert to_bs_code("000001.SZ") == "sz.000001"
    assert to_bs_code("830799.BJ") == "bj.830799"


def test_fetch_daily_filters_suspended_days(fake_bs):
    src = BaoStockSource()
    batch = src.fetch_daily("600519.SH", "2024-02-01", "2024-02-05")
    assert len(batch.payload) == 3          # L0 原样保留停牌行
    assert len(batch.rows) == 2             # L1 只留正常交易日
    assert batch.rows[0]["close"] == "1610.03"
    assert batch.source == "baostock"
    assert batch.data_version.startswith("baostock-")
    # 不复权 + 日线，且代码是 sh.600519
    assert fake_bs.last_query["code"] == "sh.600519"
    assert fake_bs.last_query["adjust"] == "3"
    assert fake_bs.last_query["frequency"] == "d"


def test_login_failure_raises(monkeypatch):
    monkeypatch.setitem(sys.modules, "baostock", _fake_module(_rows(), login_code="10001"))
    src = BaoStockSource()
    with pytest.raises(RuntimeError, match="登录失败"):
        src.fetch_daily("600519.SH", "2024-02-01", "2024-02-05")


def test_query_failure_raises(monkeypatch):
    monkeypatch.setitem(sys.modules, "baostock", _fake_module(_rows(), query_code="10002"))
    src = BaoStockSource()
    with pytest.raises(RuntimeError, match="查询失败"):
        src.fetch_daily("600519.SH", "2024-02-01", "2024-02-05")
