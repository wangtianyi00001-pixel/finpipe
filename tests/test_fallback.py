"""主源失败 → 自动降级备源：留痕、不掩盖、可关闭。"""
from __future__ import annotations

from datetime import date

import pytest

import finpipe.pipeline as pipeline_mod
from finpipe.pipeline import DailyPipeline
from finpipe.sources.base import RawBatch


def _batch(name="baostock"):
    rows = [{
        "code": "600519.SH", "date": "2024-01-02",
        "open": "10.0", "high": "11.0", "low": "9.5", "close": "10.5",
        "volume": "1000", "amount": "10500",
    }]
    return RawBatch(payload=rows, rows=rows, fetched_at="2026-12-05T00:00:00+00:00",
                    data_version=f"{name}-test", source=name)


class _PrimaryDown:
    name = "akshare"
    calls = 0

    def fetch_daily(self, symbol, start, end):
        _PrimaryDown.calls += 1
        raise RuntimeError("HTTP 403 · api.github.com".replace("github", "eastmoney"))


class _Backup:
    name = "baostock"
    calls = 0

    def fetch_daily(self, symbol, start, end):
        _Backup.calls += 1
        return _batch()


class _Compare:
    name = "demo"
    calls = 0

    def fetch_daily(self, symbol, start, end):
        _Compare.calls += 1
        return _batch("demo")


@pytest.fixture()
def wired(monkeypatch):
    _PrimaryDown.calls = _Backup.calls = _Compare.calls = 0
    def fake_get_source(name):
        return {"akshare": _PrimaryDown(), "baostock": _Backup(), "demo": _Compare()}[name]
    monkeypatch.setattr(pipeline_mod, "get_source", fake_get_source)
    return _PrimaryDown, _Backup, _Compare


def test_fallback_keeps_pipeline_alive_and_records_warning(cfg, wired):
    primary, backup, _ = wired
    r = DailyPipeline(cfg, "akshare").run(
        ["600519.SH"], "2024-01-02", "2024-01-02", fallback_source="baostock")
    assert primary.calls == 1 and backup.calls == 1
    assert r.rows == 1
    assert len(r.fallbacks) == 1
    assert r.fallbacks[0] == {
        "symbol": "600519.SH", "from": "akshare", "to": "baostock",
        "error": "HTTP 403 · api.eastmoney.com",
    }
    warns = [i for i in r.report.issues if i.rule == "source_fallback"]
    assert warns and warns[0].level == "WARN"
    assert "403" in warns[0].detail

    import json
    man = json.loads(open(r.manifest, encoding="utf-8").read())
    assert man["fallback_source"] == "baostock"
    assert man["fallbacks"][0]["symbol"] == "600519.SH"


def test_without_fallback_the_error_propagates(cfg, wired):
    with pytest.raises(RuntimeError, match="403"):
        DailyPipeline(cfg, "akshare").run(
            ["600519.SH"], "2024-01-02", "2024-01-02")


def test_backup_comparison_is_skipped_when_fallback_used(cfg, wired):
    primary, backup, compare = wired
    r = DailyPipeline(cfg, "akshare").run(
        ["600519.SH"], "2024-01-02", "2024-01-02",
        backup_source="demo", fallback_source="baostock")
    assert compare.calls == 0          # 不拿备源跟自己比
    assert r.rows == 1


def test_primary_ok_does_not_touch_fallback(cfg, wired):
    primary, backup, compare = wired
    r = DailyPipeline(cfg, "demo").run(
        ["600519.SH"], "2024-01-02", "2024-01-02", fallback_source="baostock")
    assert backup.calls == 0
    assert r.fallbacks == []
    assert not [i for i in r.report.issues if i.rule == "source_fallback"]
