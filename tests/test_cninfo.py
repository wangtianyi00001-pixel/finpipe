"""巨潮 XBRL：披露日锚点、教学样例解析、缺披露日拒绝。"""
from __future__ import annotations

import json
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from finpipe.sources.cninfo import (
    CninfoConfig,
    CninfoXbrlSource,
    _ms_to_cst_date,
    load_announcements,
)

SAMPLE = Path(__file__).resolve().parent.parent / "examples" / "cninfo_sample"


def test_disclose_date_anchors_to_cst_not_utc():
    ms = 1713110400000  # 公告时间戳
    assert _ms_to_cst_date(ms) == date(2024, 4, 15)
    utc_day = datetime.fromtimestamp(ms / 1000, tz=timezone.utc).date()
    assert utc_day == date(2024, 4, 14)      # 差一天，必须按 UTC+8
    assert _ms_to_cst_date(ms) != utc_day


def test_sample_xbrl_ingest(seeded):
    conf = CninfoConfig.load(seeded)
    rep = conf.replay_path(seeded)
    rep.mkdir(parents=True, exist_ok=True)
    for f in SAMPLE.iterdir():
        if f.is_file():
            shutil.copyfile(f, rep / f.name)

    src = CninfoXbrlSource(seeded, conf)
    man = src.ingest_manifest()
    assert len(man["files"]) == 3
    assert len(man["announcements"]) == 3
    assert sum(man["expected_versions"].values()) >= 3
    rules = {i.rule for i in src.issues}
    assert "cninfo_dimensional_skipped" in rules
    assert "cninfo_unmapped_item" in rules
    assert all(i.level != "ERROR" for i in src.issues)


def test_missing_disclose_date_is_rejected(cfg, tmp_path):
    meta = tmp_path / "announcements.json"
    meta.write_text(json.dumps({
        "announcements": [{
            "announcement_id": "NO-DATE-1",
            "symbol": "600519.SH",
            "title": "年度报告",
            "adjunct_url": "x.xml",
        }]
    }), encoding="utf-8")
    conf = CninfoConfig.load(cfg)
    with pytest.raises(ValueError):
        load_announcements(meta, conf)
