"""L0 → L1：代码、字段、类型、单位四件事统一。

上游字段漂移时只改 configs/field_alias.yaml，不动这里的代码。
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any

from .config import Config

# 各源成交量单位（AKShare / demo 均为「手」→ 股）。新增源在此登记即可。
SOURCE_VOLUME_SCALE: dict[str, float] = {
    "demo": 100.0,
    "akshare": 100.0,
    "baostock": 1.0,
    "tushare": 100.0,
}

_FLOATS = ("open", "high", "low", "close", "volume", "amount")


def normalize_symbol(raw: Any) -> str:
    """600519 / sh600519 / 600519.SH / 000001.SZ → 统一 600519.SH。"""
    s = str(raw).strip().upper()
    m = re.match(r"^(SH|SZ|BJ)?\.?(\d{6})\.?(SH|SZ|BJ)?$", s)
    if m:
        code = m.group(2)
        suffix = m.group(1) or m.group(3)
        if not suffix:
            suffix = "SH" if code[0] in "56" else ("BJ" if code[0] in "489" else "SZ")
        return f"{code}.{suffix}"
    if re.match(r"^\d{6}\.(SH|SZ|BJ)$", s):
        return s
    return s  # 保留原值，交给 quality 层报异常


def build_reverse(alias_cfg: dict) -> dict[str, str]:
    """原始字段名 → 标准字段名。

    单位换算统一按「源」在 normalize_rows 里做一次，避免别名层和源层双重放大。
    """
    rev: dict[str, str] = {}
    for canonical, names in alias_cfg.get("aliases", {}).items():
        for n in names:
            rev[n] = canonical
    for c in alias_cfg.get("canonical", []):
        rev[c] = c
    return rev


def normalize_rows(rows: list[dict], source: str, cfg: Config) -> list[dict]:
    alias_cfg = cfg.load_yaml(cfg.alias_file)
    rev = build_reverse(alias_cfg)
    vol_scale = SOURCE_VOLUME_SCALE.get(source, 1.0)
    out: list[dict] = []

    for r in rows:
        item: dict[str, Any] = {}
        for k, v in r.items():
            if k not in rev:
                continue  # 上游新增字段：忽略但不丢，L0 里仍留着
            item[rev[k]] = v

        if not item.get("symbol") or "trade_date" not in item:
            continue
        item["symbol"] = normalize_symbol(item["symbol"])
        item["trade_date"] = _to_date(item["trade_date"])

        for f in _FLOATS:
            item[f] = _to_float(item.get(f))
        item["volume"] = (item["volume"] or 0.0) * vol_scale

        if None in (item["open"], item["high"], item["low"], item["close"]):
            continue
        out.append(item)
    return out


def _to_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _to_date(v: Any) -> date | None:
    if isinstance(v, date):
        return v
    s = str(v).strip().replace("/", "-")
    try:
        return date.fromisoformat(s[:10])
    except ValueError:
        return None
