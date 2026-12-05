"""质量层：OHLC 逻辑、跨源比对、覆盖率台账。

这一层是产品差异化所在——别人卖「能取到数」，这里卖「取到的数能复现」。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta


@dataclass
class Issue:
    level: str          # ERROR / WARN
    rule: str
    symbol: str | None
    detail: str


@dataclass
class QualityReport:
    checked_rows: int = 0
    issues: list[Issue] = field(default_factory=list)
    coverage: dict[str, float] = field(default_factory=dict)

    @property
    def errors(self) -> int:
        return sum(i.level == "ERROR" for i in self.issues)

    @property
    def warnings(self) -> int:
        return sum(i.level == "WARN" for i in self.issues)

    def render(self) -> str:
        lines = [f"校验 {self.checked_rows} 行 | ERROR {self.errors} | WARN {self.warnings}"]
        for i in self.issues[:20]:
            lines.append(f"  [{i.level}] {i.rule} {i.symbol or ''} · {i.detail}")
        if len(self.issues) > 20:
            lines.append(f"  ... 另有 {len(self.issues) - 20} 条")
        if self.coverage:
            lines.append("覆盖率:")
            for s, r in sorted(self.coverage.items()):
                flag = "OK" if r >= 0.98 else "缺"
                lines.append(f"  [{flag}] {s} {r:.1%}")
        return "\n".join(lines)


def check_ohlc(rows: list[dict]) -> list[Issue]:
    out = []
    for r in rows:
        o, h, l, c = r["open"], r["high"], r["low"], r["close"]
        if min(o, h, l, c, r["volume"]) < 0:
            out.append(Issue("ERROR", "negative", r["symbol"], "价格或成交量为负"))
        if h < max(o, c) or l > min(o, c):
            out.append(Issue("ERROR", "ohlc_logic", r["symbol"],
                             f"{r['trade_date']} high/low 与 open/close 矛盾"))
        if h < l:
            out.append(Issue("ERROR", "high_lt_low", r["symbol"], "high < low"))
    return out


def check_cross_source(primary: list[dict], backup: list[dict],
                       tol: float = 0.005) -> list[Issue]:
    """跨源收盘价差异 > tol 即告警：上游改版/复权口径不一致的早期信号。"""
    idx = {(r["symbol"], str(r["trade_date"])): r["close"] for r in backup}
    out = []
    for r in primary:
        k = (r["symbol"], str(r["trade_date"]))
        if k not in idx:
            out.append(Issue("WARN", "cross_source_missing", r["symbol"], f"{k[1]} 备源无数据"))
            continue
        a, b = r["close"], idx[k]
        if b and abs(a - b) / abs(b) > tol:
            out.append(Issue("WARN", "cross_source_diff", r["symbol"],
                             f"{k[1]} {a} vs {b} 偏差 {abs(a-b)/abs(b):.2%}"))
    return out


def coverage_ledger(rows: list[dict], symbols: list[str], start: str, end: str,
                    trade_dates: list[date] | None = None,
                    instruments: list[dict] | None = None) -> dict[str, float]:
    """按「应有交易日」算覆盖率。

    v0.3 两处修正：
    - trade_dates：用真实交易日历（含节假日），不再用周一至周五简化
    - instruments：按标的生命周期裁剪期望区间，退市股在退市后不该有行情，
      不再被误报为「数据缺失」——缺失与「本就不该存在」是两件事
    """
    if trade_dates is None:
        d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
        trade_dates, cur = [], d0
        while cur <= d1:
            if cur.weekday() < 5:
                trade_dates.append(cur)
            cur += timedelta(days=1)
    expected = {d.isoformat() for d in trade_dates}

    seen: dict[str, set[str]] = {s: set() for s in symbols}
    for r in rows:
        s = r["symbol"]
        if s in seen:
            seen[s].add(str(r["trade_date"])[:10])

    inst_map = {i["symbol"]: i for i in (instruments or [])}
    out: dict[str, float] = {}
    for s in symbols:
        inst = inst_map.get(s)
        exp = expected
        if inst:
            lo = str(inst["list_date"])[:10]
            hi = str(inst["delist_date"])[:10] if inst.get("delist_date") else None
            exp = {d for d in expected
                   if d >= lo and (hi is None or d < hi)}
        if not exp:
            # 区间完全落在上市前或退市后：本就不该有行情，不是「数据缺失」，
            # 也不该拉低覆盖率（旧实现会返回 0.0 并误报）。
            out[s] = 1.0
            continue
        out[s] = len(seen.get(s, set()) & exp) / len(exp)
    return out


def run_checks(rows: list[dict], symbols: list[str], start: str, end: str,
               backup: list[dict] | None = None, tol: float = 0.005,
               trade_dates: list[date] | None = None,
               instruments: list[dict] | None = None) -> QualityReport:
    issues = check_ohlc(rows)
    if backup:
        issues += check_cross_source(rows, backup, tol)
    return QualityReport(
        checked_rows=len(rows),
        issues=issues,
        coverage=coverage_ledger(rows, symbols, start, end, trade_dates, instruments),
    )


# ─── 复权层校验 ───────────────────────────────────────────────
# 这里校验的是「因子算得对不对」，与上面的「行情脏不脏」是两件事。

def _rel(a: float, b: float) -> float:
    return abs(a - b) / max(abs(b), 1e-12)


def check_adj_baselines(gold_rows: list[dict]) -> list[Issue]:
    """复权口径的两条基线 + 三条恒等式。"""
    if not gold_rows:
        return []
    out: list[Issue] = []
    sym = gold_rows[0].get("symbol", "")

    first, last = gold_rows[0], gold_rows[-1]
    cum_latest = float(last["cum_factor"])

    # ① 后复权以首日为基准：首日 close_bwd 必须等于未复权价
    if _rel(float(first["close_bwd"]), float(first["close_raw"])) > 1e-9:
        out.append(Issue("ERROR", "adj_bwd_first_baseline", sym,
                         f"{first['trade_date']} 后复权首日未锚定原始价"))

    # ② 前复权以最新日为基准：末日 close_fwd 必须等于未复权价
    if _rel(float(last["close_fwd"]), float(last["close_raw"])) > 1e-9:
        out.append(Issue("ERROR", "adj_fwd_last_baseline", sym,
                         f"{last['trade_date']} 前复权末日未锚定原始价"))

    for r in gold_rows:
        cum = float(r["cum_factor"])
        # ③ 后复权 = 原始 × 累积因子
        if _rel(float(r["close_bwd"]), float(r["close_raw"]) * cum) > 1e-9:
            out.append(Issue("ERROR", "adj_bwd_identity", sym,
                             f"{r['trade_date']} 后复权与因子不一致"))
        # ④ 前复权 = 后复权 / 末日累积因子
        if _rel(float(r["close_fwd"]),
                float(r["close_raw"]) * cum / cum_latest) > 1e-9:
            out.append(Issue("ERROR", "adj_fwd_identity", sym,
                             f"{r['trade_date']} 前复权与因子不一致"))
        # ⑤ 线性缩放不应破坏 OHLC 逻辑
        h, l, o, c = (r["high_bwd"], r["low_bwd"],
                      r["open_bwd"], r["close_bwd"])
        if h < max(o, c) or l > min(o, c) or h < l:
            out.append(Issue("ERROR", "adj_ohlc_logic", sym,
                             f"{r['trade_date']} 复权后 OHLC 自相矛盾"))
        # ⑥ 累积因子只能不减（除权只会把 F 往上调）
        if cum < 0:
            out.append(Issue("ERROR", "adj_factor_negative", sym, "累积因子为负"))

    for prev, cur in zip(gold_rows, gold_rows[1:]):
        if float(cur["cum_factor"]) < float(prev["cum_factor"]) - 1e-12:
            out.append(Issue("ERROR", "adj_factor_decreasing", sym,
                             f"{cur['trade_date']} 累积因子回退"))
            break
    return out


def run_adj_checks(gold_rows: list[dict]) -> QualityReport:
    issues = check_adj_baselines(gold_rows)
    return QualityReport(checked_rows=len(gold_rows), issues=issues)


# ─── Universe 层校验（v0.3）───────────────────────────────────

def _derive_active(instruments: list[dict], events: list[dict],
                   d: date) -> tuple[set[str], set[str]]:
    """独立推导某日的在市集合与 ST 集合（与快照/SQL 路径不共享代码）。

    tie-break 必须与 SQL 路径的
    ORDER BY event_date DESC, event_id DESC 完全一致：同一天出现多条
    ST 类事件时，取 (event_date, event_id) 最大的那条，避免两条路径各判各的。
    """
    st_state: dict[str, tuple[date, str, str]] = {}
    for e in events:
        if e["event_type"] not in ("st", "star", "resume") or e["event_date"] > d:
            continue
        sym = e["symbol"]
        eid = str(e.get("event_id", ""))
        cur = (e["event_date"], eid, e["event_type"])
        if sym not in st_state or (cur[0], cur[1]) > (st_state[sym][0], st_state[sym][1]):
            st_state[sym] = cur
    st = {s for s, (_, _, t) in st_state.items() if t in ("st", "star")}

    active = set()
    for i in instruments:
        if i["list_date"] > d:
            continue
        if i["delist_date"] is not None and i["delist_date"] <= d:
            continue
        active.add(i["symbol"])
    return active, st


def check_universe(instruments: list[dict], events: list[dict],
                   snapshots: list[dict], constituents: list[dict],
                   trade_dates: list[date], calendar,
                   calendar_rows: list[dict] | None = None) -> QualityReport:
    """Universe 正确性校验：双路径比对 + 区间完整性 + 落盘日历一致性。"""
    out: list[Issue] = []

    # ① 基本信息日期逻辑
    for i in instruments:
        if i["delist_date"] and i["list_date"] > i["delist_date"]:
            out.append(Issue("ERROR", "instrument_dates", i["symbol"],
                             "上市日晚于退市日"))

    # ② 日历：校验「实际落盘的日历行」与日历配置是否一致。
    # 旧实现拿 trade_dates（本就由 cal.trading_days 生成）去问 cal.is_open，
    # 是自己验自己、永远不触发；现在改为逐行核对物化结果。
    if calendar_rows is not None:
        by_date = {r["trade_date"]: r for r in calendar_rows}
        for d, row in sorted(by_date.items()):
            expect_open = calendar.is_open(d)
            if bool(row["is_open"]) != expect_open:
                out.append(Issue("ERROR", "calendar_invalid_open", None,
                                 f"{d} 落盘 is_open={row['is_open']} 与日历配置不符"))
            if not expect_open and not row.get("holiday_name"):
                out.append(Issue("WARN", "calendar_missing_reason", None,
                                 f"{d} 休市但未记录原因"))
        missing = set(trade_dates) - set(by_date)
        if missing:
            out.append(Issue("ERROR", "calendar_missing_day", None,
                             f"落盘日历缺少 {len(missing)} 个交易日"))

    # ③ 逐交易日：快照 vs 事件推导，两条路径必须一致
    snap_by_date: dict[date, list[dict]] = {}
    for s in snapshots:
        snap_by_date.setdefault(s["trade_date"], []).append(s)

    for d in trade_dates:
        rows = snap_by_date.get(d)
        if rows is None:
            out.append(Issue("ERROR", "snapshot_missing_day", None,
                             f"{d} 缺少全量快照"))
            continue
        expect_active, expect_st = _derive_active(instruments, events, d)
        got_active = {r["symbol"] for r in rows if not r["is_delisted"]}
        got_st = {r["symbol"] for r in rows if r["is_st"]}

        if expect_active != got_active:
            out.append(Issue("ERROR", "snapshot_event_mismatch", None,
                             f"{d} 在市集合不一致: "
                             f"多{sorted(got_active - expect_active)} "
                             f"少{sorted(expect_active - got_active)}"))
        if (expect_st & expect_active) != got_st:
            out.append(Issue("ERROR", "snapshot_st_mismatch", None,
                             f"{d} ST 集合不一致"))

        # ④ 退市日之后必须标 is_delisted
        for r in rows:
            inst = next((i for i in instruments if i["symbol"] == r["symbol"]), None)
            if inst and inst["delist_date"] and d >= inst["delist_date"] \
                    and not r["is_delisted"]:
                out.append(Issue("ERROR", "delisted_after_date", r["symbol"],
                                 f"{d} 已退市但仍标记在市"))
            if inst and d < inst["list_date"]:
                out.append(Issue("ERROR", "before_list_date", r["symbol"],
                                 f"{d} 早于上市日却出现在快照"))

    # ⑤ 指数成分：同一 (index, symbol) 不得有重叠的有效区间
    by_key: dict[tuple, list[dict]] = {}
    for c in constituents:
        by_key.setdefault((c["index_code"], c["symbol"]), []).append(c)
    for (idx, sym), rows in by_key.items():
        rows = sorted(rows, key=lambda x: x["effective_date"])
        for a, b in zip(rows, rows[1:]):
            a_end = a["expiry_date"] or date.max
            if b["effective_date"] < a_end:
                out.append(Issue("ERROR", "index_interval_overlap", sym,
                                 f"{idx} 成分区间重叠于 {b['effective_date']}"))
        n_current = sum(1 for r in rows if r["is_current"])
        if n_current > 1:
            out.append(Issue("ERROR", "index_multi_current", sym,
                             f"{idx} 有 {n_current} 条 is_current=TRUE"))

    return QualityReport(checked_rows=len(snapshots), issues=out)


# ─── PIT 财务校验（v0.4）────────────────────────────────────────

def _period_end(period: str) -> date | None:
    """报告期 → 该期最后一天。披露日不可能早于它，否则数据一定有问题。"""
    import re
    m = re.match(r"^(\d{4})Q([1-4])$", period)
    if m:
        y, q = int(m.group(1)), int(m.group(2))
        return {1: date(y, 3, 31), 2: date(y, 6, 30),
                3: date(y, 9, 30), 4: date(y, 12, 31)}[q]
    m = re.match(r"^(\d{4})H([12])$", period)
    if m:
        y = int(m.group(1))
        return date(y, 6, 30) if m.group(2) == "1" else date(y, 12, 31)
    try:
        return date.fromisoformat(period)
    except ValueError:
        return None


def check_pit(rows: list[dict], as_of_end: date | None = None,
              expected_versions: dict[str, int] | None = None) -> QualityReport:
    """PIT 正确性校验：版本并存、序号连续、无未来披露、旧版本未被误删。

    `expected_versions` 的键格式 `symbol|report_period|item`。它让校验能
    主动发现「有人把追溯调整覆盖成只剩一行」——单看数据自己是发现不了的，
    必须与配置声明的期望版本数对照。
    """
    out: list[Issue] = []
    seen: set[tuple] = set()
    groups: dict[tuple, list[dict]] = {}
    expected = expected_versions or {}

    for r in rows:
        key = (r["symbol"], r["report_period"], str(r["disclose_date"]),
               r["item"], r.get("version"))
        if key in seen:
            out.append(Issue("ERROR", "pit_duplicate_version", r["symbol"],
                             f"{r['report_period']}/{r['item']} 同版本重复"))
        seen.add(key)
        groups.setdefault((r["symbol"], r["report_period"], r["item"]), []).append(r)

        pend = _period_end(r["report_period"])
        if pend and r["disclose_date"] < pend:
            out.append(Issue("ERROR", "pit_disclose_before_period_end", r["symbol"],
                             f"{r['report_period']} 披露日 {r['disclose_date']} 早于报告期结束"))
        if as_of_end and r["disclose_date"] > as_of_end:
            out.append(Issue("ERROR", "pit_future_disclosure", r["symbol"],
                             f"披露日 {r['disclose_date']} 晚于物化基准日 {as_of_end}"))
        if r.get("value") is None:
            out.append(Issue("ERROR", "pit_value_null", r["symbol"],
                             f"{r['report_period']}/{r['item']} 数值为空"))

    for gkey, rs in groups.items():
        rs = sorted(rs, key=lambda x: (x["disclose_date"], x.get("version", 0)))
        versions = [int(x["version"]) for x in rs]
        if versions != list(range(1, len(rs) + 1)):
            out.append(Issue("ERROR", "pit_version_gap", gkey[0],
                             f"{gkey[1]}/{gkey[2]} 版本号不连续: {versions}"))
        for i, x in enumerate(rs):
            if bool(x["restated"]) != (i > 0):
                out.append(Issue("ERROR", "pit_restatement_flag", gkey[0],
                                 f"{gkey[1]}/{gkey[2]} v{x['version']} restated 标记错误"))
        k = f"{gkey[0]}|{gkey[1]}|{gkey[2]}"
        if k in expected and len(rs) < expected[k]:
            out.append(Issue("ERROR", "pit_restatement_lost", gkey[0],
                             f"{k} 应有 {expected[k]} 个版本，实际只剩 {len(rs)} 个"
                             "（疑似被 UPDATE 覆盖）"))

    return QualityReport(checked_rows=len(rows), issues=out)
