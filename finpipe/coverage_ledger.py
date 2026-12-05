"""Coverage Ledger + 红黄绿灯看板（v0.5）。

把覆盖率从「一次 run 的临时报告」升级为**持久台账**：
  L2 silver_coverage_ledger   粒度 = symbol × cell_date × data_type × field
  L2 silver_source_health     数据源健康度（延迟 / 错误率 / 限流 / schema 漂移）
  L3 gold_coverage_dashboard  按 overall / data_type / symbol 聚合的红黄绿灯

五类数据的「期望集合」各不相同，这是台账最容易算错的地方：
  price / adj_price / universe  → 标的生命周期内的真实交易日
  calendar                     → 区间内所有自然日（symbol = __CALENDAR__）
  financial                    → 配置声明的 (symbol, report_period, item)，
                                  cell_date = 报告期结束日；期望版本数随
                                  PIT 物化基准日同步截断，避免假告警

status: complete / partial / missing / suspect
coverage_ratio = complete / total（脏数据不计入分子，口径比 v0.3 更严格）
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .config import Config
from .quality import Issue, QualityReport, _period_end
from .store import Catalog, ParquetStore

CAL_SYMBOL = "__CALENDAR__"
STATUSES = ("complete", "partial", "missing", "suspect")

# 每类数据：来源视图、字段清单、期望集合类型
DATA_SPECS: dict[str, dict] = {
    "price": {
        "view": "bronze_daily",
        "fields": ["open", "high", "low", "close", "volume", "amount"],
        "expect": "lifecycle",
    },
    "adj_price": {
        "view": "gold_adj_price",
        "fields": ["open_bwd", "high_bwd", "low_bwd", "close_bwd", "cum_factor"],
        "expect": "lifecycle",
    },
    "universe": {
        "view": "silver_universe_daily",
        "fields": ["snapshot"],
        "expect": "lifecycle",
    },
    "calendar": {
        "view": "silver_trade_calendar",
        "fields": ["is_open"],
        "expect": "calendar_days",
    },
    "financial": {
        "view": "gold_fin_pit",
        "fields": ["version"],
        "expect": "financial",
    },
}

_COVERAGE_DATASETS = [
    "silver_coverage_ledger", "silver_source_health", "gold_coverage_dashboard",
]


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _d(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


def _as_date(v) -> date:
    return _d(v)


@dataclass
class CoverageResult:
    start: date = date.min
    end: date = date.min
    n_cells: int = 0
    n_expected: int = 0
    by_status: dict[str, int] = field(default_factory=dict)
    by_data_type: dict[str, int] = field(default_factory=dict)
    overall_ratio: float = 0.0
    overall_light: str = "红"
    report: QualityReport = field(default_factory=QualityReport)
    notes: list[Issue] = field(default_factory=list)

    def render(self) -> str:
        s = self.by_status
        lines = [
            f"  台账 {self.n_cells} 个 cell（期望 {self.n_expected} 个）| "
            f"complete {s.get('complete', 0)} / partial {s.get('partial', 0)} / "
            f"missing {s.get('missing', 0)} / suspect {s.get('suspect', 0)}",
            f"  总覆盖率 {self.overall_ratio:.2%} | 总灯: {self.overall_light}",
            "  " + self.report.render().replace("\n", "\n  "),
        ]
        for k, v in sorted(self.by_data_type.items()):
            lines.append(f"    {k:10s} {v:5d} cells")
        for n in self.notes:
            lines.append(f"  [WARN] {n.rule} · {n.detail}")
        return "\n".join(lines)


# ─── 期望集合 ─────────────────────────────────────────────────

def _instruments(cfg: Config) -> list[dict]:
    try:
        from .sources.universe_sources import DemoUniverseSource
        return [
            {"symbol": i.symbol, "list_date": i.list_date,
             "delist_date": i.delist_date}
            for i in DemoUniverseSource(cfg).fetch_instruments()
        ]
    except Exception:
        return []


def _lifecycled_dates(inst: dict, trade_dates: list[date]) -> list[date]:
    """与 quality.coverage_ledger 完全一致的裁剪口径：
    list_date <= d < delist_date。退市后本就不该有行情。"""
    lo = _d(inst["list_date"])
    hi = _d(inst["delist_date"]) if inst.get("delist_date") else None
    return [d for d in trade_dates if d >= lo and (hi is None or d < hi)]


def _expected_cells(cfg: Config, cat: Catalog, start: date, end: date,
                    trade_dates: list[date], instruments: list[dict],
                    thresholds: dict) -> tuple[set[tuple], dict[str, int], list[str]]:
    """返回 {(symbol, cell_date, data_type, field)}、financial 期望版本数、跳过说明。"""
    expected: set[tuple] = set()
    fin_expected: dict[str, int] = {}
    notes: list[str] = []
    available = set(cat.available())
    if not instruments:
        notes.append("instruments 为空（demo_universe.yaml 缺失？）："
                     "行情类期望集合为空，看板会退化为只统计 unexpected_cell")

    lifecycle_types = [k for k, v in DATA_SPECS.items() if v["expect"] == "lifecycle"]
    for dt in lifecycle_types:
        if DATA_SPECS[dt]["view"] not in available:
            notes.append(f"{dt}: 视图 {DATA_SPECS[dt]['view']} 未物化，跳过该类盘点")
            continue
        for inst in instruments:
            # 行情类：退市后本就不该有数据（与 quality.coverage_ledger 同口径）。
            # Universe 快照类：v0.3 设计上「含退市股但标 is_delisted=True」，
            # 退市后仍每天留一行以证明已退市——按退市日裁剪会把这些有效
            # 记录误判成 unexpected_cell，因此只裁上市日，不裁退市日。
            if dt == "universe":
                dates = [d for d in trade_dates if d >= _d(inst["list_date"])]
            else:
                dates = _lifecycled_dates(inst, trade_dates)
            for d in dates:
                for f in DATA_SPECS[dt]["fields"]:
                    expected.add((inst["symbol"], d, dt, f))

    # calendar：区间内每一天（含非交易日），用哨兵 symbol 与股票区分
    if "silver_trade_calendar" in available:
        cur = start
        while cur <= end:
            expected.add((CAL_SYMBOL, cur, "calendar", "is_open"))
            cur += timedelta(days=1)
    else:
        notes.append("calendar: silver_trade_calendar 未物化，跳过该类盘点")

    # financial：期望来自全量配置，但按 PIT 当前物化基准日截断（同 v0.4 ADR-018）
    if "gold_fin_pit" in available:
        fin_cfg = cfg.load_yaml(cfg.financial_file)
        all_disclosures = fin_cfg.get("disclosures") or []
        # 基准日从落盘数据自己的 data_version 解析，不猜、不取系统时间
        rows = cat.query(
            "SELECT MAX(data_version) AS dv FROM gold_fin_pit")
        dv = rows[0]["dv"] if rows else None
        m = re.search(r"pit-(\d{4}-\d{2}-\d{2})", str(dv or ""))
        cutoff = date.fromisoformat(m.group(1)) if m else date.max
        counts: dict[str, int] = {}
        for r in all_disclosures:
            if _d(r["disclose_date"]) <= cutoff:
                k = f"{r['symbol']}|{r['report_period']}|{r['item']}"
                counts[k] = counts.get(k, 0) + 1
        for k, n in counts.items():
            sym, period, item = k.split("|")
            pend = _period_end(period)
            if pend is None:
                continue
            expected.add((sym, pend, "financial", item))
            fin_expected[k] = n
        if not counts:
            notes.append("financial: 基准日之前无披露配置，跳过该类盘点")
    else:
        notes.append("financial: gold_fin_pit 未物化，跳过该类盘点")

    return expected, fin_expected, notes


# ─── 实际盘点 ─────────────────────────────────────────────────

def _actual_cells(cat: Catalog, start: date, end: date) -> dict[tuple, dict]:
    """从各层视图读回实际 cell，返回 key → {value, flags}。"""
    out: dict[tuple, dict] = {}
    available = set(cat.available())

    if "bronze_daily" in available:
        for r in cat.query("SELECT * FROM bronze_daily"):
            d = _d(r["trade_date"])
            if not (start <= d <= end):
                continue
            o, h, l, c, v, a = (r.get("open"), r.get("high"), r.get("low"),
                                r.get("close"), r.get("volume"), r.get("amount"))
            flags = []
            vals = {"open": o, "high": h, "low": l, "close": c,
                    "volume": v, "amount": a}
            bad_ohlc = (None in (o, h, l, c) or
                        h < max(o, c) or l > min(o, c) or h < l)
            if bad_ohlc:
                flags.append("ohlc_logic")
            if v is not None and v == 0:
                flags.append("zero_volume")
            for f, val in vals.items():
                ff = list(flags)
                if val is None:
                    ff.append("null_value")
                if val is not None and isinstance(val, (int, float)) and val < 0:
                    ff.append("negative")
                out[(r["symbol"], d, "price", f)] = {"value": val, "flags": ff}

    if "gold_adj_price" in available:
        for r in cat.query("SELECT * FROM gold_adj_price"):
            d = _d(r["trade_date"])
            if not (start <= d <= end):
                continue
            for f in DATA_SPECS["adj_price"]["fields"]:
                val = r.get(f)
                flags = []
                if val is None:
                    flags.append("null_value")
                elif isinstance(val, (int, float)) and val < 0:
                    flags.append("negative")
                if f == "cum_factor" and val is not None and val < 1 - 1e-9:
                    flags.append("factor_lt_one")
                out[(r["symbol"], d, "adj_price", f)] = {"value": val, "flags": flags}

    if "silver_universe_daily" in available:
        for r in cat.query("SELECT trade_date, symbol, is_delisted FROM silver_universe_daily"):
            d = _d(r["trade_date"])
            if not (start <= d <= end):
                continue
            out[(r["symbol"], d, "universe", "snapshot")] = {
                "value": 1, "flags": []}

    if "silver_trade_calendar" in available:
        for r in cat.query("SELECT trade_date, is_open, holiday_name FROM silver_trade_calendar"):
            d = _d(r["trade_date"])
            if not (start <= d <= end):
                continue
            flags = []
            if not r.get("is_open") and not (r.get("holiday_name") or ""):
                flags.append("calendar_missing_reason")
            out[(CAL_SYMBOL, d, "calendar", "is_open")] = {
                "value": r.get("is_open"), "flags": flags}

    if "gold_fin_pit" in available:
        rows = cat.query(
            "SELECT symbol, report_period, item, COUNT(*) AS n, "
            "MAX(data_version) AS dv FROM gold_fin_pit GROUP BY 1,2,3")
        for r in rows:
            pend = _period_end(r["report_period"])
            if pend is None:
                continue
            # financial 的 cell_date 是报告期结束日，不是交易日；它天然可能
            # 落在盘点区间之外（如 2023Q4 结束于 2023-12-31）。按区间过滤会
            # 让期望集合里的 cell 全部误判 missing，因此这里不做 start/end 裁剪。
            out[(r["symbol"], pend, "financial", r["item"])] = {
                "value": int(r["n"]), "flags": [], "versions": int(r["n"])}

    return out


# ─── 台账校验 ─────────────────────────────────────────────────

def check_ledger(rows: list[dict], dash_rows: list[dict],
                 thresholds: dict) -> QualityReport:
    """台账自身的正确性校验：主键、状态枚举、灯与阈值一致、无除零。"""
    out: list[Issue] = []
    green = float(thresholds["thresholds"]["green"])
    yellow = float(thresholds["thresholds"]["yellow"])
    seen: set[tuple] = set()

    for r in rows:
        key = (r["symbol"], r["cell_date"], r["data_type"], r["field"])
        if key in seen:
            out.append(Issue("ERROR", "ledger_duplicate_cell", r["symbol"],
                             f"{key[1]}/{key[2]}/{key[3]} 重复 cell"))
        seen.add(key)
        if r["status"] not in STATUSES:
            out.append(Issue("ERROR", "ledger_invalid_status", r["symbol"],
                             f"未知 status={r['status']}"))
        if r["expected"] is False:
            out.append(Issue("WARN", "ledger_unexpected_cell", r["symbol"],
                             f"{key[1]}/{key[2]}/{key[3]} 不在期望集合内"))

    for r in dash_rows:
        total = int(r["total_cells"])
        if total <= 0:
            out.append(Issue("ERROR", "ledger_dashboard_div_zero", None,
                             f"{r['scope']}/{r['scope_key']} total_cells=0"))
            continue
        ratio = float(r["coverage_ratio"])
        want = "绿" if ratio >= green else ("黄" if ratio >= yellow else "红")
        if r["light"] != want:
            out.append(Issue("ERROR", "ledger_light_mismatch", None,
                             f"{r['scope']}/{r['scope_key']} ratio={ratio:.4f} "
                             f"灯={r['light']} 应为 {want}"))
        parts = sum(int(r[k]) for k in ("complete", "partial", "missing", "suspect"))
        if parts != total:
            out.append(Issue("ERROR", "ledger_status_sum", None,
                             f"{r['scope']}/{r['scope_key']} 状态合计 {parts} ≠ {total}"))

    return QualityReport(checked_rows=len(rows), issues=out)


# ─── 计算引擎 ─────────────────────────────────────────────────

class CoverageComputer:
    """盘点落盘数据 → 物化台账 / 看板 / 源健康度。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.cfg.init_dirs()
        self.store = ParquetStore(self.cfg)
        self.catalog = Catalog(self.cfg)

    def _thresholds(self) -> dict:
        return self.cfg.load_yaml(self.cfg.coverage_file)

    @staticmethod
    def light(ratio: float, th: dict) -> str:
        g = float(th["thresholds"]["green"])
        y = float(th["thresholds"]["yellow"])
        return "绿" if ratio >= g else ("黄" if ratio >= y else "红")

    def _trade_dates(self, start: date, end: date) -> list[date]:
        available = set(self.catalog.available())
        if "silver_trade_calendar" in available:
            rows = self.catalog.query_params(
                "SELECT trade_date FROM silver_trade_calendar "
                "WHERE is_open = TRUE AND trade_date BETWEEN CAST(? AS DATE) "
                "AND CAST(? AS DATE) ORDER BY trade_date", [start, end])
            if rows:
                return [_d(r["trade_date"]) for r in rows]
        # 日历未物化时退回配置，保证台账仍可生成（并给 WARN）
        from .universe import TradeCalendar
        return TradeCalendar(self.cfg).trading_days(start, end)

    def _dashboard_rows(self, ledger: list[dict], th: dict) -> list[dict]:
        now = _iso()
        groups: dict[tuple[str, str], list[dict]] = {}
        for r in ledger:
            groups.setdefault(("overall", "all"), []).append(r)
            groups.setdefault(("data_type", r["data_type"]), []).append(r)
            groups.setdefault(("symbol", r["symbol"]), []).append(r)

        out = []
        for (scope, key), rs in sorted(groups.items()):
            total = len(rs)
            c = sum(r["status"] == "complete" for r in rs)
            p = sum(r["status"] == "partial" for r in rs)
            m = sum(r["status"] == "missing" for r in rs)
            s = sum(r["status"] == "suspect" for r in rs)
            ratio = c / total if total else 0.0
            out.append({
                "scope": scope, "scope_key": key,
                "total_cells": total, "complete": c, "partial": p,
                "missing": m, "suspect": s,
                "coverage_ratio": round(ratio, 6),
                "light": self.light(ratio, th),
                "generated_at": now,
                "source": "coverage_ledger",
                "data_version": "coverage-v0.5",
                "fetched_at": _now(),
            })
        return out

    def _source_health_rows(self, ledger: list[dict], th: dict) -> list[dict]:
        """源健康度：行情源读 meta/runs manifest；派生层由台账 suspect 率评估。"""
        h = th["health"]
        now = _iso()
        rows: list[dict] = []

        # ① 行情源：从 manifest 聚合（真实留痕）
        manifests: dict[str, list[dict]] = {}
        mdir = self.cfg.meta / "runs"
        if mdir.exists():
            for f in sorted(mdir.glob("*.json")):
                try:
                    m = json.loads(f.read_text(encoding="utf-8"))
                except Exception:
                    continue
                manifests.setdefault(m.get("source", "unknown"), []).append(m)

        sources_cfg = self.cfg.load_yaml(self.cfg.sources_file).get("sources", {})
        canonical = set(self.cfg.load_yaml(self.cfg.alias_file).get("canonical") or [])
        for src, ms in sorted(manifests.items()):
            n = len(ms)
            errs = sum(int(m.get("errors", 0)) for m in ms)
            warns = sum(int(m.get("warnings", 0)) for m in ms)
            rowcount = sum(int(m.get("rows", 0)) for m in ms)
            last = ms[-1].get("run_id", "")
            try:
                last_dt = datetime.strptime(last, "%Y%m%dT%H%M%SZ").replace(
                    tzinfo=timezone.utc)
                lag = max(0, (datetime.now(timezone.utc) - last_dt).days)
                last_iso = last_dt.isoformat(timespec="seconds")
            except Exception:
                lag, last_iso = 0, last
            # schema 漂移：L0 raw 里未被别名表识别的字段数（demo 源故意有中文字段）
            drift = self._count_drift(src, canonical)
            limited = bool((sources_cfg.get(src) or {}).get("rate_limit_qps"))
            score = max(0.0, float(h["base_score"])
                        - errs * float(h["error_penalty"])
                        - warns * float(h["warn_penalty"])
                        - lag * float(h["lag_penalty"])
                        - drift * float(h["drift_penalty"]))
            ratio = score / 100.0
            rows.append(self._health_row(
                src, "price", last_iso, lag, n, rowcount, errs, warns,
                errs / max(n, 1), drift, limited, score,
                self.light(ratio, th),
                f"manifest {n} 份；未识别字段 {drift} 个"
                + ("；已配置限速" if limited else ""), now))

        # ② 派生层：无独立 manifest，runs=0，健康度由台账 suspect 率计算
        by_type: dict[str, list[dict]] = {}
        for r in ledger:
            if r["data_type"] != "price":
                by_type.setdefault(r["data_type"], []).append(r)
        for dt, rs in sorted(by_type.items()):
            total = len(rs)
            suspect = sum(r["status"] == "suspect" for r in rs)
            miss = sum(r["status"] == "missing" for r in rs)
            complete = sum(r["status"] == "complete" for r in rs)
            score = max(0.0, float(h["base_score"])
                        - suspect * float(h["suspect_penalty"]))
            ratio = (complete / total) if total else 0.0
            rows.append(self._health_row(
                "derived", dt, now, 0, 0, total, 0, suspect,
                miss / max(total, 1), 0, False, score,
                self.light(ratio, th),
                f"派生层无独立 manifest；台账 {total} cells / suspect {suspect}",
                now))

        return rows

    @staticmethod
    def _health_row(source, data_type, last, lag, runs, nrows, errs, warns,
                    err_rate, drift, limited, score, light, notes, now) -> dict:
        return {
            "source": source, "data_type": data_type,
            "last_fetched_at": last, "lag_days": int(lag), "runs": int(runs),
            "rows": int(nrows), "errors": int(errs), "warnings": int(warns),
            "error_rate": round(float(err_rate), 6),
            "schema_drift": int(drift), "limited": bool(limited),
            "health_score": round(float(score), 2), "light": light,
            "notes": notes,
            "data_version": "coverage-v0.5", "fetched_at": _now(),
        }

    def _count_drift(self, source: str, canonical: set[str]) -> int:
        """统计 L0 raw payload 中未被别名表识别的字段名数量。"""
        import gzip
        base = self.cfg.raw / f"source={source}" / "dataset=daily"
        if not base.exists():
            return 0
        aliases = self.cfg.load_yaml(self.cfg.alias_file).get("aliases") or {}
        known = set(canonical)
        for vs in aliases.values():
            known.update(str(v) for v in vs)
        unknown: set[str] = set()
        for f in sorted(base.glob("**/*.jsonl.gz"))[:3]:
            try:
                with gzip.open(f, "rt", encoding="utf-8") as fh:
                    for i, line in enumerate(fh):
                        if i >= 5:
                            break
                        payload = json.loads(line).get("payload") or {}
                        for k in payload:
                            if k not in known and k not in ("date", "symbol", "code"):
                                unknown.add(k)
            except Exception:
                continue
        return len(unknown)

    def run(self, start: str = "2024-01-02", end: str = "2024-01-31") -> CoverageResult:
        s, e = _as_date(start), _as_date(end)
        th = self._thresholds()
        trade_dates = self._trade_dates(s, e)
        instruments = _instruments(self.cfg)
        available = set(self.catalog.available())

        if not available:
            raise RuntimeError("尚无落盘数据集，先执行 run / adj / universe / pit")

        expected, fin_expected, notes = _expected_cells(
            self.cfg, self.catalog, s, e, trade_dates, instruments, th)
        actual = _actual_cells(self.catalog, s, e)

        checked_at, now = _iso(), _now()
        ledger: list[dict] = []

        def emit(key, expected_flag, status, flags, value=None):
            sym, d, dt, f = key
            ledger.append({
                "symbol": sym, "cell_date": d, "data_type": dt, "field": f,
                "status": status,
                "quality_flags": ",".join(sorted(set(flags))),
                "expected": expected_flag,
                "checked_at": checked_at,
                "source": "coverage_ledger",
                "data_version": "coverage-v0.5", "fetched_at": now,
            })

        # ① 期望集合内的 cell
        for key in sorted(expected, key=lambda x: (x[0], x[1], x[2], x[3])):
            got = actual.get(key)
            if got is None:
                emit(key, True, "missing", ["no_data"])
                continue
            flags = list(got["flags"])
            if key[2] == "financial":
                k = f"{key[0]}|{self._period_of(key[1])}|{key[3]}"
                want = fin_expected.get(k, 1)
                have = int(got.get("versions", got["value"] or 0))
                if have < want:
                    flags.append("restatement_lost")
            if any(x in flags for x in ("null_value",)):
                emit(key, True, "partial", flags, got["value"])
            elif flags:
                emit(key, True, "suspect", flags, got["value"])
            else:
                emit(key, True, "complete", [], got["value"])

        # ② 实际有、但不在期望集合内的数据（多余 / 越界）
        for key, got in sorted(actual.items(),
                               key=lambda x: (x[0][0], x[0][1], x[0][2], x[0][3])):
            if key in expected:
                continue
            emit(key, False, "suspect", list(got["flags"]) + ["unexpected_cell"],
                 got["value"])

        dash_rows = self._dashboard_rows(ledger, th)
        health_rows = self._source_health_rows(ledger, th)
        rep = check_ledger(ledger, dash_rows, th)

        # 落盘：台账是「单一盘点区间」的快照，跨 dt 分区不能共存。
        # 若只清本次 dt 分区，旧区间（如 --end 01-31）里较晚的 cell 会残留，
        # 主键不同所以去重视图拦不住，看板会把两个区间混算（语义污染）。
        # 因此清空三张表的**全部**分区；L0 raw / manifest 不受影响。
        for layer, ds in (("silver", "silver_coverage_ledger"),
                          ("silver", "silver_source_health"),
                          ("gold", "gold_coverage_dashboard")):
            for f in self.store.files(layer, ds):
                f.unlink()
        self.store.write("silver", "silver_coverage_ledger", ledger, end)
        self.store.write("silver", "silver_source_health", health_rows, end)
        self.store.write("gold", "gold_coverage_dashboard", dash_rows, end)

        overall = next((r for r in dash_rows
                        if r["scope"] == "overall" and r["scope_key"] == "all"), None)
        by_status: dict[str, int] = {}
        by_data_type: dict[str, int] = {}
        for r in ledger:
            by_status[r["status"]] = by_status.get(r["status"], 0) + 1
            by_data_type[r["data_type"]] = by_data_type.get(r["data_type"], 0) + 1

        return CoverageResult(
            start=s, end=e, n_cells=len(ledger), n_expected=len(expected),
            by_status=by_status, by_data_type=by_data_type,
            overall_ratio=overall["coverage_ratio"] if overall else 0.0,
            overall_light=overall["light"] if overall else "红",
            report=rep,
            notes=[Issue("WARN", "view_missing", None, n) for n in notes],
        )

    @staticmethod
    def _period_of(d: date) -> str:
        """cell_date（报告期结束日）→ 配置里的 report_period 字符串。"""
        if (d.month, d.day) == (3, 31):
            return f"{d.year}Q1"
        if (d.month, d.day) == (6, 30):
            return f"{d.year}Q2"
        if (d.month, d.day) == (9, 30):
            return f"{d.year}Q3"
        if (d.month, d.day) == (12, 31):
            return f"{d.year}Q4"
        return d.isoformat()


# ─── 查询接口 ─────────────────────────────────────────────────

class CoverageQuery:
    """看板 / 缺口 / 源健康度的只读查询接口。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.catalog = Catalog(self.cfg)

    def _q(self, sql: str, params: list) -> list[dict]:
        needed = set(re.findall(r"\b((?:bronze|silver|gold)_\w+)\b", sql))
        missing = sorted(needed - set(self.catalog.available()))
        if missing:
            raise RuntimeError(
                f"缺少数据集 {', '.join(missing)}；先执行: "
                "python -m finpipe coverage --start <起始日> --end <结束日>")
        return self.catalog.query_params(sql, params)

    def dashboard(self, scope: str = "all") -> list[dict]:
        sql = "SELECT * FROM gold_coverage_dashboard WHERE 1=1 "
        params: list = []
        if scope in ("overall", "data_type", "symbol"):
            sql += " AND scope = ? "
            params.append(scope)
        sql += (" ORDER BY CASE scope WHEN 'overall' THEN 0 "
                "WHEN 'data_type' THEN 1 ELSE 2 END, scope_key")
        return self._q(sql, params)

    def gaps(self, data_type: str | None = None, symbol: str | None = None,
             status: str | None = None, limit: int = 20,
             include_calendar: bool = False) -> list[dict]:
        # 默认只看非 complete；但显式传 --status 时（含 complete）应能查任意状态，
        # 否则 CLI 允许 complete 却永远返回空，接口自相矛盾。
        sql = ("SELECT symbol, cell_date, data_type, field, status, quality_flags "
               "FROM silver_coverage_ledger WHERE 1=1 ")
        params: list = []
        if not status:
            sql += " AND status <> 'complete' "
        if data_type:
            sql += " AND data_type = ? "; params.append(data_type)
        if symbol:
            sql += " AND symbol = ? "; params.append(symbol)
        if status:
            if status not in STATUSES:
                raise ValueError(f"status 必须是 {STATUSES} 之一")
            sql += " AND status = ? "; params.append(status)
        if not include_calendar:
            sql += " AND symbol <> ? "; params.append(CAL_SYMBOL)
        sql += " ORDER BY cell_date, symbol, data_type, field LIMIT ?"
        params.append(int(limit))
        return self._q(sql, params)

    def health(self) -> list[dict]:
        return self._q(
            "SELECT * FROM silver_source_health ORDER BY source, data_type", [])

    def summary(self) -> dict:
        rows = self._q(
            "SELECT * FROM gold_coverage_dashboard "
            "WHERE scope='overall' AND scope_key='all'", [])
        return rows[0] if rows else {}


def render_html(dash_rows: list[dict], health_rows: list[dict],
                gaps: list[dict], start: date, end: date) -> str:
    """生成零依赖的静态 HTML 看板（内联 CSS，可直接双击打开）。"""
    def esc(x) -> str:
        return (str(x).replace("&", "&amp;").replace("<", "&lt;")
                .replace(">", "&gt;"))
    color = {"绿": "#1a7f4b", "黄": "#b8860b", "红": "#c0392b"}
    overall = next((r for r in dash_rows
                    if r["scope"] == "overall" and r["scope_key"] == "all"), None)
    ratio = overall["coverage_ratio"] if overall else 0.0
    light = overall["light"] if overall else "红"

    def table(headers, rows):
        th = "".join(f"<th>{esc(h)}</th>" for h in headers)
        body = "".join("<tr>" + "".join(f"<td>{esc(c)}</td>" for c in r)
                       + "</tr>" for r in rows)
        return f"<table><thead><tr>{th}</tr></thead><tbody>{body}</tbody></table>"

    dash = [(r["scope"], r["scope_key"], f"{r['coverage_ratio']:.2%}",
             r["light"], r["complete"], r["partial"], r["missing"], r["suspect"])
            for r in dash_rows]
    health = [(r["source"], r["data_type"], r["health_score"], r["light"],
               r["runs"], r["errors"], r["schema_drift"], r["notes"])
              for r in health_rows]
    gap_rows = [(g["symbol"], g["cell_date"], g["data_type"], g["field"],
                 g["status"], g["quality_flags"]) for g in gaps[:50]]

    return f"""<!doctype html><html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>finpipe 覆盖度看板 {start} ~ {end}</title>
<style>
body{{font-family:-apple-system,BlinkMacSystemFont,"WenQuanYi Micro Hei",sans-serif;
margin:0;padding:20px;background:#f6f7f9;color:#222}}
h1{{font-size:20px;margin:0 0 4px}} .sub{{color:#666;font-size:13px;margin-bottom:18px}}
.hero{{display:inline-block;padding:14px 22px;border-radius:12px;background:#fff;
box-shadow:0 1px 4px #0001;margin-bottom:20px}}
.ratio{{font-size:32px;font-weight:700;color:{color.get(light,'#333')}}}
.tag{{display:inline-block;padding:2px 10px;border-radius:10px;color:#fff;
background:{color.get(light,'#333')};font-size:13px;vertical-align:middle}}
section{{background:#fff;border-radius:10px;padding:14px;margin-bottom:16px;
box-shadow:0 1px 3px #0001}} h2{{font-size:15px;margin:0 0 10px}}
table{{width:100%;border-collapse:collapse;font-size:12px}}
th,td{{padding:6px 8px;border-bottom:1px solid #eee;text-align:left}}
th{{background:#fafafa;font-weight:600}} tr:last-child td{{border-bottom:0}}
.ok{{color:#1a7f4b;font-weight:600}} .warn{{color:#b8860b;font-weight:600}}
.bad{{color:#c0392b;font-weight:600}}
</style></head><body>
<h1>finpipe · 覆盖度看板</h1>
<div class="sub">盘点区间 {esc(start)} ~ {esc(end)} · 由 silver_coverage_ledger 持久化台账聚合</div>
<div class="hero"><span class="ratio">{ratio:.2%}</span>
&nbsp;<span class="tag">{esc(light)}</span>
<div class="sub" style="margin:6px 0 0">总覆盖率（complete / 总 cell 数）</div></div>
<section><h2>红黄绿灯（按 scope）</h2>
{table(["scope", "key", "覆盖率", "灯", "complete", "partial", "missing", "suspect"], dash)}
</section>
<section><h2>数据源健康度</h2>
{table(["source", "data_type", "score", "灯", "runs", "errors", "drift", "notes"], health)}
</section>
<section><h2>缺口明细（前 50 条）</h2>
{table(["symbol", "cell_date", "data_type", "field", "status", "flags"], gap_rows)
if gap_rows else "<p class='ok'>无缺口 ✓</p>"}
</section></body></html>"""


# ─── 自动补缺口 ───────────────────────────────────────────────

def auto_gaps(cfg: Config | None = None, start: str = "2024-01-02",
              end: str = "2024-01-31", limit: int = 1000) -> dict:
    """按缺口类型分派到对应重算引擎，补完后再重算台账。

    安全边界：
    - financial 是「单一基准日快照」，自动重跑会用错误的 --end 把数据
      截断得更早（ADR-017），因此只给提示，不自动动。
    - run / adj 会清空整个 dt 分区，所以补数时传的是「全部应有 symbol」，
      不是只传缺失的那几只，否则会把已有数据删掉。
    - 退市股在退市日后本就不该有行情，期望集合已按生命周期裁剪，不会被补。
    """
    cfg = cfg or Config()
    th = cfg.load_yaml(cfg.coverage_file)
    auto_types = set(th["gaps"]["auto_types"])
    q = CoverageQuery(cfg)
    before = q.summary()
    gaps = q.gaps(limit=limit, include_calendar=False)
    by_type: dict[str, set[str]] = {}
    for g in gaps:
        by_type.setdefault(g["data_type"], set()).add(g["symbol"])

    actions: list[str] = []
    skipped: list[str] = []

    if "financial" in by_type:
        skipped.append(
            f"financial {len(by_type['financial'])} 处：请手动执行 "
            "python -m finpipe pit --end <原基准日>（自动重跑会截断基准日）")

    instruments = _instruments(cfg)
    inst_syms = [i["symbol"] for i in instruments]
    # 「全部应有 symbol」= 现有 + 缺口，且必须在 instruments 生命周期内
    have_rows = Catalog(cfg).query(
        "SELECT DISTINCT symbol FROM bronze_daily") if "bronze_daily" in set(
            Catalog(cfg).available()) else []
    have = {r["symbol"] for r in have_rows}
    needed = set()
    for dt in auto_types & set(by_type):
        needed |= by_type[dt]
    all_syms = sorted((have | needed) & set(inst_syms)) or sorted(have)

    from .adj_factor import AdjFactorComputer
    from .pipeline import DailyPipeline
    from .universe import UniverseComputer

    if "price" in (auto_types & set(by_type)):
        DailyPipeline(cfg, "demo").run(all_syms, start, end)
        actions.append(f"price: 重跑 run（{len(all_syms)} 只票）")
    if "adj_price" in (auto_types & set(by_type)):
        AdjFactorComputer(cfg).run(all_syms, start, end)
        actions.append(f"adj_price: 重跑 adj（{len(all_syms)} 只票）")
    if ({"universe", "calendar"} & auto_types & set(by_type)):
        UniverseComputer(cfg).run(start, end)
        actions.append("universe/calendar: 重跑 universe")

    if not actions:
        return {"before": before, "after": before, "actions": [],
                "skipped": skipped, "changed": False}

    res = CoverageComputer(cfg).run(start, end)
    after = CoverageQuery(cfg).summary()
    return {
        "before": before, "after": after,
        "actions": actions, "skipped": skipped,
        "changed": True,
        "result": res,
    }
