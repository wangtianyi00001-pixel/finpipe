"""交易日历 + Historical Universe（L2）。

解决两个回测陷阱：
1. 幸存者偏差 —— 退市股永久保留，get_active_universe(as_of) 返回「当时真正在市」的池子
2. 成分股前视 —— 指数成分用 (effective_date, expiry_date) 区间存储，支持任意日期回溯

两条查询路径互相校验：
  A. 快照路径  silver_universe_daily（高频消费，快）
  B. 事件路径  silver_instruments + silver_lifecycle_events（公告级可审计）
check_universe_consistency() 逐交易日比对两者，不一致即 ERROR。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Iterable

from .config import Config
from .quality import Issue, QualityReport, check_universe
from .sources.universe_sources import (
    DemoUniverseSource, _now, get_universe_source,
)
from .store import Catalog, ParquetStore

# Universe 自己的派生表（adj 的表不在这里，互不清空）
_UNIVERSE_DATASETS = [
    "silver_trade_calendar",
    "silver_instruments",
    "silver_lifecycle_events",
    "silver_universe_daily",
    "silver_index_constituents",
]


# ─── 交易日历 ─────────────────────────────────────────────────

class TradeCalendar:
    """真实 A 股交易日历：周一至周五 且 不在配置休市日中。

    配置覆盖年份之外的区间退回「周一至周五」并给 WARN，不静默假装正确。
    """

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        data = self.cfg.load_yaml(self.cfg.calendar_file)
        self.years: dict[int, dict[str, str]] = {}
        for year, block in (data.get("years") or {}).items():
            self.years[int(year)] = {
                str(h["date"])[:10]: h.get("name", "节假日")
                for h in (block.get("holidays") or [])
            }
        self.fallback = bool(data.get("fallback_to_weekdays", True))
        self.warnings: list[str] = []

    def is_open(self, d: date) -> bool:
        if d.weekday() >= 5:
            return False
        if d.year not in self.years:
            if self.fallback:
                msg = f"{d.year} 年不在日历配置中，退回周一至周五"
                if msg not in self.warnings:
                    self.warnings.append(msg)
                return True
            return False
        return d.isoformat() not in self.years[d.year]

    def holiday_name(self, d: date) -> str:
        if d.weekday() >= 5:
            return "周末"
        return self.years.get(d.year, {}).get(d.isoformat(), "")

    def trading_days(self, start: str | date, end: str | date) -> list[date]:
        d0 = _as_date(start)
        d1 = _as_date(end)
        out, cur = [], d0
        while cur <= d1:
            if self.is_open(cur):
                out.append(cur)
            cur += timedelta(days=1)
        return out

    def materialize(self, start: str, end: str,
                    source: str = "trade_calendar") -> list[dict]:
        """生成区间内**每一天**的日历行（含非交易日），便于回答「为什么休市」。"""
        d0, d1 = _as_date(start), _as_date(end)
        now = _now()
        out, cur = [], d0
        while cur <= d1:
            open_ = self.is_open(cur)
            out.append({
                "trade_date": cur,
                "is_open": open_,
                "holiday_name": "" if open_ else self.holiday_name(cur),
                "source": source,
                "data_version": "calendar-v0.3",
                "fetched_at": now,
            })
            cur += timedelta(days=1)
        return out


# ─── 计算引擎 ─────────────────────────────────────────────────

@dataclass
class UniverseResult:
    trade_dates: list[date] = field(default_factory=list)
    n_instruments: int = 0
    n_events: int = 0
    n_constituents: int = 0
    n_snapshots: int = 0
    n_delisted: int = 0
    report: QualityReport = field(default_factory=QualityReport)
    notes: list[Issue] = field(default_factory=list)

    def render(self) -> str:
        lines = [
            f"  交易日 {len(self.trade_dates)} 天 | 标的 {self.n_instruments} 只 "
            f"(退市 {self.n_delisted}) | 事件 {self.n_events} 条 | "
            f"成分 {self.n_constituents} 条 | 快照 {self.n_snapshots} 行",
            "  " + self.report.render().replace("\n", "\n  "),
        ]
        for n in self.notes:
            lines.append(f"  [WARN] {n.rule} · {n.detail}")
        return "\n".join(lines)


class UniverseComputer:
    """Universe 物化与落盘。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.cfg.init_dirs()
        self.store = ParquetStore(self.cfg)
        self.catalog = Catalog(self.cfg)

    def run(self, start: str, end: str,
            source_name: str = "demo_universe") -> UniverseResult:
        src = get_universe_source(source_name, self.cfg)
        cal = TradeCalendar(self.cfg)
        now = _now()

        instruments = src.fetch_instruments()
        events = src.fetch_events()
        constituents = src.fetch_constituents()
        trade_dates = cal.trading_days(start, end)
        if not trade_dates:
            raise RuntimeError(f"{start} ~ {end} 区间内没有交易日")

        # ── 1. 交易日历 ─────────────────────────────────────
        cal_rows = cal.materialize(start, end)

        # ── 2. 基本信息（退市股只标记，永不删除）─────────────
        inst_rows = []
        for i in instruments:
            inst_rows.append({
                "symbol": i.symbol, "name": i.name, "market": i.market,
                "industry": i.industry, "list_date": i.list_date,
                "delist_date": i.delist_date,
                "status": "DELISTED" if i.delist_date else "LISTED",
                "source": source_name, "data_version": "universe-v0.3",
                "fetched_at": now,
            })

        # ── 3. 生命周期事件（退市原因并入 detail）────────────
        reason = {i.symbol: i.delist_reason for i in instruments}
        ev_rows = []
        for idx, e in enumerate(events, 1):
            detail = e.detail
            if e.event_type == "delist" and reason.get(e.symbol) \
                    and reason[e.symbol] not in detail:
                detail = f"{detail}｜{reason[e.symbol]}"
            ev_rows.append({
                # 序号零填充：让 event_id 的字典序 == 事件生成顺序，
                # 这样 SQL 的 ORDER BY event_id DESC 与 Python 侧按序取最后一条
                # 必然指向同一事件（同日多条 ST 类事件时不会各判各的）。
                "event_id": f"evt-{e.symbol}-{e.event_date.isoformat()}-{e.event_type}-{idx:04d}",
                "symbol": e.symbol, "event_type": e.event_type,
                "event_date": e.event_date, "event_detail": detail,
                "source": source_name, "data_version": "universe-v0.3",
                "fetched_at": now,
            })

        # ── 4. 指数成分（区间式，is_current 冗余加速查询）────
        con_rows = [{
            "index_code": c.index_code, "symbol": c.symbol,
            "effective_date": c.effective_date, "expiry_date": c.expiry_date,
            "weight": c.weight, "is_current": c.expiry_date is None,
            "adjust_reason": c.adjust_reason,
            "source": source_name, "data_version": "universe-v0.3",
            "fetched_at": now,
        } for c in constituents]

        # ── 5. 每日全量状态快照 ─────────────────────────────
        # 从 instruments + events 推导；含退市股但标 is_delisted=True，
        # 查询路径统一 WHERE is_delisted = FALSE。
        snap_rows = []
        for d in trade_dates:
            for i in instruments:
                if i.list_date > d:
                    continue
                is_delisted = i.delist_date is not None and i.delist_date <= d
                is_st = _is_st_at(ev_rows, i.symbol, d)
                snap_rows.append({
                    "trade_date": d, "symbol": i.symbol, "name": i.name,
                    "status": "DELISTED" if is_delisted else ("ST" if is_st else "LISTED"),
                    "is_st": is_st, "is_delisted": is_delisted,
                    "list_date": i.list_date,
                    "source": f"universe@{source_name}",
                    "data_version": "universe-v0.3", "fetched_at": now,
                })

        # ── 6. 落盘（派生层幂等，L0/L1 不动）───────────────
        for ds in _UNIVERSE_DATASETS:
            self.store.clear_partition("silver", ds, end)
        payload = {
            "silver_trade_calendar": cal_rows,
            "silver_instruments": inst_rows,
            "silver_lifecycle_events": ev_rows,
            "silver_universe_daily": snap_rows,
            "silver_index_constituents": con_rows,
        }
        for ds, rows in payload.items():
            self.store.write("silver", ds, rows, end)

        # ── 7. 校验 ────────────────────────────────────────
        rep = check_universe(
            instruments=inst_rows, events=ev_rows,
            snapshots=snap_rows, constituents=con_rows,
            trade_dates=trade_dates, calendar=cal,
            calendar_rows=cal_rows,
        )
        notes = [Issue("WARN", "calendar_fallback", None, w) for w in cal.warnings]

        return UniverseResult(
            trade_dates=trade_dates,
            n_instruments=len(inst_rows), n_events=len(ev_rows),
            n_constituents=len(con_rows), n_snapshots=len(snap_rows),
            n_delisted=sum(1 for i in instruments if i.delist_date),
            report=rep, notes=notes,
        )


def _is_st_at(ev_rows: list[dict], symbol: str, d: date) -> bool:
    """取 <= d 的最后一条 st/star/resume 事件，判断是否仍处于 ST。

    tie-break 用 (event_date, event_id)，与 check_universe._derive_active
    及 SQL 的 ORDER BY event_date DESC, event_id DESC 完全一致。
    """
    latest_key: tuple[date, str] | None = None
    latest_type = ""
    for e in ev_rows:
        if e["symbol"] != symbol or e["event_type"] not in ("st", "star", "resume"):
            continue
        if e["event_date"] > d:
            continue
        key = (e["event_date"], str(e["event_id"]))
        if latest_key is None or key > latest_key:
            latest_key, latest_type = key, e["event_type"]
    return latest_type in ("st", "star")


# ─── PIT 查询接口 ─────────────────────────────────────────────

class UniverseQuery:
    """回测唯一应调用的股票池接口。所有查询都把 as_of 规整到最近交易日。"""

    def __init__(self, cfg: Config | None = None, con=None):
        self.cfg = cfg or Config()
        self.catalog = Catalog(self.cfg)
        self._con = con          # 回测审计复用连接，避免反复重建视图

    def _q(self, sql: str, params: list) -> list[dict]:
        """参数化查询 + 缺表友好提示。

        DuckDB 的「表不存在」是 CatalogException，CLI 的通用异常处理捕获不到，
        会直接甩 traceback。这里查询前先核对视图，给出可操作的命令提示。
        """
        if self._con is not None:
            return self.catalog.query_on(self._con, sql, params)
        import re
        needed = set(re.findall(r"\b((?:bronze|silver|gold)_\w+)\b", sql))
        missing = sorted(needed - set(self.catalog.available()))
        if missing:
            raise RuntimeError(
                f"缺少数据集 {', '.join(missing)}；先执行: "
                "python -m finpipe universe --start <起始日> --end <结束日>"
                "（行情/复权数据则先执行 run / adj）"
            )
        return self.catalog.query_params(sql, params)

    def _resolve_as_of(self, as_of: date) -> date:
        rows = self._q(
            "SELECT MAX(trade_date) AS d FROM silver_trade_calendar "
            "WHERE is_open = TRUE AND trade_date <= CAST(? AS DATE)",
            [as_of],
        )
        if not rows or rows[0]["d"] is None:
            raise RuntimeError(
                f"交易日历无 {as_of} 及之前的数据，先执行: "
                "python -m finpipe universe --start ... --end ..."
            )
        return _as_date(rows[0]["d"])

    def trading_days(self, start: str | date, end: str | date) -> list[date]:
        rows = self._q(
            "SELECT trade_date FROM silver_trade_calendar "
            "WHERE is_open = TRUE AND trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE) "
            "ORDER BY trade_date",
            [_as_date(start), _as_date(end)],
        )
        return [_as_date(r["trade_date"]) for r in rows]

    def get_active_universe(self, as_of: date,
                            include_st: bool = False,
                            min_listing_days: int = 0):
        """截至 as_of 的有效股票池（防幸存者偏差）。

        取 <= as_of 的最近交易日快照，过滤退市/ST/次新股。
        """
        d = self._resolve_as_of(as_of)
        sql = (
            "SELECT symbol, name, status, is_st, list_date, "
            "DATE_DIFF('day', list_date, CAST(? AS DATE)) AS listing_days "
            "FROM silver_universe_daily "
            "WHERE trade_date = CAST(? AS DATE) AND is_delisted = FALSE "
        )
        params: list = [d, d]
        if not include_st:
            sql += " AND is_st = FALSE "
        if min_listing_days > 0:
            sql += " AND DATE_DIFF('day', list_date, CAST(? AS DATE)) >= ? "
            params += [d, min_listing_days]
        sql += " ORDER BY symbol"
        return self._q(sql, params)

    def get_active_universe_from_events(self, as_of: date):
        """独立审计路径：不读快照，直接从 instruments + lifecycle_events 推导。

        与 get_active_universe() 互为对照，结果集必须一致。
        """
        d = self._resolve_as_of(as_of)
        sql = """
            WITH ranked AS (
                SELECT symbol, event_type,
                       ROW_NUMBER() OVER (
                           PARTITION BY symbol
                           ORDER BY event_date DESC, event_id DESC
                       ) AS rn
                FROM silver_lifecycle_events
                WHERE event_type IN ('st','star','resume')
                  AND event_date <= CAST(? AS DATE)
            ), st AS (
                SELECT symbol FROM ranked
                WHERE rn = 1 AND event_type IN ('st','star')
            )
            SELECT i.symbol, i.name,
                   (s.symbol IS NOT NULL) AS is_st, i.list_date
            FROM silver_instruments i
            LEFT JOIN st s ON i.symbol = s.symbol
            WHERE i.list_date <= CAST(? AS DATE)
              AND (i.delist_date IS NULL OR i.delist_date > CAST(? AS DATE))
            ORDER BY i.symbol
        """
        return self._q(sql, [d, d, d])

    def get_index_constituents(self, index_code: str, as_of: date,
                               include_weight: bool = False):
        """截至 as_of 的指数成分（杜绝用今天的成分回测历史）。"""
        d = self._resolve_as_of(as_of)
        cols = "symbol, effective_date, expiry_date, adjust_reason" \
            + (", weight" if include_weight else "")
        sql = (
            f"SELECT {cols} FROM silver_index_constituents "
            "WHERE index_code = ? "
            "AND effective_date <= CAST(? AS DATE) "
            "AND (expiry_date IS NULL OR expiry_date > CAST(? AS DATE)) "
            "ORDER BY symbol"
        )
        return self._q(sql, [index_code, d, d])

    def get_delisted_stocks(self, start: date | None = None,
                            end: date | None = None):
        sql = (
            "SELECT i.symbol, i.name, i.list_date, i.delist_date, "
            "DATE_DIFF('day', i.list_date, i.delist_date) AS days_listed, "
            "MAX(e.event_detail) AS delist_reason "
            "FROM silver_instruments i "
            "LEFT JOIN silver_lifecycle_events e "
            "  ON i.symbol = e.symbol AND e.event_type = 'delist' "
            "WHERE i.delist_date IS NOT NULL "
        )
        params: list = []
        if start:
            sql += " AND i.delist_date >= CAST(? AS DATE) "
            params.append(start)
        if end:
            sql += " AND i.delist_date <= CAST(? AS DATE) "
            params.append(end)
        sql += " GROUP BY 1,2,3,4,5 ORDER BY i.delist_date DESC"
        return self._q(sql, params)

    def get_st_history(self, symbol: str | None = None):
        sql = (
            "SELECT symbol, event_date AS st_start_date, event_detail "
            "FROM silver_lifecycle_events WHERE event_type IN ('st','star') "
        )
        params: list = []
        if symbol:
            sql += " AND symbol = ? "
            params.append(symbol)
        sql += " ORDER BY symbol, event_date"
        return self._q(sql, params)

    def get_lifecycle(self, symbol: str) -> dict:
        inst = self._q(
            "SELECT * FROM silver_instruments WHERE symbol = ?", [symbol])
        ev = self._q(
            "SELECT event_type, event_date, event_detail "
            "FROM silver_lifecycle_events WHERE symbol = ? ORDER BY event_date", [symbol])
        con = self._q(
            "SELECT index_code, effective_date, expiry_date "
            "FROM silver_index_constituents WHERE symbol = ? ORDER BY effective_date", [symbol])
        return {"basic": inst[0] if inst else {}, "events": ev, "constituents": con}

    def get_backtest_universe(self, as_of: date,
                              index_code: str | None = None,
                              include_st: bool = False,
                              min_listing_days: int = 60):
        """回测组合入口：指数成分（可选）+ ST 过滤 + 上市天数过滤。"""
        pool = self.get_active_universe(
            as_of, include_st=include_st, min_listing_days=min_listing_days)
        active = {r["symbol"]: r for r in pool}
        if index_code:
            cons = self.get_index_constituents(index_code, as_of)
            return [active[c["symbol"]] for c in cons if c["symbol"] in active]
        return list(active.values())


def _as_date(v) -> date:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


__all__ = [
    "TradeCalendar", "UniverseComputer", "UniverseResult", "UniverseQuery",
    "DemoUniverseSource",
]
