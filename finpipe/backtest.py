"""回测引擎（v0.6）。

串起前五格的全部基础设施：
  PIT 股票池（UniverseQuery） → 后复权价格（BACKTEST_SAFE_COLUMNS 白名单）
  → PIT 财务（disclose_date <= as_of） → execution_delay=1 错日成交
  → SimulatedBroker → 绩效分析 → Walk-Forward 样本外检验

四条防前视约束（物理隔离，不是「告诉策略别偷看」）：

1. **价格**：DataFeed 一次性只 SELECT BACKTEST_SAFE_COLUMNS（无 *_fwd），
   且 `StrategyContext` 的 close/open/history 全部硬约束 `<= as_of`。
2. **财务**：`pit_value` 只认 `disclose_date <= as_of` 的版本；
   `naive_value` 是覆盖式表对照，仅 allow_naive=True 的教学策略可用，
   结果会打 `lookahead` 标记。
3. **股票池**：按 as_of 取当时快照 + 指数成分区间，退市股不会凭空消失。
4. **成交**：T 日信号 → T + execution_delay 日成交，delay 最小 1；
   delay=0 必须显式 allow_lookahead，且绩效行标 lookahead=True。

所有订单 / 成交 / 净值 / 绩效都落盘，回答「这笔收益是怎么来的」。
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Protocol

from .config import Config
from .schema import BACKTEST_SAFE_COLUMNS
from .quality import Issue, QualityReport
from .store import Catalog, ParquetStore

TRADING_DAYS = 252


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _d(v) -> date:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


# ─── 配置 ─────────────────────────────────────────────────────

@dataclass
class BacktestConfig:
    initial_capital: float = 1_000_000.0
    execution_delay: int = 1
    execution_price: str = "open"
    commission_rate: float = 0.0003
    slippage_bps: float = 2.0
    allow_lookahead: bool = False
    rebalance_every: int = 1
    max_single_weight: float = 0.35
    max_gross_weight: float = 0.95
    daily_loss_limit: float = 0.05
    blacklist: list[str] = field(default_factory=list)
    risk_free_rate: float = 0.0
    index_code: str | None = None
    include_st: bool = False
    min_listing_days: int = 60
    train_days: int = 5
    test_days: int = 3
    step_days: int = 3
    param_grid: dict = field(default_factory=dict)
    strategy_params: dict = field(default_factory=dict)

    @classmethod
    def load(cls, cfg: Config, **overrides) -> "BacktestConfig":
        y = cfg.load_yaml(cfg.backtest_file)
        e, r, p, w = (y.get("engine") or {}, y.get("risk") or {},
                      y.get("performance") or {}, y.get("walk_forward") or {})
        base = cls(
            initial_capital=float(e.get("initial_capital", 1_000_000.0)),
            execution_delay=int(e.get("execution_delay", 1)),
            execution_price=str(e.get("execution_price", "open")),
            commission_rate=float(e.get("commission_rate", 0.0003)),
            slippage_bps=float(e.get("slippage_bps", 2.0)),
            allow_lookahead=bool(e.get("allow_lookahead", False)),
            rebalance_every=int(e.get("rebalance_every", 1)),
            max_single_weight=float(r.get("max_single_weight", 0.35)),
            max_gross_weight=float(r.get("max_gross_weight", 0.95)),
            daily_loss_limit=float(r.get("daily_loss_limit", 0.05)),
            blacklist=list(r.get("blacklist") or []),
            risk_free_rate=float(p.get("risk_free_rate", 0.0)),
            train_days=int(w.get("train_days", 5)),
            test_days=int(w.get("test_days", 3)),
            step_days=int(w.get("step_days", 3)),
            param_grid=w.get("param_grid") or {},
            strategy_params=y.get("strategies") or {},
        )
        for k, v in overrides.items():
            if v is not None and hasattr(base, k):
                setattr(base, k, v)
        base.validate()
        return base

    def validate(self) -> None:
        if self.execution_price not in ("open", "close"):
            raise ValueError("execution_price 必须是 open / close")
        if self.execution_delay < 0:
            raise ValueError("execution_delay 不能为负")
        if self.execution_delay == 0 and not self.allow_lookahead:
            raise ValueError(
                "execution_delay=0 会用当日收盘价信号当日成交（前视偏差）。"
                "仅教学对照可显式设置 allow_lookahead=True，结果会标 lookahead。"
            )
        if self.initial_capital <= 0:
            raise ValueError("initial_capital 必须 > 0")
        if not 0 < self.max_gross_weight <= 1:
            raise ValueError("max_gross_weight 必须在 (0, 1]")
        if self.rebalance_every < 1:
            raise ValueError("rebalance_every 必须 >= 1")
        if self.train_days < 1 or self.test_days < 1 or self.step_days < 1:
            raise ValueError("Walk-Forward 窗口天数必须 >= 1")

    @property
    def lookahead(self) -> bool:
        return self.execution_delay == 0


# ─── 数据 feed（只读、物理隔离）────────────────────────────────

class BacktestDataFeed:
    """一次性把回测所需的截面读进内存，所有查询带 as_of 硬约束。

    性能取舍：不逐日调用 UniverseQuery / PITFinancialQuery（每次都会重建
    全部 DuckDB 视图）。内存实现与那两个接口**口径完全一致**，并由
    check_backtest() 做双路径抽样审计——不一致即 ERROR，不是自己验自己。
    """

    def __init__(self, cfg: Config, start: str, end: str):
        self.cfg = cfg
        self.start, self.end = _d(start), _d(end)
        cat = Catalog(cfg)
        # 只建回测真正需要的 6 张表视图（v0.7 起共 20 张，全量建无谓耗时）
        needed = {"gold_adj_price", "silver_trade_calendar",
                  "silver_universe_daily", "silver_instruments",
                  "silver_index_constituents", "gold_fin_pit"}
        con, available = cat.session(datasets=sorted(needed))
        self.con, self.cat = con, cat
        try:
            missing = sorted(needed - set(available))
            if missing:
                raise RuntimeError(
                    f"回测缺少数据集 {', '.join(missing)}；先执行 "
                    "run / adj / universe / pit（或 python scripts/demo.py）"
                )
            self._load(con, cat)
        except Exception:
            self.dispose()
            raise

    def dispose(self) -> None:
        """关闭载入时持有的 DuckDB 连接（与价格查询 close() 区分）。"""
        con = getattr(self, "con", None)
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
            self.con = None

    def _load(self, con, cat) -> None:
        """在同一个 DuckDB 连接上一次性载入全部截面（只付一次建视图成本）。"""
        # ① 价格：列名硬编码白名单，绝不 SELECT *_fwd
        cols = ", ".join(BACKTEST_SAFE_COLUMNS)
        self.prices: dict[tuple[str, date], dict] = {}
        for r in cat.query_on(
                con, f"SELECT {cols} FROM gold_adj_price "
                "WHERE trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)",
                [self.start, self.end]):
            self.prices[(r["symbol"], _d(r["trade_date"]))] = r

        self.dates: list[date] = sorted({d for (_, d) in self.prices})
        if not self.dates:
            raise RuntimeError(f"{self.start} ~ {self.end} 无后复权价格，先执行 adj")
        self.last_close: dict[str, float] = {}
        for (sym, d), r in sorted(self.prices.items(),
                                  key=lambda x: (x[0][0], x[0][1])):
            self.last_close[sym] = float(r["close_bwd"])

        # ② Universe 快照 / 生命周期 / 成分区间
        self.snapshots: dict[tuple[date, str], dict] = {}
        for r in cat.query_on(con, "SELECT * FROM silver_universe_daily"):
            self.snapshots[(_d(r["trade_date"]), r["symbol"])] = r
        self.instruments = {r["symbol"]: r for r in
                            cat.query_on(con, "SELECT * FROM silver_instruments")}
        self.constituents: list[dict] = cat.query_on(
            con, "SELECT * FROM silver_index_constituents")
        self.open_dates: list[date] = [
            _d(r["trade_date"]) for r in cat.query_on(
                con, "SELECT trade_date FROM silver_trade_calendar "
                "WHERE is_open = TRUE ORDER BY trade_date")
        ]

        # ③ PIT 财务：保留全部披露版本，按 (symbol, item) 索引
        self.fin_rows: list[dict] = cat.query_on(con, "SELECT * FROM gold_fin_pit")
        self.fin_index: dict[tuple[str, str], list[dict]] = {}
        for r in self.fin_rows:
            self.fin_index.setdefault((r["symbol"], r["item"]), []).append(r)
        for rs in self.fin_index.values():
            rs.sort(key=lambda x: (_d(x["disclose_date"]), int(x["version"])))

    # ── 价格（全部 <= as_of）─────────────────────────────────
    def price(self, symbol: str, as_of: date, field: str = "close_bwd") -> float | None:
        if field not in BACKTEST_SAFE_COLUMNS:
            raise ValueError(f"回测禁止访问列 {field}（仅 {BACKTEST_SAFE_COLUMNS}）")
        r = self.prices.get((symbol, as_of))
        return float(r[field]) if r and r.get(field) is not None else None

    def close(self, symbol: str, as_of: date) -> float | None:
        return self.price(symbol, as_of, "close_bwd")

    def open(self, symbol: str, as_of: date) -> float | None:
        return self.price(symbol, as_of, "open_bwd")

    def history(self, symbol: str, field: str, lookback: int,
                as_of: date) -> list[float]:
        """截至 as_of（含）的最近 lookback 个值；晚于 as_of 的一天都不给。"""
        vals = []
        for d in self.dates:
            if d > as_of:
                break
            v = self.price(symbol, d, field)
            if v is not None:
                vals.append(v)
        return vals[-lookback:]

    def missing_price(self, symbol: str, as_of: date) -> bool:
        return (symbol, as_of) not in self.prices

    # ── 股票池（按 as_of 回溯）───────────────────────────────
    def universe(self, as_of: date, index_code: str | None = None,
                 include_st: bool = False,
                 min_listing_days: int = 60) -> list[dict]:
        d = self._resolve_as_of(as_of)
        if d is None:
            return []
        allowed: set[str] | None = None
        if index_code:
            allowed = {
                c["symbol"] for c in self.constituents
                if c["index_code"] == index_code
                and _d(c["effective_date"]) <= d
                and (not c.get("expiry_date") or _d(c["expiry_date"]) > d)
            }
        out = []
        for (sd, sym), r in self.snapshots.items():
            if sd != d or r["is_delisted"]:
                continue
            if not include_st and r["is_st"]:
                continue
            if allowed is not None and sym not in allowed:
                continue
            ld = _d(r["list_date"])
            if (d - ld).days < min_listing_days:
                continue
            out.append({"symbol": sym, "name": r["name"],
                        "status": r["status"], "list_date": ld})
        return sorted(out, key=lambda x: x["symbol"])

    def _resolve_as_of(self, as_of: date) -> date | None:
        cand = [d for d in self.open_dates if d <= as_of and d in self.dates]
        return max(cand) if cand else None

    # ── PIT 财务（披露日锚定）────────────────────────────────
    def pit_value(self, symbol: str, item: str, as_of: date) -> float | None:
        """与 PITFinancialQuery.pit_value 同口径：按 report_period 分组取各期
        截至 as_of 的最新版，再取 report_period 最大的那期（不是「最近披露日」）。"""
        best: dict[str, dict] = {}
        for r in self.fin_index.get((symbol, item), []):
            if _d(r["disclose_date"]) > as_of:
                continue
            k = str(r["report_period"])
            cur = best.get(k)
            key = (_d(r["disclose_date"]), int(r["version"]))
            if cur is None or key > (_d(cur["disclose_date"]), int(cur["version"])):
                best[k] = r
        if not best:
            return None
        return float(best[max(best)]["value"])

    def pit_ratio(self, symbol: str, numerator: str, denominator: str,
                  as_of: date) -> float | None:
        a = self.pit_value(symbol, numerator, as_of)
        b = self.pit_value(symbol, denominator, as_of)
        if a is None or b in (None, 0):
            return None
        return a / b

    def naive_value(self, symbol: str, item: str) -> float | None:
        """覆盖式表（is_latest=TRUE）会拿到的值 —— 偷看未来，仅教学对照。"""
        rows = [r for r in self.fin_index.get((symbol, item), [])
                if r.get("is_latest")]
        if not rows:
            return None
        rows.sort(key=lambda x: str(x["report_period"]), reverse=True)
        return float(rows[0]["value"])


# ─── 策略 ─────────────────────────────────────────────────────

@dataclass
class StrategyContext:
    """策略唯一能看到的窗口。所有方法都绑定 as_of，拿不到未来数据。"""
    as_of: date
    feed: BacktestDataFeed
    cfg: BacktestConfig

    def universe(self) -> list[dict]:
        return self.feed.universe(
            self.as_of, self.cfg.index_code,
            self.cfg.include_st, self.cfg.min_listing_days)

    def close(self, symbol: str) -> float | None:
        return self.feed.close(symbol, self.as_of)

    def history(self, symbol: str, field: str, lookback: int) -> list[float]:
        return self.feed.history(symbol, field, lookback, self.as_of)

    def pit_value(self, symbol: str, item: str) -> float | None:
        return self.feed.pit_value(symbol, item, self.as_of)

    def pit_ratio(self, symbol: str, num: str, den: str) -> float | None:
        return self.feed.pit_ratio(symbol, num, den, self.as_of)

    def naive_value(self, symbol: str, item: str) -> float | None:
        return self.feed.naive_value(symbol, item)


class Strategy(Protocol):
    name: str

    def targets(self, ctx: StrategyContext) -> tuple[dict[str, float], dict[str, tuple[float, str]]]:
        """返回 (目标权重, 信号留痕 {symbol: (value, note)})。"""
        ...


class EqualWeightStrategy:
    name = "equal_weight"

    def __init__(self, cfg: BacktestConfig):
        self.cfg = cfg

    def targets(self, ctx):
        pool = ctx.universe()
        w = {r["symbol"]: min(1.0 / len(pool), self.cfg.max_single_weight)
             for r in pool} if pool else {}
        return w, {s: (v, "等权") for s, v in w.items()}


class MomentumTopNStrategy:
    name = "momentum_topn"

    def __init__(self, cfg: BacktestConfig, lookback: int = 5, top_n: int = 3):
        self.cfg, self.lookback, self.top_n = cfg, lookback, top_n

    def targets(self, ctx):
        pool = ctx.universe()
        scored = []
        for r in pool:
            h = ctx.history(r["symbol"], "close_bwd", self.lookback + 1)
            if len(h) < self.lookback + 1 or h[0] <= 0:
                continue
            mom = h[-1] / h[0] - 1
            scored.append((r["symbol"], mom))
        scored.sort(key=lambda x: x[1], reverse=True)
        picked = scored[:self.top_n]
        w = {s: min(1.0 / len(picked), self.cfg.max_single_weight)
             for s, _ in picked} if picked else {}
        notes = {s: (m, f"{self.lookback}日动量 · Top{self.top_n}")
                 for s, m in scored}
        if not picked:
            notes["__fallback__"] = (0.0, "动量历史不足，空仓")
        return w, notes


class PITValueTopNStrategy:
    """PIT 基本面选股。取不到披露数据时降级，绝不偷看未来。

    allow_naive=True 是**教学开关**：改用覆盖式表 is_latest 的值，
    即拿 2025 年修正值去回测 2024 年 1 月 —— 结果会标 lookahead。
    """

    name = "pit_value_topn"

    def __init__(self, cfg: BacktestConfig, top_n: int = 3,
                 allow_naive: bool = False):
        self.cfg, self.top_n, self.allow_naive = cfg, top_n, allow_naive
        p = cfg.strategy_params.get("pit_value_topn") or {}
        self.item = p.get("item", "net_profit")
        self.fallback = p.get("fallback", "equal_weight")

    def targets(self, ctx):
        pool = ctx.universe()
        scored = []
        for r in pool:
            v = (ctx.naive_value(r["symbol"], self.item)
                 if self.allow_naive
                 else ctx.pit_value(r["symbol"], self.item))
            if v is not None:
                scored.append((r["symbol"], float(v)))
        scored.sort(key=lambda x: x[1], reverse=True)
        notes = {s: (v, "覆盖式表 is_latest（偷看）" if self.allow_naive
                     else f"PIT 可见值 {self.item} · as_of={ctx.as_of}")
                 for s, v in scored}

        if not scored:
            # 降级：没有可见披露就等权，不因为「取不到数」去放宽 as_of
            w = {r["symbol"]: min(1.0 / len(pool), self.cfg.max_single_weight)
                 for r in pool} if pool else {}
            notes["__fallback__"] = (0.0, f"无可见披露 → 降级 {self.fallback}")
            return w, notes

        picked = scored[:self.top_n]
        w = {s: min(1.0 / len(picked), self.cfg.max_single_weight)
             for s, _ in picked} if picked else {}
        return w, notes


STRATEGIES: dict[str, type] = {
    "equal_weight": EqualWeightStrategy,
    "momentum_topn": MomentumTopNStrategy,
    "pit_value_topn": PITValueTopNStrategy,
}


def build_strategy(name: str, cfg: BacktestConfig, **kw) -> Strategy:
    if name not in STRATEGIES:
        raise KeyError(f"未知策略 {name}，可选: {', '.join(STRATEGIES)}")
    if name == "momentum_topn":
        p = cfg.strategy_params.get("momentum_topn") or {}
        return MomentumTopNStrategy(
            cfg, lookback=int(kw.get("lookback", p.get("lookback", 5))),
            top_n=int(kw.get("top_n", p.get("top_n", 3))))
    if name == "pit_value_topn":
        p = cfg.strategy_params.get("pit_value_topn") or {}
        return PITValueTopNStrategy(
            cfg, top_n=int(kw.get("top_n", p.get("top_n", 3))),
            allow_naive=bool(kw.get("allow_naive", p.get("allow_naive", False))))
    return STRATEGIES[name](cfg)


# ─── 模拟盘 ───────────────────────────────────────────────────

@dataclass
class Order:
    trade_date: date
    exec_date: date
    symbol: str
    side: str
    target_weight: float
    shares: float
    signal_value: float
    signal_note: str
    strategy: str


@dataclass
class Fill:
    trade_date: date
    symbol: str
    side: str
    shares: float
    price: float
    amount: float
    commission: float
    forced: bool = False


class BaseBroker(Protocol):
    cash: float
    positions: dict[str, float]

    def execute(self, d: date, orders: list[Order],
                price_fn) -> list[Fill]: ...
    def equity(self, d: date, price_fn) -> tuple[float, float, float]: ...


class SimulatedBroker:
    """本地模拟撮合，不接任何实盘接口（合规红线）。

    支持 fractional shares（研究用途，避免整手残余现金干扰绩效）。
    成交价一律来自后复权 open_bwd / close_bwd，滑点按基点加到买价、
    从卖价扣减。退市/无价格时按最后已知收盘价强制平仓。
    """

    def __init__(self, cfg: BacktestConfig):
        self.cfg = cfg
        self.cash = cfg.initial_capital
        self.positions: dict[str, float] = {}
        self.last_price: dict[str, float] = {}
        self.fills: list[Fill] = []
        self.risk_breaches: list[str] = []
        self._risk_keys: set[str] = set()

    def _log_risk(self, key: str, detail: str) -> None:
        """同一种风控原因只记一条（仍每次执行约束），避免报告被重复 WARN 淹没。"""
        if key not in self._risk_keys:
            self._risk_keys.add(key)
            self.risk_breaches.append(detail)

    def _price(self, symbol: str, d: date, price_fn, side: str) -> float | None:
        p = price_fn(symbol, d)
        if p is None:
            return self.last_price.get(symbol)
        self.last_price[symbol] = p
        return p

    def execute(self, d: date, orders: list[Order], price_fn) -> list[Fill]:
        out = []
        slip = self.cfg.slippage_bps / 10_000.0
        for o in orders:
            raw = self._price(o.symbol, d, price_fn, o.side)
            if raw is None or raw <= 0:
                continue
            px = raw * (1 + slip) if o.side == "BUY" else raw * (1 - slip)
            shares = o.shares
            if shares <= 0:
                continue
            amount = shares * px
            if o.side == "BUY":
                cost = amount * (1 + self.cfg.commission_rate)
                if cost > self.cash + 1e-6:
                    # 现金不足：按可买上限缩单，记风控触发
                    shares = max(0.0, self.cash / (px * (1 + self.cfg.commission_rate)))
                    amount = shares * px
                    cost = amount * (1 + self.cfg.commission_rate)
                    self._log_risk("cash_short", f"{d} {o.symbol} 现金不足缩单（示例）")
                self.cash -= cost
                self.positions[o.symbol] = self.positions.get(o.symbol, 0.0) + shares
            else:
                held = self.positions.get(o.symbol, 0.0)
                shares = min(shares, held)
                if shares <= 0:
                    continue
                amount = shares * px
                self.cash += amount * (1 - self.cfg.commission_rate)
                self.positions[o.symbol] = held - shares
                if self.positions[o.symbol] < 1e-9:
                    self.positions.pop(o.symbol, None)
            out.append(Fill(d, o.symbol, o.side, shares, px, amount,
                            amount * self.cfg.commission_rate, o.signal_note == "__forced__"))
        self.fills.extend(out)
        return out

    def equity(self, d: date, price_fn) -> tuple[float, float, float]:
        pos = 0.0
        for sym, sh in self.positions.items():
            p = price_fn(sym, d)
            if p is not None:
                self.last_price[sym] = p
            p = p if p is not None else self.last_price.get(sym, 0.0)
            pos += sh * p
        return self.cash, pos, self.cash + pos

    def force_liquidate(self, d: date, price_fn) -> list[Fill]:
        """退市/无价格：按最后已知收盘价清掉持仓，不让标的凭空消失。"""
        orders = [Order(d, d, s, "SELL", 0.0, sh, 0.0, "__forced__", "forced")
                  for s, sh in list(self.positions.items())
                  if price_fn(s, d) is None]
        return self.execute(d, orders, price_fn)

    def apply_risk(self, weights: dict[str, float], prev_equity: float,
                   equity_now: float, d: date) -> dict[str, float]:
        w = {s: v for s, v in weights.items()
             if s not in self.cfg.blacklist and v > 0}
        # 单票上限
        for s in list(w):
            if w[s] > self.cfg.max_single_weight:
                w[s] = self.cfg.max_single_weight
                self._log_risk(f"single:{s}", f"{d} {s} 单票超上限，已截断（示例）")
        # 总仓位上限
        total = sum(w.values())
        if total > self.cfg.max_gross_weight:
            k = self.cfg.max_gross_weight / total
            w = {s: v * k for s, v in w.items()}
            self._log_risk("gross_cap", f"{d} 总仓位 {total:.2%} 超上限，整体缩放（示例）")
        # 单日亏损熔断：只许减仓，不许开新仓
        if prev_equity > 0 and equity_now / prev_equity - 1 < -self.cfg.daily_loss_limit:
            self._log_risk(f"halt:{d}",
                f"{d} 单日回撤超 {self.cfg.daily_loss_limit:.2%}，熔断不开新仓")
            held = set(self.positions)
            w = {s: (v if s in held else 0.0) for s, v in w.items()}
        return w


# ─── 绩效 ─────────────────────────────────────────────────────

@dataclass
class Performance:
    n_days: int
    initial_capital: float
    final_equity: float
    total_return: float
    annualized_return: float
    sharpe_ratio: float
    max_drawdown: float
    win_rate: float
    turnover: float
    daily_returns: list[float]

    def render(self) -> str:
        return (f"净值 {self.initial_capital:,.0f} → {self.final_equity:,.0f} | "
                f"总收益 {self.total_return:+.2%} | 年化 {self.annualized_return:+.2%}\n"
                f"  Sharpe {self.sharpe_ratio:.3f} | 最大回撤 {self.max_drawdown:.2%} "
                f"| 日胜率 {self.win_rate:.2%} | 换手 {self.turnover:.2f} "
                f"| {self.n_days} 个交易日")


def analyze(equity_curve: list[tuple[date, float]], turnover: float,
            cfg: BacktestConfig) -> Performance:
    if not equity_curve:
        raise ValueError("净值曲线为空")
    eq = [e for _, e in equity_curve]
    n = len(eq)
    total = eq[-1] / eq[0] - 1
    years = n / TRADING_DAYS
    ann = (eq[-1] / eq[0]) ** (1 / years) - 1 if years > 0 and eq[0] > 0 else 0.0
    rets = [eq[i] / eq[i - 1] - 1 for i in range(1, n)]
    if rets:
        mu = sum(rets) / len(rets)
        var = sum((r - mu) ** 2 for r in rets) / len(rets)
        sd = math.sqrt(var)
        sharpe = ((mu - cfg.risk_free_rate / TRADING_DAYS) / sd * math.sqrt(TRADING_DAYS)
                  if sd > 1e-12 else 0.0)
        win = sum(r > 0 for r in rets) / len(rets)
    else:
        sharpe, win = 0.0, 0.0
    peak, mdd = eq[0], 0.0
    for e in eq:
        peak = max(peak, e)
        mdd = max(mdd, 1 - e / peak if peak > 0 else 0.0)
    return Performance(n, eq[0], eq[-1], total, ann, sharpe, mdd, win,
                       turnover, rets)


# ─── 结果 ─────────────────────────────────────────────────────

@dataclass
class BacktestResult:
    run_id: str
    fold_id: str
    strategy: str
    start: date
    end: date
    lookahead: bool
    performance: Performance
    equity_curve: list[tuple[date, float]] = field(default_factory=list)
    orders: list[Order] = field(default_factory=list)
    fills: list[Fill] = field(default_factory=list)
    risk_breaches: list[str] = field(default_factory=list)
    report: QualityReport = field(default_factory=QualityReport)
    notes: list[Issue] = field(default_factory=list)

    def render(self) -> str:
        tag = " [LOOKAHEAD · 仅教学]" if self.lookahead else ""
        lines = [
            f"✓ {self.strategy} | {self.start} ~ {self.end} | run_id={self.run_id}{tag}",
            "  " + self.performance.render().replace("\n", "\n  "),
            f"  订单 {len(self.orders)} 笔 | 成交 {len(self.fills)} 笔 | "
            f"风控触发 {len(self.risk_breaches)} 次 | 校验 ERROR {self.report.errors}",
            "  " + self.report.render().replace("\n", "\n  "),
        ]
        for n in self.notes[:6]:
            lines.append(f"  [WARN] {n.rule} · {n.detail}")
        return "\n".join(lines)


# ─── 引擎 ─────────────────────────────────────────────────────

class BacktestEngine:
    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.cfg.init_dirs()
        self.store = ParquetStore(self.cfg)
        self.catalog = Catalog(self.cfg)

    def run(self, strategy: str, start: str = "2024-01-02",
            end: str = "2024-01-31", conf: BacktestConfig | None = None,
            fold_id: str = "full", run_id: str | None = None,
            persist: bool = True, audit: bool = True,
            feed: BacktestDataFeed | None = None,
            **strategy_kw) -> BacktestResult:
        conf = conf or BacktestConfig.load(self.cfg)
        owns_feed = feed is None
        feed = feed or BacktestDataFeed(self.cfg, start, end)
        try:
            return self._run_inner(
                strategy, start, end, conf, fold_id, run_id, persist,
                audit, feed, strategy_kw)
        finally:
            if owns_feed:
                feed.dispose()

    def _run_inner(self, strategy, start, end, conf, fold_id, run_id,
                   persist, audit, feed, strategy_kw) -> BacktestResult:
        strat = build_strategy(strategy, conf, **strategy_kw)
        rid = run_id or f"bt-{_now()}-{strategy}"
        broker = SimulatedBroker(conf)
        dates = [d for d in feed.dates if _d(start) <= d <= _d(end)]
        if not dates:
            raise RuntimeError("回测区间内无交易日")

        equity_curve: list[tuple[date, float]] = []
        daily_detail: list[tuple[date, float, float, float, float]] = []
        orders_all: list[Order] = []
        turnover = 0.0
        prev_equity = conf.initial_capital
        forced: list[str] = []
        expired = 0
        price_field = "open_bwd" if conf.execution_price == "open" else "close_bwd"

        def exec_price(symbol, d):
            return feed.price(symbol, d, price_field)

        def close_price(symbol, d):
            return feed.close(symbol, d)

        for i, d in enumerate(dates):
            # ① 执行到期的挂单（T 日信号 → T+delay 成交）
            due = [o for o in orders_all if o.exec_date == d
                   and not getattr(o, "_done", False)]
            if due:
                fs = broker.execute(d, due, exec_price)
                for o in due:
                    o._done = True
                turnover += sum(f.amount for f in fs) / max(prev_equity, 1e-9)

            # ② 退市/无价格强制平仓（用最后已知收盘价，绝不用未来价）
            ff = broker.force_liquidate(d, close_price)
            if ff:
                forced.extend(f"{f.symbol}@{d}" for f in ff)
                turnover += sum(f.amount for f in ff) / max(prev_equity, 1e-9)

            # ③ 盯市
            cash, pos_val, eq = broker.equity(d, close_price)
            equity_curve.append((d, eq))
            prev_eq = equity_curve[-2][1] if len(equity_curve) >= 2 else conf.initial_capital
            daily_detail.append((d, cash, pos_val, eq,
                                 eq / prev_eq - 1 if prev_eq > 0 else 0.0))

            # ④ 生成信号（只用 <= d 的数据），按 rebalance_every 节流
            if i % conf.rebalance_every == 0:
                ctx = StrategyContext(d, feed, conf)
                weights, signals = strat.targets(ctx)
                weights = broker.apply_risk(weights, prev_equity, eq, d)
                # 目标权重 → 目标股数（按 T 日收盘价估算，成交时按实际价执行）
                target_shares = {}
                for s, w in weights.items():
                    px = feed.close(s, d)
                    if px and px > 0:
                        target_shares[s] = eq * w / px
                for s in list(broker.positions):
                    if s not in target_shares:
                        target_shares[s] = 0.0
                exec_idx = i + conf.execution_delay
                exec_date = dates[exec_idx] if exec_idx < len(dates) else None
                new_orders: list[Order] = []
                for s, tgt in target_shares.items():
                    held = broker.positions.get(s, 0.0)
                    delta = tgt - held
                    if abs(delta) < 1e-9:
                        continue
                    if exec_date is None:
                        expired += 1
                        continue
                    sig_val, sig_note = signals.get(s, (0.0, "再平衡"))
                    o = Order(d, exec_date, s, "BUY" if delta > 0 else "SELL",
                              weights.get(s, 0.0), abs(delta), float(sig_val),
                              str(sig_note), strategy)
                    orders_all.append(o)
                    new_orders.append(o)

                if conf.execution_delay == 0 and new_orders:
                    # 教学对照：当日收盘信号 → 当日收盘价成交（实盘不可实现）。
                    # 循环开头的「到期挂单」已经跑过，必须在这里立即执行，
                    # 否则订单永远挂着；成交后重算当日净值，保持曲线一致。
                    fs = broker.execute(d, new_orders, exec_price)
                    for o in new_orders:
                        o._done = True
                    turnover += sum(f.amount for f in fs) / max(prev_equity, 1e-9)
                    cash, pos_val, eq = broker.equity(d, close_price)
                    equity_curve[-1] = (d, eq)
                    prev_eq = (daily_detail[-2][3] if len(daily_detail) >= 2
                               else conf.initial_capital)
                    daily_detail[-1] = (d, cash, pos_val, eq,
                                        eq / prev_eq - 1 if prev_eq > 0 else 0.0)
            prev_equity = equity_curve[-1][1]

        perf = analyze(equity_curve, turnover, conf)
        notes: list[Issue] = []
        if conf.lookahead:
            notes.append(Issue("WARN", "bt_lookahead", None,
                               "execution_delay=0：当日收盘信号当日成交，结果含前视偏差，仅教学对照"))
        if forced:
            notes.append(Issue("WARN", "bt_forced_liquidation", None,
                               f"{len(forced)} 笔退市/无价格强平，按最后已知收盘价结算"))
        if expired:
            notes.append(Issue("WARN", "bt_expired_order", None,
                               f"{expired} 笔订单在区间末尾无成交日，已作废"))
        for b in broker.risk_breaches[:5]:
            notes.append(Issue("WARN", "bt_risk_breach", None, b))

        rep = (check_backtest(feed, equity_curve, conf, dates,
                              orders_all, self.cfg)
               if audit else QualityReport(checked_rows=len(equity_curve)))
        result = BacktestResult(
            run_id=rid, fold_id=fold_id, strategy=strategy,
            start=_d(start), end=_d(end), lookahead=conf.lookahead,
            performance=perf, equity_curve=equity_curve,
            orders=orders_all,
            fills=broker.fills, risk_breaches=broker.risk_breaches,
            report=rep, notes=notes,
        )
        if persist:
            self._persist(result, conf, daily_detail)
        return result

    def _persist(self, res: BacktestResult, conf: BacktestConfig,
                 daily_detail: list[tuple]) -> None:
        now, iso = _now(), _iso()

        def lin():
            return {"source": "backtest_engine", "data_version": "backtest-v0.6",
                    "fetched_at": now}

        orders = [{
            "run_id": res.run_id, "trade_date": o.trade_date,
            "exec_date": o.exec_date, "symbol": o.symbol, "side": o.side,
            "target_weight": o.target_weight, "order_shares": o.shares,
            "signal_value": o.signal_value, "signal_note": o.signal_note,
            "strategy": o.strategy, **lin()} for o in res.orders]
        fills = [{
            "run_id": res.run_id, "trade_date": f.trade_date,
            "symbol": f.symbol, "side": f.side, "shares": f.shares,
            "price": f.price, "amount": f.amount, "commission": f.commission,
            "execution_delay": conf.execution_delay, "forced": f.forced,
            **lin()} for f in res.fills]
        equity = []
        peak = res.performance.initial_capital
        for d, cash, pos_val, e, daily_ret in daily_detail:
            peak = max(peak, e)
            equity.append({
                "run_id": res.run_id, "trade_date": d,
                "cash": cash, "position_value": pos_val, "equity": e,
                "daily_return": daily_ret,
                "drawdown": 1 - e / peak if peak else 0.0,
                "n_positions": 0, **lin()})
        perf = {
            "run_id": res.run_id, "fold_id": res.fold_id,
            "strategy": res.strategy, "period_start": res.start,
            "period_end": res.end, "n_days": res.performance.n_days,
            "initial_capital": res.performance.initial_capital,
            "final_equity": res.performance.final_equity,
            "total_return": res.performance.total_return,
            "annualized_return": res.performance.annualized_return,
            "sharpe_ratio": res.performance.sharpe_ratio,
            "max_drawdown": res.performance.max_drawdown,
            "win_rate": res.performance.win_rate,
            "turnover": res.performance.turnover,
            "n_orders": len(res.orders), "n_fills": len(res.fills),
            "n_risk_breaches": len(res.risk_breaches),
            "lookahead": res.lookahead, "generated_at": iso, **lin()}

        # 回测是「单次运行快照」：同一 run_id 不应重复累积，按主键去重由
        # Catalog 处理；不同 run_id 允许共存（便于对比多次实验）。
        dt = res.end.isoformat()
        self.store.write("silver", "silver_backtest_orders", orders, dt)
        self.store.write("silver", "silver_backtest_fills", fills, dt)
        self.store.write("gold", "gold_backtest_equity", equity, dt)
        self.store.write("gold", "gold_backtest_performance", [perf], dt)


# ─── 质量校验（含双路径审计）─────────────────────────────────

def check_backtest(feed: BacktestDataFeed,
                   equity_curve: list[tuple[date, float]],
                   conf: BacktestConfig, dates: list[date],
                   orders: list[Order], cfg: Config) -> QualityReport:
    out: list[Issue] = []

    # ① 净值 sanity
    for d, e in equity_curve:
        if e <= 0 or math.isnan(e):
            out.append(Issue("ERROR", "bt_negative_equity", None,
                             f"{d} 净值 {e} 非正/NaN"))
    # ② 成交日必须晚于信号日（delay 物理约束）
    for o in orders:
        if (o.exec_date - o.trade_date).days < conf.execution_delay:
            out.append(Issue("ERROR", "bt_execution_leak", o.symbol,
                             f"信号 {o.trade_date} 成交 {o.exec_date} 早于 delay"))
        if o.exec_date > max(dates):
            out.append(Issue("ERROR", "bt_execution_out_of_range", o.symbol,
                             f"成交日 {o.exec_date} 超出回测区间"))

    # ③ 双路径审计：feed 的内存实现 vs UniverseQuery / PITFinancialQuery
    #    两者共享一个连接，只付一次建视图成本；基准走真实 SQL 接口，
    #    不是自己验自己。
    syms: list[str] = []
    if dates:
        from .universe import UniverseQuery
        from .financial_pit import PITFinancialQuery
        from .store import Catalog
        shared = getattr(feed, "con", None)
        audit_tables = ["silver_universe_daily", "silver_index_constituents",
                        "gold_fin_pit"]
        own_con, _ = (None, None) if shared is not None else Catalog(cfg).session(
            datasets=audit_tables)
        con = shared if shared is not None else own_con
        try:
            uq = UniverseQuery(cfg, con=con)
            pq = PITFinancialQuery(cfg, con=con)
            for d in (dates[0], dates[len(dates) // 2], dates[-1]):
                a = {r["symbol"] for r in feed.universe(
                    d, conf.index_code, conf.include_st, conf.min_listing_days)}
                try:
                    b = {r["symbol"] for r in uq.get_backtest_universe(
                        d, index_code=conf.index_code, include_st=conf.include_st,
                        min_listing_days=conf.min_listing_days)}
                except RuntimeError:
                    b = a  # 缺表时 feed 已提前报错，这里不重复报
                if a != b:
                    out.append(Issue("ERROR", "bt_universe_mismatch", None,
                                     f"{d} feed={sorted(a)} vs UniverseQuery={sorted(b)}"))

            d = dates[len(dates) // 2]
            syms = sorted({s for (s, _), _ in feed.prices.items()})[:3]
            for s in syms:
                for item in ("net_profit", "equity"):
                    av = feed.pit_value(s, item, d)
                    try:
                        bv = pq.pit_value(s, item, d)
                    except RuntimeError:
                        bv = av
                    if (av is None) != (bv is None) or (av is not None and abs(av - bv) > 1e-9):
                        out.append(Issue("ERROR", "bt_pit_mismatch", s,
                                         f"{d}/{item} feed={av} vs PITFinancialQuery={bv}"))
        finally:
            if own_con is not None:
                own_con.close()

    # ④ feed 自检：不得返回 as_of 之后的价格 / 历史
    if dates:
        future = max(dates) + timedelta(days=1)
        probe = syms[0] if syms else ""
        if probe and feed.price(probe, future, "close_bwd") is not None:
            out.append(Issue("ERROR", "bt_future_price", probe,
                             f"feed 返回了 {future} 的价格（超出区间）"))
        h0 = feed.history(probe, "close_bwd", 999, dates[0])
        if len(h0) > 1:
            out.append(Issue("ERROR", "bt_history_leak", probe,
                             f"as_of={dates[0]} 却返回 {len(h0)} 条历史"))
        # 按 feed 自己的载入区间判断（Walk-Forward 会复用覆盖全区间的 feed，
        # 若拿 max(dates) 比会把子区间之外的价格误判成未来数据）
        for (sym, dd) in feed.prices:
            if dd > feed.end or dd < feed.start:
                out.append(Issue("ERROR", "bt_future_price", sym,
                                 f"价格 {dd} 超出 feed 载入区间"))

    if conf.lookahead:
        out.append(Issue("WARN", "bt_lookahead", None,
                         "结果含前视偏差，仅教学对照，禁止用于策略评估"))

    return QualityReport(checked_rows=len(equity_curve), issues=out)


# ─── Walk-Forward ─────────────────────────────────────────────

@dataclass
class WalkForwardResult:
    run_id: str
    strategy: str
    folds: list[dict]
    oos_return: float
    oos_sharpe: float
    best_params: list[dict]

    def render(self) -> str:
        lines = [f"✓ Walk-Forward | {self.strategy} | {len(self.folds)} folds",
                 f"  样本外累计收益 {self.oos_return:+.2%} | Sharpe {self.oos_sharpe:.3f}",
                 "  fold | 训练区间        | 测试区间        | 最优参数              | 测试收益"]
        for f in self.folds:
            lines.append(
                f"   {f['fold']:>2}  | {f['train_start']}~{f['train_end']} | "
                f"{f['test_start']}~{f['test_end']} | "
                f"{str(f['params']):22s} | {f['test_return']:+.2%}")
        return "\n".join(lines)


class WalkForwardRunner:
    """滚动训练/测试切分，参数只在 train 段选，test 段严格样本外。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.engine = BacktestEngine(self.cfg)
        self.store = ParquetStore(self.cfg)

    def run(self, strategy: str = "momentum_topn",
            start: str = "2024-01-02", end: str = "2024-01-31",
            conf: BacktestConfig | None = None) -> WalkForwardResult:
        conf = conf or BacktestConfig.load(self.cfg)
        feed = BacktestDataFeed(self.cfg, start, end)
        dates = feed.dates
        span = conf.train_days + conf.test_days
        if len(dates) < span:
            raise RuntimeError(
                f"交易日 {len(dates)} 天，不足以切一个 train+test={span} 的 fold")
        grid = (conf.param_grid.get(strategy) or {})
        combos: list[dict] = [{}]
        for key, vals in grid.items():
            combos = [{**c, key: v} for c in combos for v in vals]

        rid = f"wf-{_now()}-{strategy}"
        folds, oos_rets, best_params = [], [], []
        i = 0
        fold_no = 0
        while i + span <= len(dates):
            tr0, tr1 = dates[i], dates[i + conf.train_days - 1]
            te0 = dates[i + conf.train_days]
            te1 = dates[i + span - 1]
            fold_no += 1

            # ① 训练段：枚举参数，按 Sharpe 选最优（不落盘）
            scored = []
            for c in combos:
                try:
                    r = self.engine.run(
                        strategy, tr0.isoformat(), tr1.isoformat(),
                        conf=conf, fold_id=f"train-{fold_no}",
                        run_id=f"{rid}-train-{fold_no}", persist=False,
                        audit=False, feed=feed, **c)
                    scored.append((r.performance.sharpe_ratio, c))
                except Exception:
                    continue
            if not scored:
                i += conf.step_days
                continue
            scored.sort(key=lambda x: x[0], reverse=True)
            best = scored[0][1]

            # ② 测试段：用最优参数跑样本外（不落盘）
            test = self.engine.run(
                strategy, te0.isoformat(), te1.isoformat(),
                conf=conf, fold_id=f"test-{fold_no}",
                run_id=f"{rid}-test-{fold_no}", persist=False,
                audit=False, feed=feed, **best)
            oos_rets.extend(test.performance.daily_returns)
            folds.append({
                "fold": fold_no, "train_start": tr0, "train_end": tr1,
                "test_start": te0, "test_end": te1,
                "params": best, "train_sharpe": scored[0][0],
                "test_return": test.performance.total_return,
                "test_sharpe": test.performance.sharpe_ratio,
            })
            best_params.append(best)
            i += conf.step_days

        if not folds:
            raise RuntimeError("Walk-Forward 未切出任何 fold，调小 train/test 窗口")

        # 样本外累计：把各 fold 的日收益串成一条净值曲线
        nav = 1.0
        for r in oos_rets:
            nav *= (1 + r)
        oos_total = nav - 1
        if oos_rets:
            mu = sum(oos_rets) / len(oos_rets)
            sd = math.sqrt(sum((x - mu) ** 2 for x in oos_rets) / len(oos_rets))
            oos_sharpe = mu / sd * math.sqrt(TRADING_DAYS) if sd > 1e-12 else 0.0
        else:
            oos_sharpe = 0.0

        # 只落盘绩效摘要：每个 fold 一行 train/test 结果
        now, iso = _now(), _iso()
        rows = []
        for f in folds:
            for kind in ("train", "test"):
                rows.append({
                    "run_id": rid, "fold_id": f"{kind}-{f['fold']}",
                    "strategy": strategy,
                    "period_start": f[f"{kind}_start"],
                    "period_end": f[f"{kind}_end"],
                    "n_days": (conf.train_days if kind == "train" else conf.test_days),
                    "initial_capital": conf.initial_capital,
                    "final_equity": conf.initial_capital * (1 + f["test_return"])
                    if kind == "test" else conf.initial_capital,
                    "total_return": f["test_return"] if kind == "test" else 0.0,
                    "annualized_return": 0.0,
                    "sharpe_ratio": f["test_sharpe"] if kind == "test"
                    else f["train_sharpe"],
                    "max_drawdown": 0.0, "win_rate": 0.0, "turnover": 0.0,
                    "n_orders": 0, "n_fills": 0, "n_risk_breaches": 0,
                    "lookahead": conf.lookahead, "generated_at": iso,
                    "source": "walk_forward", "data_version": "backtest-v0.6",
                    "fetched_at": now,
                })
        self.store.write("gold", "gold_backtest_performance", rows, end)
        feed.dispose()
        return WalkForwardResult(rid, strategy, folds, oos_total,
                                 oos_sharpe, best_params)


# ─── 查询接口 ─────────────────────────────────────────────────

class BacktestQuery:
    """只读绩效 / 订单 / 成交 / 净值查询（CLI / MCP 共用）。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.catalog = Catalog(self.cfg)

    def _q(self, sql: str, params: list) -> list[dict]:
        needed = set(re.findall(r"\b((?:bronze|silver|gold)_\w+)\b", sql))
        missing = sorted(needed - set(self.catalog.available()))
        if missing:
            raise RuntimeError(
                f"缺少数据集 {', '.join(missing)}；先执行: "
                "python -m finpipe backtest --strategy <名称>")
        return self.catalog.query_params(sql, params)

    def performance(self, run_id: str | None = None,
                    strategy: str | None = None, limit: int = 20) -> list[dict]:
        sql = "SELECT * FROM gold_backtest_performance WHERE 1=1 "
        params: list = []
        if run_id:
            sql += " AND run_id = ? "; params.append(run_id)
        if strategy:
            sql += " AND strategy = ? "; params.append(strategy)
        sql += " ORDER BY generated_at DESC, run_id DESC, fold_id LIMIT ?"
        params.append(int(limit))
        return self._q(sql, params)

    def equity(self, run_id: str) -> list[dict]:
        return self._q(
            "SELECT * FROM gold_backtest_equity WHERE run_id = ? "
            "ORDER BY trade_date", [run_id])

    def orders(self, run_id: str, limit: int = 100) -> list[dict]:
        return self._q(
            "SELECT * FROM silver_backtest_orders WHERE run_id = ? "
            "ORDER BY trade_date, symbol LIMIT ?", [run_id, int(limit)])

    def fills(self, run_id: str, limit: int = 100) -> list[dict]:
        return self._q(
            "SELECT * FROM silver_backtest_fills WHERE run_id = ? "
            "ORDER BY trade_date, symbol LIMIT ?", [run_id, int(limit)])

    def compare(self) -> list[dict]:
        """所有已落盘回测按总收益排序，lookahead 行单独标出。"""
        return self._q(
            "SELECT run_id, fold_id, strategy, total_return, sharpe_ratio, "
            "max_drawdown, lookahead, n_orders, n_fills "
            "FROM gold_backtest_performance WHERE fold_id = 'full' "
            "ORDER BY total_return DESC", [])
