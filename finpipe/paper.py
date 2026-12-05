"""模拟盘与实盘执行层（v0.8）。

第 ⑦ 格。这一格分两半，边界必须说清楚：

**模拟盘 ✅ 完整落盘**：按交易日增量推进的持久账户。与回测共用
`BacktestDataFeed` / `StrategyContext` / `SimulatedBroker` / `apply_risk`，
所以「同一策略同一区间」逐日对账应当完全吻合——模拟盘不是另写一套逻辑。

**实盘 📐 契约 + 合规闸门 + 存根**：QMT / PTrade 需实名资质与券商审核，
项目红线明确「不实盘自动下单」。本版本只落 `LiveBroker` 契约、六道合规
闸门与两个存根适配器；`place_orders()` **永远抛** `LiveTradingDisabled`。
闸门全部放行也不会下单——这是硬底线，不是待办清单。

模拟盘与回测的三个结构性差异：

1. **状态持久化**：回测是内存里一次性重算的快照；模拟盘每天结算后
   把「现金 / 持仓 / 未成交挂单 / peak / 熔断」全部落盘，下次从落盘重建。
2. **跨日挂单**：T 日信号 → T+1 成交，订单在两次运行之间以 `pending`
   存活在 `silver_paper_orders`，不依赖常驻进程的内存。
3. **历史不可改写**：账户事实只追加。`as_of <= last_date` 一律拒绝；
   只有**最后一日**允许 `--force` 重算（先删该日分区再重跑）；
   `--reset` 才从 `start_date` 全量重建并给 WARN。

四张表（均**不在** `RECOMPUTABLE_DATASETS` 里）：
  silver_paper_orders     订单（含 status / filled_at / seq）
  silver_paper_fills      成交
  silver_paper_positions  每日持仓快照（重建状态用 max(trade_date) 那组）
  gold_paper_equity       每日净值（含 peak / drawdown / halted）
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .backtest import (
    BacktestConfig, BacktestDataFeed, BacktestEngine, Order, Fill,
    SimulatedBroker, StrategyContext, build_strategy, STRATEGIES,
)
from .config import Config
from .quality import Issue, QualityReport
from .store import Catalog, ParquetStore

PAPER_DATASETS = [
    "silver_paper_orders", "silver_paper_fills",
    "silver_paper_positions", "gold_paper_equity",
]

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


def _lin(now: str) -> dict:
    return {"source": "paper_engine", "data_version": "paper-v0.8",
            "fetched_at": now}


# ─── 配置 ─────────────────────────────────────────────────────

@dataclass
class PaperConfig:
    account_id: str = "paper-001"
    initial_capital: float = 1_000_000.0
    strategy: str = "momentum_topn"
    lookback_days: int = 30
    start_date: str = "2024-01-02"
    # 撮合口径覆盖项（其余复用 BacktestConfig，保证逐日对账一致）
    execution_delay: int = 1
    execution_price: str = "open"
    rebalance_every: int = 1
    bt_conf: BacktestConfig | None = None
    # 实盘合规闸门
    live_enabled: bool = False
    require_env: str = "FINPIPE_LIVE_ENABLED"
    require_explicit_ack: bool = True
    kill_switch_file: str = "data/meta/LIVE_KILL_SWITCH"
    brokers: list[str] = field(default_factory=lambda: ["qmt", "ptrade"])
    max_order_amount: float = 50_000.0
    max_daily_amount: float = 200_000.0
    allowed_symbols: list[str] = field(default_factory=list)
    require_paper_days: int = 60

    @classmethod
    def load(cls, cfg: Config, **overrides) -> "PaperConfig":
        y = cfg.load_yaml(cfg.paper_file)
        a, e, l = (y.get("account") or {}, y.get("engine") or {},
                   y.get("live") or {})
        base = cls(
            account_id=str(a.get("account_id", "paper-001")),
            initial_capital=float(a.get("initial_capital", 1_000_000.0)),
            strategy=str(a.get("strategy", "momentum_topn")),
            lookback_days=int(a.get("lookback_days", 30)),
            start_date=str(a.get("start_date", "2024-01-02")),
            execution_delay=int(e.get("execution_delay", 1)),
            execution_price=str(e.get("execution_price", "open")),
            rebalance_every=int(e.get("rebalance_every", 1)),
            live_enabled=bool(l.get("enabled", False)),
            require_env=str(l.get("require_env", "FINPIPE_LIVE_ENABLED")),
            require_explicit_ack=bool(l.get("require_explicit_ack", True)),
            kill_switch_file=str(l.get("kill_switch_file",
                                       "data/meta/LIVE_KILL_SWITCH")),
            brokers=list(l.get("brokers") or ["qmt", "ptrade"]),
            max_order_amount=float(l.get("max_order_amount", 50_000.0)),
            max_daily_amount=float(l.get("max_daily_amount", 200_000.0)),
            allowed_symbols=list(l.get("allowed_symbols") or []),
            require_paper_days=int(l.get("require_paper_days", 60)),
        )
        for k, v in overrides.items():
            if v is not None and hasattr(base, k):
                setattr(base, k, v)
        # 撮合与风控口径与回测共用：只覆盖模拟盘必须硬约束的三项
        base.bt_conf = BacktestConfig.load(cfg, **{
            "execution_delay": base.execution_delay,
            "execution_price": base.execution_price,
            "rebalance_every": base.rebalance_every,
            "initial_capital": base.initial_capital,
            "allow_lookahead": False,   # 模拟盘绝不开放 delay=0
        })
        base.validate(cfg)
        return base

    def validate(self, cfg: Config | None = None) -> None:
        if self.initial_capital <= 0:
            raise ValueError("initial_capital 必须 > 0")
        if self.lookback_days < 5:
            raise ValueError("lookback_days 必须 >= 5（策略需要历史窗口）")
        if self.execution_delay < 1:
            raise ValueError("模拟盘 execution_delay 必须 >= 1（禁止同日成交前视）")
        if self.execution_price not in ("open", "close"):
            raise ValueError("execution_price 必须是 open / close")
        if self.rebalance_every < 1:
            raise ValueError("rebalance_every 必须 >= 1")
        if not self.account_id or not re.fullmatch(r"[A-Za-z0-9_-]+", self.account_id):
            raise ValueError("account_id 只能含字母/数字/下划线/连字符")
        _d(self.start_date)
        if self.max_order_amount <= 0 or self.max_daily_amount <= 0:
            raise ValueError("实盘金额上限必须 > 0")
        if self.max_order_amount > self.max_daily_amount:
            raise ValueError("单笔上限不能超过单日上限")
        if self.require_paper_days < 0:
            raise ValueError("require_paper_days 不能为负")
        # 策略名在回测注册表里存在才算合法（复用同一份策略实现）
        if self.strategy not in STRATEGIES:
            raise ValueError(f"未知策略 {self.strategy}，可选: {', '.join(STRATEGIES)}")


# ─── 账户状态（从落盘完整重建，无隐式状态文件）─────────────────

class PaperHistoryImmutable(RuntimeError):
    """试图改写已结算的历史交易日。"""


@dataclass
class PaperState:
    account_id: str
    last_date: date | None
    cash: float
    peak_equity: float
    positions: dict[str, float] = field(default_factory=dict)
    avg_cost: dict[str, float] = field(default_factory=dict)
    last_price: dict[str, float] = field(default_factory=dict)
    pending: list[Order] = field(default_factory=list)
    settled_dates: list[date] = field(default_factory=list)
    day_index: int = 0
    seq: int = 0
    halted: bool = False
    prev_equity: float = 0.0

    @property
    def equity(self) -> float:
        return self.cash + sum(
            sh * self.last_price.get(s, 0.0) for s, sh in self.positions.items())


@dataclass
class PaperStepResult:
    trade_date: date
    account_id: str
    cash: float
    position_value: float
    equity: float
    daily_return: float
    n_fills: int
    n_new_orders: int
    n_positions: int
    halted: bool
    filled_orders: int
    forced_fills: int
    expired_orders: int = 0
    report: QualityReport = field(default_factory=QualityReport)
    notes: list[Issue] = field(default_factory=list)

    def render(self) -> str:
        return (f"  {self.trade_date} 净值 {self.equity:>12,.2f} "
                f"({self.daily_return:+.2%}) | 现金 {self.cash:>11,.2f} "
                f"| 持仓 {self.n_positions:2d} | 成交 {self.n_fills:2d} "
                f"| 新挂单 {self.n_new_orders:2d}"
                + (f" [作废{self.expired_orders}]" if self.expired_orders else "")
                + (" [熔断]" if self.halted else ""))


@dataclass
class PaperRunResult:
    account_id: str
    start: date | None
    end: date | None
    steps: list[PaperStepResult] = field(default_factory=list)
    reset: bool = False
    forced: bool = False
    report: QualityReport = field(default_factory=QualityReport)
    notes: list[Issue] = field(default_factory=list)

    def render(self) -> str:
        tag = (" [RESET 全量重建]" if self.reset else
               " [FORCE 重算末日]" if self.forced else "")
        lines = [f"✓ paper run | {self.account_id} | "
                 f"{self.start} ~ {self.end} | {len(self.steps)} 个交易日{tag}"]
        lines += [s.render() for s in self.steps[-8:]]
        if len(self.steps) > 8:
            lines.append(f"  ... 另有 {len(self.steps) - 8} 个交易日")
        if self.steps:
            eq0, eq1 = self.steps[0].equity, self.steps[-1].equity
            if eq0:
                lines.append(f"  区间净值 {eq0:,.2f} → {eq1:,.2f} "
                             f"({eq1 / eq0 - 1:+.2%})")
        lines.append("  " + self.report.render().replace("\n", "\n  "))
        for n in self.notes[:6]:
            lines.append(f"  [{n.level}] {n.rule} · {n.detail}")
        return "\n".join(lines)


# ─── 模拟盘引擎 ───────────────────────────────────────────────

class PaperRunner:
    """按交易日增量推进的持久模拟账户。

    一次 `run()` 内共享 feed / broker / pending（性能）；但每个 step 都把
    完整状态落盘，下次进程重启可从四张表无损重建。
    """

    def __init__(self, cfg: Config | None = None,
                 conf: PaperConfig | None = None):
        self.cfg = cfg or Config()
        self.cfg.init_dirs()
        self.conf = conf or PaperConfig.load(self.cfg)
        self.bt = self.conf.bt_conf
        self.store = ParquetStore(self.cfg)
        self.catalog = Catalog(self.cfg)

    # ── 落盘读写 ─────────────────────────────────────────────
    def _q(self, sql: str, params: list | None = None) -> list[dict]:
        needed = set(re.findall(r"\b((?:bronze|silver|gold)_\w+)\b", sql))
        missing = sorted(needed - set(self.catalog.available()))
        if missing:
            return []          # 全新账户 = 空状态，不是错误
        return (self.catalog.query_params(sql, params)
                if params is not None else self.catalog.query(sql))

    def _purge_account(self, files) -> int:
        """按 account_id 精准清除，保留同分区里其他账户的事实。

        Parquet 按 dt 分区，一个文件可能含多个账户；直接 unlink 会把
        acct-B 的数据一起删掉。改为「读入 → 过滤 → 空则删、否则重写」。
        """
        n = 0
        for f in files:
            tbl = pq.read_table(f)
            if "account_id" not in tbl.column_names:
                f.unlink(); n += 1
                continue
            keep = tbl.filter(pc.not_equal(tbl["account_id"],
                                           pa.scalar(self.conf.account_id)))
            if keep.num_rows == 0:
                f.unlink(); n += 1
            elif keep.num_rows < tbl.num_rows:
                pq.write_table(keep, f, compression="zstd",
                               compression_level=3)
                n += 1
        return n

    def _clear_all(self) -> int:
        """--reset：清空**当前账户**在四张表里的全部事实。仅显式调用。"""
        files = []
        for ds in PAPER_DATASETS:
            layer = ds.split("_")[0]
            d = self.cfg.layer(layer) / ds
            if d.exists():
                files.extend(d.glob("**/*.parquet"))
        return self._purge_account(files)

    def _clear_date(self, d: date) -> int:
        """--force 重算末日：只删当前账户在这一天的行，历史一天都不动。"""
        files = []
        for ds in PAPER_DATASETS:
            layer = ds.split("_")[0]
            p = self.cfg.layer(layer) / ds / f"dt={d.isoformat()}"
            if p.exists():
                files.extend(p.glob("*.parquet"))
        return self._purge_account(files)

    def restore(self) -> PaperState:
        """从四张表完整重建账户状态。不维护任何隐式状态文件。"""
        c = self.conf
        eq_rows = self._q(
            "SELECT * FROM gold_paper_equity WHERE account_id = ? "
            "ORDER BY trade_date", [c.account_id])
        pos_rows = self._q(
            "SELECT * FROM silver_paper_positions WHERE account_id = ? "
            "ORDER BY trade_date", [c.account_id])
        ord_rows = self._q(
            "SELECT * FROM silver_paper_orders WHERE account_id = ? "
            "ORDER BY trade_date, seq", [c.account_id])
        fill_rows = self._q(
            "SELECT seq FROM silver_paper_fills WHERE account_id = ?",
            [c.account_id])

        st = PaperState(c.account_id, None, c.initial_capital,
                        c.initial_capital, prev_equity=c.initial_capital)
        if eq_rows:
            settled = [_d(r["trade_date"]) for r in eq_rows]
            st.settled_dates = sorted(set(settled))
            st.last_date = st.settled_dates[-1]
            last = [r for r in eq_rows
                    if _d(r["trade_date"]) == st.last_date][-1]
            st.cash = float(last["cash"])
            st.peak_equity = float(last["peak_equity"])
            st.halted = bool(last["halted"])
            st.prev_equity = float(last["equity"])
            st.day_index = len(st.settled_dates)
        if pos_rows:
            latest = max(_d(r["trade_date"]) for r in pos_rows)
            for r in pos_rows:
                if _d(r["trade_date"]) != latest:
                    continue
                s = r["symbol"]
                st.positions[s] = float(r["shares"])
                st.avg_cost[s] = float(r["avg_cost"])
                st.last_price[s] = float(r["last_price"])
        # 所有标的的最后已知价（含已清仓的），供强平兜底
        for r in pos_rows:
            st.last_price[r["symbol"]] = float(r["last_price"])
        pend_rows = [r for r in ord_rows if r["status"] == "pending"]
        for r in pend_rows:
            o = Order(
                _d(r["trade_date"]), _d(r["exec_date"]), r["symbol"],
                r["side"], float(r["target_weight"]),
                float(r["order_shares"]), float(r["signal_value"]),
                r["signal_note"], r["strategy"])
            o._seq = int(r["seq"])
            o._done = False
            st.pending.append(o)
        seqs = [int(r["seq"]) for r in ord_rows + fill_rows]
        st.seq = max(seqs) if seqs else 0
        return st

    # ── 推进 ─────────────────────────────────────────────────
    def run(self, end: str | date | None = None,
            start: str | date | None = None,
            force: bool = False, reset: bool = False,
            feed: BacktestDataFeed | None = None) -> PaperRunResult:
        c, bt = self.conf, self.bt
        notes: list[Issue] = []
        if reset:
            n = self._clear_all()
            notes.append(Issue("WARN", "paper_reset", None,
                               f"--reset：清空 {n} 个账户事实分区，从 "
                               f"{c.start_date} 全量重建"))
        if force and reset:
            raise ValueError("--force 与 --reset 不能同时使用")

        if force:
            self._assert_force_allowed(end)

        st = self.restore()
        d_end = _d(end) if end else (st.last_date or _d(c.start_date))
        # feed 起点要覆盖策略历史窗口；force 重算末日时更要回看
        feed_start = min(_d(c.start_date), d_end - timedelta(days=c.lookback_days))
        if st.last_date:
            feed_start = min(feed_start, st.last_date - timedelta(days=c.lookback_days))
        owns_feed = feed is None
        feed = feed or BacktestDataFeed(
            self.cfg, feed_start.isoformat(), d_end.isoformat())
        try:
            return self._run_inner(st, d_end, start, force, reset, feed, notes)
        finally:
            if owns_feed:
                feed.dispose()

    def _assert_force_allowed(self, end) -> None:
        """只允许重算「最后一个已结算交易日」，且必须显式给日期。"""
        if end is None:
            raise PaperHistoryImmutable(
                "--force 必须显式指定 --date，且只能重算最后一日")
        st = self.restore()
        if st.last_date is None:
            return
        if _d(end) != st.last_date:
            raise PaperHistoryImmutable(
                f"历史不可改写：只能重算最后一日 {st.last_date}，"
                f"请求 {_d(end)}；更早的日期请用 --reset 从零重建")
        self._clear_date(st.last_date)

    def _run_inner(self, st, d_end, start, force, reset, feed,
                   notes) -> PaperRunResult:
        c, bt = self.conf, self.bt
        d_start = _d(start) if start else None
        all_dates = [d for d in feed.dates
                     if (d_start is None or d >= d_start) and d <= d_end]
        # force 时 _assert_force_allowed() 已删掉末日分区，restore() 回退到
        # 前一日；统一按「> last_date」取待推进日，自然只补回那一天。
        todo = ([d for d in all_dates if d > st.last_date]
                if st.last_date else all_dates)
        if d_end not in feed.dates and todo:
            notes.append(Issue("WARN", "paper_no_price_at_end", None,
                               f"{d_end} 无后复权价格，按现有数据推进到 "
                               f"{feed.dates[-1]}"))

        res = PaperRunResult(c.account_id,
                             todo[0] if todo else None,
                             todo[-1] if todo else None,
                             reset=reset, forced=force, notes=notes)
        if not todo:
            res.report = QualityReport()
            return res

        broker = SimulatedBroker(bt)
        broker.cash = st.cash
        broker.positions = dict(st.positions)
        broker.last_price = dict(st.last_price)
        strat = build_strategy(c.strategy, bt)
        price_field = "open_bwd" if bt.execution_price == "open" else "close_bwd"

        def exec_price(symbol, d):
            return feed.price(symbol, d, price_field)

        def close_price(symbol, d):
            return feed.close(symbol, d)

        pending = [o for o in st.pending]
        for o in pending:
            o._done = False
        seq = st.seq
        prev_eq = st.prev_equity
        checks: list[QualityReport] = []

        for d in todo:
            step = self._step(
                d=d, feed=feed, broker=broker, strat=strat,
                exec_price=exec_price, close_price=close_price,
                pending=pending, st=st, seq=seq, prev_eq=prev_eq,
                day_index=st.day_index)
            seq = step["seq"]
            prev_eq = step["equity"]
            st.day_index += 1
            pending = step["pending"]
            res.steps.append(step["result"])
            checks.append(step["result"].report)

        res.report = QualityReport(
            checked_rows=sum(x.checked_rows for x in checks),
            issues=[i for x in checks for i in x.issues])
        return res

    def _step(self, *, d, feed, broker, strat, exec_price, close_price,
              pending, st, seq, prev_eq, day_index) -> dict:
        """单个交易日的完整结算。顺序严格对齐 BacktestEngine._run_inner。"""
        c, bt = self.conf, self.bt
        now = _now()

        # ⓪ 过期挂单作废：账户停跑若干天后重启，错过的成交日不该永久卡住
        #    状态机，也不该在事后用未来价格补成交（那才是真前视）。
        expired = [o for o in pending
                   if _d(o.exec_date) < d and not getattr(o, "_done", False)]
        for o in expired:
            o._done = True
            o._expired = True

        # ① 执行到期挂单（T 日信号 → T+1 成交）
        due = [o for o in pending if _d(o.exec_date) == d
               and not getattr(o, "_done", False)]
        fills = broker.execute(d, due, exec_price)
        for o in due:
            o._done = True
        filled_orders = len(due)

        # ② 退市/无价格强制平仓（用最后已知收盘价，绝不用未来价）
        forced = broker.force_liquidate(d, close_price)
        fills.extend(forced)

        # ③ 盯市
        cash, pos_val, eq = broker.equity(d, close_price)
        peak = max(st.peak_equity, eq)
        st.peak_equity = peak          # 跨日累计，否则回撤永远以初始本金为峰
        st.cash = cash
        st.prev_equity = eq
        daily_ret = eq / prev_eq - 1 if prev_eq > 0 else 0.0

        # ④ 熔断判定（口径与 apply_risk 一致：只许减仓，不许开新仓）
        halted = (prev_eq > 0 and
                  eq / prev_eq - 1 < -bt.daily_loss_limit)

        # ⑤ 生成信号（StrategyContext 绑定 as_of=d，物理上拿不到未来）
        new_orders: list[Order] = []
        if day_index % bt.rebalance_every == 0:
            ctx = StrategyContext(d, feed, bt)
            weights, signals = strat.targets(ctx)
            weights = broker.apply_risk(weights, prev_eq, eq, d)
            target_shares = {}
            for s, w in weights.items():
                px = feed.close(s, d)
                if px and px > 0:
                    target_shares[s] = eq * w / px
            for s in list(broker.positions):
                if s not in target_shares:
                    target_shares[s] = 0.0
            # exec_date 由**交易日历**推导，不经过策略、不依赖未来价格。
            # 日历是已知的制度性信息，与「偷看未来行情」是两回事。
            exec_date = self._future_trading_day(feed, d, bt.execution_delay)
            for s, tgt in target_shares.items():
                held = broker.positions.get(s, 0.0)
                delta = tgt - held
                if abs(delta) < 1e-9:
                    continue
                if exec_date is None:
                    continue   # 日历末尾无成交日：订单不生成（回测会计 expired）
                sig_val, sig_note = signals.get(s, (0.0, "再平衡"))
                o = Order(d, exec_date, s, "BUY" if delta > 0 else "SELL",
                          weights.get(s, 0.0), abs(delta), float(sig_val),
                          str(sig_note), c.strategy)
                o._seq = seq + 1
                seq += 1
                o._done = False
                new_orders.append(o)
                pending.append(o)

        pending = [o for o in pending if not getattr(o, "_done", False)]

        # 成交回填成本（买入加权平均，卖出不变；回测不追踪，模拟盘需要）
        for f in fills:
            sh = broker.positions.get(f.symbol, 0.0)
            if f.side == "BUY":
                old = st.avg_cost.get(f.symbol, 0.0)
                old_sh = max(0.0, sh - f.shares)
                st.avg_cost[f.symbol] = (
                    (old * old_sh + f.price * f.shares) / sh if sh > 0 else f.price)
            elif sh < 1e-9:
                st.avg_cost.pop(f.symbol, None)
            st.last_price[f.symbol] = f.price
        st.positions = dict(broker.positions)
        st.last_price = dict(broker.last_price)
        for s, sh in broker.positions.items():
            px = close_price(s, d)
            if px is not None:
                st.last_price[s] = px

        # 落盘四张表（当日分区）
        order_rows, fill_rows, pos_rows, eq_row = self._rows(
            d=d, now=now, pending=pending, due=due, expired=expired,
            new_orders=new_orders,
            fills=fills, broker=broker, cash=cash, pos_val=pos_val, eq=eq,
            peak=peak, daily_ret=daily_ret, halted=halted, seq=seq,
            avg_cost=st.avg_cost, close_price=close_price)
        self.store.write("silver", "silver_paper_orders", order_rows,
                         d.isoformat())
        self.store.write("silver", "silver_paper_fills", fill_rows,
                         d.isoformat())
        self.store.write("silver", "silver_paper_positions", pos_rows,
                         d.isoformat())
        self.store.write("gold", "gold_paper_equity", [eq_row], d.isoformat())

        rep = check_paper(d, eq_row, pos_rows, fill_rows, order_rows,
                          pending, bt, self.conf, len(expired))
        result = PaperStepResult(
            trade_date=d, account_id=c.account_id, cash=cash,
            position_value=pos_val, equity=eq, daily_return=daily_ret,
            n_fills=len(fills), n_new_orders=len(new_orders),
            n_positions=len(broker.positions), halted=halted,
            filled_orders=filled_orders, forced_fills=len(forced),
            expired_orders=len(expired), report=rep)
        return {"seq": seq, "equity": eq, "pending": pending,
                "result": result}

    @staticmethod
    def _future_trading_day(feed, d: date, delay: int) -> date | None:
        later = [x for x in feed.open_dates if x > d]
        return later[delay - 1] if len(later) >= delay else None

    def _rows(self, *, d, now, pending, due, expired, new_orders, fills, broker,
              cash, pos_val, eq, peak, daily_ret, halted, seq, avg_cost,
              close_price):
        c, bt = self.conf, self.bt
        lin = _lin(now)
        # 订单：当日新生成的 pending + 当日成交改写的 filled
        order_rows = []
        for o in new_orders:
            order_rows.append({
                "account_id": c.account_id, "trade_date": d,
                "exec_date": o.exec_date, "symbol": o.symbol, "side": o.side,
                "target_weight": o.target_weight, "order_shares": o.shares,
                "signal_value": o.signal_value, "signal_note": o.signal_note,
                "strategy": o.strategy, "status": "pending",
                "filled_at": "", "seq": o._seq, **lin})
        for o in due:
            order_rows.append({
                "account_id": c.account_id, "trade_date": o.trade_date,
                "exec_date": o.exec_date, "symbol": o.symbol, "side": o.side,
                "target_weight": o.target_weight, "order_shares": o.shares,
                "signal_value": o.signal_value, "signal_note": o.signal_note,
                "strategy": o.strategy, "status": "filled",
                "filled_at": _iso(), "seq": getattr(o, "_seq", seq), **lin})
        # 作废行沿用生成日与 seq，按主键「后写覆盖」把原 pending 行改成 expired
        for o in expired:
            order_rows.append({
                "account_id": c.account_id, "trade_date": o.trade_date,
                "exec_date": o.exec_date, "symbol": o.symbol, "side": o.side,
                "target_weight": o.target_weight, "order_shares": o.shares,
                "signal_value": o.signal_value, "signal_note": o.signal_note,
                "strategy": o.strategy, "status": "expired",
                "filled_at": "", "seq": getattr(o, "_seq", seq), **lin})
        fill_rows = []
        for i, f in enumerate(fills):
            seq += 1
            fill_rows.append({
                "account_id": c.account_id, "trade_date": d,
                "symbol": f.symbol, "side": f.side, "shares": f.shares,
                "price": f.price, "amount": f.amount,
                "commission": f.commission, "forced": f.forced,
                "seq": seq, **lin})
        pos_rows = []
        for s, sh in sorted(broker.positions.items()):
            px = close_price(s, d) or broker.last_price.get(s, 0.0)
            mv = sh * px
            pos_rows.append({
                "account_id": c.account_id, "trade_date": d, "symbol": s,
                "shares": sh, "avg_cost": avg_cost.get(s, px),
                "last_price": px, "market_value": mv,
                "weight": mv / eq if eq > 0 else 0.0, **lin})
        eq_row = {
            "account_id": c.account_id, "trade_date": d, "cash": cash,
            "position_value": pos_val, "equity": eq, "peak_equity": peak,
            "daily_return": daily_ret,
            "drawdown": 1 - eq / peak if peak > 0 else 0.0,
            "n_positions": len(broker.positions), "n_fills": len(fills),
            "halted": halted, "generated_at": _iso(), **lin}
        return order_rows, fill_rows, pos_rows, eq_row


# ─── 质量校验（10 条）──────────────────────────────────────────

def check_paper(d: date, eq_row: dict, pos_rows: list[dict],
                fill_rows: list[dict], order_rows: list[dict],
                pending: list[Order], bt: BacktestConfig,
                conf: PaperConfig, expired_orders: int = 0) -> QualityReport:
    out: list[Issue] = []
    cash, pos_val, eq = (float(eq_row["cash"]),
                         float(eq_row["position_value"]),
                         float(eq_row["equity"]))
    if abs(cash + pos_val - eq) > 1e-6:
        out.append(Issue("ERROR", "paper_equity_mismatch", None,
                         f"{d} 净值 {eq} ≠ 现金 {cash} + 持仓 {pos_val}"))
    if cash < -1e-6:
        out.append(Issue("ERROR", "paper_negative_cash", None,
                         f"{d} 现金为负 {cash}"))
    if eq < 0:
        out.append(Issue("ERROR", "paper_negative_equity", None,
                         f"{d} 净值为负 {eq}"))
    if any(float(r["shares"]) < -1e-9 for r in pos_rows):
        out.append(Issue("ERROR", "paper_negative_shares", None,
                         f"{d} 持仓股数为负"))
    # 只对当日新生成的挂单校验目标权重（filled 行是历史订单，已校验过）
    targets = [r for r in order_rows if r["status"] == "pending"]
    tot_w = sum(float(r["target_weight"]) for r in targets)
    if tot_w > bt.max_gross_weight + 1e-6:
        out.append(Issue("ERROR", "paper_gross_cap", None,
                         f"{d} 目标总仓位 {tot_w:.2%} 超上限"))
    for r in targets:
        if float(r["target_weight"]) > bt.max_single_weight + 1e-6:
            out.append(Issue("ERROR", "paper_single_cap", r["symbol"],
                             f"{d} 目标单票 {float(r['target_weight']):.2%} 超上限"))
    for r in fill_rows:
        if float(r["price"]) <= 0:
            out.append(Issue("ERROR", "paper_bad_price", r["symbol"],
                             f"{d} 成交价非正"))
    # 执行延迟：任何订单的成交日必须严格晚于信号日（模拟盘禁止 delay=0）
    for r in order_rows:
        if _d(r["exec_date"]) <= _d(r["trade_date"]):
            out.append(Issue("ERROR", "paper_execution_leak", r["symbol"],
                             f"{d} 订单 exec_date <= trade_date（同日成交前视）"))
    # 挂单必须是未来日期；已成交的不能还挂在 pending
    for o in pending:
        if _d(o.exec_date) <= d:
            out.append(Issue("ERROR", "paper_stale_pending", o.symbol,
                             f"{d} 挂单 {o.exec_date} 已到期却仍 pending"))
    if conf.execution_delay < 1:
        out.append(Issue("ERROR", "paper_delay_config", None,
                         "execution_delay < 1"))
    if expired_orders:
        out.append(Issue("WARN", "paper_expired_order", None,
                         f"{d} 有 {expired_orders} 笔挂单因账户停跑错过成交日，"
                         "已作废（绝不事后补成交）"))
    return QualityReport(
        checked_rows=1 + len(pos_rows) + len(fill_rows) + len(order_rows),
        issues=out)


# ─── 只读查询 ─────────────────────────────────────────────────

class PaperQuery:
    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.catalog = Catalog(self.cfg)

    def _q(self, sql: str, params: list) -> list[dict]:
        needed = set(re.findall(r"\b((?:bronze|silver|gold)_\w+)\b", sql))
        if sorted(needed - set(self.catalog.available())):
            return []
        return self.catalog.query_params(sql, params)

    def equity(self, account_id: str = "paper-001",
               limit: int = 60) -> list[dict]:
        return self._q(
            "SELECT * FROM gold_paper_equity WHERE account_id = ? "
            "ORDER BY trade_date DESC LIMIT ?", [account_id, int(limit)])

    def positions(self, account_id: str = "paper-001",
                  on_date: str | date | None = None,
                  limit: int = 100) -> list[dict]:
        if on_date:
            return self._q(
                "SELECT * FROM silver_paper_positions "
                "WHERE account_id = ? AND trade_date = CAST(? AS DATE) "
                "ORDER BY symbol", [account_id, _d(on_date)])
        rows = self._q(
            "SELECT * FROM silver_paper_positions WHERE account_id = ? "
            "ORDER BY trade_date DESC LIMIT ?",
            [account_id, int(limit) * 20])
        if not rows:
            return []
        latest = max(_d(r["trade_date"]) for r in rows)
        return [r for r in rows if _d(r["trade_date"]) == latest]

    def trades(self, account_id: str = "paper-001",
               kind: str = "fills", limit: int = 50) -> list[dict]:
        if kind not in ("orders", "fills"):
            raise ValueError("kind 必须是 orders / fills")
        ds = "silver_paper_orders" if kind == "orders" else "silver_paper_fills"
        return self._q(
            f"SELECT * FROM {ds} WHERE account_id = ? "
            "ORDER BY trade_date DESC, seq DESC LIMIT ?",
            [account_id, int(limit)])

    def status(self, account_id: str = "paper-001") -> dict:
        eq = self.equity(account_id, limit=1)
        if not eq:
            return {"account_id": account_id, "initialized": False}
        e = eq[0]
        pos = self.positions(account_id)
        pend = self._q(
            "SELECT * FROM silver_paper_orders WHERE account_id = ? "
            "AND status = 'pending' ORDER BY exec_date", [account_id])
        n_days = len(self.equity(account_id, limit=10000))
        return {
            "account_id": account_id, "initialized": True,
            "last_date": e["trade_date"], "cash": float(e["cash"]),
            "position_value": float(e["position_value"]),
            "equity": float(e["equity"]),
            "peak_equity": float(e["peak_equity"]),
            "drawdown": float(e["drawdown"]),
            "daily_return": float(e["daily_return"]),
            "n_positions": int(e["n_positions"]),
            "n_settled_days": n_days, "n_pending": len(pend),
            "halted": bool(e["halted"]),
            "positions": [{"symbol": r["symbol"],
                           "shares": float(r["shares"]),
                           "weight": float(r["weight"])} for r in pos],
        }

    def reconcile(self, cfg: Config | None = None,
                  conf: PaperConfig | None = None,
                  start: str = "2024-01-02",
                  end: str = "2024-01-31",
                  tol: float = 1e-6) -> dict:
        """模拟盘逐日增量净值 vs 回测一次性重算净值。

        两者共用 feed / 策略 / 风控 / 撮合，理应逐日吻合。这是证明 H 的核心：
        模拟盘不是另写一套逻辑，也不是「看起来像回测」。
        """
        cfg = cfg or self.cfg
        conf = conf or PaperConfig.load(cfg)
        bt = BacktestEngine(cfg).run(
            conf.strategy, start, end, conf=conf.bt_conf,
            run_id=f"reconcile-{_now()}", persist=False, audit=False)
        bt_curve = {_d(x[0]): float(x[1]) for x in bt.equity_curve}
        paper_curve = {_d(r["trade_date"]): float(r["equity"])
                       for r in self.equity(conf.account_id, limit=10000)}
        common = sorted(set(bt_curve) & set(paper_curve))
        diffs = [{"trade_date": d, "backtest": bt_curve[d],
                  "paper": paper_curve[d],
                  "abs_diff": abs(bt_curve[d] - paper_curve[d])}
                 for d in common
                 if abs(bt_curve[d] - paper_curve[d]) > tol]
        return {
            "strategy": conf.strategy, "start": start, "end": end,
            "backtest_days": len(bt_curve), "paper_days": len(paper_curve),
            "common_days": len(common),
            "max_abs_diff": max((x["abs_diff"] for x in diffs), default=0.0),
            "mismatches": diffs,
            "aligned": not diffs and len(common) > 0,
        }


# ─── 实盘：契约 + 六道合规闸门 + 存根（不实现任何真实下单）──────

class LiveTradingDisabled(RuntimeError):
    """实盘下单被合规闸门拒绝，或本版本根本不提供该能力。"""


class LiveBroker(Protocol):
    name: str

    def query_balance(self) -> dict: ...
    def query_positions(self) -> list[dict]: ...
    def place_orders(self, orders: list[dict]) -> list[dict]: ...


class _BrokerStub:
    """只读查询也需实名资质与券商审核，故存根返回 NotImplementedError。

    刻意不伪造余额/持仓——假数据比没有数据更危险。
    """

    name = "stub"

    def __init__(self, broker_name: str):
        self.name = broker_name

    def query_balance(self) -> dict:
        raise NotImplementedError(
            f"{self.name} 只读接口需实名资质与券商审核，本版本未接入")

    def query_positions(self) -> list[dict]:
        raise NotImplementedError(
            f"{self.name} 只读接口需实名资质与券商审核，本版本未接入")

    def place_orders(self, orders: list[dict]) -> list[dict]:
        raise LiveTradingDisabled(
            f"{self.name} 下单能力未实现：QMT / PTrade 需实名资质、券商审核与"
            "资金安全评估，项目红线明确「不实盘自动下单」")


class QMTBroker(_BrokerStub):
    def __init__(self):
        super().__init__("qmt")


class PTradeBroker(_BrokerStub):
    def __init__(self):
        super().__init__("ptrade")


BROKER_REGISTRY: dict[str, type] = {
    "qmt": QMTBroker, "ptrade": PTradeBroker,
}


class ComplianceGate:
    """六道合规闸门。`check()` 不短路，逐条返回所有拒绝原因（便于审计）。

    即便六道全放行，`place_orders()` 依然**永远抛** `LiveTradingDisabled`。
    闸门是「将来接实盘时要满足的条件」，不是「现在能下单的开关」。
    """

    def __init__(self, cfg: Config | None = None,
                 conf: PaperConfig | None = None):
        self.cfg = cfg or Config()
        self.conf = conf or PaperConfig.load(self.cfg)

    def check(self, *, explicit_ack: bool = False,
              env: dict | None = None, broker: str = "qmt",
              orders: list[dict] | None = None,
              paper_days: int = 0) -> list[str]:
        c = self.conf
        env = env if env is not None else dict(os.environ)
        orders = orders or []
        why: list[str] = []

        # ① 总开关
        if not c.live_enabled:
            why.append("① live.enabled=false（配置总开关未开）")
        # ② 环境变量二次确认
        if env.get(c.require_env) != "1":
            why.append(f"② 环境变量 {c.require_env} 未设为 '1'")
        # ③ 显式人工确认
        if c.require_explicit_ack and not explicit_ack:
            why.append("③ 未显式确认（--i-understand）")
        # ④ 急停开关（文件存在即全停，不需要改配置）
        kill = Path(c.kill_switch_file)
        if not kill.is_absolute():
            kill = Path(__file__).resolve().parent.parent / kill
        if kill.exists():
            why.append(f"④ 急停开关存在：{kill}")
        # ⑤ 模拟盘验证期
        if paper_days < c.require_paper_days:
            why.append(f"⑤ 模拟盘仅 {paper_days} 个交易日，"
                       f"未满 {c.require_paper_days} 日验证期")
        # ⑥ 金额 / 白名单
        total = sum(float(o.get("amount", 0.0)) for o in orders)
        if not c.allowed_symbols:
            why.append("⑥ 标的白名单为空，任何下单都拒绝")
        else:
            bad = [o.get("symbol") for o in orders
                   if o.get("symbol") not in c.allowed_symbols]
            if bad:
                why.append(f"⑥ 标的 {', '.join(map(str, bad[:3]))} 不在白名单")
        for o in orders:
            if float(o.get("amount", 0.0)) > c.max_order_amount:
                why.append(f"⑥ 单笔 {o.get('amount')} 超上限 "
                           f"{c.max_order_amount}")
                break
        if total > c.max_daily_amount:
            why.append(f"⑥ 单日合计 {total} 超上限 {c.max_daily_amount}")
        # ⑦ 硬底线：真实下单能力根本不存在
        if broker not in BROKER_REGISTRY:
            why.append(f"⑦ 未知 broker {broker}")
        else:
            why.append(f"⑦ {broker} 为存根适配器，真实下单能力未实现"
                       "（QMT/PTrade 需资质与券商审核）")
        return why

    def assert_authorized(self, **kw) -> None:
        why = self.check(**kw)
        if why:
            raise LiveTradingDisabled("实盘下单被拒绝：\n  " + "\n  ".join(why))

    def place_orders(self, orders: list[dict], **kw) -> list[dict]:
        """永远不下单。先跑闸门留下审计理由，再明确拒绝。"""
        why = self.check(orders=orders, **kw)
        raise LiveTradingDisabled(
            "本版本不实现任何真实下单能力（项目红线）。"
            + (f" 当前闸门另有 {len(why)} 条未通过：\n  " + "\n  ".join(why)
               if why else " 六道闸门均已放行，能力仍未提供。"))
