"""复权因子计算引擎（L1 bronze → L2 silver → L3 gold）。

数学约定
--------
每次除权的比例 r（< 1）：

    r = (prev_close - cash_div + right_ratio * right_price)
        / (prev_close * (1 + bonus_ratio + right_ratio))

累积因子 F(t)：从区间首日 F=1 起，每遇除权日乘以 1/r。

    close_bwd(t) = close_raw(t) * F(t)              # 后复权，首日锚定
    close_fwd(t) = close_raw(t) * F(t) / F(latest)  # 前复权，末日锚定

为什么回测只能用 bwd：F(latest) 会随新数据移动，导致 fwd 的历史值被反复改写。
本模块用 BACKTEST_SAFE_COLUMNS 做物理隔离——安全接口只 SELECT *_bwd 列。
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from .config import Config
from .quality import Issue, QualityReport, run_adj_checks
from .schema import BACKTEST_SAFE_COLUMNS
from .sources.corporate_actions import (
    CorporateAction, action_ratio, get_action_source,
)
from .store import Catalog, ParquetStore, read_dataset

_PRICE_COLS = ("open", "high", "low", "close")


@dataclass
class AdjResult:
    symbol: str
    silver_rows: list[dict] = field(default_factory=list)
    gold_rows: list[dict] = field(default_factory=list)
    report: QualityReport = field(default_factory=QualityReport)
    notes: list[Issue] = field(default_factory=list)

    @property
    def n_events(self) -> int:
        return len(self.silver_rows)

    @property
    def cum_latest(self) -> float:
        return float(self.gold_rows[-1]["cum_factor"]) if self.gold_rows else 1.0

    def render(self) -> str:
        head = (f"  {self.symbol:12s} {len(self.gold_rows):3d} 日 | "
                f"除权 {self.n_events} 次 | F(latest)={self.cum_latest:.6f}")
        detail = self.report.render().replace("\n", "\n    ")
        notes = "".join(f"\n    [WARN] {n.rule} · {n.detail}" for n in self.notes)
        return head + "\n    " + detail + notes


class AdjFactorComputer:
    """复权计算与落盘。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.cfg.init_dirs()
        self.store = ParquetStore(self.cfg)
        self.catalog = Catalog(self.cfg)

    # ─── 核心计算 ──────────────────────────────────────────────

    def compute(self, symbol: str, bars: list[dict],
                actions: list[CorporateAction],
                source_name: str = "demo_actions") -> AdjResult:
        """为单只票生成 silver 事件因子 + gold 复权价格。

        bars 必须按 trade_date 升序、且已按 (symbol, trade_date) 去重。
        """
        bars = sorted(bars, key=lambda r: r["trade_date"])
        if not bars:
            return AdjResult(symbol=symbol)

        first_d, last_d = bars[0]["trade_date"], bars[-1]["trade_date"]
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        notes: list[Issue] = []

        # 防御：末日之后的事件不能污染前复权基准；首日之前的事件不影响
        # 可见区间内的收益率复权，只记录提示。
        acts = []
        for a in sorted(actions, key=lambda x: x.ex_date):
            if a.ex_date > last_d:
                notes.append(Issue("WARN", "future_event_ignored", symbol,
                                   f"{a.ex_date} 晚于数据末日，已忽略"))
                continue
            if a.ex_date < first_d:
                notes.append(Issue("WARN", "pre_window_event_ignored", symbol,
                                   f"{a.ex_date} 早于数据首日，不影响可见区间复权"))
                continue
            acts.append(a)

        close_by_date = {r["trade_date"]: float(r["close"]) for r in bars}

        def _prev_close(ex: date) -> float:
            cands = [d for d in close_by_date if d < ex]
            if cands:
                return close_by_date[max(cands)]
            notes.append(Issue("WARN", "prev_close_approx", symbol,
                               f"{ex} 无前一交易日，用首日收盘价近似"))
            return float(bars[0]["close"])

        # 第一遍：沿交易日推进累积因子，并生成事件级 silver 行
        cum = 1.0
        cums: list[float] = []
        silver: list[dict] = []
        ai = 0
        for b in bars:
            d = b["trade_date"]
            while ai < len(acts) and acts[ai].ex_date <= d:
                a = acts[ai]
                ai += 1
                prev_close = a.prev_close if a.prev_close is not None else _prev_close(a.ex_date)
                r = a.single_factor if a.single_factor is not None else action_ratio({
                    "cash_div": a.cash_div,
                    "bonus_ratio": a.bonus_ratio,
                    "right_ratio": a.right_ratio,
                    "right_price": a.right_price,
                }, prev_close)
                if r <= 0 or not (0 < r < 10):
                    notes.append(Issue("WARN", "invalid_ratio_skipped", symbol,
                                       f"{a.ex_date} r={r:.6f} 异常，跳过"))
                    continue
                cum /= r
                silver.append({
                    "symbol": symbol,
                    "ex_date": a.ex_date,
                    "event_type": a.event_type,
                    "cash_div": a.cash_div,
                    "bonus_ratio": a.bonus_ratio,
                    "right_ratio": a.right_ratio,
                    "right_price": a.right_price,
                    "prev_close": prev_close,
                    "single_factor": r,
                    "cum_factor": cum,
                    "implied": a.implied,
                    "source": a.source or source_name,
                    "data_version": a.data_version or "adj-v0.2",
                    "fetched_at": a.fetched_at or now,
                })
            cums.append(cum)

        cum_latest = cums[-1]
        if cum_latest <= 0:
            notes.append(Issue("WARN", "bad_cum_latest", symbol,
                               f"F(latest)={cum_latest}，前复权基准异常"))
            cum_latest = 1.0

        # 第二遍：生成 gold 复权价格。三组 OHLC 并列，口径写进列名。
        gold: list[dict] = []
        for b, f in zip(bars, cums):
            row = {
                "symbol": symbol,
                "trade_date": b["trade_date"],
                "volume": float(b["volume"]),
                "amount": float(b["amount"]),
                "cum_factor": f,
                "source": f"adj_factor@{source_name}",
                "data_version": "adj-v0.2",
                "fetched_at": now,
            }
            for c in _PRICE_COLS:
                raw = float(b[c])
                row[f"{c}_raw"] = raw
                row[f"{c}_bwd"] = raw * f              # 回测唯一基准
                row[f"{c}_fwd"] = raw * f / cum_latest  # 仅展示
            gold.append(row)

        return AdjResult(
            symbol=symbol,
            silver_rows=silver,
            gold_rows=gold,
            report=run_adj_checks(gold),
            notes=notes,
        )

    # ─── 高层编排：读 bronze → 算 → 落盘 ───────────────────────

    def run(self, symbols: list[str], start: str, end: str,
            action_source: str = "demo_actions") -> list[AdjResult]:
        bars = read_dataset(self.cfg, "bronze", "bronze_daily", symbols, start, end)
        if not bars:
            raise RuntimeError(
                "尚无 bronze 行情数据，先执行：python -m finpipe run --demo ..."
            )

        src = get_action_source(action_source, self.cfg)
        grouped: dict[str, list[dict]] = defaultdict(list)
        for r in bars:
            grouped[r["symbol"]].append(r)

        results = []
        for sym in sorted(grouped):
            acts = src.fetch_actions(sym, start, end)
            res = self.compute(sym, grouped[sym], acts, source_name=action_source)
            results.append(res)

        # 派生层可重算 → 清空本次 dt 分区实现幂等；L0 raw 不受影响。
        self.store.clear_partition("silver", "silver_adj_factor", end)
        self.store.clear_partition("gold", "gold_adj_price", end)
        for res in results:
            self.store.write("silver", "silver_adj_factor", res.silver_rows, end)
            self.store.write("gold", "gold_adj_price", res.gold_rows, end)
        return results

    # ─── 回测安全接口（物理隔离：只返回 *_bwd）────────────────

    def backtest_safe_prices(self, symbol: str, start: str, end: str) -> list[dict]:
        """策略/回测唯一应调用的价格接口。

        方法内部硬编码 BACKTEST_SAFE_COLUMNS，签名里根本不出现 *_fwd，
        因此「不小心用了前复权」在代码层面不可能发生。
        """
        cols = ", ".join(BACKTEST_SAFE_COLUMNS)
        sql = (
            f"SELECT {cols} FROM gold_adj_price "
            "WHERE symbol = ? AND trade_date >= ? AND trade_date <= ? "
            "ORDER BY trade_date"
        )
        return self.catalog.query_params(sql, [symbol, start, end])
