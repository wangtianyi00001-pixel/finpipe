"""PIT 财务快照（L2 / L3）。

回测地雷：同一报告期的财报会被反复追溯调整。若用 UPDATE 覆盖，
回测 2024-06 会「看到」2025 年才披露的修正值——与「用前复权算信号」
是同一类未来函数，只是发生在财务数据上。

分层：
  L0 raw                        原始披露 payload，append-only，可重放
  L2 silver_financial_disclosures  每次披露 × 每条科目，所有版本并存
  L3 gold_fin_pit               回测消费表，带 version / restated / is_latest
  查询 PITFinancialQuery.pit(symbol, as_of)  硬约束 disclose_date <= as_of

物理隔离：pit() 的 as_of 是必填参数，SQL 里 `disclose_date <= ?` 由参数绑定，
调用方无法通过任何入参拿到「当时还没披露」的数字。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from .config import Config
from .quality import Issue, QualityReport, check_pit
from .sources.financial_sources import _now, get_financial_source
from .store import Catalog, ParquetStore, RawStore

_PIT_DATASETS = ["silver_financial_disclosures", "gold_fin_pit"]


def _as_date(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


@dataclass
class PITResult:
    n_disclosures: int = 0
    n_rows: int = 0
    n_groups: int = 0
    n_restated: int = 0
    as_of_end: date | None = None
    report: QualityReport = field(default_factory=QualityReport)
    notes: list[Issue] = field(default_factory=list)

    def render(self) -> str:
        lines = [
            f"  披露记录 {self.n_disclosures} 条 | 落盘 {self.n_rows} 行 | "
            f"科目组 {self.n_groups} 个 | 追溯调整版本 {self.n_restated} 条 "
            f"| 基准日 {self.as_of_end}",
            "  " + self.report.render().replace("\n", "\n  "),
        ]
        for n in self.notes:
            lines.append(f"  [WARN] {n.rule} · {n.detail}")
        return "\n".join(lines)


class PITComputer:
    """财务披露物化：原始披露 → 版本化 L2 → 回测消费 L3。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.cfg.init_dirs()
        self.store = ParquetStore(self.cfg)
        self.raw = RawStore(self.cfg)
        self.catalog = Catalog(self.cfg)

    def run(self, end: str = "2025-12-31",
            source_name: str = "demo_financial",
            symbols: list[str] | None = None) -> PITResult:
        """物化截至 `end` 已披露的全部版本。

        `end` 同时作为 dt 分区标签和「截至该日能看到」的截断点。想模拟
        「回测当时只有哪些财报」，把 end 调小即可，引擎会自动剔除未来披露。
        """
        src = get_financial_source(source_name, self.cfg)
        end_d = _as_date(end)
        all_rows = src.fetch_disclosures()
        rows = [r for r in all_rows if r.disclose_date <= end_d]
        if symbols:
            wanted = set(symbols)
            rows = [r for r in rows if r.symbol in wanted]
        if not rows:
            raise RuntimeError(
                f"{source_name} 在 {end} 之前没有披露数据。"
                + ("检查 configs/demo_financial.yaml 或调大 --end"
                   if source_name == "demo_financial" else
                   "检查 data/raw/cninfo/announcements.json 的披露日，"
                   "或先执行 cninfo-fetch / cninfo-ingest")
            )

        now = _now()

        # ── 1. L0 raw：原始披露 append-only（文件名带时间戳+uuid）─────
        payload = [
            {
                "symbol": r.symbol, "report_period": r.report_period,
                "disclose_date": r.disclose_date.isoformat(),
                "statement_type": r.statement_type, "item": r.item,
                "value": r.value, "note": r.note,
            }
            for r in rows
        ]
        self.raw.append(
            source=source_name, dataset="financial_disclosure",
            payload=payload, fetched_at=now,
            data_version=f"pit-{end}", run_dt=end,
        )

        # ── 2. 版本号：同 (symbol, report_period, item) 按披露日排序 ──
        # version 是「该科目的第几次披露」，不是全局版本号；同一天同科目
        # 若出现多条（补充公告），用原始顺序做 tie-break 保证确定性。
        groups: dict[tuple, list[tuple[int, object]]] = {}
        for idx, r in enumerate(rows):
            groups.setdefault((r.symbol, r.report_period, r.item), []).append((idx, r))

        version_of: dict[int, int] = {}
        latest_date: dict[tuple, date] = {}
        for key, items in groups.items():
            items.sort(key=lambda t: (t[1].disclose_date, t[0]))
            for v, (idx, r) in enumerate(items, start=1):
                version_of[idx] = v
            latest_date[key] = items[-1][1].disclose_date

        silver_rows, gold_rows = [], []
        for idx, r in enumerate(rows):
            key = (r.symbol, r.report_period, r.item)
            v = version_of[idx]
            restated = v > 1
            common = {
                "symbol": r.symbol,
                "report_period": r.report_period,
                "disclose_date": r.disclose_date,
                "statement_type": r.statement_type,
                "item": r.item,
                "value": r.value,
                "version": v,
                "restated": restated,
                "source": source_name,
                "data_version": f"pit-{end}",
                "fetched_at": now,
            }
            silver_rows.append({**common, "note": r.note})
            gold_rows.append({**common, "is_latest": r.disclose_date == latest_date[key]})

        # ── 3. 落盘：PIT 是「单一基准日」快照，跨 dt 分区不能共存 ──
        # 不同 --end 代表不同的「当时能看到的世界」。若只清本次 dt 分区，
        # 旧基准日分区里较晚的披露版本会残留，导致 all_versions 看到未来
        # 版本、is_latest 出现多行 TRUE——这是语义污染，不只是重复行。
        # 因此清空这两个数据集的**全部**分区；L0 raw 仍 append-only 可重放。
        for layer, ds in (("silver", "silver_financial_disclosures"),
                          ("gold", "gold_fin_pit")):
            for f in self.store.files(layer, ds):
                f.unlink()
        self.store.write("silver", "silver_financial_disclosures", silver_rows, end)
        self.store.write("gold", "gold_fin_pit", gold_rows, end)

        # ── 4. 校验 ──────────────────────────────────────────────
        declared = src.expected_versions() if hasattr(src, "expected_versions") else {}
        # 期望版本数要随 --end 截断：用户主动模拟「当时只能看到」不是版本丢失。
        # 基准取自全量配置（未截断、未过滤），因此「误删旧版」依然会被抓到；
        # --symbols 过滤掉的组也不该被当作缺数据。
        cutoff_counts: dict[str, int] = {}
        for r in all_rows:
            if r.disclose_date <= end_d:
                k = f"{r.symbol}|{r.report_period}|{r.item}"
                cutoff_counts[k] = cutoff_counts.get(k, 0) + 1
        wanted = set(symbols) if symbols else None
        expected = {
            k: min(v, cutoff_counts.get(k, 0))
            for k, v in declared.items()
            if wanted is None or k.split("|")[0] in wanted
        }
        rep = check_pit(silver_rows, as_of_end=end_d, expected_versions=expected)

        return PITResult(
            n_disclosures=len(rows),
            n_rows=len(gold_rows),
            n_groups=len(groups),
            n_restated=sum(1 for r in gold_rows if r["restated"]),
            as_of_end=end_d,
            report=rep,
        )


class PITFinancialQuery:
    """回测唯一应调用的财务接口。所有查询都带 as_of 硬约束。"""

    def __init__(self, cfg: Config | None = None, con=None):
        self.cfg = cfg or Config()
        self.catalog = Catalog(self.cfg)
        self._con = con          # 回测审计复用连接，避免反复重建视图

    def _q(self, sql: str, params: list) -> list[dict]:
        """参数化查询 + 缺表友好提示（与 UniverseQuery._q 同一模式）。"""
        if self._con is not None:
            return self.catalog.query_on(self._con, sql, params)
        needed = set(re.findall(r"\b((?:bronze|silver|gold)_\w+)\b", sql))
        missing = sorted(needed - set(self.catalog.available()))
        if missing:
            raise RuntimeError(
                f"缺少数据集 {', '.join(missing)}；先执行: "
                "python -m finpipe pit --end <基准日>"
            )
        return self.catalog.query_params(sql, params)

    def pit(self, symbol: str, as_of: date,
            item: str | None = None,
            report_period: str | None = None) -> list[dict]:
        """截至 as_of 能看到的每个报告期每个科目的最新版。

        SQL 里的 `disclose_date <= ?` 是硬约束：无论怎么传参，都不可能
        返回「当时还没披露」的数字。同一天多版本时取 version 最大的。
        """
        sql = (
            "SELECT symbol, report_period, disclose_date, statement_type, "
            "item, value, version, restated "
            "FROM gold_fin_pit "
            "WHERE symbol = ? AND disclose_date <= CAST(? AS DATE) "
        )
        params: list = [symbol, _as_date(as_of)]
        if item:
            sql += " AND item = ? "
            params.append(item)
        if report_period:
            sql += " AND report_period = ? "
            params.append(report_period)
        sql += (
            " QUALIFY ROW_NUMBER() OVER ("
            "   PARTITION BY report_period, item "
            "   ORDER BY disclose_date DESC, version DESC) = 1 "
            " ORDER BY report_period DESC, item"
        )
        return self._q(sql, params)

    def pit_value(self, symbol: str, item: str, as_of: date) -> float | None:
        rows = self.pit(symbol, as_of, item=item)
        if not rows:
            return None
        # 多个报告期时取最新的那个（pit() 已按 report_period DESC 排好）
        return float(rows[0]["value"])

    def pit_ratio(self, symbol: str, numerator: str, denominator: str,
                  as_of: date) -> float | None:
        """PIT 安全的派生指标（如 ROE = net_profit / equity）。

        分子分母都走同一个 pit() 过滤，不会出现「新分子配旧分母」的错配。
        """
        a = self.pit_value(symbol, numerator, as_of)
        b = self.pit_value(symbol, denominator, as_of)
        if a is None or b in (None, 0):
            return None
        return a / b

    def all_versions(self, symbol: str | None = None,
                     report_period: str | None = None) -> list[dict]:
        """审计用：列出所有披露版本（不做 as_of 过滤，禁止用于回测）。"""
        sql = "SELECT * FROM silver_financial_disclosures WHERE 1=1 "
        params: list = []
        if symbol:
            sql += " AND symbol = ? "
            params.append(symbol)
        if report_period:
            sql += " AND report_period = ? "
            params.append(report_period)
        sql += " ORDER BY symbol, report_period, item, disclose_date, version"
        return self._q(sql, params)

    def naive_latest(self, symbol: str, item: str,
                     report_period: str) -> float | None:
        """反例接口：覆盖式表（取 is_latest）会拿到的值。

        仅供演示对照，回测禁用——它会无条件返回「库里最新的修正值」，
        与 as_of 无关，正是未来函数的来源。
        """
        rows = self._q(
            "SELECT value FROM gold_fin_pit "
            "WHERE symbol = ? AND item = ? AND report_period = ? "
            "AND is_latest = TRUE",
            [symbol, item, report_period],
        )
        return float(rows[0]["value"]) if rows else None
