"""编排层：fetch → L0 → normalize → L1 → quality → run manifest。

每次运行写一份 meta/runs/*.json，记录源版本、行数、质量结果、覆盖率——
这就是「可审计」的最小实现。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .config import Config
from .normalize import normalize_rows
from .quality import Issue, QualityReport, run_checks
from .sources import get_source
from .store import Catalog, ParquetStore, RawStore
from .universe import TradeCalendar


@dataclass
class RunResult:
    run_id: str
    rows: int
    report: QualityReport
    raw_files: list[str]
    bronze_files: list[str]
    manifest: str
    fallbacks: list[dict] = field(default_factory=list)


class DailyPipeline:
    def __init__(self, cfg: Config, source_name: str = "demo"):
        self.cfg = cfg
        cfg.init_dirs()
        self.source_name = source_name
        self.source = get_source(source_name)
        self.raw = RawStore(cfg)
        self.parquet = ParquetStore(cfg)
        self.catalog = Catalog(cfg)
        self.quality_cfg = cfg.load_yaml(cfg.sources_file).get("quality", {})

    def run(self, symbols: list[str], start: str, end: str,
            backup_source: str | None = None,
            fallback_source: str | None = None) -> RunResult:
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        run_dt = end
        raw_files, bronze_files = [], []
        all_rows: list[dict] = []
        backup_rows: list[dict] = []
        fallbacks: list[dict] = []

        for sym in symbols:
            try:
                batch = self.source.fetch_daily(sym, start, end)
            except Exception as primary_error:  # noqa: BLE001
                if not fallback_source:
                    raise
                # 降级必须留痕：哪只票、从哪个源、切到哪个源、原错误是什么
                batch = get_source(fallback_source).fetch_daily(sym, start, end)
                fallbacks.append({
                    "symbol": sym,
                    "from": self.source_name,
                    "to": fallback_source,
                    "error": str(primary_error)[:160],
                })

            # ① L0：原始响应 append-only，永不修改
            p = self.raw.append(
                source=batch.source or self.source_name,
                dataset="daily",
                payload=batch.payload,
                fetched_at=batch.fetched_at,
                data_version=batch.data_version,
                run_dt=run_dt,
            )
            raw_files.append(str(p))

            # ② L0 → L1：代码/字段/类型/单位归一 + 注入血缘
            rows = normalize_rows(batch.rows, batch.source or self.source_name, self.cfg)
            for r in rows:
                r.update({
                    "source": batch.source or self.source_name,
                    "data_version": batch.data_version,
                    "fetched_at": batch.fetched_at,
                })
            all_rows.extend(rows)

            # ③ 备源（跨源校验用）；已经降级到备源的票不再自己比自己
            if backup_source and not any(f["symbol"] == sym for f in fallbacks):
                b = get_source(backup_source).fetch_daily(sym, start, end)
                backup_rows.extend(normalize_rows(
                    b.rows, b.source or backup_source, self.cfg))

        # ④ L1 落盘：Parquet(zstd)，schema 固定。
        # bronze 是从 L0 归一化的产物，可重算 → 清 dt 分区实现幂等；
        # 唯一不可变的是 L0 raw（jsonl.gz），它仍 append-only。
        self.parquet.clear_partition("bronze", "bronze_daily", run_dt)
        p = self.parquet.write("bronze", "bronze_daily", all_rows, run_dt)
        if str(p):
            bronze_files.append(str(p))

        # ⑤ 质量校验（v0.3：覆盖率按真实交易日历算，不再用周一至周五）
        cal = TradeCalendar(self.cfg)
        trade_dates = cal.trading_days(start, end)
        try:
            from .sources.universe_sources import DemoUniverseSource
            instruments = [
                {"symbol": i.symbol, "list_date": i.list_date,
                 "delist_date": i.delist_date}
                for i in DemoUniverseSource(self.cfg).fetch_instruments()
            ]
        except Exception:  # 配置缺失时退回「不裁剪区间」，不影响通用性
            instruments = None
        report = run_checks(
            all_rows, symbols, start, end,
            backup=backup_rows or None,
            tol=self.quality_cfg.get("cross_source_tolerance", 0.005),
            trade_dates=trade_dates,
            instruments=instruments,
        )

        for f in fallbacks:
            report.issues.append(Issue(
                "WARN", "source_fallback", f["symbol"],
                f"{f['from']} 失败，已用 {f['to']}: {f['error']}"))

        # ⑥ 运行清单：审计留痕
        manifest = self.cfg.meta / "runs" / f"{run_id}.json"
        manifest.parent.mkdir(parents=True, exist_ok=True)
        manifest.write_text(json.dumps({
            "run_id": run_id,
            "source": self.source_name,
            "backup_source": backup_source,
            "fallback_source": fallback_source,
            "fallbacks": fallbacks,
            "symbols": symbols,
            "range": [start, end],
            "rows": len(all_rows),
            "errors": report.errors,
            "warnings": report.warnings,
            "coverage": report.coverage,
            "raw_files": raw_files,
            "bronze_files": bronze_files,
        }, ensure_ascii=False, indent=2), encoding="utf-8")

        return RunResult(run_id, len(all_rows), report, raw_files, bronze_files, str(manifest), fallbacks)
