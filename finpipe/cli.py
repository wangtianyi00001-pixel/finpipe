"""CLI: init / run / adj / prices / universe / active / index / delisted /
         calendar / pit / financial / coverage / gaps / dashboard /
         backtest / walkforward / btreport / schedule / schedule-status /
         schedule-alerts / schedule-start / paper-run / paper-status /
         paper-trades / live-check / cninfo-ingest / cninfo-fetch /
         cninfo-status / check / query / backfill / mcp"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .adj_factor import AdjFactorComputer
from .config import CFG
from .coverage_ledger import (
    CoverageComputer, CoverageQuery, auto_gaps, render_html,
)
from .backtest import (
    BacktestConfig, BacktestEngine, BacktestQuery, WalkForwardRunner, STRATEGIES,
)
from .scheduler import Scheduler, ScheduleConfig, ScheduleQuery
from .paper import (
    PaperRunner, PaperConfig, PaperQuery, ComplianceGate,
    LiveTradingDisabled, PaperHistoryImmutable,
)
from .sources.cninfo import (
    CninfoConfig, CninfoXbrlSource, CninfoClient, ItemAlias,
)
from .financial_pit import PITComputer, PITFinancialQuery
from .pipeline import DailyPipeline
from .quality import run_checks
from .store import Catalog, read_dataset
from .universe import TradeCalendar, UniverseComputer, UniverseQuery


def _latest_rows() -> list[dict]:
    """读回全部 bronze（按 symbol+trade_date 去重），供 check 使用。"""
    rows = read_dataset(CFG, "bronze", "bronze_daily")
    for r in rows:
        r["trade_date"] = str(r["trade_date"])
    return rows


def cmd_init(args) -> None:
    CFG.init_dirs()
    snap = CFG.meta / "config_snapshot.json"
    snap.parent.mkdir(parents=True, exist_ok=True)
    snap.write_text(json.dumps({
        "home": str(CFG.root),
        "sources": CFG.load_yaml(CFG.sources_file),
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"✓ 目录已就绪: {CFG.root}")
    print("  raw/ bronze/ silver/ gold/ meta/")


def cmd_run(args) -> None:
    source = "demo" if args.demo else args.source
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    pipe = DailyPipeline(CFG, source)
    r = pipe.run(symbols, args.start, args.end, backup_source=args.backup)
    print(f"✓ run {r.run_id} | {source} | {r.rows} 行")
    print(f"  L0 raw   : {len(r.raw_files)} 个文件")
    print(f"  L1 bronze: {len(r.bronze_files)} 个文件")
    print(f"  manifest : {r.manifest}")
    print(r.report.render())


def cmd_adj(args) -> None:
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    computer = AdjFactorComputer(CFG)
    results = computer.run(symbols, args.start, args.end,
                           action_source=args.action_source)
    print(f"✓ 复权完成 | 源={args.action_source} | {args.start} ~ {args.end}")
    print("  L2 silver_adj_factor / L3 gold_adj_price 已写入")
    for r in results:
        print(r.render())
    total_err = sum(r.report.errors for r in results)
    print(f"\n合计 ERROR {total_err} | "
          f"策略请用 backtest_safe_prices()（仅返回 *_bwd）")
    if total_err:
        sys.exit(1)


def cmd_prices(args) -> None:
    rows = AdjFactorComputer(CFG).backtest_safe_prices(
        args.symbol, args.start, args.end)
    if not rows:
        print("无数据，先执行 adj。")
        return
    cols = list(rows[0])
    print(f"✓ {args.symbol} | {len(rows)} 行 | 返回列: {', '.join(cols)}")
    print(f"  含前复权列: {any('fwd' in c for c in cols)}")
    for r in rows[:5]:
        print("  " + json.dumps(r, ensure_ascii=False, default=str))
    if len(rows) > 5:
        print(f"  ... 共 {len(rows)} 行")


# ─── Universe（v0.3）──────────────────────────────────────────

def cmd_universe(args) -> None:
    res = UniverseComputer(CFG).run(args.start, args.end, source_name=args.source)
    print(f"✓ Universe 物化完成 | 源={args.source} | {args.start} ~ {args.end}")
    print(res.render())
    if res.report.errors:
        sys.exit(1)


def cmd_active(args) -> None:
    uq = UniverseQuery(CFG)
    as_of = date.fromisoformat(args.as_of)
    if args.index_code:
        rows = uq.get_backtest_universe(
            as_of, index_code=args.index_code,
            include_st=args.include_st,
            min_listing_days=args.min_listing_days)
        scope = f"{args.index_code} 成分"
    else:
        rows = uq.get_active_universe(
            as_of, include_st=args.include_st,
            min_listing_days=args.min_listing_days)
        scope = "全市场"
    print(f"✓ {args.as_of} {scope} 有效股票池: {len(rows)} 只 "
          f"(include_st={args.include_st}, min_listing_days={args.min_listing_days})")
    for r in rows:
        print("  " + json.dumps(r, ensure_ascii=False, default=str))

    if args.audit:
        ev = uq.get_active_universe_from_events(as_of)
        ev_set = {r["symbol"] for r in ev}
        snap_set = {r["symbol"] for r in uq.get_active_universe(as_of, include_st=True)}
        print(f"\n  双路径审计（含 ST 的全量在市池）: 快照 {len(snap_set)} 只 / "
              f"事件推导 {len(ev_set)} 只 | 一致={snap_set == ev_set}")
        if snap_set != ev_set:
            print(f"    多: {sorted(snap_set - ev_set)}  少: {sorted(ev_set - snap_set)}")


def cmd_index(args) -> None:
    rows = UniverseQuery(CFG).get_index_constituents(
        args.index_code, date.fromisoformat(args.as_of),
        include_weight=args.with_weight)
    print(f"✓ {args.as_of} {args.index_code} 成分股: {len(rows)} 只")
    for r in rows:
        print("  " + json.dumps(r, ensure_ascii=False, default=str))


def cmd_delisted(args) -> None:
    rows = UniverseQuery(CFG).get_delisted_stocks(
        date.fromisoformat(args.start) if args.start else None,
        date.fromisoformat(args.end) if args.end else None)
    print(f"✓ 退市股: {len(rows)} 只（永久保留，不删除）")
    for r in rows:
        print("  " + json.dumps(r, ensure_ascii=False, default=str))


def cmd_calendar(args) -> None:
    # 直接基于配置计算，不受 universe 物化区间限制；回测查询仍走落盘表。
    from datetime import timedelta
    cal = TradeCalendar(CFG)
    days = cal.trading_days(args.start, args.end)
    print(f"✓ {args.start} ~ {args.end} 交易日: {len(days)} 天")
    print(f"  首日 {days[0] if days else '-'} | 末日 {days[-1] if days else '-'}")
    for w in cal.warnings:
        print(f"  [WARN] calendar_fallback · {w}")
    if args.show_holidays:
        d0, d1 = date.fromisoformat(args.start), date.fromisoformat(args.end)
        named, cur = [], d0
        while cur <= d1:
            if not cal.is_open(cur) and cal.holiday_name(cur) != "周末":
                named.append((cur, cal.holiday_name(cur)))
            cur += timedelta(days=1)
        for d, name in named:
            print(f"  节假日休市 {d}  {name}")
        print(f"  共 {len(named)} 个节假日休市日（另有周末）")


# ─── PIT 财务（v0.4）─────────────────────────────────────────

def cmd_pit(args) -> None:
    symbols = [s.strip() for s in args.symbols.split(",")] if args.symbols else None
    res = PITComputer(CFG).run(end=args.end, source_name=args.source,
                               symbols=symbols)
    print(f"✓ PIT 财务物化完成 | 源={args.source} | 基准日 {args.end}")
    print("  L0 raw / L2 silver_financial_disclosures / L3 gold_fin_pit 已写入")
    print(res.render())
    if res.report.errors:
        sys.exit(1)


def cmd_financial(args) -> None:
    q = PITFinancialQuery(CFG)
    as_of = date.fromisoformat(args.as_of)
    rows = q.pit(args.symbol, as_of, item=args.item, report_period=args.period)
    print(f"✓ {args.symbol} | 截至 {args.as_of} 可见财务数据: {len(rows)} 条"
          f"（disclose_date <= as_of 硬约束）")
    for r in rows:
        print("  " + json.dumps(r, ensure_ascii=False, default=str))
    if args.item and args.period:
        # PIT 安全的派生指标示例：ROE 的分子分母都走同一 as_of 过滤
        roe = q.pit_ratio(args.symbol, "net_profit", "equity", as_of)
        if roe is not None:
            print(f"  PIT 安全 ROE(net_profit/equity): {roe:.4%}")
    if args.show_naive and args.item and args.period:
        naive = q.naive_latest(args.symbol, args.item, args.period)
        safe = float(rows[0]["value"]) if rows else None
        print(f"\n  反例对照（覆盖式表 is_latest=TRUE）: {naive}")
        print(f"  PIT 安全值（本接口）          : {safe}")
        if naive is not None and safe is not None and naive != safe:
            print(f"  → 差异 {safe - naive:+.2f}：覆盖式表让历史回测偷看了未来修正值")


# ─── Coverage Ledger（v0.5）────────────────────────────────────

def cmd_coverage(args) -> None:
    res = CoverageComputer(CFG).run(args.start, args.end)
    print(f"✓ 覆盖度台账物化完成 | {args.start} ~ {args.end}")
    print("  L2 silver_coverage_ledger / silver_source_health"
          " / L3 gold_coverage_dashboard 已写入")
    print(res.render())
    if res.report.errors:
        sys.exit(1)


def cmd_gaps(args) -> None:
    if args.auto_gaps:
        res = auto_gaps(CFG, args.start, args.end)
        b, a = res["before"], res["after"]
        print(f"✓ auto-gaps | 补前 {b.get('coverage_ratio', 0):.2%} {b.get('light', '-')}"
              f" → 补后 {a.get('coverage_ratio', 0):.2%} {a.get('light', '-')}")
        for x in res["actions"]:
            print(f"  执行: {x}")
        for x in res["skipped"]:
            print(f"  [跳过] {x}")
        if not res["actions"]:
            print("  无可自动补的缺口（或全部为 financial 类，需手动 pit 重跑）")
        return

    rows = CoverageQuery(CFG).gaps(
        data_type=args.data_type, symbol=args.symbol, status=args.status,
        limit=args.limit, include_calendar=args.include_calendar)
    scope = f"status = {args.status}" if args.status else "status <> complete"
    print(f"✓ {scope} 的 cell: {len(rows)} 条（最多显示 {args.limit} 条）")
    for r in rows:
        print("  " + json.dumps(r, ensure_ascii=False, default=str))
    if not rows and not args.status:
        print("  无缺口 ✓ 用 --auto-gaps 可自动补回缺失数据")


def cmd_dashboard(args) -> None:
    q = CoverageQuery(CFG)
    rows = q.dashboard(scope=args.scope)
    health = q.health()
    gaps = q.gaps(limit=50, include_calendar=True) if args.show_gaps else []
    overall = q.summary()
    light = overall.get("light", "红")
    ratio = overall.get("coverage_ratio", 0.0)
    print(f"✓ 覆盖度看板 | {args.start} ~ {args.end}")
    print(f"  总覆盖率 {ratio:.2%}  [{light}]   "
          f"complete={overall.get('complete', 0)} "
          f"partial={overall.get('partial', 0)} "
          f"missing={overall.get('missing', 0)} "
          f"suspect={overall.get('suspect', 0)}")
    print("\n  按 scope:")
    for r in rows:
        mark = {"绿": "●", "黄": "◐", "红": "○"}.get(r["light"], "?")
        print(f"    {mark} {r['scope']:10s} {r['scope_key']:12s} "
              f"{r['coverage_ratio']:7.2%}  "
              f"缺{r['missing']:4d} 疑{r['suspect']:4d}")
    print("\n  源健康度:")
    for r in health:
        mark = {"绿": "●", "黄": "◐", "红": "○"}.get(r["light"], "?")
        print(f"    {mark} {r['source']:10s} {r['data_type']:10s} "
              f"score={r['health_score']:6.1f}  lag={r['lag_days']}d  "
              f"drift={r['schema_drift']}")
    if args.html:
        from datetime import date as _date
        html = render_html(rows, health, gaps,
                           _date.fromisoformat(args.start),
                           _date.fromisoformat(args.end))
        out = Path(args.html)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(html, encoding="utf-8")
        print(f"\n  HTML 看板已写入: {out}")


# ─── 回测引擎（v0.6）──────────────────────────────────────────

def cmd_backtest(args) -> None:
    conf = BacktestConfig.load(CFG, **{
        k: v for k, v in {
            "initial_capital": args.initial_capital,
            "execution_delay": args.execution_delay,
            "execution_price": args.execution_price,
            "allow_lookahead": args.allow_lookahead or None,
            "rebalance_every": args.rebalance_every,
            "max_single_weight": args.max_single_weight,
            "max_gross_weight": args.max_gross_weight,
            "index_code": args.index_code,
            "include_st": args.include_st or None,
            "min_listing_days": args.min_listing_days,
        }.items() if v is not None
    })
    kw = {}
    if args.lookback is not None:
        kw["lookback"] = args.lookback
    if args.top_n is not None:
        kw["top_n"] = args.top_n
    if args.allow_naive:
        kw["allow_naive"] = True
    res = BacktestEngine(CFG).run(
        args.strategy, args.start, args.end, conf=conf, **kw)
    print(res.render())
    if args.allow_lookahead or kw.get("allow_naive"):
        print("\n  ⚠ 该结果含前视偏差/偷看未来，仅教学对照，禁止用于策略评估")
    if res.report.errors:
        sys.exit(1)


def cmd_walkforward(args) -> None:
    conf = BacktestConfig.load(CFG, **{
        k: v for k, v in {
            "train_days": args.train_days,
            "test_days": args.test_days,
            "step_days": args.step_days,
            "initial_capital": args.initial_capital,
        }.items() if v is not None
    })
    res = WalkForwardRunner(CFG).run(args.strategy, args.start, args.end, conf=conf)
    print(res.render())
    print(f"\n  run_id={res.run_id}（各 fold 绩效已落盘，可用 btreport --run-id 查询）")


def cmd_btreport(args) -> None:
    q = BacktestQuery(CFG)
    if args.compare:
        rows = q.compare()
        print(f"✓ 已落盘回测 {len(rows)} 次（按总收益排序，LOOKAHEAD 行仅教学）")
        for r in rows:
            tag = " [LOOKAHEAD]" if r["lookahead"] else ""
            print(f"  {r['run_id']:38s} {r['strategy']:14s} "
                  f"{r['total_return']:+8.2%}  sharpe={r['sharpe_ratio']:7.3f}  "
                  f"mdd={r['max_drawdown']:.2%}{tag}")
        return
    if args.run_id:
        for label, rows in (("绩效", q.performance(run_id=args.run_id)),
                            ("净值", q.equity(args.run_id)),
                            ("订单", q.orders(args.run_id, args.limit)),
                            ("成交", q.fills(args.run_id, args.limit))):
            print(f"✓ {label} {len(rows)} 行")
            for r in rows[:args.limit if label in ("订单", "成交") else 5]:
                print("  " + json.dumps(r, ensure_ascii=False, default=str))
        return
    rows = q.performance(strategy=args.strategy, limit=args.limit)
    print(f"✓ 最近 {len(rows)} 条绩效记录")
    for r in rows:
        print("  " + json.dumps(r, ensure_ascii=False, default=str))


# ─── 调度与告警（v0.7）────────────────────────────────────────

def cmd_schedule(args) -> None:
    conf = ScheduleConfig.load(CFG, **{
        k: v for k, v in {
            "lookback_days": args.lookback_days,
            "allow_offday": args.allow_offday or None,
            "strategies": args.strategies,
            "max_retries": args.max_retries,
            "channels": args.channels,
        }.items() if v is not None
    })
    res = Scheduler(CFG, conf).tick(
        on_date=args.date, dry_run=args.dry_run, force=args.force,
        only=args.only)
    if args.json:
        print(json.dumps({
            "trade_date": str(res.trade_date),
            "is_trading_day": res.is_trading_day,
            "dry_run": res.dry_run, "light": res.light,
            "tasks": res.tasks, "alerts": res.alerts,
            "errors": res.report.errors, "note": res.note,
        }, ensure_ascii=False, default=str))
    else:
        print(res.render())
    # cron / 监控系统靠退出码判断成败：任务失败或 ERROR 级告警必须非零，
    # 不能只看 check_schedule 自身的校验结果。
    if (res.report.errors or res.failed > 0
            or any(a["level"] in ("ERROR", "CRITICAL") for a in res.alerts)):
        sys.exit(1)


def cmd_schedule_status(args) -> None:
    q = ScheduleQuery(CFG)
    if args.summary:
        print("✓ 调度汇总")
        print("  " + json.dumps(q.summary(days=args.days),
                               ensure_ascii=False, default=str))
        return
    rows = q.status(on_date=args.date, days=args.days)
    print(f"✓ 调度看板 {len(rows)} 个交易日")
    if not rows:
        print("  尚无调度记录，先执行: python -m finpipe schedule --date <交易日>")
    for r in rows:
        mark = {"绿": "●", "黄": "◐", "红": "○"}.get(r["light"], "?")
        print(f"  {mark} {r['trade_date']} "
              f"{'交易日' if r['is_trading_day'] else '非交易日'} | "
              f"成功{r['succeeded']} 失败{r['failed']} 跳过{r['skipped']} "
              f"告警{r['alerts']} | {r['duration_ms']}ms"
              + (f" | {r['note']}" if r["note"] else ""))


def cmd_schedule_alerts(args) -> None:
    rows = ScheduleQuery(CFG).alerts(
        level=args.level, rule=args.rule, trade_date=args.date,
        limit=args.limit)
    print(f"✓ 告警 {len(rows)} 条")
    for r in rows:
        tags = (f" 第{r['occurrence']}次"
                + (" [升级]" if r["escalated"] else "")
                + (" [通知抑制]" if r["suppressed"] else ""))
        print(f"  [{r['level']}] {r['trade_date']} {r['rule']} · "
              f"{r['target']} · {r['message']}{tags}")
    if not rows:
        print("  无告警 ✓（若从未调度过，先执行: python -m finpipe schedule）")


def cmd_schedule_start(args) -> None:
    conf = ScheduleConfig.load(CFG)
    print(f"✓ 本地调度 loop | 每 {args.interval}s 一次 tick | "
          f"max_ticks={args.max_ticks or '∞'} | dry_run={args.dry_run}")
    print("  生产环境更推荐系统 cron: 0 18 * * 1-5 python -m finpipe schedule")
    n = Scheduler(CFG, conf).run_loop(
        interval_seconds=args.interval, max_ticks=args.max_ticks,
        dry_run=args.dry_run)
    print(f"  完成 {n} 次 tick")


# ─── 模拟盘与实盘执行层（v0.8）────────────────────────────────

def cmd_paper_run(args) -> None:
    overrides = {k: v for k, v in {
        "account_id": args.account, "strategy": args.strategy,
    }.items() if v is not None}
    conf = PaperConfig.load(CFG, **overrides)
    runner = PaperRunner(CFG, conf)
    try:
        res = runner.run(end=args.date or args.until, start=args.start,
                         force=args.force, reset=args.reset)
    except (PaperHistoryImmutable, ValueError) as e:
        print(f"✗ {e}")
        sys.exit(2)
    if args.json:
        print(json.dumps({
            "account_id": res.account_id,
            "start": str(res.start), "end": str(res.end),
            "steps": len(res.steps), "reset": res.reset, "forced": res.forced,
            "errors": res.report.errors,
            "final_equity": res.steps[-1].equity if res.steps else None,
        }, ensure_ascii=False, default=str))
    else:
        print(res.render())
    if args.reconcile:
        rec = PaperQuery(CFG).reconcile(
            conf=conf, start=args.start or conf.start_date,
            end=args.date or args.until or "2024-01-31")
        print(f"  逐日对账: aligned={rec['aligned']} | "
              f"common_days={rec['common_days']} | "
              f"max_abs_diff={rec['max_abs_diff']:.10f}")
        if not rec["aligned"]:
            sys.exit(1)
    if res.report.errors:
        sys.exit(1)


def cmd_paper_status(args) -> None:
    s = PaperQuery(CFG).status(args.account)
    if args.json:
        print(json.dumps(s, ensure_ascii=False, default=str))
        return
    if not s.get("initialized"):
        print(f"✓ 账户 {args.account} 尚未初始化；先执行: "
              f"python -m finpipe paper-run --date 2024-01-31")
        return
    print(f"✓ 模拟盘账户 {s['account_id']} | 最后结算 {s['last_date']} | "
          f"已结算 {s['n_settled_days']} 个交易日")
    print(f"  净值 {s['equity']:,.2f}（现金 {s['cash']:,.2f} + "
          f"持仓 {s['position_value']:,.2f}）| 峰值 {s['peak_equity']:,.2f} "
          f"| 回撤 {s['drawdown']:.2%} | 当日 {s['daily_return']:+.2%}")
    print(f"  持仓 {s['n_positions']} 只 | 未成交挂单 {s['n_pending']} "
          f"| 熔断 {'是' if s['halted'] else '否'}")
    for pos in s["positions"]:
        print(f"    {pos['symbol']:12s} {pos['shares']:>12,.2f} 股 "
              f"权重 {pos['weight']:.2%}")
    if not s["positions"]:
        print("    （空仓）")


def cmd_paper_trades(args) -> None:
    kind = args.kind
    rows = PaperQuery(CFG).trades(args.account, kind=kind, limit=args.limit)
    print(f"✓ {args.account} 的 {kind} 明细 {len(rows)} 条")
    for r in rows:
        if kind == "orders":
            print(f"  {r['trade_date']} → {r['exec_date']} "
                  f"{r['symbol']:12s} {r['side']:4s} {r['order_shares']:>10,.2f} "
                  f"目标{r['target_weight']:.2%} [{r['status']}] "
                  f"{r['signal_note'][:32]}")
        else:
            print(f"  {r['trade_date']} {r['symbol']:12s} {r['side']:4s} "
                  f"{r['shares']:>10,.2f} @ {r['price']:>9,.2f} "
                  f"金额 {r['amount']:>12,.2f}"
                  + (" [强平]" if r["forced"] else ""))
    if not rows:
        print("  暂无记录；先执行: python -m finpipe paper-run")


def cmd_live_check(args) -> None:
    """合规闸门自检：**永远不下单**，只打印逐条拒绝原因。"""
    conf = PaperConfig.load(CFG)
    gate = ComplianceGate(CFG, conf)
    orders = [{"symbol": args.symbol, "amount": args.amount}]
    paper_days = PaperQuery(CFG).status(conf.account_id).get(
        "n_settled_days", 0)
    why = gate.check(
        explicit_ack=args.i_understand,
        env=dict(os.environ), broker=args.broker,
        orders=orders, paper_days=paper_days)
    if args.json:
        print(json.dumps({
            "live_enabled": conf.live_enabled,
            "paper_days": paper_days,
            "reasons": why,
            "can_place_orders": False,
            "note": "本版本不实现任何真实下单能力（项目红线）",
        }, ensure_ascii=False))
    else:
        print("✓ 实盘合规闸门自检（不下单，不联网，不发任何请求）")
        print(f"  配置总开关 live.enabled = {conf.live_enabled}")
        print(f"  模拟盘已结算 {paper_days} 个交易日 / 要求 {conf.require_paper_days}")
        print(f"  闸门拒绝 {len(why)} 条：")
        for w in why:
            print(f"    {w}")
        try:
            gate.place_orders(orders, explicit_ack=args.i_understand,
                              env=dict(os.environ), broker=args.broker,
                              paper_days=paper_days)
            print("  [BUG] 竟然放行了下单")
            sys.exit(1)
        except LiveTradingDisabled as e:
            print(f"  → 下单路径已确认拒绝：{str(e).splitlines()[0]}")
    # 自检命令本身恒定成功；「被拒绝」是预期结果而非失败


# ─── 巨潮真实财务源（v0.9）────────────────────────────────────

def _period_from_title(title: str, dd: date) -> str:
    """从公告标题推报告期；推不出就用披露日所属年度的 Q4 并留 WARN。"""
    m = re.search(r"(20\d{2})\s*年", title)
    year = int(m.group(1)) if m else dd.year
    for kw, q in (("第一季度", "Q1"), ("半年度", "Q2"), ("第三季度", "Q3")):
        if kw in title:
            return f"{year}{q}"
    return f"{year}Q4"


def cmd_cninfo_ingest(args) -> None:
    """离线回放：扫原始文件 → 独立生成 manifest（含哈希与版本数）。"""
    conf = CninfoConfig.load(CFG)
    dest = conf.replay_path(CFG)
    if args.sample:
        dest.mkdir(parents=True, exist_ok=True)
        sample = Path(__file__).resolve().parent.parent / "examples/cninfo_sample"
        for f in sorted(sample.iterdir()):
            if f.is_file() and not (dest / f.name).exists():
                shutil.copyfile(f, dest / f.name)
        print(f"  ✓ 已装载教学样例到 {dest}（自造 XBRL，非巨潮真实文件）")
    src = CninfoXbrlSource(CFG, conf)
    m = src.ingest_manifest()
    warn = [i for i in m["issues"] if i["level"] == "WARN"]
    err = [i for i in m["issues"] if i["level"] == "ERROR"]
    print(f"✓ cninfo ingest | mode={conf.mode} | 目录 {dest}")
    print(f"  原始文件 {len(m['files'])} 个 | 公告 {len(m['announcements'])} 条 "
          f"| 科目版本组 {len(m['expected_versions'])} 个")
    for k, v in sorted(m["expected_versions"].items()):
        print(f"    {k:44s} {v} 版")
    print(f"  留痕 WARN {len(warn)} / ERROR {len(err)}；manifest 已落盘")
    for i in warn[:4] + err[:4]:
        print(f"    [{i['level']}] {i['rule']} · {i['detail'][:76]}")
    if args.json:
        print(json.dumps(m, ensure_ascii=False, default=str))
    if err:
        sys.exit(1)
    print("  下一步：python -m finpipe pit --source cninfo_xbrl --end 2025-12-31")


def cmd_cninfo_fetch(args) -> None:
    """联网下载（默认关闭）。只下载原文与元数据，不解析、不落 PIT 表。"""
    conf = CninfoConfig.load(CFG)
    client = CninfoClient(CFG, conf)
    try:
        client.assert_enabled()
    except RuntimeError as e:
        print(f"✗ {e}")
        sys.exit(2)
    if not args.symbol:
        print("✗ 需要 --symbol（如 600519.SH）")
        sys.exit(2)
    print("⚠️  请自行确认巨潮站点 ToS 与访问频率；本命令按 "
          f"{conf.request_interval_sec}s 间隔串行请求")
    dest = conf.replay_path(CFG)
    dest.mkdir(parents=True, exist_ok=True)
    org = client.top_search_org_id(args.symbol)
    print(f"  topSearch orgId = {org}（不自拼）")
    rows = client.query(args.symbol, org, date.fromisoformat(args.start),
                        date.fromisoformat(args.end))
    picked = [a for a in rows
              if any(k in client._title(a) for k in conf.category_keywords)]
    print(f"  命中公告 {len(picked)}/{len(rows)} 条（定期报告白名单）")
    meta_path = dest / conf.meta_file
    meta = (json.loads(meta_path.read_text(encoding="utf-8"))
            if meta_path.exists() else {"announcements": []})
    known = {a.get("announcement_id") for a in meta["announcements"]}
    n = 0
    for a in picked:
        aid = str(a.get("announcementId") or "")
        if aid in known:
            continue
        try:
            info = client.download(a, dest)
        except Exception as e:
            print(f"    [WARN] {aid} 下载失败: {e}")
            continue
        tms = info["announcement_time_ms"]
        dd = (datetime.fromtimestamp(tms / 1000, tz=timezone(timedelta(hours=8))).date()
              if tms else date.fromisoformat(args.end))
        rec = {
            "announcement_id": aid, "symbol": args.symbol,
            "report_period": _period_from_title(info["title"], dd),
            "announcement_time_ms": tms,
            "statement_type": info["statement_type"],
            "file": info["file"], "title": info["title"], "url": info["url"],
        }
        meta["announcements"].append(rec)
        known.add(aid); n += 1
        print(f"    ↓ {info['file']} | {rec['report_period']} | {dd} | {info['title'][:30]}")
    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2),
                         encoding="utf-8")
    print(f"✓ 新下载 {n} 个原文 → {dest}")
    print("  下一步：python -m finpipe cninfo-ingest（生成 manifest）")


def cmd_cninfo_status(args) -> None:
    conf = CninfoConfig.load(CFG)
    dest = conf.replay_path(CFG)
    meta_path = dest / conf.meta_file
    n_ann, n_files = 0, 0
    if meta_path.exists():
        n_ann = len((json.loads(meta_path.read_text(encoding="utf-8"))
                     .get("announcements") or []))
    if dest.exists():
        n_files = len([p for p in dest.iterdir() if p.is_file()
                       and p.suffix.lower() in set(conf.xbrl_ext + conf.pdf_ext)])
    out = {
        "version": "0.9.0", "mode": conf.mode,
        "fetch_enabled": conf.fetch_enabled,
        "replay_dir": str(dest), "files": n_files, "announcements": n_ann,
        "manifest": (dest / "manifest.json").exists(),
        "alias_items": ItemAlias(CFG).item_names,
        "strict": conf.strict,
    }
    if args.json:
        print(json.dumps(out, ensure_ascii=False))
        return
    print(f"✓ 巨潮源状态 | version {out['version']} | mode {out['mode']}")
    print(f"  联网下载: {'开启' if out['fetch_enabled'] else '关闭（默认）'}"
          f" | 严格模式: {'是' if out['strict'] else '否'}")
    print(f"  回放目录: {out['replay_dir']} | 原始文件 {n_files} | 公告 {n_ann} "
          f"| manifest {'已生成' if out['manifest'] else '未生成'}")
    print(f"  别名表科目: {', '.join(out['alias_items'])}")
    if not n_ann:
        print("  提示: python -m finpipe cninfo-ingest --sample 可装载教学样例")


def cmd_check(args) -> None:
    rows = _latest_rows()
    if not rows:
        print("尚无 bronze 数据，先执行: python -m finpipe run --demo ...")
        return
    symbols = sorted({r["symbol"] for r in rows})
    dates = sorted(str(r["trade_date"]) for r in rows)
    cal = TradeCalendar(CFG)
    try:
        from .sources.universe_sources import DemoUniverseSource
        instruments = [
            {"symbol": i.symbol, "list_date": i.list_date,
             "delist_date": i.delist_date}
            for i in DemoUniverseSource(CFG).fetch_instruments()
        ]
    except Exception:
        instruments = None
    rep = run_checks(rows, symbols, dates[0], dates[-1],
                     trade_dates=cal.trading_days(dates[0], dates[-1]),
                     instruments=instruments)
    print(rep.render())
    for w in cal.warnings:
        print(f"  [WARN] calendar_fallback · {w}")


def cmd_query(args) -> None:
    cat = Catalog(CFG)
    views = cat.available()
    if not views:
        print("尚无数据集，先执行 run。")
        return
    print(f"可用视图: {', '.join(views)}")
    rows = cat.query(args.sql)
    for r in rows[:50]:
        print(json.dumps(r, ensure_ascii=False, default=str))
    if len(rows) > 50:
        print(f"... 共 {len(rows)} 行")


def cmd_backfill(args) -> None:
    print("v0.9 已实现：read_dataset 去重 + 派生层 dt 分区幂等重算")
    print("  + Coverage Ledger / 回测引擎 / 按交易日调度告警 / 模拟盘增量账户")
    print("  + 实盘合规闸门（默认全关，本版本不实现任何真实下单能力）")
    print("  + 巨潮真实财务源（XBRL 解析 / 离线回放 / 联网下载默认关闭）")
    print("L0 raw 仍 append-only；跨分区断点续传仍待补")


def cmd_mcp(args) -> None:
    from .mcp_server import main as mcp_main
    mcp_main()


def main() -> None:
    ap = argparse.ArgumentParser(prog="finpipe", description="本地优先的 A 股研究数仓中间件")
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="初始化四层目录").set_defaults(func=cmd_init)

    p = sub.add_parser("run", help="跑一次日线管道")
    p.add_argument("--source", default="demo")
    p.add_argument("--demo", action="store_true", help="等价 --source demo（无需网络）")
    p.add_argument("--backup", default=None, help="备源，用于跨源校验")
    p.add_argument("--fallback", default=None,
                   help="主源失败时自动降级的源；默认 akshare 自动切 baostock")
    p.add_argument("--no-fallback", action="store_true", help="关闭自动降级")
    p.add_argument("--symbols", default="600519.SH,000001.SZ")
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("adj", help="计算复权因子（L1→L2→L3）")
    p.add_argument("--action-source", default="demo_actions",
                   choices=["demo_actions", "akshare_ratio"])
    p.add_argument("--symbols", default="600519.SH,000001.SZ")
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.set_defaults(func=cmd_adj)

    p = sub.add_parser("prices", help="回测安全价格（仅 *_bwd）")
    p.add_argument("--symbol", default="600519.SH")
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.set_defaults(func=cmd_prices)

    p = sub.add_parser("universe", help="物化交易日历 + Historical Universe")
    p.add_argument("--source", default="demo_universe")
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.set_defaults(func=cmd_universe)

    p = sub.add_parser("active", help="查询任意日期的有效股票池（防幸存者偏差）")
    p.add_argument("--as-of", required=True, help="YYYY-MM-DD")
    p.add_argument("--include-st", action="store_true")
    p.add_argument("--min-listing-days", type=int, default=0)
    p.add_argument("--index-code", default=None, help="限定指数成分")
    p.add_argument("--audit", action="store_true", help="对比快照与事件推导两条路径")
    p.set_defaults(func=cmd_active)

    p = sub.add_parser("index", help="查询任意日期的指数成分股")
    p.add_argument("--index-code", default="000300.SH")
    p.add_argument("--as-of", required=True)
    p.add_argument("--with-weight", action="store_true")
    p.set_defaults(func=cmd_index)

    p = sub.add_parser("delisted", help="查询退市股（永久保留）")
    p.add_argument("--start", default=None)
    p.add_argument("--end", default=None)
    p.set_defaults(func=cmd_delisted)

    p = sub.add_parser("calendar", help="查询真实交易日历")
    p.add_argument("--start", default="2024-01-01")
    p.add_argument("--end", default="2024-12-31")
    p.add_argument("--show-holidays", action="store_true")
    p.set_defaults(func=cmd_calendar)

    p = sub.add_parser("coverage", help="物化覆盖度台账 + 看板 + 源健康度")
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.set_defaults(func=cmd_coverage)

    p = sub.add_parser("gaps", help="缺口查询（--status 可查任意状态）/ --auto-gaps 自动补数")
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.add_argument("--data-type", default=None,
                   choices=["price", "adj_price", "universe", "calendar", "financial"])
    p.add_argument("--symbol", default=None)
    p.add_argument("--status", default=None,
                   choices=["complete", "partial", "missing", "suspect"])
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--include-calendar", action="store_true")
    p.add_argument("--auto-gaps", action="store_true",
                   help="按缺口类型分派到 run / adj / universe 重算，再重刷台账")
    p.set_defaults(func=cmd_gaps)

    p = sub.add_parser("dashboard", help="红黄绿灯看板（可导出 HTML）")
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.add_argument("--scope", default="all",
                   choices=["all", "overall", "data_type", "symbol"])
    p.add_argument("--show-gaps", action="store_true")
    p.add_argument("--html", default=None, help="导出静态 HTML 看板到该路径")
    p.set_defaults(func=cmd_dashboard)

    p = sub.add_parser("backtest", help="跑一次回测（PIT 股票池 + 后复权价 + 错日成交 + 模拟盘）")
    p.add_argument("--strategy", default="equal_weight", choices=list(STRATEGIES))
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.add_argument("--initial-capital", type=float, default=None)
    p.add_argument("--execution-delay", type=int, default=None,
                   help="信号 T → 成交 T+N，最小 1（防前视偏差）")
    p.add_argument("--execution-price", default=None, choices=["open", "close"])
    p.add_argument("--allow-lookahead", action="store_true",
                   help="允许 delay=0 同日成交；仅教学对照，结果标 lookahead")
    p.add_argument("--rebalance-every", type=int, default=None)
    p.add_argument("--max-single-weight", type=float, default=None)
    p.add_argument("--max-gross-weight", type=float, default=None)
    p.add_argument("--index-code", default=None, help="限定指数成分")
    p.add_argument("--include-st", action="store_true")
    p.add_argument("--min-listing-days", type=int, default=None)
    p.add_argument("--lookback", type=int, default=None, help="动量策略回看天数")
    p.add_argument("--top-n", type=int, default=None, help="TopN 策略选股数")
    p.add_argument("--allow-naive", action="store_true",
                   help="PIT 策略改用覆盖式表 is_latest 偷看未来；仅教学对照")
    p.set_defaults(func=cmd_backtest)

    p = sub.add_parser("walkforward", help="Walk-Forward 滚动训练/测试（参数只在 train 段选）")
    p.add_argument("--strategy", default="momentum_topn", choices=list(STRATEGIES))
    p.add_argument("--start", default="2024-01-02")
    p.add_argument("--end", default="2024-01-31")
    p.add_argument("--train-days", type=int, default=None)
    p.add_argument("--test-days", type=int, default=None)
    p.add_argument("--step-days", type=int, default=None)
    p.add_argument("--initial-capital", type=float, default=None)
    p.set_defaults(func=cmd_walkforward)

    p = sub.add_parser("btreport", help="查询已落盘的绩效 / 净值 / 订单 / 成交")
    p.add_argument("--run-id", default=None)
    p.add_argument("--strategy", default=None)
    p.add_argument("--compare", action="store_true", help="列出全部回测并比较")
    p.add_argument("--limit", type=int, default=20)
    p.set_defaults(func=cmd_btreport)

    p = sub.add_parser("schedule", help="按交易日执行一次自动刷新（coverage + backtest + 健康度）")
    p.add_argument("--date", default=None, help="指定交易日 YYYY-MM-DD（默认今天）")
    p.add_argument("--dry-run", action="store_true", help="只输出计划，不执行/不落盘")
    p.add_argument("--force", action="store_true", help="忽略幂等，强制重跑")
    p.add_argument("--only", default=None, help="只跑指定任务名")
    p.add_argument("--lookback-days", type=int, default=None)
    p.add_argument("--max-retries", type=int, default=None)
    p.add_argument("--strategies", nargs="+", default=None)
    p.add_argument("--channels", nargs="+", default=None,
                   choices=["console", "file", "webhook"])
    p.add_argument("--allow-offday", action="store_true",
                   help="允许非交易日强跑（应急，会记 WARN 告警）")
    p.add_argument("--json", action="store_true", help="以 JSON 输出，便于 cron 采集")
    p.set_defaults(func=cmd_schedule)

    p = sub.add_parser("schedule-status", help="调度红黄绿灯看板")
    p.add_argument("--date", default=None)
    p.add_argument("--days", type=int, default=10)
    p.add_argument("--summary", action="store_true")
    p.set_defaults(func=cmd_schedule_status)

    p = sub.add_parser("schedule-alerts", help="查询告警事件（永远落盘，可审计）")
    p.add_argument("--level", default=None, choices=["WARN", "ERROR", "CRITICAL"])
    p.add_argument("--rule", default=None)
    p.add_argument("--date", default=None)
    p.add_argument("--limit", type=int, default=50)
    p.set_defaults(func=cmd_schedule_alerts)

    p = sub.add_parser("schedule-start", help="可选本地 loop（生产推荐系统 cron）")
    p.add_argument("--interval", type=float, default=60)
    p.add_argument("--max-ticks", type=int, default=None)
    p.add_argument("--dry-run", action="store_true")
    p.set_defaults(func=cmd_schedule_start)

    p = sub.add_parser("paper-run", help="按交易日增量推进模拟盘（历史不可改写）")
    p.add_argument("--date", default=None, help="推进到此交易日 YYYY-MM-DD")
    p.add_argument("--until", default=None, help="--date 的别名")
    p.add_argument("--start", default=None, help="仅用于 --reset 的起始日")
    p.add_argument("--strategy", default=None,
                   choices=["equal_weight", "momentum_topn", "pit_value_topn"])
    p.add_argument("--account", default=None)
    p.add_argument("--force", action="store_true",
                   help="只重算最后一个已结算交易日（历史不可改写）")
    p.add_argument("--reset", action="store_true",
                   help="清空账户四张表，从 start_date 全量重建")
    p.add_argument("--reconcile", action="store_true",
                   help="顺带与回测逐日对账，不一致则非零退出")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_paper_run)

    p = sub.add_parser("paper-status", help="模拟盘账户状态 / 净值 / 持仓")
    p.add_argument("--account", default="paper-001")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_paper_status)

    p = sub.add_parser("paper-trades", help="模拟盘订单 / 成交明细")
    p.add_argument("--account", default="paper-001")
    p.add_argument("--kind", default="fills", choices=["orders", "fills"])
    p.add_argument("--limit", type=int, default=30)
    p.set_defaults(func=cmd_paper_trades)

    p = sub.add_parser("live-check", help="实盘合规闸门自检（永远不下单）")
    p.add_argument("--i-understand", action="store_true",
                   help="模拟显式人工确认；仅用于演示闸门，不会启用下单")
    p.add_argument("--broker", default="qmt", choices=["qmt", "ptrade"])
    p.add_argument("--symbol", default="600519.SH")
    p.add_argument("--amount", type=float, default=10000.0)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_live_check)

    p = sub.add_parser("cninfo-ingest", help="离线回放巨潮原文并生成 manifest")
    p.add_argument("--sample", action="store_true",
                   help="装载自造教学 XBRL 样例（非巨潮真实文件）")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_cninfo_ingest)

    p = sub.add_parser("cninfo-fetch", help="联网下载巨潮公告（默认关闭，需二次确认）")
    p.add_argument("--symbol", default=None, help="如 600519.SH")
    p.add_argument("--start", default="2024-01-01")
    p.add_argument("--end", default="2024-12-31")
    p.set_defaults(func=cmd_cninfo_fetch)

    p = sub.add_parser("cninfo-status", help="查看巨潮源状态与别名表")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_cninfo_status)

    p = sub.add_parser("pit", help="物化 PIT 财务披露（所有版本并存，不覆盖）")
    p.add_argument("--source", default="demo_financial",
                   choices=["demo_financial", "cninfo_xbrl"])
    p.add_argument("--end", default="2025-12-31",
                   help="物化基准日：只收录披露日 <= 该日的版本，同时作为 dt 分区标签")
    p.add_argument("--symbols", default=None, help="逗号分隔，可选过滤")
    p.set_defaults(func=cmd_pit)

    p = sub.add_parser("financial", help="PIT 财务查询（disclose_date <= as_of 硬约束）")
    p.add_argument("--symbol", required=True)
    p.add_argument("--as-of", required=True, help="回测调仓日 YYYY-MM-DD")
    p.add_argument("--item", default=None, help="科目，如 net_profit")
    p.add_argument("--period", default=None, help="报告期，如 2023Q4")
    p.add_argument("--show-naive", action="store_true",
                   help="对照覆盖式表 is_latest 会错拿到的值")
    p.set_defaults(func=cmd_financial)

    sub.add_parser("check", help="质量校验报告").set_defaults(func=cmd_check)

    p = sub.add_parser("query", help="DuckDB SQL 查询")
    p.add_argument("sql")
    p.set_defaults(func=cmd_query)

    sub.add_parser("backfill", help="增量回填说明").set_defaults(func=cmd_backfill)
    sub.add_parser("mcp", help="启动只读 MCP stdio server").set_defaults(func=cmd_mcp)

    args = ap.parse_args()
    try:
        args.func(args)
    except (RuntimeError, ValueError, NotImplementedError, KeyError) as e:
        print(f"✗ {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
