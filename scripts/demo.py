"""一键演示：无网络跑通 行情 → 复权 → 日历/Universe → PIT 财务 → 覆盖度台账
→ 回测引擎 → 按交易日调度告警 → 安全接口 → MCP。

九个「可执行证明」是本脚本的核心价值：
  A. 前复权会随新数据改写历史，后复权不会（未来函数）
  B. 用「当前在市股票池」回测历史会漏掉退市股（幸存者偏差）
  C. 用「今天的指数成分」回测历史会凭空调入/调出（成分前视）
  D. 覆盖式财报表会偷看未来修正值，PIT 按披露日过滤不会（追溯调整）
  E. 覆盖度台账：人为制造数据缺口 → 红灯 → --auto-gaps 自动补回绿灯
  F. 回测引擎：PIT 财务偷看 / 同日成交两种前视偏差都会污染绩效
  G. 调度告警：非交易日跳过、交易日自动刷新、幂等、失败升级与 fail_fast
  H. 模拟盘：跨日挂单存活、历史不可改写、逐日对账回测、实盘闸门恒定拒绝
  I. 巨潮源：XBRL 实例解析、披露日 UTC+8 锚定、别名归一、三版 PIT 不偷看
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from finpipe.adj_factor import AdjFactorComputer  # noqa: E402
from finpipe.config import CFG  # noqa: E402
from finpipe.backtest import (  # noqa: E402
    BacktestConfig, BacktestEngine, BacktestQuery, WalkForwardRunner,
)
from finpipe.scheduler import (  # noqa: E402
    Scheduler, ScheduleConfig, ScheduleQuery,
)
from finpipe.paper import (  # noqa: E402
    PaperRunner, PaperQuery, PaperConfig, ComplianceGate,
    LiveTradingDisabled, PaperHistoryImmutable,
)
from finpipe.coverage_ledger import (  # noqa: E402
    CoverageComputer, CoverageQuery, auto_gaps, render_html,
)
from finpipe.financial_pit import PITComputer, PITFinancialQuery  # noqa: E402
from finpipe.mcp_server import TOOLS, _handle  # noqa: E402
from finpipe.pipeline import DailyPipeline  # noqa: E402
from finpipe.quality import check_ohlc, check_pit  # noqa: E402
from finpipe.sources.corporate_actions import DemoActionSource  # noqa: E402
from finpipe.store import Catalog, read_dataset  # noqa: E402
from finpipe.universe import TradeCalendar, UniverseComputer, UniverseQuery  # noqa: E402

SYMBOLS = ["600519.SH", "000001.SZ", "300750.SZ", "688981.SH",
           "600001.SH", "000002.SZ"]
START, END = "2024-01-02", "2024-01-31"
PIT_END = "2025-12-31"


def main() -> None:
    CFG.init_dirs()
    cat = Catalog(CFG)
    uq = UniverseQuery(CFG)
    pq = PITFinancialQuery(CFG)

    # ── 1. L0 → L1 ──────────────────────────────────────────
    r = DailyPipeline(CFG, "demo").run(SYMBOLS, START, END)
    print("=" * 72)
    print(f"① 行情 run_id={r.run_id}  rows={r.rows}（退市股在退市日后停止生成）")
    print(r.report.render())

    # ── 2. L1 → L2/L3 复权 ──────────────────────────────────
    results = AdjFactorComputer(CFG).run(SYMBOLS, START, END)
    print("=" * 72)
    print("② 复权计算")
    for res in results:
        print(res.render())

    # ── 3. 交易日历 + Universe 物化 ─────────────────────────
    ures = UniverseComputer(CFG).run(START, END)
    print("=" * 72)
    print("③ 交易日历 + Historical Universe 物化")
    print(ures.render())

    # ── 4. PIT 财务物化（v0.4）──────────────────────────────
    pres = PITComputer(CFG).run(end=PIT_END)
    print("=" * 72)
    print("④ PIT 财务披露物化（所有版本并存，不覆盖）")
    print(pres.render())
    print("\n可用视图:", cat.available())
    print("MCP 工具数:", len(TOOLS))

    cal = TradeCalendar(CFG)
    y24 = cal.trading_days("2024-01-01", "2024-12-31")
    weekdays = sum(1 for i in range(366)
                   if (date.fromordinal(date(2024, 1, 1).toordinal() + i)).year == 2024
                   and (date.fromordinal(date(2024, 1, 1).toordinal() + i)).weekday() < 5)
    print(f"  2024 全年交易日: {len(y24)} 天 | 周一至周五简化: {weekdays} 天 "
          f"| 节假日剔除: {weekdays - len(y24)} 天")

    # ── 5. 除权日：未复权跳价 vs 后复权连续 ──────────────────
    print("=" * 72)
    print("⑤ 除权日对比（600519.SH，未复权跳价被后复权抹平）")
    sql = """
        SELECT trade_date, close_raw, close_bwd, cum_factor
        FROM gold_adj_price
        WHERE symbol='600519.SH' AND trade_date BETWEEN DATE '2024-01-24' AND DATE '2024-01-26'
        ORDER BY trade_date
    """
    for row in cat.query(sql):
        print(f"  {row['trade_date']}  raw={row['close_raw']:8.2f}  "
              f"bwd={row['close_bwd']:8.2f}  F={row['cum_factor']:.6f}")

    # ── 6. 回测安全接口 ─────────────────────────────────────
    print("=" * 72)
    print("⑥ backtest_safe_prices（物理隔离）")
    safe = AdjFactorComputer(CFG).backtest_safe_prices("600519.SH", START, END)
    cols = list(safe[0]) if safe else []
    print(f"  返回 {len(safe)} 行 | 含前复权 *_fwd 列: {any('fwd' in c for c in cols)}")

    # ── 7. 证明 A：前复权改写历史 ───────────────────────────
    print("=" * 72)
    print("⑦ 证明 A｜前复权随新数据改写历史 → 用于信号即未来函数")
    bars = [b for b in read_dataset(CFG, "bronze", "bronze_daily")
            if b["symbol"] == "600519.SH"]
    acts = DemoActionSource(CFG).fetch_actions("600519.SH", START, END)
    computer = AdjFactorComputer(CFG)
    short = computer.compute("600519.SH",
                             [b for b in bars if str(b["trade_date"]) <= "2024-01-20"], acts)
    long = computer.compute("600519.SH", bars, acts)
    d0 = "2024-01-02"
    s = next(x for x in short.gold_rows if str(x["trade_date"]) == d0)
    l = next(x for x in long.gold_rows if str(x["trade_date"]) == d0)
    print(f"  同一天 {d0}（close_raw={s['close_raw']:.2f}）")
    print(f"    短窗口(末日 01-20): bwd={s['close_bwd']:.6f}  fwd={s['close_fwd']:.6f}")
    print(f"    长窗口(末日 01-31): bwd={l['close_bwd']:.6f}  fwd={l['close_fwd']:.6f}")
    print(f"    → 后复权差值 = {abs(s['close_bwd'] - l['close_bwd']):.10f}（应为 0）")
    print(f"    → 前复权差值 = {abs(s['close_fwd'] - l['close_fwd']):.6f}（应 > 0）")
    print(f"    短窗口防御提示: {[n.rule for n in short.notes]}")

    # ── 8. 证明 B：幸存者偏差 ───────────────────────────────
    print("=" * 72)
    print("⑧ 证明 B｜用「当前在市股票池」回测历史会漏掉退市股")
    hist_all = uq.get_active_universe(date(2024, 1, 10), include_st=True)
    hist_no_st = uq.get_active_universe(date(2024, 1, 10), include_st=False)
    current = uq.get_active_universe(date(2024, 1, 31), include_st=False)
    hist_set = {x["symbol"] for x in hist_all}
    hist_no_st_set = {x["symbol"] for x in hist_no_st}
    cur_set = {x["symbol"] for x in current}
    print(f"  2024-01-10 实际在市（含ST）: {len(hist_set)} 只 {sorted(hist_set)}")
    print(f"  2024-01-10 过滤ST后 : {len(hist_no_st_set)} 只 {sorted(hist_no_st_set)}")
    print(f"  2024-01-31 当前在市 : {len(cur_set)} 只 {sorted(cur_set)}")
    print(f"  → 用当前池回测 01-10，漏掉: {sorted(hist_set - cur_set)}")
    print(f"  → 其中 ST 过滤漏掉: {sorted(hist_set - hist_no_st_set)}")

    missing = sorted(hist_set - cur_set)
    delisted = {x["symbol"] for x in uq.get_delisted_stocks()}
    focus = sorted(set(missing) & delisted) or missing
    if focus:
        sym = focus[0]
        px = cat.query_params(
            "SELECT close_bwd FROM gold_adj_price WHERE symbol = ? ORDER BY trade_date",
            [sym])
        if len(px) >= 2:
            ret = px[-1]["close_bwd"] / px[0]["close_bwd"] - 1
            print(f"  → 被漏掉的退市股 {sym} 上市末段后复权收益: {ret:+.2%}")
            print("    若用当前池回测，这类下跌标的被静默剔除，策略收益被系统性高估")

    # ── 9. 证明 C：成分股前视 ───────────────────────────────
    print("=" * 72)
    print("⑨ 证明 C｜今天的指数成分 ≠ 历史成分")
    c_old = {x["symbol"] for x in uq.get_index_constituents("000300.SH", date(2024, 1, 10))}
    c_new = {x["symbol"] for x in uq.get_index_constituents("000300.SH", date(2024, 1, 25))}
    print(f"  01-10 成分: {len(c_old)} 只 {sorted(c_old)}")
    print(f"  01-25 成分: {len(c_new)} 只 {sorted(c_new)}")
    print(f"  → 凭空调入: {sorted(c_new - c_old)} | 凭空调出: {sorted(c_old - c_new)}")

    # ── 10. 证明 D：追溯调整（v0.4）────────────────────────
    print("=" * 72)
    print("⑩ 证明 D｜覆盖式财报表会偷看未来修正值，PIT 按披露日过滤不会")
    versions = [v for v in pq.all_versions("600519.SH", "2023Q4")
                if v["item"] == "net_profit"]
    print(f"  600519.SH 2023Q4 net_profit 共 {len(versions)} 个披露版本（单位：亿元）:")
    for v in versions:
        print(f"    {v['disclose_date']} v{v['version']} {v['value']:8.2f} "
              f"{'追溯调整' if v['restated'] else '首版'}")
    for as_of in (date(2024, 4, 14), date(2024, 6, 30),
                  date(2024, 9, 30), date(2025, 6, 30)):
        rows = pq.pit("600519.SH", as_of, item="net_profit", report_period="2023Q4")
        val = f"{rows[0]['value']:.2f} (v{rows[0]['version']})" if rows else "无（尚未披露）"
        print(f"  as_of={as_of} → PIT 看到 {val}")
    naive = pq.naive_latest("600519.SH", "net_profit", "2023Q4")
    early = pq.pit_value("600519.SH", "net_profit", date(2024, 6, 30))
    print(f"  覆盖式表（is_latest=TRUE）无论 as_of 都返回: {naive:.2f}")
    print(f"  → 回测 2024-06 若用覆盖式表，错拿 {early - naive:+.2f} 亿 "
          f"({(early - naive) / naive:+.2%})，等于偷看了 2025 年的修正")
    roe_jun = pq.pit_ratio("600519.SH", "net_profit", "equity", date(2024, 6, 30))
    roe_sep = pq.pit_ratio("600519.SH", "net_profit", "equity", date(2024, 9, 30))
    print(f"  PIT 安全 ROE: 2024-06={roe_jun:.4%} → 2024-09={roe_sep:.4%}"
          "（分子分母都按同一 as_of 取，不会错配）")

    # ── 11. 双路径审计 ──────────────────────────────────────
    print("=" * 72)
    print("⑪ Universe 双路径审计（快照 vs 事件推导）")
    for d in (date(2024, 1, 10), date(2024, 1, 25)):
        snap = {x["symbol"] for x in uq.get_active_universe(d, include_st=True)}
        ev = {x["symbol"] for x in uq.get_active_universe_from_events(d)}
        print(f"  {d}: 快照 {len(snap)} 只 / 事件推导 {len(ev)} 只 | 一致={snap == ev}")

    # ── 12. Coverage Ledger + 证明 E（v0.5）─────────────────
    print("=" * 72)
    print("⑫ Coverage Ledger 持久台账（红黄绿灯 + 源健康度 + 缺口）")
    cres = CoverageComputer(CFG).run(START, END)
    print(cres.render())
    cq = CoverageQuery(CFG)
    for row in cq.dashboard(scope="data_type"):
        print(f"    {row['scope_key']:10s} {row['coverage_ratio']:7.2%} "
              f"[{row['light']}] 缺{row['missing']:3d} 疑{row['suspect']:3d}")
    for row in cq.health()[:2]:
        print(f"    源健康 {row['source']}/{row['data_type']}: "
              f"score={row['health_score']} [{row['light']}] "
              f"drift={row['schema_drift']}")

    print("=" * 72)
    print("⑬ 证明 E｜覆盖度台账能发现缺口，--auto-gaps 能自动补回")
    green_before = cq.summary()["coverage_ratio"]
    print(f"  补前: {green_before:.2%} [{cq.summary()['light']}] | "
          f"gaps {len(cq.gaps(limit=1000))} 条")
    # 人为制造缺口：只重跑 2 只票（run 会清空 bronze 的 dt 分区）
    DailyPipeline(CFG, "demo").run(SYMBOLS[:2], START, END)
    bad = CoverageComputer(CFG).run(START, END)
    bad_gaps = cq.gaps(limit=1000)
    print(f"  制造缺口后: {bad.overall_ratio:.2%} [{bad.overall_light}] | "
          f"gaps {len(bad_gaps)} 条 | price 类红灯")
    print(f"    样例: {bad_gaps[0]['symbol']} {bad_gaps[0]['cell_date']} "
          f"{bad_gaps[0]['data_type']}/{bad_gaps[0]['field']} "
          f"{bad_gaps[0]['status']}")
    # 自动补数：只传缺失票会删掉已有数据，auto_gaps 内部传的是「全部应有票」
    fixed = auto_gaps(CFG, START, END)
    print(f"  自动补数动作: {'; '.join(fixed['actions']) or '无'}")
    print(f"  补后: {fixed['after']['coverage_ratio']:.2%} "
          f"[{fixed['after']['light']}] | gaps {len(cq.gaps(limit=1000))} 条")
    print(f"  → 覆盖率 {green_before:.2%} → {bad.overall_ratio:.2%} "
          f"→ {fixed['after']['coverage_ratio']:.2%}（红→绿，零手工）")

    # 顺手导出一份零依赖 HTML 看板
    html_path = CFG.root / "dashboard.html"
    html_path.write_text(render_html(
        cq.dashboard(), cq.health(), cq.gaps(limit=50, include_calendar=True),
        date(2024, 1, 2), date(2024, 1, 31)), encoding="utf-8")
    print(f"  HTML 看板: {html_path}")

    # ── 13. 回测引擎 + 证明 F（v0.6）────────────────────────
    print("=" * 72)
    print("⑭ 回测引擎｜PIT 股票池 + 后复权价 + 错日成交 + 模拟盘")
    eng = BacktestEngine(CFG)
    conf_ok = BacktestConfig.load(CFG)
    runs = {}
    for name in ("equal_weight", "momentum_topn", "pit_value_topn"):
        r = eng.run(name, START, END, conf=conf_ok)
        runs[name] = r
        print(f"  {name:14s} {r.performance.total_return:+7.2%}  "
              f"Sharpe {r.performance.sharpe_ratio:7.3f}  "
              f"回撤 {r.performance.max_drawdown:.2%}  "
              f"订单 {len(r.orders):3d} 成交 {len(r.fills):3d}  "
              f"校验 ERROR {r.report.errors}")
    print(f"  双路径审计（feed 内存实现 vs UniverseQuery/PITFinancialQuery）"
          f"均 ERROR 0；退市股 600001.SH 在最后价格日强制平仓，不凭空消失")

    print("=" * 72)
    print("⑮ 证明 F｜两种前视偏差都会污染回测绩效")
    # ① PIT 财务偷看：覆盖式表 is_latest 把 2025 年修正值带进 2024-01 回测
    safe = runs["pit_value_topn"]
    cheat = eng.run("pit_value_topn", START, END, conf=conf_ok,
                    persist=False, allow_naive=True)
    print(f"  PIT 安全（disclose_date <= as_of）  : {safe.performance.total_return:+.2%}")
    print(f"  偷看未来（覆盖式表 is_latest）      : {cheat.performance.total_return:+.2%}")
    print(f"  → 虚增 {cheat.performance.total_return - safe.performance.total_return:+.2%}"
          "，且选股依据在 2024-01 根本还没披露")

    # ② 执行前视：T 日收盘信号 T 日收盘成交（实盘不可实现）
    conf_bad = BacktestConfig.load(
        CFG, execution_delay=0, allow_lookahead=True, execution_price="close")
    mom_ok = runs["momentum_topn"]
    mom_bad = eng.run("momentum_topn", START, END, conf=conf_bad, persist=False)
    print(f"  错日成交（delay=1，实盘可实现）     : {mom_ok.performance.total_return:+.2%}")
    print(f"  同日成交（delay=0，前视）          : {mom_bad.performance.total_return:+.2%}"
          f"  [lookahead={mom_bad.lookahead}]")
    print(f"  → 差异 {mom_bad.performance.total_return - mom_ok.performance.total_return:+.2%}"
          "；方向不固定，关键是同日成交的收益实盘拿不到")
    try:
        BacktestConfig.load(CFG, execution_delay=0)
        print("  [BUG] delay=0 未被拦截")
    except ValueError:
        print("  物理防线：delay=0 未显式 allow_lookahead 时直接拒绝")

    print("=" * 72)
    print("⑯ Walk-Forward｜参数只在训练段选，测试段严格样本外")
    wf = WalkForwardRunner(CFG).run("momentum_topn", START, END)
    print(f"  {len(wf.folds)} folds | 样本外累计 {wf.oos_return:+.2%} "
          f"| Sharpe {wf.oos_sharpe:.3f}")
    print(f"  各 fold 最优参数: {wf.best_params[:3]} ...")
    bq = BacktestQuery(CFG)
    print(f"  落盘可查: 绩效 {len(bq.performance())} 行 / "
          f"净值 {len(bq.equity(safe.run_id))} 行 / "
          f"订单 {len(bq.orders(safe.run_id, 500))} 行 / "
          f"成交 {len(bq.fills(safe.run_id, 500))} 行")

    # ── 13. 调度告警 + 证明 G（v0.7）────────────────────────
    print("=" * 72)
    print("⑰ 调度告警｜按交易日自动刷新 coverage / backtest")
    sched = Scheduler(CFG)
    offday = sched.tick("2024-01-06")   # 周六
    print(f"  非交易日 2024-01-06: {offday.skipped} 任务跳过 / "
          f"{offday.succeeded} 执行 / {len(offday.alerts)} 告警 / 灯 {offday.light}")
    onday = sched.tick("2024-01-31")
    print(f"  交易日 2024-01-31: {onday.succeeded} 成功 / {onday.failed} 失败 / "
          f"{len(onday.alerts)} 告警 / 灯 {onday.light}")
    for task in onday.tasks:
        print(f"    {task['task_name']:20s} {task['status']:8s} {task['detail']}")
    again = sched.tick("2024-01-31")
    print(f"  重复 tick: {again.skipped} 任务幂等跳过 / {again.succeeded} 重跑 "
          f"→ 不重复刷新台账")
    forced = sched.tick("2024-01-31", force=True, only="backtest_refresh")
    print(f"  --force 重跑 backtest: {forced.succeeded} 成功；"
          f"确定性 run_id sched-2024-01-31-* 覆盖而非累积")
    sq = ScheduleQuery(CFG)
    perf_rows = sq._q("SELECT * FROM gold_backtest_performance "
                      "WHERE run_id LIKE 'sched-2024-01-31-%' AND fold_id='full'", [])
    print(f"  绩效表 sched-* 行数: {len(perf_rows)}（3 个策略各 1 行，重跑不增长）")

    print("=" * 72)
    print("⑱ 证明 G｜失败告警升级 + fail_fast 依赖门禁")
    bad_conf = ScheduleConfig.load(CFG)
    bad_conf.tasks = [
        {"name": "doomed", "kind": "backtest", "enabled": True, "depends_on": []},
        {"name": "downstream", "kind": "health", "enabled": True,
         "depends_on": ["doomed"]},
    ]
    bad_conf.strategies = ["__strategy_that_does_not_exist__"]
    bad_conf.channels = []          # 只验证落盘，不在演示里刷屏
    bad_sched = Scheduler(CFG, bad_conf)
    for i in range(3):
        r = bad_sched.tick("2024-01-30", force=True)
        print(f"  第 {i+1} 次: 灯 {r.light} | 失败 {r.failed} | "
              f"跳过 {r.skipped} | 告警 {len(r.alerts)} "
              f"| {r.alerts[0]['level'] if r.alerts else '-'}")
    fail_alerts = sq.alerts(rule="task_failed", limit=10)
    print(f"  task_failed 告警落盘 {len(fail_alerts)} 行 | "
          f"occurrence {[a['occurrence'] for a in reversed(fail_alerts)]} | "
          f"升级行 {sum(a['escalated'] for a in fail_alerts)} | "
          f"通知抑制行 {sum(a['suppressed'] for a in fail_alerts)}")
    runs = sq.runs(on_date="2024-01-30", limit=10)
    print(f"  fail_fast: downstream 状态 "
          f"{[r['status'] for r in runs if r['task_name']=='downstream']}")
    print("  → 告警永远落盘（冷却只抑制通知），同一问题第 3 次自动升 CRITICAL")

    # ── 14. 模拟盘 + 证明 H（v0.8）───────────────────────────
    print("=" * 72)
    print("⑲ 模拟盘｜按交易日增量推进的持久账户")
    pq = PaperQuery(CFG)
    first = PaperRunner(CFG).run(end="2024-01-10", reset=True)
    print(f"  第一段（reset）: {len(first.steps)} 日 | ERROR {first.report.errors} "
          f"| 末净值 {first.steps[-1].equity:,.2f}")
    pend = pq._q("SELECT * FROM silver_paper_orders WHERE account_id='paper-001' "
                 "AND status='pending'", [])
    print(f"  跨日挂单: {len(pend)} 笔 pending，"
          f"exec_date 全部 > trade_date（T 日信号 → T+1 成交）")
    second = PaperRunner(CFG).run(end="2024-01-11")
    filled = pq._q("SELECT * FROM silver_paper_orders WHERE account_id='paper-001' "
                   "AND status='filled' AND trade_date='2024-01-10'", [])
    print(f"  第二段（新进程重建状态）: {len(second.steps)} 日 | "
          f"前一日挂单转 filled {len(filled)} 笔")
    full = PaperRunner(CFG).run(end="2024-01-31")
    print(f"  推进到 01-31: {len(full.steps)} 日 | ERROR {full.report.errors} | "
          f"末净值 {full.steps[-1].equity:,.2f}")
    st = pq.status()
    print(f"  账户状态: 已结算 {st['n_settled_days']} 日 / 持仓 {st['n_positions']} 只 "
          f"/ 挂单 {st['n_pending']} / 回撤 {st['drawdown']:.2%}")

    print("=" * 72)
    print("⑳ 证明 H｜历史不可改写 + 逐日对账回测 + 实盘恒定拒绝")
    rec = pq.reconcile()
    print(f"  逐日对账: aligned={rec['aligned']} | common_days={rec['common_days']} "
          f"| max_abs_diff={rec['max_abs_diff']:.10f}")
    print("  → 模拟盘与回测共用 feed / 策略 / 风控 / 撮合，逐日净值完全吻合")
    try:
        PaperRunner(CFG).run(end="2024-01-20", force=True)
        print("  [BUG] 历史改写未被拦截")
    except PaperHistoryImmutable as e:
        print(f"  历史不可改写: --force 指定 01-20 被拒 → {str(e)[:62]}")
    forced_paper = PaperRunner(CFG).run(end="2024-01-31", force=True)
    print(f"  --force 只重算末日: {len(forced_paper.steps)} 步 | "
          f"ERROR {forced_paper.report.errors} | "
          f"对账 diff {pq.reconcile()['max_abs_diff']:.10f}")

    gate = ComplianceGate(CFG)
    why = gate.check(orders=[{"symbol": "600519.SH", "amount": 10000.0}],
                     paper_days=st["n_settled_days"])
    print(f"  实盘合规闸门: {len(why)} 条拒绝（含 ⑦ 恒定硬底线）")
    for w in why[:4]:
        print(f"    {w}")
    permissive = PaperConfig.load(
        CFG, live_enabled=True, allowed_symbols=["600519.SH"],
        require_paper_days=1)
    open_args = dict(explicit_ack=True,
                     env={"FINPIPE_LIVE_ENABLED": "1"},
                     broker="qmt", paper_days=999,
                     orders=[{"symbol": "600519.SH", "amount": 1000.0}])
    still = ComplianceGate(CFG, permissive).check(**open_args)
    print(f"  六道闸门全部放行后仍剩 {len(still)} 条拒绝: {still[0]}")
    try:
        ComplianceGate(CFG, permissive).place_orders(**open_args)
        print("  [BUG] 竟然放行了下单")
    except LiveTradingDisabled:
        print("  → 即使六道闸门全部放行，place_orders() 仍恒定拒绝（项目红线）")
    print("  → QMT / PTrade 仅为存根，本版本不实现任何真实下单能力")

    # ── 15. MCP ─────────────────────────────────────────────
    print("=" * 72)
    print("㉑ MCP tools/call")
    resp = _handle({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": {"name": "query_pit_financial",
                               "arguments": {"symbol": "600519.SH",
                                             "as_of": "2024-06-30",
                                             "item": "net_profit"}}})
    print("  query_pit_financial:", resp["result"]["content"][0]["text"][:180])
    bad = _handle({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                   "params": {"name": "query_dataset",
                              "arguments": {"sql": "DROP TABLE bronze_daily"}}})
    print("  写操作被拦截:", bad["result"]["isError"])

    # ── 16. 质量规则自检 ────────────────────────────────────
    print("=" * 72)
    bad_row = {"symbol": "600519.SH", "trade_date": "2024-01-05",
               "open": 100.0, "high": 99.0, "low": 98.0, "close": 101.0,
               "volume": 1000.0}
    caught = check_ohlc([bad_row])
    print(f"㉒ 质量规则自检：注入坏 OHLC → 抓到 {len(caught)} 条 "
          f"({', '.join(i.rule for i in caught)})")
    bad_pit = [{"symbol": "600519.SH", "report_period": "2023Q4",
                "disclose_date": date(2025, 4, 10), "item": "net_profit",
                "value": 730.0, "version": 1, "restated": False}]
    caught_pit = check_pit(
        bad_pit, expected_versions={"600519.SH|2023Q4|net_profit": 3})
    print(f"   注入「旧版本被覆盖」→ 抓到 {caught_pit.errors} 条 "
          f"({', '.join(i.rule for i in caught_pit.issues)})")
    print("=" * 72)

    # ── 17. 巨潮真实财务源 + 证明 I（v0.9）────────────────────
    print("=" * 72)
    print("㉓ 巨潮真实源｜XBRL 实例 → 统一 Disclosure → PIT 三版")
    import json
    import shutil
    import tempfile
    from datetime import datetime, timezone
    from pathlib import Path
    from finpipe.sources.cninfo import (
        CninfoConfig, CninfoXbrlSource, _ms_to_cst_date,
    )
    conf9 = CninfoConfig.load(CFG)
    rep_dir = conf9.replay_path(CFG)
    sample = Path(__file__).resolve().parent.parent / "examples/cninfo_sample"
    rep_dir.mkdir(parents=True, exist_ok=True)
    for f in sorted(sample.iterdir()):
        if f.is_file() and not (rep_dir / f.name).exists():
            shutil.copyfile(f, rep_dir / f.name)
    src9 = CninfoXbrlSource(CFG, conf9)
    man = src9.ingest_manifest()
    warns = [i for i in src9.issues if i.level == "WARN"]
    print(f"  自造教学 XBRL {len(man['files'])} 份 | 公告 {len(man['announcements'])} 条 "
          f"| 科目版本组 {len(man['expected_versions'])} 个（非巨潮真实文件）")
    print(f"  解析留痕 WARN {len(warns)} 条 / ERROR 0："
          f"{', '.join(sorted({i.rule for i in warns}))}")

    # 披露日锚点：毫秒时间戳按 UTC+8 换算，用 UTC 会整体错一天
    meta = json.loads((rep_dir / conf9.meta_file).read_text(encoding="utf-8"))
    ms = meta["announcements"][0]["announcement_time_ms"]
    utc_day = datetime.fromtimestamp(ms / 1000, tz=timezone.utc).date()
    cst_day = _ms_to_cst_date(ms)
    print(f"  披露日锚点: ms={ms} | UTC 误算 {utc_day} | CST 正确 {cst_day}"
          f" | 差 {(cst_day - utc_day).days} 天")

    r9 = PITComputer(CFG).run(end="2025-12-31", source_name="cninfo_xbrl")
    safe9 = PITFinancialQuery(CFG).pit_value(
        "600519.SH", "net_profit", date(2024, 6, 30))
    naive9 = PITFinancialQuery(CFG).naive_latest(
        "600519.SH", "net_profit", "2023Q4")
    print(f"  PIT 物化: {r9.n_disclosures} 条 | ERROR {r9.report.errors}")
    print(f"  2024-06-30 当时可见 {safe9}；覆盖式表错拿 {naive9}"
          f"（2025-04 才披露），偏差 {naive9 - safe9:+.2f}")

    # 缺披露日必须显式拒绝，绝不 fallback 到抓取时间/文件 mtime
    tmp = Path(tempfile.mkdtemp())
    bad_meta = json.loads((rep_dir / conf9.meta_file).read_text(encoding="utf-8"))
    bad_meta["announcements"][0].pop("announcement_time_ms", None)
    bad_meta["announcements"][0].pop("disclose_date", None)
    (tmp / conf9.meta_file).write_text(
        json.dumps(bad_meta, ensure_ascii=False), encoding="utf-8")
    bad_conf = CninfoConfig.load(CFG)
    bad_conf.replay_dir = str(tmp)
    try:
        CninfoXbrlSource(CFG, bad_conf).fetch_disclosures()
        print("  [BUG] 缺披露日未被拦截")
    except ValueError as e:
        print(f"  缺披露日被拒: {str(e).splitlines()[0][:66]}")
    shutil.rmtree(tmp, ignore_errors=True)

    # 恢复默认合成源，避免影响用户跑完 demo 后的手工查询与 ⑥/⑦ 链路
    restored = PITComputer(CFG).run(end="2025-12-31",
                                    source_name="demo_financial")
    print(f"  已恢复默认合成源（{restored.n_disclosures} 条）；"
          "真实源数据可用 pit --source cninfo_xbrl 随时重放")
    print("  → 真实源只产出 Disclosure，PITComputer 一行未改；"
          "别名与解析失败全部留痕，不静默降级")
    print("=" * 72)


if __name__ == "__main__":
    main()
