"""L0-L3 的数据契约。用 pyarrow.Schema 固定列顺序与类型，避免 Parquet 隐式推断漂移。"""

from __future__ import annotations

import pyarrow as pa

# 血缘三元组：任何一层都带，出问题能定位「哪天从哪个源拉的哪一版」
LINEAGE = [
    pa.field("source", pa.string()),
    pa.field("data_version", pa.string()),
    pa.field("fetched_at", pa.string()),
]

# L1 bronze：未复权行情事实，raw_price 是唯一事实，复权是派生量
BRONZE_DAILY = pa.schema([
    pa.field("symbol", pa.string()),          # 统一格式 600519.SH
    pa.field("trade_date", pa.date32()),
    pa.field("open", pa.float64()),
    pa.field("high", pa.float64()),
    pa.field("low", pa.float64()),
    pa.field("close", pa.float64()),          # 未复权
    pa.field("volume", pa.float64()),         # 股
    pa.field("amount", pa.float64()),         # 元
    *LINEAGE,
])

# L2 silver：除权事件级复权因子。
# cum_factor = 该事件生效后的累积因子 F(t)；single_factor = 本次除权比例 r。
SILVER_ADJ_FACTOR = pa.schema([
    pa.field("symbol", pa.string()),
    pa.field("ex_date", pa.date32()),
    pa.field("event_type", pa.string()),      # cash / bonus / right / mixed / ratio_implied
    pa.field("cash_div", pa.float64()),
    pa.field("bonus_ratio", pa.float64()),
    pa.field("right_ratio", pa.float64()),
    pa.field("right_price", pa.float64()),
    pa.field("prev_close", pa.float64()),
    pa.field("single_factor", pa.float64()),
    pa.field("cum_factor", pa.float64()),
    pa.field("implied", pa.bool_()),
    *LINEAGE,
])

# L2 silver：交易日历。真实休市日来自 configs/trade_calendar.yaml，
# 取代 quality 里「周一至周五」的简化假设。
SILVER_TRADE_CALENDAR = pa.schema([
    pa.field("trade_date", pa.date32()),
    pa.field("is_open", pa.bool_()),          # 是否交易日
    pa.field("holiday_name", pa.string()),    # 非交易日的原因（周末/节假日名）
    *LINEAGE,
])

# L2 silver：股票基本信息。退市股只标 delist_date，永不删除。
SILVER_INSTRUMENTS = pa.schema([
    pa.field("symbol", pa.string()),
    pa.field("name", pa.string()),
    pa.field("market", pa.string()),          # SH / SZ / BJ
    pa.field("industry", pa.string()),
    pa.field("list_date", pa.date32()),
    pa.field("delist_date", pa.date32(), nullable=True),
    pa.field("status", pa.string()),          # LISTED / ST / SUSPENDED / DELISTED
    *LINEAGE,
])

# L2 silver：生命周期事件，append-only。每次状态变更一行，支持任意日期回溯。
SILVER_LIFECYCLE_EVENTS = pa.schema([
    pa.field("event_id", pa.string()),
    pa.field("symbol", pa.string()),
    pa.field("event_type", pa.string()),      # ipo / st / star / delist / resume / suspend
    pa.field("event_date", pa.date32()),
    pa.field("event_detail", pa.string()),
    *LINEAGE,
])

# L2 silver：每日在市快照（由 instruments + lifecycle_events 物化而来）。
# 回测最高频消费表：给定 as_of 取 <= as_of 的最近快照即可拿到当时股票池。
SILVER_UNIVERSE_DAILY = pa.schema([
    pa.field("trade_date", pa.date32()),
    pa.field("symbol", pa.string()),
    pa.field("name", pa.string()),
    pa.field("status", pa.string()),
    pa.field("is_st", pa.bool_()),
    pa.field("is_delisted", pa.bool_()),
    pa.field("list_date", pa.date32()),
    *LINEAGE,
])

# L2 silver：指数成分区间表。用 (effective_date, expiry_date) 表示有效期，
# 支持任意日期回溯，杜绝「用今天的成分股回测历史」。
SILVER_INDEX_CONSTITUENTS = pa.schema([
    pa.field("index_code", pa.string()),      # 000300.SH / 000905.SH
    pa.field("symbol", pa.string()),
    pa.field("effective_date", pa.date32()),
    pa.field("expiry_date", pa.date32(), nullable=True),
    pa.field("weight", pa.float64()),
    pa.field("is_current", pa.bool_()),
    pa.field("adjust_reason", pa.string()),
    *LINEAGE,
])

# L2 silver：财务披露原始事实（v0.4）。每次披露 × 每条科目一行，
# 同一报告期的追溯调整作为**新版本追加**，绝不 UPDATE 覆盖。
SILVER_FINANCIAL_DISCLOSURES = pa.schema([
    pa.field("symbol", pa.string()),
    pa.field("report_period", pa.string()),   # 2023Q4 / 2024H1
    pa.field("disclose_date", pa.date32()),   # 市场第一次看到这个数字的日子
    pa.field("statement_type", pa.string()),  # annual / semi / q1 / q3
    pa.field("item", pa.string()),            # net_profit / revenue / ...
    pa.field("value", pa.float64()),
    pa.field("version", pa.int32()),          # 该科目第几次披露（1=首版）
    pa.field("restated", pa.bool_()),         # version > 1
    pa.field("note", pa.string()),            # 修正原因，审计用
    *LINEAGE,
])


# L2 silver：覆盖度台账明细（v0.5）。粒度 = symbol × cell_date × data_type × field。
# 价格类 cell_date 是交易日；calendar 类是自然日；financial 类是报告期结束日
# （事件型数据没有「每日应有」的期望，语义由 data_type 区分，见专项文档）。
# status: complete / partial / missing / suspect；quality_flags 为逗号分隔字符串。
SILVER_COVERAGE_LEDGER = pa.schema([
    pa.field("symbol", pa.string()),
    pa.field("cell_date", pa.date32()),
    pa.field("data_type", pa.string()),        # price / adj_price / universe / calendar / financial
    pa.field("field", pa.string()),            # open / close_bwd / snapshot / is_open / net_profit ...
    pa.field("status", pa.string()),
    pa.field("quality_flags", pa.string()),
    pa.field("expected", pa.bool_()),          # 是否在「应有」集合内（False = 多余数据）
    pa.field("checked_at", pa.string()),
    *LINEAGE,
])

# L3 gold：覆盖度看板（红黄绿灯）。按 scope 聚合，一行一个可展示单元。
GOLD_COVERAGE_DASHBOARD = pa.schema([
    pa.field("scope", pa.string()),            # overall / data_type / symbol
    pa.field("scope_key", pa.string()),        # all / price / 600519.SH ...
    pa.field("total_cells", pa.int64()),
    pa.field("complete", pa.int64()),
    pa.field("partial", pa.int64()),
    pa.field("missing", pa.int64()),
    pa.field("suspect", pa.int64()),
    pa.field("coverage_ratio", pa.float64()),
    pa.field("light", pa.string()),            # 绿 / 黄 / 红
    pa.field("generated_at", pa.string()),
    *LINEAGE,
])

# L2 silver：数据源健康度。从 meta/runs manifest + L0 raw + 台账聚合而来。
SILVER_SOURCE_HEALTH = pa.schema([
    # source 列由 LINEAGE 提供（血缘里的「数据源名」就是这里的业务主键）
    pa.field("data_type", pa.string()),
    pa.field("last_fetched_at", pa.string()),
    pa.field("lag_days", pa.int32()),
    pa.field("runs", pa.int32()),
    pa.field("rows", pa.int64()),
    pa.field("errors", pa.int32()),
    pa.field("warnings", pa.int32()),
    pa.field("error_rate", pa.float64()),
    pa.field("schema_drift", pa.int32()),      # L0 里未被别名映射识别的字段数
    pa.field("limited", pa.bool_()),           # 是否配置了限速（合规标记）
    pa.field("health_score", pa.float64()),
    pa.field("light", pa.string()),
    pa.field("notes", pa.string()),
    *LINEAGE,
])


# ─── 回测引擎（v0.6）───────────────────────────────────────────
# 订单 / 成交 / 净值 / 绩效全部落盘，回答「这笔收益是怎么来的」。
# lookahead=True 的行是教学用「故意偷看未来」对照，审计时一眼可辨。

# L2 silver：调仓日生成的目标订单。signal_value 记录「为什么买」，
# 让每笔决策可复盘；pending_exec_date 是 execution_delay 算出的成交日。
SILVER_BACKTEST_ORDERS = pa.schema([
    pa.field("run_id", pa.string()),
    pa.field("trade_date", pa.date32()),       # 信号日 T
    pa.field("exec_date", pa.date32()),        # 计划成交日 T + delay
    pa.field("symbol", pa.string()),
    pa.field("side", pa.string()),             # BUY / SELL
    pa.field("target_weight", pa.float64()),
    pa.field("order_shares", pa.float64()),
    pa.field("signal_value", pa.float64()),
    pa.field("signal_note", pa.string()),
    pa.field("strategy", pa.string()),
    *LINEAGE,
])

# L2 silver：实际成交。forced=TRUE 表示退市/无价格强制平仓。
SILVER_BACKTEST_FILLS = pa.schema([
    pa.field("run_id", pa.string()),
    pa.field("trade_date", pa.date32()),       # 实际成交日
    pa.field("symbol", pa.string()),
    pa.field("side", pa.string()),
    pa.field("shares", pa.float64()),
    pa.field("price", pa.float64()),           # 后复权 open_bwd / close_bwd
    pa.field("amount", pa.float64()),
    pa.field("commission", pa.float64()),
    pa.field("execution_delay", pa.int32()),
    pa.field("forced", pa.bool_()),
    *LINEAGE,
])

# L3 gold：每日净值曲线。daily_return / drawdown 直接落盘，便于外部图表消费。
GOLD_BACKTEST_EQUITY = pa.schema([
    pa.field("run_id", pa.string()),
    pa.field("trade_date", pa.date32()),
    pa.field("cash", pa.float64()),
    pa.field("position_value", pa.float64()),
    pa.field("equity", pa.float64()),
    pa.field("daily_return", pa.float64()),
    pa.field("drawdown", pa.float64()),
    pa.field("n_positions", pa.int32()),
    *LINEAGE,
])

# L3 gold：绩效摘要。单次回测 fold_id='full'；Walk-Forward 每个 fold 一行。
GOLD_BACKTEST_PERFORMANCE = pa.schema([
    pa.field("run_id", pa.string()),
    pa.field("fold_id", pa.string()),
    pa.field("strategy", pa.string()),
    pa.field("period_start", pa.date32()),
    pa.field("period_end", pa.date32()),
    pa.field("n_days", pa.int32()),
    pa.field("initial_capital", pa.float64()),
    pa.field("final_equity", pa.float64()),
    pa.field("total_return", pa.float64()),
    pa.field("annualized_return", pa.float64()),
    pa.field("sharpe_ratio", pa.float64()),
    pa.field("max_drawdown", pa.float64()),
    pa.field("win_rate", pa.float64()),
    pa.field("turnover", pa.float64()),
    pa.field("n_orders", pa.int32()),
    pa.field("n_fills", pa.int32()),
    pa.field("n_risk_breaches", pa.int32()),
    pa.field("lookahead", pa.bool_()),
    pa.field("generated_at", pa.string()),
    *LINEAGE,
])


# ─── 调度与告警（v0.7）─────────────────────────────────────────
# 按交易日自动刷新 coverage / backtest，并把「跑没跑、为什么没跑、
# 出了什么事」全部留痕。告警永远落盘（可审计），渠道通知才做冷却去重。

# L2 silver：每次 tick 每个任务一行。status: success / failed / skipped。
# 同一 (trade_date, task_name) 成功过就跳过，实现幂等；force 才重跑。
SILVER_SCHEDULE_RUNS = pa.schema([
    pa.field("trade_date", pa.date32()),
    pa.field("task_name", pa.string()),
    pa.field("status", pa.string()),
    pa.field("attempts", pa.int32()),
    pa.field("started_at", pa.string()),
    pa.field("finished_at", pa.string()),
    pa.field("duration_ms", pa.int64()),
    pa.field("error_message", pa.string()),
    pa.field("detail", pa.string()),
    pa.field("is_trading_day", pa.bool_()),
    pa.field("dry_run", pa.bool_()),
    *LINEAGE,
])

# L2 silver：告警事件。alert_id 唯一，每件事一行，永不删改。
# occurrence 按 (rule, target) 累计，达到 escalate_after 升级 level 并标 escalated。
# suppressed 只表示「渠道通知被冷却抑制」，不影响落盘留痕。
SILVER_ALERT_EVENTS = pa.schema([
    pa.field("alert_id", pa.string()),
    pa.field("trade_date", pa.date32()),
    pa.field("rule", pa.string()),
    pa.field("target", pa.string()),
    pa.field("level", pa.string()),          # WARN / ERROR / CRITICAL
    pa.field("message", pa.string()),
    pa.field("occurrence", pa.int32()),
    pa.field("escalated", pa.bool_()),
    pa.field("suppressed", pa.bool_()),
    pa.field("dedup_key", pa.string()),
    pa.field("channels", pa.string()),
    pa.field("created_at", pa.string()),
    pa.field("acknowledged", pa.bool_()),
    *LINEAGE,
])

# L3 gold：每个交易日一行的调度看板（红黄绿灯）。
GOLD_SCHEDULE_STATUS = pa.schema([
    pa.field("trade_date", pa.date32()),
    pa.field("is_trading_day", pa.bool_()),
    pa.field("tasks_total", pa.int32()),
    pa.field("succeeded", pa.int32()),
    pa.field("failed", pa.int32()),
    pa.field("skipped", pa.int32()),
    pa.field("alerts", pa.int32()),
    pa.field("critical_alerts", pa.int32()),
    pa.field("duration_ms", pa.int64()),
    pa.field("light", pa.string()),
    pa.field("note", pa.string()),
    pa.field("generated_at", pa.string()),
    *LINEAGE,
])


# ─── 模拟盘与实盘执行层（v0.8）──────────────────────────────────
# 与回测的关键区别：回测是「一次性重算快照」，模拟盘是「按交易日增量
# 推进的持久账户」。历史日期不可回溯改写，只有最后一日可显式 force 重算。
# 四张表全部留痕，账户状态可从「最新持仓快照 + 最新净值 + 未成交挂单」
# 完整重建，不额外维护一个会漂移的隐式状态文件。

# L2 silver：订单。status: pending / filled / expired / cancelled。
# pending 跨交易日存活（T 日信号 → T+1 成交），是模拟盘与回测最大的结构差异。
SILVER_PAPER_ORDERS = pa.schema([
    pa.field("account_id", pa.string()),
    pa.field("trade_date", pa.date32()),
    pa.field("exec_date", pa.date32()),
    pa.field("symbol", pa.string()),
    pa.field("side", pa.string()),
    pa.field("target_weight", pa.float64()),
    pa.field("order_shares", pa.float64()),
    pa.field("signal_value", pa.float64()),
    pa.field("signal_note", pa.string()),
    pa.field("strategy", pa.string()),
    pa.field("status", pa.string()),
    pa.field("filled_at", pa.string()),
    pa.field("seq", pa.int32()),
    *LINEAGE,
])

# L2 silver：成交。价格一律来自后复权 open_bwd / close_bwd，滑点已计入。
SILVER_PAPER_FILLS = pa.schema([
    pa.field("account_id", pa.string()),
    pa.field("trade_date", pa.date32()),
    pa.field("symbol", pa.string()),
    pa.field("side", pa.string()),
    pa.field("shares", pa.float64()),
    pa.field("price", pa.float64()),
    pa.field("amount", pa.float64()),
    pa.field("commission", pa.float64()),
    pa.field("forced", pa.bool_()),
    pa.field("seq", pa.int32()),
    *LINEAGE,
])

# L2 silver：每日持仓快照。重建账户状态用 max(trade_date) 的那一组。
# 已清仓的标的当天不写行，靠「最新快照里没有」表示零持仓，不写删除标记。
SILVER_PAPER_POSITIONS = pa.schema([
    pa.field("account_id", pa.string()),
    pa.field("trade_date", pa.date32()),
    pa.field("symbol", pa.string()),
    pa.field("shares", pa.float64()),
    pa.field("avg_cost", pa.float64()),
    pa.field("last_price", pa.float64()),
    pa.field("market_value", pa.float64()),
    pa.field("weight", pa.float64()),
    *LINEAGE,
])

# L3 gold：每日净值。halted 表示当日触发熔断（只许减仓），peak 用于回撤。
GOLD_PAPER_EQUITY = pa.schema([
    pa.field("account_id", pa.string()),
    pa.field("trade_date", pa.date32()),
    pa.field("cash", pa.float64()),
    pa.field("position_value", pa.float64()),
    pa.field("equity", pa.float64()),
    pa.field("peak_equity", pa.float64()),
    pa.field("daily_return", pa.float64()),
    pa.field("drawdown", pa.float64()),
    pa.field("n_positions", pa.int32()),
    pa.field("n_fills", pa.int32()),
    pa.field("halted", pa.bool_()),
    pa.field("generated_at", pa.string()),
    *LINEAGE,
])

# L3 gold：PIT 财务快照（v0.4）。回测消费表，disclose_date 是唯一过滤锚点。
# is_latest 是「以物化基准日为准」的最新版标记，**仅供反例对照，禁止用于回测**。
GOLD_FIN_PIT = pa.schema([
    pa.field("symbol", pa.string()),
    pa.field("report_period", pa.string()),
    pa.field("disclose_date", pa.date32()),   # ← 回测按这个字段过滤
    pa.field("statement_type", pa.string()),
    pa.field("item", pa.string()),
    pa.field("value", pa.float64()),
    pa.field("version", pa.int32()),
    pa.field("restated", pa.bool_()),
    pa.field("is_latest", pa.bool_()),
    *LINEAGE,
])

# L3 gold：复权价格。三组 OHLC 并列，口径写在列名里，不靠注释猜。
GOLD_ADJ_PRICE = pa.schema([
    pa.field("symbol", pa.string()),
    pa.field("trade_date", pa.date32()),
    pa.field("open_raw", pa.float64()),
    pa.field("high_raw", pa.float64()),
    pa.field("low_raw", pa.float64()),
    pa.field("close_raw", pa.float64()),
    pa.field("volume", pa.float64()),
    pa.field("amount", pa.float64()),
    pa.field("open_fwd", pa.float64()),
    pa.field("high_fwd", pa.float64()),
    pa.field("low_fwd", pa.float64()),
    pa.field("close_fwd", pa.float64()),
    pa.field("open_bwd", pa.float64()),
    pa.field("high_bwd", pa.float64()),
    pa.field("low_bwd", pa.float64()),
    pa.field("close_bwd", pa.float64()),
    pa.field("cum_factor", pa.float64()),
    *LINEAGE,
])

SCHEMAS = {
    "bronze_daily": BRONZE_DAILY,
    "silver_adj_factor": SILVER_ADJ_FACTOR,
    "silver_trade_calendar": SILVER_TRADE_CALENDAR,
    "silver_instruments": SILVER_INSTRUMENTS,
    "silver_lifecycle_events": SILVER_LIFECYCLE_EVENTS,
    "silver_universe_daily": SILVER_UNIVERSE_DAILY,
    "silver_index_constituents": SILVER_INDEX_CONSTITUENTS,
    "silver_financial_disclosures": SILVER_FINANCIAL_DISCLOSURES,
    "silver_coverage_ledger": SILVER_COVERAGE_LEDGER,
    "silver_source_health": SILVER_SOURCE_HEALTH,
    "gold_fin_pit": GOLD_FIN_PIT,
    "gold_coverage_dashboard": GOLD_COVERAGE_DASHBOARD,
    "silver_backtest_orders": SILVER_BACKTEST_ORDERS,
    "silver_backtest_fills": SILVER_BACKTEST_FILLS,
    "gold_backtest_equity": GOLD_BACKTEST_EQUITY,
    "gold_backtest_performance": GOLD_BACKTEST_PERFORMANCE,
    "silver_schedule_runs": SILVER_SCHEDULE_RUNS,
    "silver_alert_events": SILVER_ALERT_EVENTS,
    "gold_schedule_status": GOLD_SCHEDULE_STATUS,
    "gold_adj_price": GOLD_ADJ_PRICE,
    "silver_paper_orders": SILVER_PAPER_ORDERS,
    "silver_paper_fills": SILVER_PAPER_FILLS,
    "silver_paper_positions": SILVER_PAPER_POSITIONS,
    "gold_paper_equity": GOLD_PAPER_EQUITY,
}

# 回测安全列：任何「给策略用」的接口只能暴露这些，物理上拿不到前复权。
BACKTEST_SAFE_COLUMNS = [
    "symbol", "trade_date",
    "open_bwd", "high_bwd", "low_bwd", "close_bwd",
    "volume", "amount", "cum_factor",
]

# 各数据集的业务主键。Catalog 用它建「同一主键只保留最后一份」的视图，
# 从而在不同 dt 分区出现重叠区间时，查询层也不会看到重复行。
# 排序依据与 read_dataset() 一致：按文件路径（含时间戳），后写覆盖先写。
DATASET_KEYS: dict[str, list[str]] = {
    "bronze_daily": ["symbol", "trade_date"],
    "silver_adj_factor": ["symbol", "ex_date"],
    "silver_trade_calendar": ["trade_date"],
    "silver_instruments": ["symbol"],
    "silver_lifecycle_events": ["event_id"],
    "silver_universe_daily": ["trade_date", "symbol"],
    "silver_index_constituents": ["index_code", "symbol", "effective_date"],
    "silver_financial_disclosures": ["symbol", "report_period", "disclose_date", "item", "version"],
    "silver_coverage_ledger": ["symbol", "cell_date", "data_type", "field"],
    "silver_source_health": ["source", "data_type"],
    "gold_coverage_dashboard": ["scope", "scope_key"],
    "silver_backtest_orders": ["run_id", "trade_date", "symbol", "side"],
    "silver_backtest_fills": ["run_id", "trade_date", "symbol", "side"],
    "gold_backtest_equity": ["run_id", "trade_date"],
    "gold_backtest_performance": ["run_id", "fold_id"],
    "silver_schedule_runs": ["trade_date", "task_name"],
    "silver_alert_events": ["alert_id"],
    "gold_schedule_status": ["trade_date"],
    "gold_fin_pit": ["symbol", "report_period", "disclose_date", "item", "version"],
    "gold_adj_price": ["symbol", "trade_date"],
    # 订单 seq 让「同日同标的同方向的两笔挂单」不会互相覆盖
    "silver_paper_orders": ["account_id", "trade_date", "symbol", "side", "seq"],
    "silver_paper_fills": ["account_id", "trade_date", "symbol", "side", "seq"],
    "silver_paper_positions": ["account_id", "trade_date", "symbol"],
    "gold_paper_equity": ["account_id", "trade_date"],
}

# 可重算的派生层数据集：run/adj/universe/pit 前会清空对应 dt 分区实现幂等。
# 唯一不可变的是 L0 raw（append-only，可重放）；bronze 也从 L0 归一化而来，
# 因此同样可重建——把「不可变」精确限定在原始事实层即可。
RECOMPUTABLE_DATASETS = [
    "bronze_daily",
    "silver_adj_factor",
    "silver_trade_calendar",
    "silver_instruments",
    "silver_lifecycle_events",
    "silver_universe_daily",
    "silver_index_constituents",
    "silver_financial_disclosures",
    "gold_fin_pit",
    "gold_adj_price",
    "silver_coverage_ledger",
    "silver_source_health",
    "gold_coverage_dashboard",
    "silver_backtest_orders",
    "silver_backtest_fills",
    "gold_backtest_equity",
    "gold_backtest_performance",
    "silver_schedule_runs",
    "silver_alert_events",
    "gold_schedule_status",
    # 注意：模拟盘四张表 **不在** 可重算清单里。
    # 它们是按交易日累积的账户事实，除了显式 --reset 从零重建，
    # 不允许被任何派生层刷新流程清空（ADR-030）。
]
