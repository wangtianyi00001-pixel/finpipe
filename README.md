# finpipe · 金融数据管道

> 定位：**不是又一个爬虫库**，而是「本地优先的 A 股研究数仓中间件」。
> 上游接 AKShare / Baostock / Tushare / 巨潮，下游吐出干净、可复现、带血缘的 Parquet + DuckDB 数据集。

📚 **完整文档**：[技术白皮书](docs/技术白皮书.md) · [API 参考](docs/API文档.md) · [架构决策记录](docs/架构决策记录.md) · [PIT 财务与巨潮接入指南](docs/PIT财务与巨潮接入指南.md) · [Coverage Ledger 与质量看板](<docs/Coverage Ledger与质量看板.md>) · [回测引擎](docs/回测引擎.md) · [调度与告警](docs/调度与告警.md) · [模拟盘与实盘执行层](docs/模拟盘与实盘执行层.md) · [巨潮真实财务源](docs/巨潮真实财务源.md) · [v0.9 交付说明](巨潮真实源交付说明.md)

> ⚠️ **状态说明**：v0.9 已实现「行情 + 复权 + 交易日历 + Historical Universe + PIT 财务 + Coverage Ledger 看板 + 回测引擎 + 按交易日调度告警 + 模拟盘增量账户」九段真实链路 + 巨潮 XBRL 真实源（离线回放可跑，联网下载默认关闭）。**实盘下单能力仍不存在**（合规闸门 + 存根，`place_orders()` 永远抛异常），属项目红线。详见白皮书 §8 实现状态矩阵。

## ⏰ 定时刷新真实行情（2026-12-05 追加）

`configs/schedule.yaml` 的 `scheduler` 段新增：

```yaml
source: akshare            # 行情刷新源
fallback_source: baostock  # 失败自动降级
symbols: [600519.SH, 000001.SZ]
refresh_days: 10           # 每次回看多少天（补洞）
```

任务链首位是 `quote_refresh`（`kind: refresh`），`coverage_refresh` 依赖它：

```bash
finpipe schedule --date 2024-02-08 --force            # 一次 tick
finpipe schedule --date 2024-02-08 --only quote_refresh @ --force
```

实测：`quote_refresh success · 18 行 / 2 只 / 源 akshare`，灯绿、ERROR 0。

## 📊 MCP 源健康度看板（2026-12-05 追加）

新增第 22 个只读工具 `get_source_health_dashboard`：

```json
{"sources":[{"source":"akshare","rows":6,"symbols":1,"last_trade_date":"2024-02-08","last_fetched_at":"…"},
            {"source":"demo","rows":124,"symbols":6,"last_trade_date":"2024-01-31"}],
 "fallbacks":[],"fallback_count":0}
```

- 每个源：行数、标的数、最新交易日、最近抓取时间
- 最近 20 次运行的降级记录（来自 manifest 的 `fallbacks`）
- 全部只读，不触发任何刷新

## 源降级链（2026-12-05 追加）

`--source akshare` 现在是三层：

```
东方财富（主） → 腾讯（东财限流时自动切） → baostock（前两个都失败时整票降级）
```

- 前两层在适配器内部完成（`finpipe/sources/akshare.py`），第三层在管道层（`finpipe/pipeline.py`）。
- 降级**必须留痕**：`RunResult.fallbacks`、manifest 的 `fallbacks` 字段、以及一条 `WARN / source_fallback` 质量记录，写明哪只票、从哪个源、切到哪个源、原错误是什么。
- 命令默认开启；`--no-fallback` 关掉，`--fallback baostock` 显式指定。
- 已经降级的票不会再拿备源跟自己比（跨源校验只对主源成功的票做）。

```bash
python -m finpipe run --source akshare --symbols 600519.SH --start 2024-02-01 --end 2024-02-09
python -m finpipe run --source akshare --no-fallback ...   # 失败就报错，不降级
```

实测（把 akshare 强制改坏、走真实 baostock）：`rows: 6`、覆盖 100%、`WARN: akshare 失败，已用 baostock: …`。

## Baostock 备源（2026-12-05 追加）

`baostock` 从存根变成真适配器（`finpipe/sources/baostock.py`）：

```bash
python -m finpipe run --source baostock --symbols 600519.SH --start 2024-02-01 --end 2024-02-09
```

- 代码映射：`600519.SH` → `sh.600519`，`000001.SZ` → `sz.000001`
- 固定 `adjustflag=3`（不复权），复权仍交给 L2/L3
- 停牌日（`tradestatus=0`）价格为空：**L0 原样保留，L1 过滤**，不污染行情表
- 成交量是「股」，`SOURCE_VOLUME_SCALE['baostock']=1.0`，不再乘 100
- 登录失败 / 查询失败都显式 `RuntimeError`，不静默返回空

**跨源核对**（同一区间 2024-02-01 ~ 02-08，600519）：

```
日期         akshare 收盘  baostock 收盘   结论
2024-02-01   1610.03      1610.03        一致
2024-02-08   1706.00      1706.00        一致
```

收盘价 6 天全部一致；成交量有 0~50 股级差异，因为 akshare 给的是「手」（整数手 ×100），baostock 给精确股数。这是上游精度差，不是错。

## 测试（2026-12-05 追加）

之前仓库里**一个单测都没有**，验证全压在 `scripts/demo.py` 上。现在补了 **58 个** pytest 用例（离线，不联网）：

```bash
pip install -e . pytest
pytest          # 58 passed
```

| 文件 | 覆盖 |
|---|---|
| `tests/test_normalize.py` | 代码归一（600519 / sh600519 / 000001 → 后缀推断）、字段别名、手→股换算、缺代码/缺 OHLC 行丢弃 |
| `tests/test_quality.py` | OHLC 逻辑、负值、覆盖率台账、PIT 三条硬约束（未来披露 / 空值 / 版本断号） |
| `tests/test_adj.py` | 复权因子、空输入、越界事件降级、gold 层只放 `*_bwd` 列 |
| `tests/test_mcp.py` | 协议握手、21 个工具清单、写操作拦截（INSERT/UPDATE/DELETE/DROP/ATTACH/CREATE）、必填参数 |
| `tests/test_pipeline_demo.py` | demo 源端到端落 L0/L1；PIT 物化后 `as_of` 取值 = 747，披露前为 None |
| `tests/test_backtest.py` | `execution_delay=0` 未授权直接 `ValueError`、三策略跑通、绩效/净值可查、Walk-Forward 的 test 段晚于 train 段 |
| `tests/test_scheduler.py` | 周六全跳过、交易日跑通、重复 tick 幂等、连续 3 次失败升 `CRITICAL`、fail_fast 下游不跑 |
| `tests/test_paper.py` | 逐日增量、`--force` 改历史抛 `PaperHistoryImmutable`、账户可查、`QMTBroker.place_orders` 恒定拒绝、闸门含硬底线 |
| `tests/test_cninfo.py` | 披露日按 UTC+8 锚定（UTC 会差一天）、教学 XBRL 3 份解析 + WARN 分类、缺披露日 `ValueError` |
| `tests/test_fallback.py` | 主源失败自动降级 + WARN 留痕 + manifest 记录；未配置降级时异常照常抛；降级后不再自我比对；主源正常时不碰备源 |
| `tests/test_baostock.py` | 代码映射、停牌日 L0 留 L1 过滤、不复权参数、登录/查询失败显式抛错（假模块，不联网） |

回测/调度/模拟盘共用一个 session 级夹具（`seeded`）：临时目录里跑一遍 demo 行情 → 复权 → universe → PIT，只建一次。

顺带修了一个测试暴露的真问题：`normalize_rows` 原来只判断 `symbol` 键是否存在，空字符串也放行，现在改成 `not item.get("symbol")`。

CI：`.github/workflows/tests.yml`（Python 3.12，`pip install -e . pytest && pytest`）。

## 真实行情源（2026-12-05 追加）

`--source akshare` 已在本机跑通，并做了两处必要修补（`finpipe/sources/akshare.py`）：

- **函数改名**：akshare 1.20.46 起 `stock_zh_a_hist` → `stock_zh_a_hist_em`；适配器两个名字都试，不被版本锁死。
- **双后端自动降级**：东方财富 push2 对本机 IP 限流很凶（几分钟到几十分钟）。命中一次就 5 分钟内直接走腾讯 `stock_zh_a_hist_tx`，并把原因写进 `data_version`（如 `akshare-1.20.74[tx(em失败:Push2RateLimitError)]`），不静默。
- 腾讯成交量是「股」，返回前先 /100 成「手」，与主源契约一致；`normalize` 再 ×100 回股，口径不变。
- 腾讯/东财的行不一定带代码列，适配器补 `code`，否则 `normalize_rows` 会因为缺 `symbol` 静默跳过全部行（这个坑踩过一次，见本轮提交）。

实测：`600519.SH` 2024-02-01 ~ 02-09 共 6 个交易日入库，校验 `ERROR 0`，覆盖率 100%；通过 MCP `query_dataset` 读回 `close=1610.03 … 1706.00`。

## 四层分离（产品灵魂）

```
L0 raw      原始 API 响应 / 财报披露，append-only，永不修改（jsonl.gz）  ✅ 唯一不可变层
             每行带 source / fetched_at / data_version，上游改版可重放而非重爬
   ↓  normalize：统一代码 600519.SH、统一字段 close、统一类型
L1 bronze   规范化事实表（未复权 raw_price 是唯一事实）                ✅
   ↓  quality：OHLC 逻辑、跨源比对、按真实交易日历算覆盖率
   ↓  adj：除权事件 → 累积因子 F → 前/后复权价格
   ↓  universe：交易日历 + 生命周期事件 → 每日在市快照 + 指数成分区间
   ↓  pit：每次财报披露独立成行 → 版本号 + PIT 快照（不覆盖旧版）
   ↓  coverage：盘点上述各层 → 持久台账 + 红黄绿灯 + 源健康度
   ↓  backtest：PIT 股票池 + 后复权价 + 错日成交 → 订单/成交/净值/绩效
   ↓  schedule：按交易日自动刷新派生层 + 异常告警 + 全程留痕
   ↓  paper：按交易日增量推进模拟盘（状态落盘、跨日挂单、历史不可改写）
L2 silver   adj_factor / trade_calendar / instruments / lifecycle_events /
            universe_daily / index_constituents / financial_disclosures /
            coverage_ledger / source_health / backtest_orders / backtest_fills /
            schedule_runs / alert_events / paper_orders / paper_fills /
            paper_positions                                           ✅
L3 gold     gold_adj_price / gold_fin_pit / gold_coverage_dashboard /
            gold_backtest_equity / gold_backtest_performance /
            gold_schedule_status / gold_paper_equity                   ✅
            共 24 张表 / 24 个有数据的视图
```

九条铁律：

1. **未复权价是唯一事实**。前复权 `*_fwd` **仅用于图表展示**；信号计算与收益率一律用后复权 `*_bwd`。
2. **财务按披露日取数**：`disclose_date <= as_of` 才可见，天然免疫追溯调整。
3. **universe 保留退市股**：`get_active_universe(as_of)` 返回当时真正在市的股票池，杜绝幸存者偏差。
4. **指数成分按区间回溯**：`(effective_date, expiry_date)` 存储，杜绝「用今天的成分回测历史」。
5. **披露版本永不覆盖**：同一报告期的修正公告作为新版本追加，可复现「当时看到了什么」。
6. **覆盖度是持久台账，不是临时报告**：精确到 `symbol × cell_date × data_type × field`，脏数据不计入绿灯。
7. **回测的物理隔离不靠策略自觉**：策略只看到绑定 `as_of` 的 `StrategyContext`，成交强制 `T → T+1`，作弊结果落盘标 `lookahead`。
8. **调度按交易日、告警留痕**：非交易日不跑并写明原因；告警永远落盘，冷却只抑制通知。
9. **模拟盘只追加，实盘不下单**：账户事实历史不可改写、只有末日可显式重算；QMT / PTrade 仅为存根，`place_orders()` 恒定拒绝。

### 九个「可执行证明」（`python scripts/demo.py`）

| 陷阱 | 证明 | 实测 |
|---|---|---|
| 未来函数 | 两个末日重算同一天 | 后复权差 `0.0000000000`，前复权差 `23.328246` |
| 幸存者偏差 | 01-10 实际池 vs 01-31 当前池 | 漏掉 `600001.SH`（后来退市）、`000002.SZ`（ST）；退市股末段收益 `−6.98%` |
| 成分前视 | 01-10 vs 01-25 指数成分 | 凭空调入 `300750.SZ`、调出 `600001.SH` |
| 追溯调整 | 覆盖式表 vs PIT（2024-06 回测） | 覆盖式表错拿 `730.00`，PIT 返回 `747.00`，差 `+17.00 亿 / +2.33%` |
| 数据缺口 | 台账 + `--auto-gaps` | `100% 绿 → 68.73% 红（480 gaps）→ 100% 绿`，零手工 |
| 前视偏差 | PIT 偷看 / 同日成交对照 | 偷看虚增 `+1.77%`；`delay=0` 未授权被物理拒绝 |
| **调度可审计** | 非交易日 / 幂等 / 失败升级 | 周六 3 任务全跳过；连续 3 次失败 `occurrence 1→2→3` 升 `CRITICAL` |
| **模拟盘可复现** | 跨日挂单 / 历史不可改写 / 实盘门禁 | 分两进程推进后 22 天逐日对账回测 `max_abs_diff=0.0`；六道闸门 + 恒定硬底线全部拒绝下单 |
| **真实源可解析** | XBRL / 披露日锚定 / 别名归一 | 自造教学 XBRL 3 份解析出 12 条 Disclosure，UTC 误算披露日差 1 天；2024-06 PIT=747 而覆盖式表错拿 730 |

## 目录结构

```
finpipe/
├── configs/
│   ├── sources.yaml              # 数据源开关、频率、合规约束
│   ├── field_alias.yaml          # 上游字段漂移别名映射（改这里，不改代码）
│   ├── trade_calendar.yaml       # A 股真实休市日（2024/2025）
│   ├── demo_actions.yaml         # 合成除权事件
│   ├── demo_universe.yaml        # 标的 / 生命周期 / 指数成分
│   ├── demo_financial.yaml       # 合成财报披露（含追溯调整）
│   ├── coverage_thresholds.yaml  # 红黄绿灯阈值 + 源健康度权重
│   ├── backtest.yaml             # 回测参数 / 风控 / Walk-Forward 网格
│   ├── schedule.yaml             # 交易日门禁 / 任务依赖 / 告警规则与通道
│   ├── paper.yaml                # 模拟盘账户 / 撮合口径 / 实盘合规闸门（默认全关）
│   ├── cninfo.yaml               # 巨潮源：离线回放 / 联网下载（默认关闭）/ 解析口径
│   └── financial_item_alias.yaml # 巨潮元素名 / 中文标签 → item 枚举
├── docs/                         # 白皮书 / API / ADR / 四份专项指南
├── finpipe/
│   ├── config.py / schema.py / normalize.py
│   ├── store.py                  # RawStore + ParquetStore + DuckDB Catalog
│   │                            #   按需建视图 / session() 复用连接 / 去重
│   ├── quality.py                # 行情 / 复权 / Universe / PIT 四层校验
│   ├── adj_factor.py             # 复权计算引擎
│   ├── universe.py               # 交易日历 + Universe 引擎 + PIT 股票池查询
│   ├── financial_pit.py          # PIT 财务物化 + 回测安全查询
│   ├── coverage_ledger.py        # 持久台账 / 看板 / 源健康度 / 自动补数
│   ├── backtest.py               # 回测引擎 / 模拟盘 / 策略 / 绩效 / Walk-Forward
│   ├── scheduler.py              # 交易日门禁 / 任务编排 / 告警 / 调度看板
│   ├── paper.py                  # 模拟盘增量账户 / 合规闸门 / QMT-PTrade 存根
│   └── sources/cninfo.py         # 巨潮 XBRL 解析 / 公告客户端 / 离线回放 / manifest
│   ├── pipeline.py               # 行情编排
│   ├── cli.py                    # 32 个命令
│   ├── mcp_server.py             # 只读 MCP stdio server（21 个工具）
│   └── sources/                  # 行情 / 除权 / Universe / 财务四类源契约
├── examples/cninfo_sample/       # 自造教学 XBRL（非巨潮真实文件）
└── scripts/demo.py               # 一键演示（九个可执行证明 + HTML 看板）
```

## 跑起来（不需要网络、不需要 AKShare）

```bash
cd finpipe
pip install -e .                        # pyarrow / duckdb / polars / pyyaml
python -m finpipe init

SYMS=600519.SH,000001.SZ,300750.SZ,688981.SH,600001.SH,000002.SZ

# 1) 行情
python -m finpipe run --demo --symbols $SYMS --start 2024-01-02 --end 2024-01-31
# 2) 复权
python -m finpipe adj --symbols $SYMS --start 2024-01-02 --end 2024-01-31
python -m finpipe prices --symbol 600519.SH --start 2024-01-02 --end 2024-01-10
# 3) 交易日历 + Historical Universe
python -m finpipe universe --start 2024-01-02 --end 2024-01-31
python -m finpipe active --as-of 2024-01-10 --audit
# 4) PIT 财务
python -m finpipe pit --end 2025-12-31
python -m finpipe financial --symbol 600519.SH --as-of 2024-06-30 \
  --item net_profit --period 2023Q4 --show-naive
# 5) 覆盖度台账 + 看板
python -m finpipe coverage --start 2024-01-02 --end 2024-01-31
python -m finpipe dashboard --show-gaps --html data/dashboard.html
python -m finpipe gaps --auto-gaps
# 6) 回测引擎
python -m finpipe backtest --strategy momentum_topn --lookback 5 --top-n 3
python -m finpipe walkforward --strategy momentum_topn --train-days 5 --test-days 3
python -m finpipe btreport --compare
# 7) 按交易日调度告警（系统 cron 调这一句即可）
python -m finpipe schedule --date 2024-01-31
python -m finpipe schedule-status --days 10 --summary
python -m finpipe schedule-alerts --level CRITICAL
# 8) 模拟盘增量账户 + 实盘合规闸门（**永远不下单**）
python -m finpipe paper-run --date 2024-01-31 --reconcile
python -m finpipe paper-status
python -m finpipe paper-trades --kind orders
python -m finpipe live-check
# 9) 巨潮真实源（离线回放，联网下载默认关闭）
python -m finpipe cninfo-ingest --sample
python -m finpipe pit --source cninfo_xbrl --end 2025-12-31
# 10) 一键演示（全部跑通 + 九个证明）
python scripts/demo.py
```

> 💡 推荐 cron：`0 18 * * 1-5 cd /path/to/finpipe && python -m finpipe schedule`，模拟盘另起一句 `python -m finpipe paper-run --date $(date +%F)`（保证单实例）。`1-5` 只是粗筛，**法定假日由 tick 内部的真实日历门禁拦截**；非交易日会落一行看板说明「为什么没跑」。

> ⚠️ `pit --end` 是**物化基准日**；`coverage --start/--end` 是**盘点区间**；`backtest --start/--end` 是**回测区间**；`schedule --date` 是**调度交易日**；`paper-run --date` 是**账户推进到的交易日**。五者互不影响。

接真实源：

```bash
pip install -e ".[sources]"
python -m finpipe run --source akshare --symbols 600519.SH --start 2024-01-02 --end 2024-12-31
python -m finpipe adj --action-source akshare_ratio --symbols 600519.SH --start 2024-01-02 --end 2024-12-31
```

> ⚠️ **幂等**：`run` / `adj` / `universe` 清空各自 `dt` 分区后重写；`pit` / `coverage` 清空自己那几张表的**全部**分区；回测按 `run_id` 共存；调度按 `(trade_date, task_name)` 覆盖。Catalog 视图按主键去重兜底。
> 干净重跑：`rm -rf data && python -m finpipe init`。

## 关键接口契约

```python
class Source(Protocol):
    name: str
    def fetch_daily(self, symbol: str, start: str, end: str) -> RawBatch: ...

class ActionSource(Protocol):
    name: str
    def fetch_actions(self, symbol: str, start: str, end: str) -> list[CorporateAction]: ...

class UniverseSource(Protocol):
    name: str
    def fetch_instruments(self) -> list[InstrumentRecord]: ...
    def fetch_events(self) -> list[LifecycleEvent]: ...
    def fetch_constituents(self) -> list[IndexConstituent]: ...

class FinancialSource(Protocol):
    name: str
    def fetch_disclosures(self) -> list[Disclosure]: ...

class Strategy(Protocol):
    name: str
    def targets(self, ctx: StrategyContext): ...

class ScheduledTask(Protocol):
    name: str
    kind: str
    def run(self, ctx: TaskContext) -> TaskOutcome: ...

class LiveBroker(Protocol):
    name: str
    def query_balance(self) -> dict: ...
    def query_positions(self) -> list[dict]: ...
    def place_orders(self, orders: list[dict]) -> list[dict]: ...
```

五条源/策略/任务各自独立，其余层不动。`LiveBroker` 只有存根实现，**下单能力不存在**。巨潮 PDF/XBRL 接入步骤见 `finpipe/sources/financial_sources.py` 与专项指南。

## 实现状态

✅ **v0.1**：四层目录、append-only raw、Parquet(zstd) 分片、DuckDB catalog、别名归一、OHLC + 跨源 + 覆盖率校验、manifest、CLI、只读 MCP。

✅ **v0.2**：除权事件双来源、累积因子引擎、三组 OHLC 并列、6 条复权校验、回测安全接口物理隔离、MCP 参数化查询、派生层幂等。

✅ **v0.3**：真实交易日历（2024 年 242 个交易日）、五张 Universe 表、PIT 股票池查询、双路径一致性审计、Universe 质量校验、覆盖率按生命周期裁剪。审核修掉 5 个边界缺陷（§9.4）。

✅ **v0.4**：财报披露版本化、`disclose_date <= as_of` 硬约束、`pit_ratio()` 安全派生指标、7 条 PIT 校验、巨潮接入存根与指南。审核修掉 3 个问题（§9.5、ADR-016/017/018）。

✅ **v0.5**：三张台账/看板表、五类数据各自的期望集合、红黄绿灯、源健康度、`--auto-gaps`、零依赖 HTML 看板。审核修掉 3 个问题（§9.6、ADR-019/020/021）。

✅ **v0.6**：`BacktestDataFeed`（列白名单 + `as_of` 硬约束）、三个内置策略、`SimulatedBroker`、8 条回测校验、四张回测表、绩效分析、Walk-Forward。实现与审核修掉 8 个问题（§9.7、ADR-022/023/024）。

✅ **v0.7**：`TradingDayGate`（真实日历门禁）、`Scheduler.tick()` 一次性调度、`AlertManager`（告警永远落盘 / 冷却 / 升级）、三张调度表、11 条调度校验、4 个新 CLI 命令、3 个新 MCP 工具、第七个可执行证明。单次 tick 从 68 秒优化到 **25 秒**（ADR-025）。

✅ **v0.7 审核**：实现与审核中修掉 11 个问题（元旦被当交易日、ERROR 告警只亮黄灯、任务失败 CLI 仍 exit 0、非交易日没落看板、零告警误报失败等），边界场景全链路复验零回归。详见白皮书 §9.8 与 ADR-025/026/027。

✅ **v0.8**：`PaperRunner` 增量账户、四张模拟盘表、`ComplianceGate` 六道合规闸门、`LiveBroker` 契约与 QMT/PTrade 存根、10 条模拟盘质量规则、4 个新 CLI、3 个新 MCP 工具、当时的第八个可执行证明。**模拟盘与回测 22 天逐日对账 `max_abs_diff=0.0`**。

✅ **v0.8 审核**：实现与审核中修掉 9 个问题（事后权重误判风控、peak 未累计、停跑后挂单永久卡住、`_seq` 主键错乱、`--reset` 误删其他账户等），边界场景全链路复验零回归。详见白皮书 §9.9 与 ADR-028/029/030/031。

✅ **v0.9（本次落地）**：`sources/cninfo.py` 真实源（XBRL/iXBRL 解析、科目别名表、披露日 UTC+8 锚定、离线回放、manifest 哈希、8 条专项校验）、3 个新 CLI、第九个可执行证明。**`pit --source cninfo_xbrl` 让 PITComputer 一行未改动就吃上结构化财报**；证明 I 的 747/735/730 三版与合成源一致，但来自 XBRL 解析而非手写 YAML。

✅ **v0.9 审核**：修掉 5 个问题（回放目录叠成 `data/data/...`、`copy2` 权限报错、未映射元素静默丢失、manifest 期望版本兜底、沙盒依赖缺失），证明 I 等价链路端到端复验 ERROR 0、边界场景全部通过。详见《巨潮真实财务源.md》§7 与 ADR-032/033/034。

🟡 **代码已通但默认关闭**：`cninfo-fetch` 联网下载（需 `fetch.enabled` + `FINPIPE_CNINFO_FETCH=1` + 自行确认站点 ToS）；沙盒无资质未做真实联网实测。

📐 **未提供**：PDF 版面科目抽取（Docling）、通用分类标准全量元素映射、会计语义校验。

🟡 **契约已定义、存根**：`cninfo_xbrl` 真实财务源；`baostock` / `tushare` 适配器；Universe 真实数据源；webhook 告警通道（默认不发网络请求）；`paper_tick` 调度任务（代码已打通，默认 `enabled: false`）。

📐 **不提供、且属项目红线**：QMT / PTrade 真实下单能力、实盘只读余额/持仓。`place_orders()` 永远抛 `LiveTradingDisabled`。落地顺序见白皮书 §6.7。

v0.10 待补（按优先级）：

- [ ] PDF 版面科目抽取（Docling）+ 通用分类标准全量元素映射 + 真实站点联网实测与 ToS 报告
- [ ] 巨潮 / 交易所公告级 Universe 数据源
- [ ] 把 `run` / `adj` / `universe` / `pit` 纳入调度 DAG，实现真正的端到端自动刷新
- [ ] 告警 ack / 清理 / 企业微信与钉钉通道 + 官方 MCP SDK
- [ ] 交易日历扩展到更多年份 + 跨分区增量恢复
- [ ] 模拟盘增强：涨跌停 / 停牌 / 整手 / 分红税 / 实盘滑点模型 / 账户分区归档
- [ ] 各源 ToS 合规检查报告
- [ ] （仅在取得实名资质、券商审核与资金安全评估后）才讨论实盘只读接口

## 红线

- 不实盘下单（QMT/PTrade 需资质）；本版本 `place_orders()` 恒定拒绝
- 不二次分发 Tushare/Wind 授权数据，只做用户自带 token 的本地缓存
- 不提供荐股输出；本项目仅供研究，不构成投资建议
- 不把客户敏感数据上传公有云大模型
