# finpipe API 参考

> 对应版本：v0.9（2026-12-05）
> 本文只描述**仓库中真实存在、可调用**的接口。第 8 章单独列出规划接口并明确标注「未实现」，请勿照抄执行。
> v0.9 新增：`cninfo-ingest` / `cninfo-fetch` / `cninfo-status` 命令、`sources/cninfo.py` 巨潮 XBRL 真实源、科目别名表、离线回放与 manifest。**§15 是 v0.9 增量权威口径**；专项文档见《巨潮真实财务源.md》。完整 `demo.py` 九段串联本次未在沙盒重跑到底，新增证明 I 已单独复验。
> ⚠️ 实盘下单能力不存在：`place_orders()` 恒定抛异常，§14 里所有实盘接口都是契约 / 闸门 / 存根。
> 本文 §2–§14 主体写于 v0.3–v0.8，其中 29 命令 / 21 工具 / 24 视图等旧数字一律以 §15 为准。

---

## 1. 安装与环境

```bash
cd finpipe
pip install -e .                 # 核心：pyarrow / duckdb / polars / pyyaml
pip install -e ".[sources]"      # 可选：akshare / baostock / tushare
pip install -e ".[mcp]"          # 可选：官方 MCP SDK（当前骨架不依赖）
pip install -e ".[dev]"          # 可选：pytest
```

要求 Python ≥ 3.10。

### 环境变量

| 变量 | 默认值 | 作用 |
|---|---|---|
| `FINPIPE_HOME` | `<项目根>/data` | 数据根目录，可指向 NAS / 移动硬盘 |
| `TUSHARE_TOKEN` | 无 | `tushare` 源使用，用户自带，代码不内置 |

### 两种调用方式

```bash
python -m finpipe <命令>     # 模块方式，免安装
finpipe <命令>              # 安装后的 entry point
```

---

## 2. CLI 参考

全局：`finpipe [-h] {init,run,adj,prices,universe,active,index,delisted,calendar,pit,financial,coverage,gaps,dashboard,backtest,walkforward,btreport,schedule,schedule-status,schedule-alerts,schedule-start,paper-run,paper-status,paper-trades,live-check,check,query,backfill,mcp} ...`（32 个命令，v0.9 新增 3 个巨潮源命令，见 §15）

### 2.1 `init` — 初始化目录

```bash
python -m finpipe init
```

创建 `raw/ bronze/ silver/ gold/ meta/` 五层目录，并在 `meta/config_snapshot.json` 写入当前数据根目录与 `sources.yaml` 快照。

输出：
```
✓ 目录已就绪: /path/to/finpipe/data
  raw/ bronze/ silver/ gold/ meta/
```

### 2.2 `run` — 跑一次日线管道

```bash
python -m finpipe run [选项]
```

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--source` | `demo` | 数据源名，见 §5.1 |
| `--demo` | 关 | 等价 `--source demo`（无需网络） |
| `--backup` | 无 | 备源名，用于跨源收盘价校验 |
| `--symbols` | `600519.SH,000001.SZ` | 逗号分隔股票代码 |
| `--start` | `2024-01-02` | 起始日 `YYYY-MM-DD` |
| `--end` | `2024-01-31` | 结束日 `YYYY-MM-DD` |

示例：

```bash
python -m finpipe run --demo --symbols 600519.SH,000001.SZ \
  --start 2024-01-02 --end 2024-01-31
python -m finpipe run --source akshare --symbols 600519.SH \
  --start 2024-01-02 --end 2024-12-31
```

输出包含 `run_id`、L0/L1 文件数、manifest 路径与质量报告：

```
✓ run 20261204T134331Z | demo | 124 行（6 只票，其中 600001.SH 退市后仅 14 行）
  L0 raw   : 6 个文件
  L1 bronze: 1 个文件
  manifest : .../data/meta/runs/20261204T134331Z.json
校验 124 行 | ERROR 0 | WARN 0
覆盖率:
  [OK] 6 只票均 100.0%（退市股按生命周期裁剪期望区间，不误报缺失）
```

> ⚠️ **幂等**：`run` / `adj` / `universe` 都会清空各自 `dt` 分区后重写；`Catalog` 视图还会按业务主键去重（见 §4），因此即使跨不同 `--end` 分区出现重叠区间，`query` 与 MCP 也不会看到重复行。**L0 raw 仍 append-only**：实测连跑两次 `run`，raw 累积 12 个文件，bronze 视图仍 124 行。干净重跑：`rm -rf data && python -m finpipe init`。

### 2.3 `adj` — 计算复权因子（v0.2）

```bash
python -m finpipe adj [选项]
```

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--action-source` | `demo_actions` | 除权事件源：`demo_actions` / `akshare_ratio` |
| `--symbols` | `600519.SH,000001.SZ` | 逗号分隔股票代码 |
| `--start` | `2024-01-02` | 起始日 |
| `--end` | `2024-01-31` | 结束日（同时作为派生层 `dt` 分区） |

流程：读 `bronze_daily`（去重）→ 取除权事件 → 算累积因子 F → 写 `silver_adj_factor` 与 `gold_adj_price` → 跑 6 条复权质量校验。**写入前会清空这两个数据集的 `dt={end}` 分区**，因此重复执行幂等。

```bash
python -m finpipe adj --symbols 600519.SH,000001.SZ --start 2024-01-02 --end 2024-01-31

# 真实源：从 AKShare 未复权/后复权价反推因子
python -m finpipe adj --action-source akshare_ratio --symbols 600519.SH \
  --start 2024-01-02 --end 2024-12-31
```

输出：

```
✓ 复权完成 | 源=demo_actions | 2024-01-02 ~ 2024-01-31
  L2 silver_adj_factor / L3 gold_adj_price 已写入
  600519.SH     22 日 | 除权 2 次 | F(latest)=1.324703
    校验 22 行 | ERROR 0 | WARN 0
合计 ERROR 0 | 策略请用 backtest_safe_prices()（仅返回 *_bwd）
```

存在 ERROR 时退出码为 `1`。计算期的非致命提示（区间外事件、无效 `r`、`prev_close` 近似）以 `[WARN]` 附在每只票下，不计入 `report.errors`。

### 2.4 `prices` — 回测安全价格（v0.2）

```bash
python -m finpipe prices --symbol 600519.SH --start 2024-01-02 --end 2024-01-10
```

调用 `backtest_safe_prices()`，用于验证接口**物理上拿不到前复权列**：

```
✓ 600519.SH | 7 行 | 返回列: symbol, trade_date, open_bwd, high_bwd, low_bwd,
                              close_bwd, volume, amount, cum_factor
  含前复权列: False
```

### 2.5 `universe` — 物化交易日历 + Historical Universe（v0.3）

```bash
python -m finpipe universe [选项]
```

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--source` | `demo_universe` | Universe 数据源名 |
| `--start` | `2024-01-02` | 起始日 |
| `--end` | `2024-01-31` | 结束日（派生层 `dt` 分区） |

流程：`TradeCalendar` 生成日历 → `UniverseSource` 取三组数据 → 物化五张 `silver_*` 表 → `check_universe()` 7 条校验（含快照/事件双路径逐交易日比对）。写入前清空这五张表的 `dt={end}` 分区，**重复执行幂等**；复权层的表不受影响。

```
✓ Universe 物化完成 | 源=demo_universe | 2024-01-02 ~ 2024-01-31
  交易日 22 天 | 标的 6 只 (退市 1) | 事件 8 条 | 成分 5 条 | 快照 132 行
  校验 132 行 | ERROR 0 | WARN 0
```

`calendar_fallback` 等非致命提示以 `[WARN]` 附在末尾；存在 ERROR 时退出码为 `1`。

### 2.6 `active` — 查询任意日期的有效股票池（v0.3）

```bash
python -m finpipe active --as-of 2024-01-10 --audit
```

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--as-of` | 必填 | 查询日 `YYYY-MM-DD`，自动规整到 ≤ 该日的最近交易日 |
| `--include-st` | 关 | 是否包含 ST 股 |
| `--min-listing-days` | `0` | 最小上市天数（过滤次新股） |
| `--index-code` | 无 | 限定为某指数成分（走 `get_backtest_universe`） |
| `--audit` | 关 | 对比「快照路径」与「事件推导路径」的全量在市池 |

输出每只票一行 JSON（含 `listing_days`）。`--audit` 额外打印 `一致=True/False` 及差集。

### 2.7 `index` — 查询任意日期的指数成分（v0.3）

```bash
python -m finpipe index --index-code 000300.SH --as-of 2024-01-10 --with-weight
```

区间式查询：`effective_date <= as_of AND (expiry_date IS NULL OR expiry_date > as_of)`。`--with-weight` 时额外返回 `weight`。

### 2.8 `delisted` — 查询退市股（v0.3）

```bash
python -m finpipe delisted [--start 2020-01-01] [--end 2025-12-31]
```

返回 `symbol / name / list_date / delist_date / days_listed / delist_reason`。退市股**永久保留在库**，只是不进有效股票池。

### 2.9 `calendar` — 查询真实交易日历（v0.3）

```bash
python -m finpipe calendar --start 2024-01-01 --end 2024-12-31 --show-holidays
```

直接基于 `configs/trade_calendar.yaml` 计算，**不受 universe 物化区间限制**；回测查询（`UniverseQuery.trading_days`）则走落盘的 `silver_trade_calendar`。`--show-holidays` 列出节假日休市日。配置未覆盖的年份会打印 `[WARN] calendar_fallback`。

```
✓ 2024-01-01 ~ 2024-12-31 交易日: 242 天
  节假日休市 2024-02-09  春节(除夕)
  ...
  共 20 个节假日休市日（另有周末）
```

### 2.10 `check` — 质量校验报告

```bash
python -m finpipe check
```

读回全部 bronze（已去重）重跑行情校验，覆盖率按真实交易日历 × 标的生命周期区间计算，不重新拉数据。复权/Universe 层的校验由 `adj` / `universe` 命令自动执行，不在这里。

### 2.11 `query` — DuckDB SQL 查询

```bash
python -m finpipe query "SQL"
```

先打印可用视图，再输出查询结果（每条一行 JSON，最多 50 行，超出提示总数）。

```bash
python -m finpipe query "select symbol, count(*) n from bronze_daily group by 1 order by 1"
python -m finpipe query "select symbol, ex_date, single_factor, cum_factor from silver_adj_factor"
python -m finpipe query "select * from gold_adj_price limit 3"
python -m finpipe query "select * from silver_universe_daily where trade_date = DATE '2024-01-10'"
python -m finpipe query "select * from silver_index_constituents"
```

> 视图名即 `schema.py` 中 `SCHEMAS` 的 key。v0.3 有 8 个视图，v0.4 新增 2 个共 10 个（见 §10.3）：`bronze_daily` / `silver_adj_factor` / `silver_trade_calendar` / `silver_instruments` / `silver_lifecycle_events` / `silver_universe_daily` / `silver_index_constituents` / `gold_adj_price`（`gold_fin_pit` 无数据，不注册）。DuckDB 会自动附加 Hive 分区列 `dt`，故视图列比 Schema 多一列，属正常现象。

### 2.12 `backfill` — 增量回填（说明性命令）

```bash
python -m finpipe backfill
```

打印当前增量能力说明，不执行写入。已实现：`read_dataset` 去重、`run` / `adj` / `universe` 三处幂等重算。未实现：跨分区断点续传与 coverage ledger 持久化。

### 2.13 `mcp` — 启动只读 MCP stdio server

```bash
python -m finpipe mcp
```

按行读取 stdin 的 JSON-RPC 2.0 消息，逐行输出响应到 stdout。详见 §6。

---

## 3. Python API

### 3.1 `finpipe.config`

```python
from finpipe.config import CFG, Config

CFG.init_dirs()                 # 建五层目录
CFG.root                       # Path，数据根目录
CFG.raw / CFG.bronze / CFG.silver / CFG.gold / CFG.meta
CFG.layer("bronze")            # 按名字取层路径
CFG.load_yaml(CFG.sources_file)  # 读配置 → dict
```

自定义数据目录：

```python
from pathlib import Path
from finpipe.config import Config
cfg = Config(root=Path("/mnt/nas/finpipe"))
```

### 3.2 `finpipe.sources`

```python
from finpipe.sources import REGISTRY, get_source, Source, RawBatch

REGISTRY
# {"demo": DemoSource, "akshare": AkShareSource,
#  "baostock": BaoStockSource, "tushare": TuShareSource}

src = get_source("demo")
batch = src.fetch_daily("600519.SH", "2024-01-02", "2024-01-31")
```

**扩展契约**（新增数据源只需实现这一个方法，然后在 `REGISTRY` 挂一行）：

```python
class Source(Protocol):
    name: str
    def fetch_daily(self, symbol: str, start: str, end: str) -> RawBatch: ...

@dataclass
class RawBatch:
    payload: list[dict]   # 原始响应，原样进 L0，永不修改
    rows: list[dict]      # 待归一的记录，进 L1
    fetched_at: str       # ISO 时间戳
    data_version: str     # 上游版本/日期，用于血缘
    source: str
```

> 单位换算按「源名」在 `normalize.SOURCE_VOLUME_SCALE` 登记：`demo/akshare/tushare = 100`（手→股），`baostock = 1`。新源若用「股」为单位，记得登记为 `1.0`。

### 3.3 `finpipe.normalize`

```python
from finpipe.normalize import normalize_symbol, normalize_rows, build_reverse, SOURCE_VOLUME_SCALE

normalize_symbol("sh600519")   # "600519.SH"
normalize_symbol("000001")     # "000001.SZ"
normalize_symbol("688981")     # "688981.SH"

rows = normalize_rows(batch.rows, source="demo", cfg=CFG)
```

`normalize_rows` 依次完成：字段别名映射 → 代码归一 → 日期转 `date` → 六个价格/量字段转 `float` → 成交量按源换算 → 丢弃 OHLC 任一为空的行。

### 3.4 `finpipe.store`

```python
from finpipe.store import RawStore, ParquetStore, Catalog, read_dataset

raw = RawStore(CFG)
p = raw.append(source="demo", dataset="daily",
               payload=batch.payload,
               fetched_at=batch.fetched_at,
               data_version=batch.data_version,
               run_dt="2024-01-31")

ps = ParquetStore(CFG)
ps.write("bronze", "bronze_daily", rows, run_dt="2024-01-31")
ps.files("bronze", "bronze_daily")     # 按路径排序的 parquet 文件列表
ps.clear_partition("gold", "gold_adj_price", "2024-01-31")  # 派生层幂等重算用

cat = Catalog(CFG)
cat.available()                        # 当前有数据的数据集视图名
cat.query("select count(*) n from bronze_daily")   # → [{"n": 44}]
cat.query_params("select * from gold_adj_price where symbol = ?", ["600519.SH"])
```

`Catalog.query()` 每次开一个内存 DuckDB 连接，把有数据的层注册成视图后执行 SQL，返回 `list[dict]`。`query_params(sql, params)` 同样注册视图但走参数化执行，**用户输入不应拼进 SQL**。`clear_partition()` 只用于可重算的派生层，**L0 raw 禁止调用**。

**视图去重（v0.3）**：注册表会按 `schema.DATASET_KEYS` 中登记的业务主键，用 `QUALIFY ROW_NUMBER() OVER (PARTITION BY ... ORDER BY filename DESC) = 1` 只保留每个主键的最后一份。这解决了「不同 `dt` 分区覆盖同一区间」时 `query` 返回重复行的问题，语义与 `read_dataset()` 的路径排序一致。新增数据集必须登记主键，否则退回不去重的普通视图。

`read_dataset()` 读回全部 part 文件并按 `(symbol, trade_date)` 去重（路径排序后「后写覆盖先写」），正面处理 v0.1 的 append 重复行：

```python
bars = read_dataset(CFG, "bronze", "bronze_daily",
                    symbols=["600519.SH"], start="2024-01-02", end="2024-01-31")
# → list[dict]，trade_date 为 datetime.date 对象
```

### 3.5 `finpipe.quality`

```python
from finpipe.quality import (
    Issue, QualityReport, check_ohlc, check_cross_source,
    coverage_ledger, run_checks, check_adj_baselines, run_adj_checks,
    check_universe,
)

issues = check_ohlc(rows)                       # → list[Issue]
issues = check_cross_source(primary, backup, tol=0.005)

# v0.3：覆盖率可传真实交易日与标的生命周期
cov = coverage_ledger(rows, symbols, start, end,
                      trade_dates=TradeCalendar(CFG).trading_days(start, end),
                      instruments=[{"symbol": "600001.SH",
                                    "list_date": ..., "delist_date": ...}])
rep = run_checks(rows, symbols, start, end, backup=None, tol=0.005,
                 trade_dates=..., instruments=...)
rep.checked_rows / rep.errors / rep.warnings / rep.coverage
print(rep.render())

# 复权层校验（v0.2）
adj_rep = run_adj_checks(gold_rows)
adj_issues = check_adj_baselines(gold_rows)

# Universe 层校验（v0.3）：双路径逐日比对 + 落盘日历核对
uni_rep = check_universe(instruments=inst_rows, events=ev_rows,
                         snapshots=snap_rows, constituents=con_rows,
                         trade_dates=trade_dates, calendar=cal,
                         calendar_rows=cal_rows)
```

`coverage_ledger` 的两个新参数：`trade_dates` 用真实交易日历替换「周一至周五」；`instruments` 按 `list_date / delist_date` 裁剪期望区间，标的在区间内「本就不该有数据」时返回 `1.0` 而非 `0.0`。`check_universe` 的 `calendar_rows` 用于校验**落盘**日历行与配置是否一致（不传则跳过该项）；ST 判定的 tie-break 按 `(event_date, event_id)` 取最后一条，与 SQL 路径一致。

`Issue(level, rule, symbol, detail)`，`level` 为 `"ERROR"` 或 `"WARN"`。行情规则见 §7.2，复权规则见 §7.3，Universe 规则见 §7.4。

### 3.6 `finpipe.pipeline`

```python
from finpipe.pipeline import DailyPipeline, RunResult

pipe = DailyPipeline(CFG, source_name="demo")
r = pipe.run(symbols=["600519.SH", "000001.SZ"],
             start="2024-01-02", end="2024-01-31",
             backup_source=None)

r.run_id / r.rows / r.report / r.raw_files / r.bronze_files / r.manifest
```

`run()` 内部顺序：L0 落盘 → 归一 + 注入血缘 → L1 落盘 → 质量校验 → 写 `meta/runs/{run_id}.json`。

### 3.7 `finpipe.adj_factor`（v0.2）

```python
from finpipe.adj_factor import AdjFactorComputer, AdjResult

computer = AdjFactorComputer(CFG)

# 高层编排：读 bronze → 取事件 → 算 → 幂等落盘
results = computer.run(
    symbols=["600519.SH", "000001.SZ"],
    start="2024-01-02", end="2024-01-31",
    action_source="demo_actions",          # 或 "akshare_ratio"
)
for r in results:
    r.symbol / r.silver_rows / r.gold_rows / r.report / r.notes
    r.n_events / r.cum_latest
    print(r.render())

# 底层计算（不落盘，便于单测 / 自定义事件）
from finpipe.sources.corporate_actions import DemoActionSource
bars = read_dataset(CFG, "bronze", "bronze_daily", ["600519.SH"])
acts = DemoActionSource(CFG).fetch_actions("600519.SH", "2024-01-02", "2024-01-31")
res = computer.compute("600519.SH", bars, acts, source_name="demo_actions")

# 回测唯一安全接口：硬编码只返回 BACKTEST_SAFE_COLUMNS
safe = computer.backtest_safe_prices("600519.SH", "2024-01-02", "2024-01-31")
```

`compute()` 要求 `bars` 按 `trade_date` 升序且已按 `(symbol, trade_date)` 去重（`read_dataset` 已满足）。它会主动忽略 `ex_date` 晚于数据末日的事件并记 `WARN`，防止未来事件污染前复权基准。

`AdjResult.notes` 是计算期非致命提示（`future_event_ignored` / `pre_window_event_ignored` / `prev_close_approx` / `invalid_ratio_skipped` / `bad_cum_latest`），与 `report.errors` 分开统计。

### 3.8 `finpipe.sources.corporate_actions`（v0.2）

```python
from finpipe.sources.corporate_actions import (
    CorporateAction, ActionSource, DemoActionSource, AKShareRatioSource,
    REGISTRY, get_action_source, load_action_config, action_ratio,
)

src = get_action_source("demo_actions", CFG)
acts = src.fetch_actions("600519.SH", "2024-01-02", "2024-01-31")

# 手工构造事件
from datetime import date
a = CorporateAction(symbol="600519.SH", ex_date=date(2024, 1, 15),
                    event_type="cash", cash_div=2.0)
r = action_ratio({"cash_div": 2.0}, prev_close=107.25)   # → 0.981352
```

`CorporateAction` 字段：`symbol` / `ex_date` / `event_type` / `cash_div` / `bonus_ratio` / `right_ratio` / `right_price` / `prev_close` / `single_factor` / `implied` / `source` / `data_version` / `fetched_at`。

- `single_factor` 若给出，引擎跳过公式直接采用（`akshare_ratio` 反推路径用）。
- `prev_close` 若不给出，引擎自动取事件前一交易日的未复权收盘价。
- `implied=True` 表示由复权价反推，非公告级事件。

扩展契约：

```python
class ActionSource(Protocol):
    name: str
    def fetch_actions(self, symbol: str, start: str, end: str) -> list[CorporateAction]: ...
```

### 3.9 `finpipe.universe`（v0.3）

```python
from datetime import date
from finpipe.universe import TradeCalendar, UniverseComputer, UniverseQuery, UniverseResult

# ── 交易日历（直接读配置，不依赖落盘表）──
cal = TradeCalendar(CFG)
cal.is_open(date(2024, 2, 12))                 # False（春节）
cal.holiday_name(date(2024, 2, 12))            # "春节"
cal.trading_days("2024-01-01", "2024-12-31")   # 242 个 date
cal.materialize("2024-01-02", "2024-01-31")   # → list[dict]，含非交易日行
cal.warnings                                   # 配置未覆盖年份的 fallback 提示

# ── 物化（幂等）──
res = UniverseComputer(CFG).run("2024-01-02", "2024-01-31",
                                source_name="demo_universe")
res.trade_dates / res.n_instruments / res.n_events / res.n_constituents
res.n_snapshots / res.n_delisted / res.report / res.notes
print(res.render())

# ── PIT 查询 ──
uq = UniverseQuery(CFG)
uq.trading_days("2024-01-02", "2024-01-31")

# 防幸存者偏差：截至 as_of 的真正在市股票池
pool = uq.get_active_universe(date(2024, 1, 10),
                              include_st=False, min_listing_days=60)

# 独立审计路径：不读快照，从 instruments + events 推导
audit = uq.get_active_universe_from_events(date(2024, 1, 10))

# 防成分前视：区间式历史成分
cons = uq.get_index_constituents("000300.SH", date(2024, 1, 10),
                                 include_weight=True)

uq.get_delisted_stocks(start=date(2020, 1, 1))   # 退市股永久保留
uq.get_st_history(symbol="000002.SZ")
uq.get_lifecycle("600001.SH")                    # basic / events / constituents
uq.get_backtest_universe(date(2024, 1, 10),
                         index_code="000300.SH",
                         include_st=False, min_listing_days=60)
```

所有 `as_of` 参数都会先规整到「≤ as_of 的最近交易日」（查 `silver_trade_calendar`）；若日历未物化，抛带操作提示的 `RuntimeError`。`get_active_universe` 返回 `list[dict]`，含 `listing_days`。

### 3.10 `finpipe.sources.universe_sources`（v0.3）

```python
from finpipe.sources.universe_sources import (
    InstrumentRecord, LifecycleEvent, IndexConstituent, UniverseSource,
    DemoUniverseSource, REGISTRY, get_universe_source,
)

src = get_universe_source("demo_universe", CFG)
src.fetch_instruments()    # → list[InstrumentRecord]
src.fetch_events()         # → list[LifecycleEvent]
src.fetch_constituents()   # → list[IndexConstituent]
```

扩展契约（真实数据源挂进 `REGISTRY` 即可，计算引擎不用改）：

```python
class UniverseSource(Protocol):
    name: str
    def fetch_instruments(self) -> list[InstrumentRecord]: ...
    def fetch_events(self) -> list[LifecycleEvent]: ...
    def fetch_constituents(self) -> list[IndexConstituent]: ...
```

> ⚠️ **不提供「反推源」**：退市股名单无法从行情反推（上游退市后直接返回空，缺失本身不携带退市日期与原因）。必须接公告/交易所名单级数据。

### 3.11 `finpipe.mcp_server`

```python
from finpipe.mcp_server import TOOLS, _handle, main

resp = _handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
main()   # 阻塞读 stdin，逐行输出 JSON-RPC 响应
```

`_handle(msg)` 返回响应 dict 或 `None`（通知类消息无响应），便于单测与脚本内嵌调用。

---

## 4. Schema 字典

所有表在 `finpipe/schema.py` 中以 `pyarrow.Schema` 定义，**列顺序与类型固定**。每张表都自动附加血缘三元组：

| 字段 | 类型 | 说明 |
|---|---|---|
| `source` | string | 数据源名 |
| `data_version` | string | 上游版本/日期 |
| `fetched_at` | string | 拉取时间（ISO） |

### 4.1 `bronze_daily`（L1，✅ 有数据）

| 字段 | 类型 | 说明 |
|---|---|---|
| `symbol` | string | 统一格式 `600519.SH` |
| `trade_date` | date32 | 交易日 |
| `open` / `high` / `low` / `close` | float64 | **未复权**原始价 |
| `volume` | float64 | 成交量（股） |
| `amount` | float64 | 成交额（元） |

### 4.2 `silver_adj_factor`（L2，✅ v0.2 有数据）

每次除权事件一行，保留完整参数以便审计重算：

| 字段 | 类型 | 说明 |
|---|---|---|
| `symbol` | string | |
| `ex_date` | date32 | 除权生效日 |
| `event_type` | string | `cash` / `bonus` / `right` / `mixed` / `ratio_implied` |
| `cash_div` | float64 | 每股现金红利（税前） |
| `bonus_ratio` | float64 | 送转比例（10送3 = 0.3） |
| `right_ratio` / `right_price` | float64 | 配股比例 / 配股价 |
| `prev_close` | float64 | 股权登记日收盘价 |
| `single_factor` | float64 | 本次除权比例 `r`，`F` 在该日乘 `1/r` |
| `cum_factor` | float64 | 应用本事件后的累积因子 `F` |
| `implied` | bool | `true` = 由复权价反推，非公告级事件 |

### 4.3 `silver_trade_calendar`（L2，✅ v0.3 有数据）

区间内**每一天**一行（含非交易日），便于回答「为什么休市」：

| 字段 | 类型 | 说明 |
|---|---|---|
| `trade_date` | date32 | |
| `is_open` | bool | 是否交易日 |
| `holiday_name` | string | 非交易日原因（周末 / 节假日名），交易日为空串 |

### 4.4 `silver_instruments`（L2，✅ v0.3 有数据）

每标的一行，**退市股只标记不删除**：

| 字段 | 类型 | 说明 |
|---|---|---|
| `symbol` | string | |
| `name` / `market` / `industry` | string | 名称 / SH·SZ·BJ / 行业 |
| `list_date` | date32 | 上市日 |
| `delist_date` | date32 (nullable) | 退市日，NULL = 在市 |
| `status` | string | `LISTED` / `ST` / `SUSPENDED` / `DELISTED` |

### 4.5 `silver_lifecycle_events`（L2，✅ v0.3 有数据）

每次状态变更一行，append-only，公告级证据链：

| 字段 | 类型 | 说明 |
|---|---|---|
| `event_id` | string | 唯一 ID（含 symbol / 日期 / 类型 / 序号） |
| `symbol` | string | |
| `event_type` | string | `ipo` / `st` / `star` / `resume` / `delist` / `suspend` |
| `event_date` | date32 | 事件生效日 |
| `event_detail` | string | 说明（退市原因并入此列） |

### 4.6 `silver_universe_daily`（L2，✅ v0.3 有数据）

每交易日 × 每标的一行**全量状态快照**：含退市股但标 `is_delisted=True`，查询路径统一 `WHERE is_delisted = FALSE`。

| 字段 | 类型 | 说明 |
|---|---|---|
| `trade_date` / `symbol` / `name` | date32 / string / string | |
| `status` | string | `LISTED` / `ST` / `DELISTED` |
| `is_st` / `is_delisted` | bool | ST 标记 / 退市标记 |
| `list_date` | date32 | 上市日，用于次新股过滤 |

### 4.7 `silver_index_constituents`（L2，✅ v0.3 有数据）

区间式成分，支持任意日期回溯：

| 字段 | 类型 | 说明 |
|---|---|---|
| `index_code` | string | `000300.SH` / `000905.SH` |
| `symbol` | string | |
| `effective_date` | date32 | 纳入日 |
| `expiry_date` | date32 (nullable) | 剔除日，NULL = 仍在成分内 |
| `weight` | float64 | 权重 |
| `is_current` | bool | `expiry_date IS NULL` 的冗余加速列 |
| `adjust_reason` | string | 定期调整调入/调出等 |

查询语义：`effective_date <= as_of AND (expiry_date IS NULL OR expiry_date > as_of)`。

### 4.8 `gold_fin_pit`（L3，✅ v0.4 有数据）

每次披露 × 每条科目一行，**旧版本永不覆盖**；`is_latest` 仅供反例对照，禁止用于回测。

| 字段 | 类型 | 说明 |
|---|---|---|
| `symbol` | string | |
| `report_period` | string | `2023Q4` / `2024H1` |
| `disclose_date` | date32 | **回测按此字段过滤（唯一锚点）** |
| `statement_type` | string | `annual` / `semi` / `q1` / `q3` |
| `item` | string | 财务科目 |
| `value` | float64 | 数值 |
| `version` | int32 | 该科目第几次披露（1=首版） |
| `restated` | bool | `version > 1` |
| `is_latest` | bool | 以物化基准日为准的最新版，**禁止回测** |

### 4.9 `gold_adj_price`（L3，✅ v0.2 有数据）

每个交易日一行，三组 OHLC 并列，**口径写进列名**：

| 字段组 | 列 | 说明 |
|---|---|---|
| 键 | `symbol` / `trade_date` | |
| 未复权 | `open_raw` / `high_raw` / `low_raw` / `close_raw` | 唯一事实 |
| 前复权 | `open_fwd` / `high_fwd` / `low_fwd` / `close_fwd` | **仅图表展示**，禁止用于信号 |
| 后复权 | `open_bwd` / `high_bwd` / `low_bwd` / `close_bwd` | **收益率与回测唯一基准** |
| 其他 | `volume` / `amount` | 保持原始，不做复权 |
| 审计 | `cum_factor` | 该日累积因子 `F` |

`schema.BACKTEST_SAFE_COLUMNS` 是唯一列白名单：

```python
["symbol", "trade_date", "open_bwd", "high_bwd", "low_bwd",
 "close_bwd", "volume", "amount", "cum_factor"]
```

`backtest_safe_prices()` 与 MCP `get_adj_prices` 都硬编码这组列，**不含任何 `*_fwd`**。

> 新增数据集需遵循 `bronze_* / silver_* / gold_*` 命名前缀——`Catalog._views()` 用 `dataset.split("_")[0]` 推断层目录。

### 4.10 `silver_financial_disclosures`（L2，✅ v0.4 有数据）

字段同 `gold_fin_pit`，但把 `is_latest` 换成 `note`（修正原因，审计用）。定位区别：L2 是**披露事实层**（append-only 语义，公告级证据链），L3 是**回测消费层**。两张表主键相同：`(symbol, report_period, disclose_date, item, version)`。

---

## 5. 配置文件

### 5.1 `configs/sources.yaml`

| 路径 | 说明 |
|---|---|
| `default_source` | 默认源（当前 `demo`） |
| `sources.<name>.enabled` | 开关 |
| `sources.<name>.kind` | `synthetic` / `http_scrape` / `official_free` / `licensed_token` / `pdf_xbrl` |
| `sources.akshare.rate_limit_qps` | 请求频率约束（配置预留，代码未强制执行） |
| `sources.akshare.allow_redistribute` | 合规标记，`false` |
| `sources.tushare.token_env` | `TUSHARE_TOKEN` |
| `quality.cross_source_tolerance` | 跨源偏差阈值，默认 `0.005` |
| `quality.min_coverage_ratio` | 覆盖率阈值 `0.98`（**预留**，代码未据此告警） |

已登记源：`demo`、`akshare`、`baostock`、`tushare`、`cninfo`（巨潮，PDF/XBRL，未启用）。

### 5.2 `configs/field_alias.yaml`

```yaml
canonical: [symbol, trade_date, open, high, low, close, volume, amount]
aliases:
  close: [收盘, 收盘价, close, 最新价, closingPrice]
  ...
```

新增上游字段漂移时**只改这里**。单位换算不在此配置，见 §3.2。

### 5.3 `configs/demo_actions.yaml`（v0.2）

```yaml
events:
  - symbol: 600519.SH
    ex_date: "2024-01-15"
    event_type: cash
    cash_div: 2.0
  - symbol: 600519.SH
    ex_date: "2024-01-25"
    event_type: bonus
    bonus_ratio: 0.3
```

`DemoSource` 与 `DemoActionSource` 共用这份配置：前者在除权日按标准公式让未复权价真实跳价，后者产出 `CorporateAction`。因此复权后价格应恢复连续，可直接验证因子正确性。

字段未填按 0 处理：`cash_div` / `bonus_ratio` / `right_ratio` / `right_price`。`300750.SZ` / `688981.SH` 故意不配事件，用于验证「无除权时 `F=1`，`raw == fwd == bwd`」基线。

`Config.actions_file` 指向此文件；`Config` 还支持 `FINPIPE_HOME` 环境变量改数据根目录。

### 5.4 `configs/trade_calendar.yaml`（v0.3）

```yaml
years:
  2024:
    holidays:
      - {date: "2024-01-01", name: "元旦"}
      - {date: "2024-02-09", name: "春节(除夕)"}
      ...
  2025:
    holidays: [...]
fallback_to_weekdays: true
```

交易日 = 周一至周五且不在 `holidays` 中。A 股周末调休上班日仍休市，因此无需 `make_up_days`。`Config.calendar_file` 指向此文件。

- 实测 2024 年 **242 个交易日**（周一至周五简化为 262，剔除 20 个节假日）。
- 配置未覆盖的年份：退回「周一至周五」并产生 `calendar_fallback` WARN，不静默假装正确。跨年份使用需按同样格式补 `year` 块，**不用改代码**。
- `TradeCalendar` 直接读配置，因此 `finpipe calendar` 可查任意年份，不受 `universe` 物化区间限制；回测查询 `UniverseQuery.trading_days()` 则读落盘的 `silver_trade_calendar`。

### 5.5 `configs/demo_universe.yaml`（v0.3）

```yaml
instruments:  # 含 delist_date 的标的永不删除
  - {symbol: "600001.SH", name: "邯郸钢铁", list_date: "1998-01-22",
     delist_date: "2024-01-20", delist_reason: "吸收合并"}
events:       # ipo / st / star / resume / delist，append-only
  - {symbol: "000002.SZ", event_date: "2024-01-10", event_type: "st", detail: "风险警示"}
index_constituents:  # 区间式，expiry_date 为空表示仍在成分内
  - {index_code: "000300.SH", symbol: "600001.SH",
     effective_date: "2024-01-02", expiry_date: "2024-01-22", weight: 0.20}
```

三组数据分别由 `DemoSource`（退市日后停止生成行情）、`DemoUniverseSource` 消费。刻意设计了 3 个可观测陷阱：退市股 `600001.SH`、ST 股 `000002.SZ`、`2024-01-22` 的指数成分调整。`Config.universe_file` 指向此文件。

### 5.6 `configs/demo_financial.yaml`（v0.4）

```yaml
expected_versions:            # 质量校验用：旧版本被覆盖会被抓到
  "600519.SH|2023Q4|net_profit": 3
disclosures:                   # 每次披露 × 每条科目一行
  - {symbol: "600519.SH", report_period: "2023Q4",
     disclose_date: "2024-04-15", statement_type: "annual",
     item: "net_profit", value: 747.0, note: "2023年报首版"}
```

`disclose_date` 必须取公告实际披露日，不是报告期结束日。`Config.financial_file` 指向此文件；接真实源后 `expected_versions` 应改为从公告清单动态生成。

---

## 6. MCP 协议

启动：`python -m finpipe mcp`（stdio，一行一个 JSON 对象）

### 6.1 `initialize`

```json
→ {"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
← {"jsonrpc":"2.0","id":1,"result":{
     "protocolVersion":"2024-11-05",
     "capabilities":{"tools":{}},
     "serverInfo":{"name":"finpipe","version":"0.9.0"}}}
```

`notifications/initialized` 不返回响应。

### 6.2 `tools/list`

返回 **21 个工具**（v0.8 新增最后三个）：

| 工具 | 参数 | 说明 |
|---|---|---|
| `list_datasets` | 无 | 列出当前可用数据集视图 |
| `query_dataset` | `sql`（必填） | 只读 SELECT 查询 |
| `get_adj_prices` | `symbol` / `start` / `end`（必填） | 后复权价格，**只返回 `*_bwd` 列** |
| `list_adj_factors` | `symbol`（可选） | 列出除权事件与累积因子（审计） |
| `get_active_universe` | `as_of`（必填）、`include_st`、`min_listing_days`、`index_code` | 截至当日真正在市的股票池 |
| `get_index_constituents` | `index_code` / `as_of`（必填）、`with_weight` | 历史指数成分（区间式回溯） |
| `get_delisted_stocks` | `start` / `end`（可选） | 退市股列表（含退市原因） |
| `query_pit_financial` | `symbol` / `as_of`（必填）、`item` / `report_period` | PIT 财务查询，`disclose_date <= as_of` 硬约束 |
| `list_financial_disclosures` | `symbol` / `report_period`（可选） | 列出所有披露版本（审计，禁止回测） |
| `get_coverage_dashboard` | `scope`（可选） | 覆盖度红黄绿灯看板（只读） |
| `list_coverage_gaps` | `data_type` / `symbol` / `status` / `limit` | 缺口明细（只读） |
| `get_source_health` | 无 | 数据源健康度（只读） |
| `list_backtest_runs` | `strategy` / `limit`（可选） | 已落盘回测绩效（只读） |
| `get_backtest_equity` | `run_id`（必填） | 每日净值曲线（只读） |
| `get_backtest_trades` | `run_id`（必填），`kind=orders|fills` | 订单 / 成交明细（只读） |
| `get_schedule_status` | `date` / `days`（可选） | 调度红黄绿灯看板（只读，不触发 tick） |
| `list_schedule_alerts` | `level` / `rule` / `limit`（可选） | 告警事件（只读，含升级与通知抑制标记） |
| `list_schedule_runs` | `date` / `task` / `limit`（可选） | 任务运行台账（只读） |
| `get_paper_status` | `account`（可选） | 模拟盘账户状态（只读，不推进账户） |
| `list_paper_positions` | `account` / `date` / `limit`（可选） | 最新持仓快照（只读） |
| `list_paper_trades` | `account` / `kind` / `limit`（可选） | 订单 / 成交明细（只读） |

### 6.3 `tools/call`

```json
→ {"jsonrpc":"2.0","id":3,"method":"tools/call",
   "params":{"name":"query_dataset",
             "arguments":{"sql":"select count(*) as n from bronze_daily"}}}
← {"jsonrpc":"2.0","id":3,"result":{
     "content":[{"type":"text","text":"{\"rows\": [{\"n\": 124}]}"}],
     "isError":false}}

→ {"jsonrpc":"2.0","id":4,"method":"tools/call",
   "params":{"name":"get_adj_prices",
             "arguments":{"symbol":"600519.SH","start":"2024-01-15","end":"2024-01-17"}}}
← 返回列固定为 symbol, trade_date, open_bwd, high_bwd, low_bwd,
     close_bwd, volume, amount, cum_factor，不含任何 *_fwd。

→ {"jsonrpc":"2.0","id":5,"method":"tools/call",
   "params":{"name":"get_active_universe",
             "arguments":{"as_of":"2024-01-10","include_st":true}}}
← {"as_of": "2024-01-10", "count": 6, "rows": [...]}
```

`as_of` 会先规整到「≤ 该日的最近交易日」；若日历未物化，返回 `isError: true` 并带可执行的命令提示（不再是 traceback）。

### 6.4 安全规则

**只读闸门**（仅 `query_dataset`）：SQL 必须同时满足

1. `strip().lower().startswith("select")`
2. 不命中正则 `\b(insert|update|delete|drop|create|alter|copy|attach|detach|pragma)\b`（忽略大小写）

违反时返回 `isError: true`：

```json
→ {"name":"query_dataset","arguments":{"sql":"DROP TABLE bronze_daily"}}
← {"result":{"content":[{"type":"text","text":"只允许只读 SELECT，且不得包含写操作关键字"}],
             "isError":true}}
```

**参数化 + 列白名单**（其余 20 个工具，含 PIT 两个、覆盖度三个、回测三个、调度三个与模拟盘三个）：用户输入通过 `Catalog.query_params()` 绑定，不拼进 SQL。`get_adj_prices` 复用 `backtest_safe_prices()`，只暴露 `BACKTEST_SAFE_COLUMNS`；Universe 三个工具复用 `UniverseQuery`，查询前先核对所需视图是否存在。

单次查询最多返回 **200 行**。

### 6.5 客户端配置示例

```json
{
  "mcpServers": {
    "finpipe": {
      "command": "python",
      "args": ["-m", "finpipe", "mcp"],
      "env": { "FINPIPE_HOME": "/path/to/finpipe/data" }
    }
  }
}
```

> 生产环境建议替换为官方 `mcp` SDK（`pip install -e ".[mcp]"`），当前实现是零依赖骨架，仅支持工具调用。

---

## 7. 数据目录与命名

```
${FINPIPE_HOME}/
├── raw/source={source}/dataset={dataset}/dt={run_dt}/
│   └── part-{UTC时间戳}-{uuid8}.jsonl.gz        # 唯一不可变层，append-only
├── bronze/bronze_daily/dt={run_dt}/
│   └── part-*.parquet                          # zstd level 3，run 幂等重写
├── silver/
│   ├── silver_adj_factor/dt={run_dt}/          # adj 写入：每次除权一行
│   ├── silver_trade_calendar/dt={run_dt}/      # ┐
│   ├── silver_instruments/dt={run_dt}/         # │
│   ├── silver_lifecycle_events/dt={run_dt}/    # ├ universe 写入（五张表）
│   ├── silver_universe_daily/dt={run_dt}/      # │
│   └── silver_index_constituents/dt={run_dt}/  # ┘
├── gold/
│   ├── gold_adj_price/dt={run_dt}/             # adj 写入：每交易日一行
│   └── gold_fin_pit/                           # 仅 Schema，暂无数据
└── meta/
    ├── config_snapshot.json                    # init 时写入
    └── runs/{run_id}.json                      # 每次 run 写入
```

`run_id` 格式：`YYYYMMDDTHHMMSSZ`（UTC）。`run_dt` 取本次 `--end`。`run` / `adj` / `universe` 各自清空自己的 `dt` 分区，互不干扰；`Catalog` 视图再按主键去重兜住跨分区重叠。

### 7.1 manifest 字段

```json
{
  "run_id": "20261204T134331Z",
  "source": "demo",
  "backup_source": null,
  "symbols": ["600519.SH", "000001.SZ", "300750.SZ",
              "688981.SH", "600001.SH", "000002.SZ"],
  "range": ["2024-01-02", "2024-01-31"],
  "rows": 124,
  "errors": 0,
  "warnings": 0,
  "coverage": {"600001.SH": 1.0, "...": 1.0},
  "raw_files": ["...jsonl.gz"],
  "bronze_files": ["...parquet"]
}
```

### 7.2 质量规则速查

| rule | level | 触发 |
|---|---|---|
| `negative` | ERROR | 价格或成交量为负 |
| `ohlc_logic` | ERROR | high/low 与 open/close 矛盾 |
| `high_lt_low` | ERROR | `high < low` |
| `cross_source_missing` | WARN | 备源缺该日 |
| `cross_source_diff` | WARN | 偏差 > 0.5% |

### 7.3 复权质量规则速查（v0.2）

由 `check_adj_baselines()` / `run_adj_checks()` 执行，`adj` 命令自动调用：

| rule | level | 触发 |
|---|---|---|
| `adj_bwd_first_baseline` | ERROR | 首日 `close_bwd` 未锚定 `close_raw` |
| `adj_fwd_last_baseline` | ERROR | 末日 `close_fwd` 未锚定 `close_raw` |
| `adj_bwd_identity` | ERROR | `close_bwd ≠ close_raw × F` |
| `adj_fwd_identity` | ERROR | `close_fwd ≠ close_raw × F / F(latest)` |
| `adj_ohlc_logic` | ERROR | 复权后 OHLC 自相矛盾 |
| `adj_factor_negative` / `adj_factor_decreasing` | ERROR | 累积因子为负或回退 |

计算期的非致命提示在 `AdjResult.notes`：`future_event_ignored` / `pre_window_event_ignored` / `prev_close_approx` / `invalid_ratio_skipped` / `bad_cum_latest`。

### 7.4 Universe 质量规则速查（v0.3）

由 `check_universe()` 执行，`universe` 命令自动调用：

| rule | level | 触发 |
|---|---|---|
| `instrument_dates` | ERROR | 上市日晚于退市日 |
| `calendar_invalid_open` | ERROR | 落盘日历行的 `is_open` 与配置不符 |
| `calendar_missing_reason` | WARN | 休市日未记录原因 |
| `calendar_missing_day` | ERROR | 落盘日历缺少交易日 |
| `snapshot_missing_day` | ERROR | 某交易日缺少全量快照 |
| `snapshot_event_mismatch` | ERROR | 快照在市集合 ≠ 事件推导集合 |
| `snapshot_st_mismatch` | ERROR | 快照 ST 集合 ≠ 事件推导集合 |
| `delisted_after_date` | ERROR | 退市日后仍标记在市 |
| `before_list_date` | ERROR | 上市日前就出现在快照 |
| `index_interval_overlap` | ERROR | 同一 `(index, symbol)` 成分区间重叠 |
| `index_multi_current` | ERROR | 同一成分有多条 `is_current=TRUE` |

`calendar_fallback` 等非致命提示在 `UniverseResult.notes`。ST 判定的 tie-break 统一为按 `(event_date, event_id)` 取最后一条，三条路径（快照生成 / 校验推导 / SQL 审计）结果必然一致。

### 7.5 PIT 财务质量规则速查（v0.4）

由 `check_pit()` 执行，`pit` 命令自动调用：

| rule | level | 触发 |
|---|---|---|
| `pit_duplicate_version` | ERROR | 同版本重复 |
| `pit_disclose_before_period_end` | ERROR | 披露日早于报告期结束日 |
| `pit_future_disclosure` | ERROR | 披露日晚于物化基准日 |
| `pit_value_null` | ERROR | 数值为空 |
| `pit_version_gap` | ERROR | 版本号不连续 |
| `pit_restatement_flag` | ERROR | `restated` 与版本序号不符 |
| `pit_restatement_lost` | ERROR | 版本数少于期望（疑似被 UPDATE 覆盖） |

---

## 8. 规划接口（📐 未实现，勿调用）

以下命令/类在架构设计中出现，但**当前仓库里不存在**，执行会报 `command not found` 或 `ImportError`：

| 规划项 | 说明 |
|---|---|
| 调度 DAG（把 `run`/`adj`/`universe`/`pit` 纳入） | 派生层调度 v0.7 已实现；上游拉数编排仍待补（见 §13） |
| QMT / PTrade 真实下单与只读余额/持仓 | **项目红线**，`place_orders()` 恒定拒绝；闸门与存根见 §14 |
| `finpipe optimize` | 参数优化命令（回测主命令 v0.6 已实现，见 §12） |
| `finpipe broker *` / QMT / PTrade | 实盘执行层（`SimulatedBroker` 已实现，见 §12） |
| `BaseBroker` 实盘实现（QMT / PTrade） | Python 模块（`SimulatedBroker` 已实现，见 §12） |
| `generate_report` | MCP 扩展工具（已实现的是覆盖度、回测、调度与模拟盘共十二个只读工具，见 §11 / §12 / §13 / §14） |
| `gold_adj_daily` / `gold_financial_pit` | DuckDB 视图（已实现的是 `gold_fin_pit`） |

**已从本清单移除**：v0.2 的 `adj` / `prices`；v0.3 的五个 Universe 命令；v0.4 的 `pit` / `financial`；v0.5 的 `coverage` / `gaps` / `dashboard`；v0.6 的 `backtest` / `walkforward` / `btreport`、四张回测表；v0.7 的四个 `schedule*` 命令、三张调度表；v0.8 的 `paper-run` / `paper-status` / `paper-trades` / `live-check`、`PaperRunner` / `PaperQuery`、四张模拟盘表、三个模拟盘 MCP 工具（见 §14）。

当前 CLI 为 **32 个命令**（`backfill` 为说明性命令），MCP 为 **21 个工具**。落地顺序见《技术白皮书》§6.7。

---

## 9. 常见操作速查

```bash
# 干净重置
rm -rf data && python -m finpipe init

SYMS=600519.SH,000001.SZ,300750.SZ,688981.SH,600001.SH,000002.SZ

# 九段链路：行情 → 复权 → 日历/Universe → PIT 财务 → 覆盖度台账 → 回测 → 调度 → 模拟盘 → 查询
python -m finpipe run --demo --symbols $SYMS --start 2024-01-02 --end 2024-01-31
python -m finpipe adj --symbols $SYMS --start 2024-01-02 --end 2024-01-31
python -m finpipe universe --start 2024-01-02 --end 2024-01-31

# 安全接口与 PIT 股票池
python -m finpipe prices --symbol 600519.SH --start 2024-01-02 --end 2024-01-10
python -m finpipe active --as-of 2024-01-10 --audit
python -m finpipe index --as-of 2024-01-10
python -m finpipe delisted
python -m finpipe calendar --start 2024-01-01 --end 2024-12-31 --show-holidays
python -m finpipe query "select * from silver_universe_daily where trade_date = DATE '2024-01-10'"

# 新增（v0.4）：PIT 财务
python -m finpipe pit --end 2025-12-31
python -m finpipe financial --symbol 600519.SH --as-of 2024-06-30 \
  --item net_profit --period 2023Q4 --show-naive

# 新增（v0.5）：覆盖度台账 / 看板 / 缺口 / 自动补数
python -m finpipe coverage --start 2024-01-02 --end 2024-01-31
python -m finpipe dashboard --show-gaps --html data/dashboard.html
python -m finpipe gaps --limit 20
python -m finpipe gaps --auto-gaps

# 新增（v0.6）：回测引擎 + Walk-Forward
python -m finpipe backtest --strategy momentum_topn --lookback 5 --top-n 3
python -m finpipe walkforward --strategy momentum_topn --train-days 5 --test-days 3
python -m finpipe btreport --compare

# 新增（v0.7）：按交易日调度告警
python -m finpipe schedule --date 2024-01-31
python -m finpipe schedule-status --days 10 --summary
python -m finpipe schedule-alerts --level CRITICAL

# 新增（v0.8）：模拟盘 + 实盘合规闸门自检（永远不下单）
python -m finpipe paper-run --date 2024-01-31 --reconcile
python -m finpipe paper-status
python -m finpipe live-check

# 一键演示（九个可执行证明 + 双路径审计 + MCP 写拦截验证）
python scripts/demo.py

# 验证 MCP 协议
printf '{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n' | python -m finpipe mcp

# 查看最近一次运行清单
ls -t data/meta/runs/*.json | head -1
```
---

## 10. v0.4 增量：PIT 财务接口（✅ 已实现）

> 本文 §2–§9 主体写于 v0.3；以下为 **v0.4 当时口径（历史快照）**：10 张表 / 10 个有数据的视图 / 15 个 CLI 命令 / 9 个 MCP 工具。**当前权威口径见 §11**。
> 完整字段、用法、巨潮 PDF/XBRL 接入步骤见《PIT财务与巨潮接入指南.md》。

### 10.1 新增 CLI

| 命令 | 关键参数 | 说明 |
|---|---|---|
| `pit` | `--source demo_financial`（或 `cninfo_xbrl` 存根）、`--end`（默认 `2025-12-31`）、`--symbols` | 物化全部披露版本；`--end` 是物化基准日，只收录披露日 ≤ 该日的版本 |
| `financial` | `--symbol` / `--as-of`（必填）、`--item` / `--period` / `--show-naive` | PIT 查询，`disclose_date <= as_of` 硬约束；`--show-naive` 对照覆盖式表错拿的值 |

```bash
python -m finpipe pit --end 2025-12-31
python -m finpipe financial --symbol 600519.SH --as-of 2024-06-30 \
  --item net_profit --period 2023Q4 --show-naive
```

> ⚠️ `pit` 会清空 PIT 两张表的**全部** `dt` 分区（不同基准日不能共存），L0 raw 不受影响。切换基准日重跑即可。

### 10.2 新增 Python API（`finpipe.financial_pit`）

```python
from datetime import date
from finpipe.financial_pit import PITComputer, PITFinancialQuery

PITComputer().run(end="2025-12-31", source_name="demo_financial")
q = PITFinancialQuery()
q.pit("600519.SH", date(2024, 6, 30), item="net_profit", report_period="2023Q4")
q.pit_value("600519.SH", "net_profit", date(2024, 6, 30))
q.pit_ratio("600519.SH", "net_profit", "equity", date(2024, 6, 30))
q.all_versions("600519.SH", "2023Q4")   # 审计用，禁止回测
```

`finpipe.sources.financial_sources` 提供 `Disclosure` / `FinancialSource` 契约、`DemoFinancialSource`、`CninfoXbrlSource` 存根、`REGISTRY` / `get_financial_source`。

### 10.3 新增数据集

| 数据集 | 层 | 主键 |
|---|---|---|
| `silver_financial_disclosures` | L2 | `(symbol, report_period, disclose_date, item, version)` |
| `gold_fin_pit` | L3 | 同上，另有 `is_latest`（仅供反例，禁止回测） |

`gold_fin_pit` 字段：`symbol / report_period / disclose_date / statement_type / item / value / version / restated / is_latest` + 血缘三元组。L2 把 `is_latest` 换成 `note`（修正原因，审计用）。

### 10.4 新增 MCP 工具

`query_pit_financial`（`symbol` / `as_of` 必填）、`list_financial_disclosures`（审计）。缺必填参数返回明确提示 + `isError: true`，不甩裸 KeyError。

### 10.5 新增质量规则（7 条）

`pit_duplicate_version` / `pit_disclose_before_period_end` / `pit_future_disclosure` / `pit_value_null` / `pit_version_gap` / `pit_restatement_flag` / `pit_restatement_lost`，均由 `finpipe pit` 自动执行。

### 10.6 规划清单变更

v0.4 已实现、已从 §8 移除：`finpipe pit` / `financial`、`PITComputer` / `PITFinancialQuery`、`query_pit_financial` / `list_financial_disclosures`、`gold_fin_pit` / `silver_financial_disclosures`。**仍未实现（v0.4 当时口径）**：`finpipe coverage` / `dashboard` / `gaps` / `schedule` / `backtest` / `broker`、`BacktestEngine`、`generate_report`、`gold_adj_daily` / `gold_financial_pit` 视图。v0.5 / v0.6 已实现部分见 §11 / §12。


---

## 11. v0.5 增量：Coverage Ledger 接口（✅ 已实现）

> 本文 §2–§10 主体写于 v0.3–v0.4；以下为 **v0.5 当时口径（历史快照）**：13 张表 / 13 个有数据的视图 / 18 个 CLI 命令 / 12 个 MCP 工具。**当前权威口径见 §12**。
> 完整设计、五类期望集合、安全边界见《Coverage Ledger与质量看板.md》。

### 11.1 新增 CLI

| 命令 | 关键参数 | 说明 |
|---|---|---|
| `coverage` | `--start` / `--end` | 盘点已落盘各层 → 物化三张表；**单一区间快照**，换区间重跑会清空全部 `dt` 分区 |
| `gaps` | `--data-type` / `--symbol` / `--status` / `--limit` / `--include-calendar` / `--auto-gaps` | 缺口查询；显式 `--status` 可查任意状态（含 `complete`）；`--auto-gaps` 按类型分派重算并自动重刷台账 |
| `dashboard` | `--scope` / `--show-gaps` / `--html <路径>` | 红黄绿灯看板；`--html` 导出零依赖静态页面 |

```bash
python -m finpipe coverage --start 2024-01-02 --end 2024-01-31
python -m finpipe dashboard --show-gaps --html data/dashboard.html
python -m finpipe gaps --data-type price --status missing --limit 20
python -m finpipe gaps --auto-gaps
```

> ⚠️ `--auto-gaps` 只自动补 `price / adj_price / universe / calendar` 四类；`financial` 只给提示不自动动（会用错误 `--end` 截断 PIT 基准日）。补数传的是「全部应有 symbol」，不会删掉已有数据。

### 11.2 新增 Python API（`finpipe.coverage_ledger`）

```python
from finpipe.coverage_ledger import (
    CoverageComputer, CoverageQuery, auto_gaps, render_html,
)

res = CoverageComputer().run("2024-01-02", "2024-01-31")
print(res.render())

q = CoverageQuery()
q.dashboard(scope="data_type")      # 红黄绿灯（all / overall / data_type / symbol）
q.gaps(status="missing", limit=100) # 缺口明细
q.health()                          # 源健康度
q.summary()                         # overall 一行

fixed = auto_gaps(start="2024-01-02", end="2024-01-31")
# → {"before": ..., "after": ..., "actions": [...], "skipped": [...], "changed": bool}

html = render_html(q.dashboard(), q.health(), q.gaps(limit=50), start, end)
```

### 11.3 新增数据集

| 数据集 | 层 | 主键 |
|---|---|---|
| `silver_coverage_ledger` | L2 | `(symbol, cell_date, data_type, field)` |
| `silver_source_health` | L2 | `(source, data_type)` |
| `gold_coverage_dashboard` | L3 | `(scope, scope_key)` |

`silver_coverage_ledger` 字段：`symbol / cell_date / data_type / field / status / quality_flags / expected / checked_at` + 血缘。`status ∈ {complete, partial, missing, suspect}`；`quality_flags` 逗号分隔；`expected=False` 表示多余数据。

**`cell_date` 语义随 `data_type` 变化**：价格类 = 交易日；`calendar` = 自然日；`financial` = 报告期结束日（可能超出盘点区间，属正常）。详见专项文档 §2。

### 11.4 新增 MCP 工具

`get_coverage_dashboard`（`scope` 可选）、`list_coverage_gaps`（`data_type/symbol/status/limit`）、`get_source_health`（无参）。三者**只读**，不触发重算或补数写入。

### 11.5 新增质量规则（6 条）

`ledger_duplicate_cell` / `ledger_invalid_status` / `ledger_unexpected_cell` / `ledger_light_mismatch` / `ledger_status_sum` / `ledger_dashboard_div_zero`，均由 `finpipe coverage` 自动执行。

### 11.6 新增配置

`configs/coverage_thresholds.yaml`：`thresholds.green=0.95` / `yellow=0.80`、源健康度扣分权重、`gaps.auto_types`。改配置不改代码。

### 11.7 规划清单变更

v0.5 已实现、已从 §8 移除：`finpipe coverage` / `dashboard` / `gaps`、`CoverageComputer` / `CoverageQuery` / `auto_gaps`、三个覆盖度 MCP 工具、三张台账/看板表。**仍未实现（v0.5 当时口径）**：`finpipe schedule` / `backtest` / `broker`、`BacktestEngine` / `BaseBroker`、`generate_report`、`gold_adj_daily` / `gold_financial_pit` 视图。v0.6 已实现部分见 §12。

---

## 12. v0.6 增量：回测引擎接口（✅ 已实现）

> 本文 §2–§11 主体写于 v0.3–v0.5；以下为 **v0.6 当时口径（历史快照）**：17 张表 / 17 个有数据的视图 / 21 个 CLI 命令 / 15 个 MCP 工具。**当前权威口径见 §13**。
> 完整设计、四条防前视约束、模拟盘/风控、Walk-Forward 见《回测引擎.md》。

### 12.1 新增 CLI

| 命令 | 关键参数 | 说明 |
|---|---|---|
| `backtest` | `--strategy`（equal_weight / momentum_topn / pit_value_topn）、`--start` / `--end`、`--initial-capital`、`--execution-delay`、`--execution-price`、`--allow-lookahead`、`--index-code`、`--include-st`、`--min-listing-days`、`--rebalance-every`、`--max-single-weight`、`--max-gross-weight`、`--lookback` / `--top-n` / `--allow-naive` | 跑一次回测并落盘订单/成交/净值/绩效 |
| `walkforward` | `--strategy`、`--train-days` / `--test-days` / `--step-days` | 滚动训练/测试，参数只在 train 段选 |
| `btreport` | `--compare`、`--run-id`、`--strategy`、`--limit` | 查询绩效 / 净值 / 订单 / 成交；`--compare` 只列 `fold_id='full'` |

```bash
python -m finpipe backtest --strategy momentum_topn --lookback 5 --top-n 3
python -m finpipe backtest --strategy pit_value_topn --allow-naive   # 教学对照，标 lookahead
python -m finpipe backtest --execution-delay 0 --allow-lookahead --execution-price close
python -m finpipe walkforward --strategy momentum_topn --train-days 5 --test-days 3
python -m finpipe btreport --compare
```

> ⚠️ `execution_delay=0` 未显式 `allow_lookahead` 时直接抛 `ValueError`。含前视的结果在 `gold_backtest_performance.lookahead` 标 `True`，`btreport --compare` 会显示 `[LOOKAHEAD]`。

### 12.2 新增 Python API（`finpipe.backtest`）

```python
from finpipe.backtest import (
    BacktestConfig, BacktestEngine, BacktestQuery, WalkForwardRunner,
    BacktestDataFeed, Strategy, StrategyContext, SimulatedBroker,
)

conf = BacktestConfig.load(CFG, initial_capital=1_000_000, execution_delay=1)
res = BacktestEngine(CFG).run("momentum_topn", "2024-01-02", "2024-01-31",
                              conf=conf, lookback=5, top_n=3)
print(res.render())

q = BacktestQuery(CFG)
q.performance(run_id=res.run_id)   # 绩效摘要
q.equity(res.run_id)               # 每日净值
q.orders(res.run_id)               # 订单（含 signal_value / signal_note）
q.fills(res.run_id)                # 成交（含 execution_delay / forced）
q.compare()                        # 所有单次回测按收益排序

wf = WalkForwardRunner(CFG).run("momentum_topn", "2024-01-02", "2024-01-31")
print(wf.render())
```

自定义策略实现 `Strategy` Protocol：

```python
class MyStrategy:
    name = "my_strategy"
    def targets(self, ctx: StrategyContext):
        pool = ctx.universe()                     # 已按 as_of 回溯
        return {r["symbol"]: 0.2 for r in pool}, {}  # (权重, 信号留痕)
```

`StrategyContext` 只暴露 `universe() / close() / history() / pit_value() / pit_ratio()`，全部绑定 `as_of`，拿不到未来数据。

### 12.3 新增数据集

| 数据集 | 层 | 主键 |
|---|---|---|
| `silver_backtest_orders` | L2 | `(run_id, trade_date, symbol, side)` |
| `silver_backtest_fills` | L2 | `(run_id, trade_date, symbol, side)` |
| `gold_backtest_equity` | L3 | `(run_id, trade_date)` |
| `gold_backtest_performance` | L3 | `(run_id, fold_id)` |

`gold_backtest_performance` 字段：`total_return / annualized_return / sharpe_ratio / max_drawdown / win_rate / turnover / n_orders / n_fills / n_risk_breaches / lookahead / fold_id` + 血缘。单次回测 `fold_id='full'`；Walk-Forward 每 fold 一行 `train-N` / `test-N`。

### 12.4 新增配置

`configs/backtest.yaml`：`engine`（初始资金、执行延迟与价格、佣金、滑点、调仓频率）、`risk`（单票/总仓位上限、单日熔断、黑名单）、`strategies`（三个内置策略参数）、`performance`（无风险利率、年化天数）、`walk_forward`（窗口与参数网格）。改配置不改代码。

### 12.5 新增 MCP 工具

`list_backtest_runs`（`strategy` / `limit`）、`get_backtest_equity`（`run_id` 必填）、`get_backtest_trades`（`run_id` 必填，`kind=orders|fills`）。三者**只读**，不触发回测运行。

### 12.6 新增质量规则（8 条）

`bt_negative_equity` / `bt_execution_leak` / `bt_execution_out_of_range` / `bt_universe_mismatch` / `bt_pit_mismatch` / `bt_future_price` / `bt_history_leak` / `bt_lookahead`，均由 `finpipe backtest` 自动执行（`audit=True`）；Walk-Forward 内部 train/test 为换性能跳过审计。

### 12.7 规划清单变更

v0.6 已实现、已从 §8 移除：`finpipe backtest` / `walkforward` / `btreport`、`BacktestEngine` / `SimulatedBroker` / `WalkForwardRunner` / `BacktestQuery`、三个回测 MCP 工具、四张回测表。**仍未实现（v0.6 当时口径）**：`finpipe schedule`、`BaseBroker` 实盘实现、`generate_report`、`gold_adj_daily` / `gold_financial_pit` 视图。v0.7 已实现部分见 §13，v0.8 见 §14。

---

## 13. v0.7 增量：调度与告警接口（✅ 已实现）

> 本文 §2–§14 主体写于 v0.3–v0.8；以下为 **v0.7 当时口径（历史快照）**：20 张表 / 20 个有数据的视图 / 25 个 CLI 命令 / 18 个 MCP 工具。**当前权威口径见 §14**。
> 完整设计、日历门禁、告警升级、证明 G 见《调度与告警.md》。

### 13.1 新增 CLI

| 命令 | 关键参数 | 说明 |
|---|---|---|
| `schedule` | `--date` / `--dry-run` / `--force` / `--only` / `--lookback-days` / `--max-retries` / `--strategies` / `--channels` / `--allow-offday` / `--json` | 一次 tick：日历门禁 → 幂等 → 任务 → 落台账/告警/看板 |
| `schedule-status` | `--date` / `--days` / `--summary` | 调度红黄绿灯看板 |
| `schedule-alerts` | `--level` / `--rule` / `--date` / `--limit` | 告警事件（永远落盘） |
| `schedule-start` | `--interval` / `--max-ticks` / `--dry-run` | 可选本地 loop；生产推荐系统 cron |

```bash
# 推荐 cron：0 18 * * 1-5 cd /path/to/finpipe && python -m finpipe schedule
python -m finpipe schedule --date 2024-01-31
python -m finpipe schedule --dry-run
python -m finpipe schedule --force --only coverage_refresh
python -m finpipe schedule-status --days 10 --summary
python -m finpipe schedule-alerts --level CRITICAL
```

> ⚠️ 法定假日由 tick 内部的 `TradingDayGate` 拦截，cron 的 `1-5` 只是粗筛。任务失败 / `ERROR` 告警 / 校验 ERROR 时 `schedule` 返回**非零退出码**，便于监控系统感知。

### 13.2 新增 Python API（`finpipe.scheduler`）

```python
from finpipe.scheduler import (
    Scheduler, ScheduleConfig, ScheduleQuery, TradingDayGate,
    AlertManager, TaskContext, ScheduledTask,
)

conf = ScheduleConfig.load(CFG, strategies=["equal_weight", "momentum_topn"])
res = Scheduler(CFG, conf).tick("2024-01-31", force=False, dry_run=False)
print(res.render())

q = ScheduleQuery(CFG)
q.status(days=10)            # 红黄绿灯看板
q.status(on_date="2024-01-31")
q.runs(on_date="2024-01-31", task="coverage_refresh")
q.alerts(level="CRITICAL", limit=50)
q.summary(days=10)
```

自定义任务实现 `ScheduledTask` Protocol（`name` / `kind` / `run(ctx) -> TaskOutcome`），并在 `configs/schedule.yaml` 的 `tasks` 里注册；`TaskOutcome.alerts` 里放 `{"rule","target","message"}` 即可接入告警升级机制。

### 13.3 新增数据集

| 数据集 | 层 | 主键 |
|---|---|---|
| `silver_schedule_runs` | L2 | `(trade_date, task_name)` |
| `silver_alert_events` | L2 | `alert_id` |
| `gold_schedule_status` | L3 | `(trade_date)` |

`silver_alert_events` 字段：`rule / target / level / message / occurrence / escalated / suppressed / dedup_key / channels / created_at / acknowledged` + 血缘。**告警永远落盘**，`suppressed` 只表示渠道通知被冷却抑制。

### 13.4 新增配置

`configs/schedule.yaml`：`scheduler`（时区、日历感知、`lookback_days`、重试、`fail_fast`、策略）、`tasks`（name / kind / enabled / depends_on）、`alerts`（channels / `cooldown_minutes` / `escalate_after` / `stale_days` / rules）。改配置不改代码；`ScheduleConfig.validate()` 拦 7 类非法配置。

### 13.5 新增 MCP 工具

`get_schedule_status`（`date` / `days`）、`list_schedule_alerts`（`level` / `rule` / `limit`）、`list_schedule_runs`（`date` / `task` / `limit`）。三者**只读**，不触发任何 tick。

### 13.6 新增质量规则（11 条）

`sched_duplicate_task` / `sched_invalid_status` / `sched_failed_without_error` / `sched_invalid_level` / `sched_occurrence_regress` / `sched_escalation_mismatch` / `sched_escalation_level` / `sched_fail_fast_violation` / `sched_status_sum` / `sched_offday_executed` / `sched_light_mismatch`，由 `finpipe schedule` 自动执行。

### 13.7 Catalog 性能优化（v0.7）

`Catalog.available()` 改为纯文件系统判断（零 DuckDB 连接）；`query()` / `query_params()` 按 SQL 里实际引用的数据集**按需建视图**；`session(datasets=...)` 可指定只建哪几张表。表增至 20 张后，单次调度 tick 从 68 秒降到 25 秒（ADR-025）。

### 13.8 规划清单变更

v0.7 已实现、已从 §8 移除：`finpipe schedule` / `schedule-status` / `schedule-alerts` / `schedule-start`、`Scheduler` / `TradingDayGate` / `AlertManager` / `ScheduleQuery`、三个调度 MCP 工具、三张调度表。**仍未实现**：把 `run` / `adj` / `universe` / `pit` 纳入调度 DAG、`BaseBroker` 实盘实现、`generate_report`、告警 ack/清理、`gold_adj_daily` / `gold_financial_pit` 视图。

---

## 14. v0.8 增量：模拟盘与实盘执行层（✅ 模拟盘 / 📐 实盘）

> 本文 §2–§14 主体写于 v0.3–v0.8；以下为 **v0.8 当时口径（历史快照）**：24 张表 / 24 个有数据的视图 / 29 个 CLI 命令 / 21 个 MCP 工具 / 八个可执行证明。**当前权威口径见 §15**
> 完整设计、历史保护、合规闸门与证明 H 见《模拟盘与实盘执行层.md》。
> ⚠️ **实盘下单能力不存在**：`place_orders()` 恒定抛 `LiveTradingDisabled`，本章所有实盘接口都是契约 / 闸门 / 存根，请勿当作可下单 API。

### 14.1 新增 CLI

| 命令 | 关键参数 | 说明 |
|---|---|---|
| `paper-run` | `--date` / `--until` / `--start` / `--strategy` / `--account` / `--force` / `--reset` / `--reconcile` / `--json` | 按交易日增量推进模拟盘；历史不可改写 |
| `paper-status` | `--account` / `--json` | 账户状态 / 净值 / 持仓 / 挂单数 |
| `paper-trades` | `--account` / `--kind=orders\|fills` / `--limit` | 订单 / 成交明细 |
| `live-check` | `--i-understand` / `--broker` / `--symbol` / `--amount` / `--json` | 合规闸门自检，**永远不下单、不联网** |

```bash
python -m finpipe paper-run --date 2024-01-31 --reconcile
python -m finpipe paper-run --date 2024-01-31 --force    # 只重算末日
python -m finpipe paper-run --date 2024-01-31 --reset    # 全量重建（WARN）
python -m finpipe paper-status --json
python -m finpipe paper-trades --kind orders
python -m finpipe live-check
```

> **退出码**：`paper-run` 在校验 ERROR / 对账不一致时非零；`live-check` 恒定成功（「被拒绝」是预期结果）。`--force` 指定历史日期抛 `PaperHistoryImmutable`，CLI 返回 2。

### 14.2 新增 Python API（`finpipe.paper`）

```python
from finpipe.paper import (
    PaperRunner, PaperConfig, PaperQuery, ComplianceGate,
    PaperHistoryImmutable, LiveTradingDisabled,
    LiveBroker, QMTBroker, PTradeBroker, BROKER_REGISTRY,
)

conf = PaperConfig.load(CFG, strategy="momentum_topn")
res = PaperRunner(CFG, conf).run(end="2024-01-31")
print(res.render())

q = PaperQuery(CFG)
q.status()                      # dict：净值 / 现金 / 持仓 / 回撤 / 挂单数
q.equity(limit=30)
q.positions(on_date="2024-01-31")
q.trades(kind="orders", limit=20)
q.reconcile()                   # 与 BacktestEngine 逐日对账

why = ComplianceGate(CFG).check(orders=[...], explicit_ack=False)
# → 逐条返回所有拒绝原因（不短路）
ComplianceGate(CFG).place_orders([])   # 永远抛 LiveTradingDisabled
```

`PaperConfig.validate()` 拦 8 类非法配置；`check_paper()` 有 10 条 ERROR 规则 + 1 条 `paper_expired_order` WARN。

### 14.3 新增数据集

| 数据集 | 层 | 主键 |
|---|---|---|
| `silver_paper_orders` | L2 | `(account_id, trade_date, symbol, side, seq)` |
| `silver_paper_fills` | L2 | `(account_id, trade_date, symbol, side, seq)` |
| `silver_paper_positions` | L2 | `(account_id, trade_date, symbol)` |
| `gold_paper_equity` | L3 | `(account_id, trade_date)` |

`silver_paper_orders.status ∈ {pending, filled, expired, cancelled}`。**四张表均不在 `RECOMPUTABLE_DATASETS` 里**（ADR-030）。账户状态从「最新净值 + 最新持仓快照 + `pending` 挂单」完整重建，无隐式状态文件。

### 14.4 新增配置

`configs/paper.yaml`：`account`（ID / 初始资金 / 策略 / 窗口 / 起始日）、`engine`（`execution_delay` 硬约束 ≥ 1 / 撮合价 / 再平衡频率，其余复用 `BacktestConfig`）、`live`（六道闸门参数，**默认全关**）。改配置不改代码。

### 14.5 新增 MCP 工具

`get_paper_status`（`account`）、`list_paper_positions`（`account` / `date` / `limit`）、`list_paper_trades`（`account` / `kind` / `limit`）。三者**只读**，不推进账户、不下单。MCP 里没有任何实盘工具。

### 14.6 调度集成（可选）

`configs/schedule.yaml` 新增 `paper_tick`（`kind: paper`），`PaperTask` 已接入 `TASK_CLASSES`，代码路径与 `paper-run` 完全一致；**默认 `enabled: false`**（ADR-031）。启用后每 tick 输出 `N 日增量推进 / 逐日对账 aligned=... diff=...`，对账不一致时发 `paper_reconcile_drift` ERROR 告警。⑥ 的三个默认任务不受影响。

### 14.7 新增质量规则（10 条 + 1 WARN）

`paper_equity_mismatch` / `paper_negative_cash` / `paper_negative_equity` / `paper_negative_shares` / `paper_gross_cap` / `paper_single_cap` / `paper_bad_price` / `paper_execution_leak` / `paper_stale_pending` / `paper_delay_config`，外加 `paper_expired_order` WARN。

> 风控校验的是**下单时的 `target_weight`**，不是事后盯市权重：T 日按 `close_bwd` 算股数、T+1 按 `open_bwd` 成交，价格漂移会让实际权重略超上限，那是市场事实而非数据错误；回测 `check_backtest()` 同口径。

### 14.8 规划清单变更

v0.8 已实现、已从 §8 移除：`finpipe paper-run` / `paper-status` / `paper-trades` / `live-check`、`PaperRunner` / `PaperQuery` / `ComplianceGate` / `LiveBroker` 契约与存根、三个模拟盘 MCP 工具、四张模拟盘表。**仍未实现**：QMT / PTrade 真实下单能力与只读余额/持仓（项目红线，不是待办）、告警 ack/清理、把上游四段纳入调度 DAG、`generate_report`、`gold_adj_daily` / `gold_financial_pit` 视图。

---

## 15. v0.9 增量：巨潮真实财务源（✅ 离线链路 / 🟡 联网下载）

> 本文 §2–§13 主体写于 v0.3–v0.7；**v0.9 权威口径**为 24 张表 / 24 个有数据的视图 / **32 个 CLI 命令** / **21 个 MCP 工具** / 九个可执行证明。
> 完整架构、配置、证明 I、8 条校验与已知边界见《巨潮真实财务源.md》。
> ⚠️ **仓库里没有巨潮真实文件**：`examples/cninfo_sample/` 是自造教学 XBRL，非真实财报；联网下载默认关闭，PDF 版面抽取不提供。

### 15.1 新增 CLI（3 个，共 32 个）

| 命令 | 关键参数 | 说明 |
|---|---|---|
| `cninfo-ingest` | `--sample` / `--json` | 扫描 `data/raw/cninfo/`，独立生成 `manifest.json`（哈希 + 版本数） |
| `cninfo-fetch` | `--symbol` / `--start` / `--end` | 联网下载公告原文与元数据；**默认拒绝**（exit 2），不解析、不落 PIT 表 |
| `cninfo-status` | `--json` | 源模式 / 回放目录 / 文件数 / 公告数 / 别名表科目 |

```bash
python -m finpipe cninfo-status
python -m finpipe cninfo-ingest --sample
python -m finpipe pit --source cninfo_xbrl --end 2025-12-31
python -m finpipe financial --symbol 600519.SH --as-of 2024-06-30 \
  --item net_profit --period 2023Q4 --show-naive
```

> `pit --source cninfo_xbrl` 是**已有命令的新取值**，`PITComputer` 零改动。`cninfo-fetch` 需 `configs/cninfo.yaml` 的 `fetch.enabled=true` + `FINPIPE_CNINFO_FETCH=1`，并自行确认站点 ToS。

### 15.2 新增 Python API（`finpipe.sources.cninfo`）

```python
from finpipe.config import CFG
from finpipe.sources.cninfo import (
    CninfoConfig, CninfoXbrlSource, CninfoClient, ItemAlias,
    parse_xbrl, check_cninfo, _ms_to_cst_date,
)

conf = CninfoConfig.load(CFG)
src = CninfoXbrlSource(CFG, conf)
man = src.ingest_manifest()          # 先固化原始文件清单
rows = src.fetch_disclosures()       # list[Disclosure]，缺披露日/非法报告期会抛
declared = src.expected_versions()   # 独立声明，不是解析结果自证

ItemAlias(CFG).resolve("NetProfitAttributableToParentCompanyOwner")  # "net_profit"
_ms_to_cst_date(1713110400000)       # date(2024, 4, 15)，按 UTC 会错成 4-14

client = CninfoClient(CFG, conf)
client.assert_enabled()              # 默认抛 RuntimeError
org = client.top_search_org_id("600519.SH")   # orgId 一律 topSearch，不自拼
```

### 15.3 新增配置

| 文件 | 内容 |
|---|---|
| `configs/cninfo.yaml` | `mode=replay` / `fetch`（默认关闭）/ `replay.dir=raw/cninfo`（相对 `FINPIPE_HOME`）/ `parse.unit_scale=1e8` / `skip_dimensional` / `strict` |
| `configs/financial_item_alias.yaml` | 元素名 / 中文标签 → `net_profit` / `revenue` / `total_assets` / `equity`；`fallback_regex: false` |

`configs/cninfo.yaml` 的 `replay.dir` 相对 `FINPIPE_HOME`（即 `data/`），**不是**相对仓库根；填 `raw/cninfo` 得到 `data/raw/cninfo`。

### 15.4 公告元数据契约（`data/raw/cninfo/announcements.json`）

| 字段 | 必填 | 说明 |
|---|---|---|
| `announcement_time_ms` | 二选一 | 毫秒时间戳，按 **Asia/Shanghai (UTC+8)** 换算披露日 |
| `disclose_date` | 二选一 | 显式 `YYYY-MM-DD`；**两者都缺直接抛错**，绝不 fallback 到文件 mtime / 报告期 / 抓取时间 |
| `symbol` / `report_period` / `file` | 是 | 报告期必须是 `YYYYQn` |
| `announcement_id` / `title` / `url` / `statement_type` | 否 | 标题命中「更正/修订/补充」视为新版本 |
| `expected_versions` | 否 | 独立声明的版本数；缺省时用 `cninfo-ingest` 生成的 `manifest.json` 兜底并给 WARN |

### 15.5 专项校验（8 条 ERROR + 6 类 WARN）

`cninfo_duplicate_announcement` / `cninfo_bad_period` / `cninfo_disclose_year` / `cninfo_missing_file` / `cninfo_version_lost` / `cninfo_bad_value` / `cninfo_lineage_missing` / `cninfo_no_facts`。

WARN 留痕：`cninfo_unmapped_item`（未映射元素）、`cninfo_dimensional_skipped`（带维度上下文）、`cninfo_parse_failed`、`cninfo_pdf_skipped`、`cninfo_orphan_file`、`cninfo_manifest_fallback`。**WARN 不阻断物化，但全部写进 manifest**，绝不静默吞掉。

### 15.6 规划清单变更

v0.9 已实现、已从 §8 移除：`cninfo-ingest` / `cninfo-fetch` / `cninfo-status`、`sources/cninfo.py`、`financial_item_alias.yaml`、`pit --source cninfo_xbrl`、证明 I。**仍未提供**：PDF 版面科目抽取、通用分类标准全量元素映射、真实站点联网实测与 ToS 报告、QMT/PTrade 真实下单（项目红线）、告警 ack/清理、上游四段纳入调度 DAG。
