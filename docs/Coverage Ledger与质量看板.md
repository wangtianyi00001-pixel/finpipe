# Coverage Ledger 与质量看板

> 对应版本：v0.5（2026-12-04）
> 本文中的命令/工具/表数量为当时口径；当前总口径见《巨潮真实财务源.md》。
> 本文专讲第 ④ 格：把覆盖率从「一次 run 的临时报告」升级为**持久台账 + 红黄绿灯看板 + 源健康度 + 自动补数**。
> 所有内容均为 ✅ 已落盘可运行；`--auto-gaps` 的边界写在 §7。

---

## 1. 问题：临时覆盖率回答不了运维问题

v0.1–v0.4 的 `coverage_ledger()` 是**一次 run 结束时算一份字典**，打印完就没了。它能回答「这次拉的数齐不齐」，但回答不了：

- 某个 `symbol × 日期 × 字段` 到底缺没缺？（粒度太粗，只到「票 × 日」）
- 复权层 / Universe 层 / 财务层的覆盖谁拖了后腿？
- 哪个数据源最近开始不稳定了？
- 缺的那批数据能不能自动补回来，而不是手工敲命令？

v0.5 把它变成一张**可查询的落盘台账**，所有下游（CLI / MCP / HTML / 自动补数）都从同一份事实读。

---

## 2. 设计：五类数据，五套「期望集合」

这是整个模块最容易算错的地方。台账的粒度统一为：

```
symbol × cell_date × data_type × field
```

但 **`cell_date` 的含义随 `data_type` 变化**，`expected` 集合的生成规则也各不相同：

| data_type | 来源视图 | cell_date | 期望集合 | 字段 |
|---|---|---|---|---|
| `price` | `bronze_daily` | 交易日 | 标的生命周期内交易日（上市日 ≤ d < 退市日） | open/high/low/close/volume/amount |
| `adj_price` | `gold_adj_price` | 交易日 | 同上 | 4 个 `*_bwd` + cum_factor |
| `universe` | `silver_universe_daily` | 交易日 | **只裁上市日，不裁退市日** | snapshot |
| `calendar` | `silver_trade_calendar` | 自然日 | 区间内每一天（含非交易日） | is_open |
| `financial` | `gold_fin_pit` | **报告期结束日** | 配置声明的 `(symbol, report_period, item)` | item |

三个必须记住的取舍：

1. **行情类按生命周期裁剪**（与 v0.3 `quality.coverage_ledger` 完全同口径）：退市股在退市日后本就不该有行情，不算缺失。
2. **Universe 快照不裁退市日**：v0.3 的设计是「含退市股但标 `is_delisted=True`」，退市后每天留一行正是为了证明「已退市」。按退市日裁剪会把这些有效记录误判成多余数据（v0.5 审核时抓到并修掉）。
3. **financial 是事件型数据**：它没有「每日应有」的概念，`cell_date` 用报告期结束日（如 `2023Q4 → 2023-12-31`），可能落在盘点区间之外。台账**不按 start/end 过滤**这类 cell，否则期望集合会全部误判 missing。期望版本数还会按 PIT 当前物化基准日同步截断（同 v0.4 ADR-018），避免「用户主动模拟当时信息」被当成数据丢失。

`calendar` 类用哨兵 `symbol = "__CALENDAR__"` 与真实股票区分；`gaps` 默认排除它，`--include-calendar` 可查看。

---

## 3. 三张表

| 表 | 层 | 主键 | 用途 |
|---|---|---|---|
| `silver_coverage_ledger` | L2 | `(symbol, cell_date, data_type, field)` | 明细台账，每个 cell 一行 |
| `silver_source_health` | L2 | `(source, data_type)` | 数据源健康度 |
| `gold_coverage_dashboard` | L3 | `(scope, scope_key)` | 红黄绿灯聚合 |

`silver_coverage_ledger` 字段：`symbol / cell_date / data_type / field / status / quality_flags / expected / checked_at` + 血缘三元组。`quality_flags` 是逗号分隔字符串（如 `ohlc_logic,zero_volume`），便于 DuckDB 直接 `LIKE` 过滤。`expected=False` 表示「实际有、但不在期望集合内」的多余数据。

`gold_coverage_dashboard` 按三个 scope 聚合：`overall/all`、`data_type/{price,adj_price,...}`、`symbol/{代码}`。每行带 `total_cells / complete / partial / missing / suspect / coverage_ratio / light`。

### status 判定

| status | 含义 |
|---|---|
| `complete` | 有值且通过字段级校验 |
| `partial` | 有行但字段为 `null`（`null_value`） |
| `missing` | 在期望集合内但完全没有数据（`no_data`） |
| `suspect` | 有值但命中质量 flag，或不在期望集合内（`unexpected_cell`） |

常见 flag：`ohlc_logic` / `zero_volume` / `negative` / `null_value` / `factor_lt_one` / `calendar_missing_reason` / `restatement_lost` / `unexpected_cell` / `no_data`。

---

## 4. 红黄绿灯与阈值

```
coverage_ratio = complete / total_cells     # 含 unexpected_cell 的分母
绿  ratio >= 0.95
黄  0.80 <= ratio < 0.95
红  ratio < 0.80
```

阈值与源健康度权重都在 `configs/coverage_thresholds.yaml`，**改配置不改代码**。

> 口径比 v0.3 严格：v0.3 是「有行就算有」；台账只有 `complete` 计入分子，`partial` / `suspect` / `missing` 单独列出供 `gaps` 追查。脏数据不能靠「存在」混进绿灯。

`check_ledger()` 会反向校验看板：`ledger_light_mismatch`（灯与阈值不符）、`ledger_status_sum`（状态合计 ≠ 总数）、`ledger_dashboard_div_zero`（total_cells=0）、`ledger_duplicate_cell`、`ledger_invalid_status`、`ledger_unexpected_cell`(WARN)。`finpipe coverage` 自动执行。

---

## 5. 源健康度

`silver_source_health` 每个 `(source, data_type)` 一行：

| 字段 | 来源 |
|---|---|
| `last_fetched_at` / `lag_days` / `runs` / `rows` / `errors` / `warnings` | `meta/runs/*.json` manifest 聚合 |
| `error_rate` | errors / run 次数 |
| `schema_drift` | L0 raw payload 中未被 `field_alias.yaml` 识别的字段数 |
| `limited` | `sources.yaml` 是否配置了 `rate_limit_qps`（合规标记） |
| `health_score` / `light` | 100 − 错误×10 − 警告×2 − 滞后天×5 − 漂移×5，clamp 到 0 |

**派生层**（`adj_price` / `universe` / `calendar` / `financial`）没有独立 manifest，`runs=0`、`source="derived"`，健康分由台账的 suspect 率计算，`notes` 里写明这一点。这是刻意的诚实标注，不伪造运行记录。

---

## 6. 怎么用

### CLI（v0.5 新增 3 个，当时共 18 个命令；v0.6 已扩到 21 个，见《回测引擎.md》）

```bash
# 物化台账（盘点所有已落盘层）
python -m finpipe coverage --start 2024-01-02 --end 2024-01-31

# 红黄绿灯看板
python -m finpipe dashboard --scope data_type
python -m finpipe dashboard --show-gaps --html data/dashboard.html   # 零依赖静态 HTML

# 缺口查询
python -m finpipe gaps --limit 20
python -m finpipe gaps --data-type price --status missing
python -m finpipe gaps --status complete --limit 5     # 也可抽查已完整的 cell
python -m finpipe gaps --include-calendar              # 含日历哨兵

# 自动补数
python -m finpipe gaps --auto-gaps
```

`dashboard --html` 生成内联 CSS、无外部依赖的静态页面，含总覆盖率大数字、按 scope 的灯表、源健康度表、缺口前 50 条，双击即可打开。

### Python API

```python
from finpipe.coverage_ledger import (
    CoverageComputer, CoverageQuery, auto_gaps, render_html,
)

res = CoverageComputer().run("2024-01-02", "2024-01-31")
print(res.render())                    # 台账摘要 + 校验报告

q = CoverageQuery()
q.dashboard(scope="data_type")         # 红黄绿灯
q.gaps(status="missing", limit=100)    # 缺口明细
q.health()                             # 源健康度
q.summary()                            # overall 一行

fixed = auto_gaps(start="2024-01-02", end="2024-01-31")
print(fixed["before"], fixed["after"], fixed["actions"], fixed["skipped"])
```

### MCP（v0.5 新增 3 个，当时共 12 个工具；v0.6 已扩到 15 个，见《回测引擎.md》）

| 工具 | 参数 | 说明 |
|---|---|---|
| `get_coverage_dashboard` | `scope`（all/overall/data_type/symbol） | 只读台账与看板 |
| `list_coverage_gaps` | `data_type` / `symbol` / `status` / `limit` | 只读缺口查询 |
| `get_source_health` | 无 | 源健康度 |

三个工具**只读**，不会触发重算或补数写入——AI Agent 能看到问题，但不能悄悄改数据。

---

## 7. `--auto-gaps` 的三条安全边界

按缺口类型分派到对应重算引擎：

| 缺口类型 | 动作 |
|---|---|
| `price` | `DailyPipeline.run()` 重新拉行情 |
| `adj_price` | `AdjFactorComputer.run()` 重算复权 |
| `universe` / `calendar` | `UniverseComputer.run()` 重算快照与日历 |
| `financial` | **不自动动**，只给可执行提示 |

三条边界是审核时专门钉死的：

1. **financial 不自动补**。PIT 是「单一基准日快照」（ADR-017），自动重跑会用错误的 `--end` 把数据截断得更早，越补越缺。只提示 `python -m finpipe pit --end <原基准日>`。
2. **补数传「全部应有 symbol」，不是只传缺失的**。`run` / `adj` 会清空整个 `dt` 分区，若只传那几只缺的票，会把已有数据一起删掉。`auto_gaps` 取「现有 ∪ 缺口 ∩ instruments 生命周期」。
3. **退市股不会被误补**。期望集合已按生命周期裁剪，退市日后的「无行情」是正确状态，不进缺口清单。

补完会自动重刷台账，打印「补前 → 补后」的覆盖率与灯。

---

## 8. 证明 E（可执行，`python scripts/demo.py`）

```
⑫ 台账 1535 个 cell | complete 1535 / missing 0 / suspect 0 | 100.00% [绿]
⑬ 人为只重跑 2 只票（清空 bronze 的 dt 分区）
   → 68.73% [红] | gaps 480 条 | price 类 35.48% [红]
   → 样例: 000002.SZ 2024-01-02 price/amount missing
   → auto-gaps: price 重跑 run（6 只票）
   → 100.00% [绿] | gaps 0 条
   覆盖率 100.00% → 68.73% → 100.00%（红→绿，零手工）
```

这不是模拟数字，是实际删数据、实际重跑、实际重刷台账的结果。

---

## 9. 审核修复记录（v0.5）

构造边界场景主动探测，修掉 3 个问题：

| # | 问题 | 原表现 | 修复 |
|---|---|---|---|
| 1 | **退市股 Universe 快照误判** | 600001.SH 退市后 8 天快照被标 `unexpected_cell`，Universe 类掉到 93.94% 黄灯 | 期望集合对 `universe` 只裁上市日、不裁退市日（§2） |
| 2 | **跨盘点区间语义污染** | 先 `--end 01-31` 再 `--end 01-20`，旧分区 01-21~01-31 的 cell 残留，看板 `total_cells` 仍 1535（混合两个区间） | 落盘前清空三张表**全部** `dt` 分区，台账按「单一盘点区间」处理（ADR-020） |
| 3 | **`gaps --status complete` 自相矛盾** | CLI 允许传 `complete`，SQL 却写死 `status <> 'complete'`，永远返回空 | 显式传 `--status` 时查任意状态，默认才过滤非 complete；CLI 文案同步 |

复验：全量 1535 → 短区间 1036 → 恢复 1535；`--status complete` 正常返回；灯阈值边界 `0.9499→黄 / 0.95→绿 / 0.80→黄 / 0.7999→红`；`check_ledger` 注入被篡改的灯能抓到 `ledger_light_mismatch`；MCP 非法 scope 返回明确错误；HTML 导出 4343 字节且结构完整。相关取舍记在 ADR-019 / 020 / 021。

---

## 10. 已知边界（不掩饰）

- **渐进增强**：只有部分层物化时，未物化的类会被跳过并给 `view_missing` WARN，看板只统计已有层。这是刻意设计，但此时总覆盖率不代表全链路。
- **financial 的 cell_date 可能超出盘点区间**（报告期结束日），`max(cell_date)` 会大于 `--end`。这是事件型数据的正常表现，不是越界数据。
- **`error_rate` 按 run 次数归一**，不是按行数；`schema_drift` 只抽样前 3 个 raw 文件、每个前 5 行。
- **派生层源健康度** `runs=0`，由台账 suspect 率反推，没有独立 manifest（不伪造运行记录）。
- **`--auto-gaps` 只补四类**，且会重跑整个 `dt` 分区；生产环境接真实源时需评估拉取成本与频率限制。
- **看板是静态快照**：不会随上游数据变化自动刷新，需重新执行 `coverage`；调度化属于第 ⑥ 格。
- **`unexpected_cell` 计入分母**：多余数据会拉低总覆盖率。这是刻意选择（促使清理脏数据），不是遗漏。
