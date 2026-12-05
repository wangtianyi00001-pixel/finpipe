# PIT 财务与巨潮接入指南

> 对应版本：v0.9（§5 已从 📐 更新为 ✅，见《巨潮真实财务源.md》）
> 本文中的命令/工具/表数量为当时口径；当前总口径见《巨潮真实财务源.md》。（2026-12-05）
> 本文专讲第 ③ 格「PIT 财务」：为什么这么做、怎么用、真实数据怎么接。
> 巨潮真实源 **v0.9 已落盘**（XBRL 解析 / 离线回放 / 别名归一 / 披露日锚定）；联网下载默认关闭、PDF 版面抽取仍为 📐。完整用法见《巨潮真实财务源.md》。

---

## 1. 问题：财报会被反复改写

A 股同一份报告期的数据，会因为合并口径变更、会计政策调整、差错更正被多次修改：

```
2024-04-15  披露 2023 年报（首版）
2024-08-20  中报里追溯修正了 2023 年报
2025-04-10  次年年度报告，再修一次
```

如果数据库用 `UPDATE` 覆盖（或只保留 `is_latest=TRUE` 那一行），回测 **2024 年 6 月**时会「看到」2025 年才存在的数字。这和「用前复权价算信号」是同一类错误——**未来函数**，只是发生在财务数据上。

合成数据里的实测（`python scripts/demo.py` 证明 D）：

| as_of | PIT 看到的 2023Q4 净利润 | 版本 |
|---|---|---|
| 2024-04-14 | 无（尚未披露） | — |
| 2024-06-30 | **747.00** | v1 首版 |
| 2024-09-30 | 735.00 | v2 追溯调整 |
| 2025-06-30 | 730.00 | v3 再修正 |

覆盖式表无论 as_of 都返回 `730.00` → 2024-06 回测**错拿 +17.00 亿（+2.33%）**。

---

## 2. 设计：按披露日锚定，版本永不覆盖 ✅

```
L0 raw/source=demo_financial/dataset=financial_disclosure/dt={end}/
    原始披露 payload，append-only，可重放
        ↓
L2 silver_financial_disclosures
    每次披露 × 每条科目一行，version / restated / note 留痕
        ↓
L3 gold_fin_pit
    回测消费表，额外带 is_latest（仅供反例对照，禁止用于回测）
        ↓
PITFinancialQuery.pit(symbol, as_of)
    SQL 硬约束 disclose_date <= as_of + 取每个 (report_period, item) 最新版
```

**两个锚点别搞混**：

- `report_period`（如 `2023Q4`）= 数字描述的是哪段时间
- `disclose_date` = 市场**第一次能看到**这个数字的日子 ← **PIT 只按这个过滤**

`version` 是「该科目的第几次披露」，`restated = version > 1`。同一天出现补充公告时按原始顺序做 tie-break，保证确定性。

### 字段契约

| 表 | 关键字段 |
|---|---|
| `silver_financial_disclosures` | symbol / report_period / disclose_date / statement_type / item / value / version / restated / note + 血缘 |
| `gold_fin_pit` | 同上（去掉 note） + `is_latest` |

`DATASET_KEYS` 主键：`(symbol, report_period, disclose_date, item, version)`，Catalog 视图按它去重。

---

## 3. 怎么用 ✅

### CLI

```bash
# 物化：--end 是「物化基准日」，只收录披露日 <= 该日的版本
python -m finpipe pit --end 2025-12-31
python -m finpipe pit --end 2024-06-30          # 模拟「当时只知道这些」
python -m finpipe pit --end 2025-12-31 --symbols 600519.SH,000001.SZ

# 查询：as_of 是回测调仓日，disclose_date <= as_of 硬约束
python -m finpipe financial --symbol 600519.SH --as-of 2024-06-30 \
  --item net_profit --period 2023Q4 --show-naive
python -m finpipe query "select * from gold_fin_pit order by disclose_date"
```

`--show-naive` 会同时打印「覆盖式表 `is_latest=TRUE` 会错拿到的值」，方便直观对照。

> ⚠️ `pit` 每次运行会清空 PIT 两张表的**全部** `dt` 分区。原因：不同 `--end` 代表不同的「当时能看到的世界」，旧分区里较晚的披露版本若残留，会让 `all_versions` 看到未来版本、`is_latest` 出现多行 TRUE——这是语义污染，不只是重复行。L0 raw 不受影响，仍 append-only 可重放。

### Python API

```python
from datetime import date
from finpipe.financial_pit import PITComputer, PITFinancialQuery

PITComputer().run(end="2025-12-31", source_name="demo_financial")

q = PITFinancialQuery()
rows = q.pit("600519.SH", date(2024, 6, 30), item="net_profit")
val = q.pit_value("600519.SH", "net_profit", date(2024, 6, 30))
roe = q.pit_ratio("600519.SH", "net_profit", "equity", date(2024, 6, 30))
versions = q.all_versions("600519.SH", "2023Q4")       # 审计用，不做 as_of 过滤
naive = q.naive_latest("600519.SH", "net_profit", "2023Q4")  # 反例，禁止回测
```

- `pit()` 的 `as_of` **必填**，SQL 里 `disclose_date <= CAST(? AS DATE)` 由参数绑定，调用方拿不到未来披露
- `pit_value()` 若同一科目有多个报告期，取 `report_period` 最新的那个
- `pit_ratio()` 的分子分母走**同一个 as_of 过滤**，不会「新分子配旧分母」
- `all_versions()` / `naive_latest()` 不做 PIT 过滤，**仅审计与教学，禁止用于回测信号**

### MCP（2 个新工具，共 9 个）

| 工具 | 参数 | 说明 |
|---|---|---|
| `query_pit_financial` | `symbol` / `as_of`（必填），`item` / `report_period` 可选 | PIT 安全查询 |
| `list_financial_disclosures` | `symbol` / `report_period` 可选 | 列出所有披露版本（审计） |

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call",
 "params":{"name":"query_pit_financial",
           "arguments":{"symbol":"600519.SH","as_of":"2024-06-30","item":"net_profit"}}}
```

缺 `as_of` 会返回 `isError: true` + 「缺少必填参数」提示，不会甩裸 KeyError。

---

## 4. 质量校验 ✅

`finpipe pit` 自动跑 `check_pit()`，7 条规则：

| rule | level | 触发 |
|---|---|---|
| `pit_duplicate_version` | ERROR | 同 (symbol, period, 披露日, item, version) 重复 |
| `pit_disclose_before_period_end` | ERROR | 披露日早于报告期结束日（逻辑不可能） |
| `pit_future_disclosure` | ERROR | 披露日晚于物化基准日 |
| `pit_value_null` | ERROR | 数值为空 |
| `pit_version_gap` | ERROR | 版本号不连续 |
| `pit_restatement_flag` | ERROR | `restated` 标记与版本序号不符 |
| `pit_restatement_lost` | ERROR | 实际版本数少于配置声明（疑似被 UPDATE 覆盖） |

`pit_restatement_lost` 的期望来自 `configs/demo_financial.yaml` 的 `expected_versions`，并会随 `--end` 截断与 `--symbols` 过滤自动调整——**用户主动模拟「当时只能看到」不算版本丢失**，但真的误删旧版仍能抓到。

实测：注入「只剩 v3 一行」→ 准确抓到 `pit_restatement_lost`。

---

## 5. 巨潮 PDF / XBRL 真实源接入 ✅ v0.9（离线链路）/ 🟡 联网下载

> **v0.9 更新**：`CninfoXbrlSource` 不再是抛 `NotImplementedError` 的存根，已实现
> XBRL / iXBRL 解析、科目别名归一、披露日 UTC+8 锚定、离线回放与 manifest 哈希。
> **完整架构、配置、证明 I、8 条校验与已知边界见《巨潮真实财务源.md》**，本节只留摘要。

### 当前状态

| 能力 | 状态 |
|---|---|
| XBRL / iXBRL 实例解析（标准库 `xml.etree`） | ✅ 可跑 |
| 科目别名表 `configs/financial_item_alias.yaml` | ✅ 4 个科目 |
| 披露日按公告时间戳 UTC+8 换算 | ✅ 硬约束 |
| 离线回放 `data/raw/cninfo/` + manifest 哈希 | ✅ 可跑 |
| `pit --source cninfo_xbrl`（PITComputer 零改动） | ✅ 可跑 |
| 联网公告下载 `cninfo-fetch` | 🟡 代码已通、默认关闭，需自行确认 ToS |
| PDF 版面科目抽取（Docling） | 📐 未提供，只留痕不猜值 |

### 五步（v0.9 落地对照）

1. **下载公告** → `cninfo-fetch`（默认关闭）；`orgId` 一律走 `topSearch`，不自拼。
2. **结构化** → `parse_xbrl()`：剥命名空间、跳维度上下文、处理 `scale/sign/decimals`、元→亿元换算。不用 Arelle 也能跑。
3. **科目归一** → ✅ `configs/financial_item_alias.yaml` 已落盘，上游变化改配置不改代码。
4. **披露日是命门** → ✅ 只认 `announcement_time_ms` 按 Asia/Shanghai 换算；缺失直接抛错，绝不 fallback 到文件 mtime / 报告期结束日 / 抓取时间。
5. **血缘与失败处理** → ✅ 每条 Disclosure 的 `note` 带 `公告编号|文件sha256前12位|元素名|URL|是否更正`；解析 WARN 全部写进 manifest。

### 快速验证

```bash
python -m finpipe cninfo-status
python -m finpipe cninfo-ingest --sample     # 自造教学 XBRL，非巨潮真实文件
python -m finpipe pit --source cninfo_xbrl --end 2025-12-31
python -m finpipe financial --symbol 600519.SH --as-of 2024-06-30 \
  --item net_profit --period 2023Q4 --show-naive
```

⚠️ 仓库里**没有巨潮真实文件**，`examples/cninfo_sample/` 是自造的最小教学 XBRL，仅用于验证解析链路，禁止当作真财报使用。
