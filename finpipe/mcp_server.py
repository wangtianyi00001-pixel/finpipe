"""只读 MCP stdio server（零额外依赖的 JSON-RPC 骨架）。

让 Claude / Cursor 直接查本地数仓，而无需把数据上传到任何云服务。
按行读 JSON-RPC 消息，实现 initialize / tools/list / tools/call。

安全设计：query_dataset 走只读闸门；其余 20 个工具全部走参数化查询；
get_adj_prices 只暴露 BACKTEST_SAFE_COLUMNS；query_pit_financial 的
as_of 是必填参数，SQL 里 disclose_date <= ? 硬约束，拿不到未来披露；
覆盖度三个工具只读持久台账，不触发任何重算或补数写入；回测三个工具
只读已落盘的绩效/净值/订单/成交，不触发任何回测运行（写操作一律走 CLI）；
调度三个工具只读运行台账/告警/看板，不触发任何 tick（调度写操作一律走 CLI）；
模拟盘三个工具只读账户净值/持仓/订单成交，不推进账户、更不下单（一律走 CLI）。
实盘下单能力在本版本中不存在，MCP 里没有任何与实盘相关的工具。
"""

from __future__ import annotations

import json
import re
import sys
from datetime import date

from .adj_factor import AdjFactorComputer
from .config import CFG
from .coverage_ledger import CoverageQuery
from .backtest import BacktestQuery
from .scheduler import ScheduleQuery
from .paper import PaperQuery
from .financial_pit import PITFinancialQuery
from .store import Catalog
from .universe import UniverseQuery

TOOLS = [
    {
        "name": "list_datasets",
        "description": "列出当前可用的数据集视图",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "query_dataset",
        "description": "对本地数仓执行只读 SELECT 查询（禁止任何写操作）",
        "inputSchema": {
            "type": "object",
            "properties": {"sql": {"type": "string"}},
            "required": ["sql"],
        },
    },
    {
        "name": "get_adj_prices",
        "description": "获取后复权价格（回测安全，免疫未来函数）。只返回 *_bwd 列，不含前复权",
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbol": {"type": "string", "description": "股票代码，如 600519.SH"},
                "start": {"type": "string", "description": "开始日期 YYYY-MM-DD"},
                "end": {"type": "string", "description": "结束日期 YYYY-MM-DD"},
            },
            "required": ["symbol", "start", "end"],
        },
    },
    {
        "name": "list_adj_factors",
        "description": "列出除权事件与累积复权因子（审计用）",
        "inputSchema": {
            "type": "object",
            "properties": {"symbol": {"type": "string", "description": "股票代码（可选）"}},
        },
    },
    {
        "name": "get_active_universe",
        "description": "获取截至 as_of 当天真正在市的股票池（退市股保留在库但不进池，防幸存者偏差）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "as_of": {"type": "string", "description": "查询日 YYYY-MM-DD"},
                "include_st": {"type": "boolean", "description": "是否含 ST 股，默认 false"},
                "min_listing_days": {"type": "integer", "description": "最小上市天数，默认 0"},
                "index_code": {"type": "string", "description": "限定指数成分（可选）"},
            },
            "required": ["as_of"],
        },
    },
    {
        "name": "get_index_constituents",
        "description": "获取截至 as_of 的指数历史成分股（杜绝用今天的成分回测历史）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "index_code": {"type": "string", "description": "指数代码，如 000300.SH"},
                "as_of": {"type": "string", "description": "查询日 YYYY-MM-DD"},
                "with_weight": {"type": "boolean", "description": "是否返回权重"},
            },
            "required": ["index_code", "as_of"],
        },
    },
    {
        "name": "get_delisted_stocks",
        "description": "获取退市股列表（含退市日、上市天数、退市原因）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "start": {"type": "string", "description": "退市起始日（可选）"},
                "end": {"type": "string", "description": "退市截止日（可选）"},
            },
        },
    },
    {
        "name": "query_pit_financial",
        "description": "PIT 财务查询：返回截至 as_of 当时已披露的最新财报（硬约束 disclose_date <= as_of，免疫追溯调整）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbol": {"type": "string", "description": "股票代码，如 600519.SH"},
                "as_of": {"type": "string", "description": "回测调仓日 YYYY-MM-DD（必填）"},
                "item": {"type": "string", "description": "科目（可选），如 net_profit / revenue"},
                "report_period": {"type": "string", "description": "报告期（可选），如 2023Q4"},
            },
            "required": ["symbol", "as_of"],
        },
    },
    {
        "name": "list_financial_disclosures",
        "description": "列出财报披露的所有历史版本（审计用，不做 as_of 过滤，禁止用于回测信号）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbol": {"type": "string", "description": "股票代码（可选）"},
                "report_period": {"type": "string", "description": "报告期（可选）"},
            },
        },
    },
    {
        "name": "get_coverage_dashboard",
        "description": "读取覆盖度红黄绿灯看板（只读持久台账，含 overall / data_type / symbol 三层聚合）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "scope": {"type": "string",
                          "description": "all / overall / data_type / symbol，默认 all"},
            },
        },
    },
    {
        "name": "list_coverage_gaps",
        "description": "列出数据缺口（status <> complete 的 cell），可按类型/标的/状态过滤；只读，不触发补数",
        "inputSchema": {
            "type": "object",
            "properties": {
                "data_type": {"type": "string", "description": "price / adj_price / universe / calendar / financial"},
                "symbol": {"type": "string", "description": "股票代码（可选）"},
                "status": {"type": "string", "description": "partial / missing / suspect（可选）"},
                "limit": {"type": "integer", "description": "最多返回条数，默认 20"},
            },
        },
    },
    {
        "name": "get_source_health",
        "description": "读取数据源健康度（延迟 / 错误率 / schema 漂移 / 健康分）",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_source_health_dashboard",
        "description": "源健康度看板：每个数据源的行数/标的数/最新交易日/最近抓取时间，外加最近 20 次运行里的降级记录（只读）",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_backtest_runs",
        "description": "列出已落盘的回测绩效（只读，不触发运行）；lookahead=True 的行是含前视偏差的教学对照",
        "inputSchema": {
            "type": "object",
            "properties": {
                "strategy": {"type": "string", "description": "按策略过滤（可选）"},
                "limit": {"type": "integer", "description": "最多返回条数，默认 20"},
            },
        },
    },
    {
        "name": "get_backtest_equity",
        "description": "读取某次回测的每日净值曲线（只读）",
        "inputSchema": {
            "type": "object",
            "properties": {"run_id": {"type": "string", "description": "回测 run_id"}},
            "required": ["run_id"],
        },
    },
    {
        "name": "get_backtest_trades",
        "description": "读取某次回测的订单或成交明细（只读，含信号留痕与执行延迟）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "description": "回测 run_id"},
                "kind": {"type": "string", "description": "orders / fills，默认 orders"},
                "limit": {"type": "integer", "description": "最多返回条数，默认 50"},
            },
            "required": ["run_id"],
        },
    },
    {
        "name": "get_schedule_status",
        "description": "读取按交易日调度的红黄绿灯看板（只读，不触发 tick）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "date": {"type": "string", "description": "指定 YYYY-MM-DD（可选）"},
                "days": {"type": "integer", "description": "最近几个交易日，默认 10"},
            },
        },
    },
    {
        "name": "list_schedule_alerts",
        "description": "读取告警事件（只读；含升级与通知抑制标记，告警永远落盘可审计）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "level": {"type": "string", "description": "WARN / ERROR / CRITICAL（可选）"},
                "rule": {"type": "string", "description": "按规则过滤（可选）"},
                "limit": {"type": "integer", "description": "最多返回条数，默认 50"},
            },
        },
    },
    {
        "name": "list_schedule_runs",
        "description": "读取任务运行台账（只读；含状态、尝试次数、耗时、失败原因）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "date": {"type": "string", "description": "指定 YYYY-MM-DD（可选）"},
                "task": {"type": "string", "description": "按任务名过滤（可选）"},
                "limit": {"type": "integer", "description": "最多返回条数，默认 50"},
            },
        },
    },
    {
        "name": "get_paper_status",
        "description": "读取模拟盘账户状态（只读：净值/现金/持仓/回撤/挂单数，不推进账户）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "account": {"type": "string", "description": "账户 ID，默认 paper-001"},
            },
        },
    },
    {
        "name": "list_paper_positions",
        "description": "读取模拟盘最新持仓快照（只读；含股数、成本、市值、权重）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "account": {"type": "string", "description": "账户 ID，默认 paper-001"},
                "date": {"type": "string", "description": "指定 YYYY-MM-DD（可选，默认最新）"},
                "limit": {"type": "integer", "description": "最多返回条数，默认 100"},
            },
        },
    },
    {
        "name": "list_paper_trades",
        "description": "读取模拟盘订单或成交明细（只读；含信号留痕与执行延迟）",
        "inputSchema": {
            "type": "object",
            "properties": {
                "account": {"type": "string", "description": "账户 ID，默认 paper-001"},
                "kind": {"type": "string", "description": "orders / fills，默认 fills"},
                "limit": {"type": "integer", "description": "最多返回条数，默认 50"},
            },
        },
    },
]

_WRITE = re.compile(r"\b(insert|update|delete|drop|create|alter|copy|attach|detach|pragma)\b", re.I)


def _reply(msg_id, result=None, error=None) -> dict:
    out = {"jsonrpc": "2.0", "id": msg_id}
    if error is not None:
        out["error"] = {"code": -32603, "message": str(error)}
    else:
        out["result"] = result
    return out


def _handle(msg: dict) -> dict | None:
    method, mid = msg.get("method"), msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        return _reply(mid, {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "finpipe", "version": "0.9.1"},
        })
    if method == "notifications/initialized":
        return None
    if method == "tools/list":
        return _reply(mid, {"tools": TOOLS})
    if method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") or {}
        spec = next((t for t in TOOLS if t["name"] == name), None)
        if spec:
            missing = [k for k in spec["inputSchema"].get("required", []) if k not in args]
            if missing:
                return _reply(mid, {"content": [
                    {"type": "text",
                     "text": f"工具 {name} 缺少必填参数: {', '.join(missing)}"}],
                    "isError": True})
        try:
            cat = Catalog(CFG)
            if name == "list_datasets":
                text = json.dumps({"datasets": cat.available()}, ensure_ascii=False)
            elif name == "query_dataset":
                sql = args.get("sql", "").strip()
                if not sql.lower().startswith("select") or _WRITE.search(sql):
                    raise ValueError("只允许只读 SELECT，且不得包含写操作关键字")
                text = json.dumps({"rows": cat.query(sql)[:200]}, ensure_ascii=False, default=str)
            elif name == "get_adj_prices":
                # 参数化 + 列白名单，双重隔离
                rows = AdjFactorComputer(CFG).backtest_safe_prices(
                    args.get("symbol", ""), args.get("start", ""), args.get("end", ""))
                text = json.dumps({"rows": rows[:200], "count": len(rows)},
                                  ensure_ascii=False, default=str)
            elif name == "list_adj_factors":
                sym = args.get("symbol")
                if sym:
                    sql = "SELECT * FROM silver_adj_factor WHERE symbol = ? ORDER BY ex_date"
                    rows = cat.query_params(sql, [sym])[:200]
                else:
                    rows = cat.query("SELECT * FROM silver_adj_factor ORDER BY symbol, ex_date")[:200]
                text = json.dumps({"rows": rows}, ensure_ascii=False, default=str)
            elif name == "get_active_universe":
                uq = UniverseQuery(CFG)
                as_of = date.fromisoformat(args["as_of"])
                idx = args.get("index_code")
                if idx:
                    rows = uq.get_backtest_universe(
                        as_of, index_code=idx,
                        include_st=bool(args.get("include_st", False)),
                        min_listing_days=int(args.get("min_listing_days", 0)))
                else:
                    rows = uq.get_active_universe(
                        as_of,
                        include_st=bool(args.get("include_st", False)),
                        min_listing_days=int(args.get("min_listing_days", 0)))
                text = json.dumps({"as_of": str(as_of), "count": len(rows),
                                   "rows": rows[:200]}, ensure_ascii=False, default=str)
            elif name == "get_index_constituents":
                as_of = date.fromisoformat(args["as_of"])
                rows = UniverseQuery(CFG).get_index_constituents(
                    args["index_code"], as_of,
                    include_weight=bool(args.get("with_weight", False)))
                text = json.dumps({"as_of": str(as_of), "count": len(rows),
                                   "rows": rows[:200]}, ensure_ascii=False, default=str)
            elif name == "get_delisted_stocks":
                start = date.fromisoformat(args["start"]) if args.get("start") else None
                end = date.fromisoformat(args["end"]) if args.get("end") else None
                rows = UniverseQuery(CFG).get_delisted_stocks(start, end)
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "query_pit_financial":
                q = PITFinancialQuery(CFG)
                as_of = date.fromisoformat(args["as_of"])
                rows = q.pit(args["symbol"], as_of,
                             item=args.get("item"),
                             report_period=args.get("report_period"))
                text = json.dumps({"symbol": args["symbol"], "as_of": str(as_of),
                                   "count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "list_financial_disclosures":
                rows = PITFinancialQuery(CFG).all_versions(
                    symbol=args.get("symbol"),
                    report_period=args.get("report_period"))
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "get_coverage_dashboard":
                scope = args.get("scope", "all")
                if scope not in ("all", "overall", "data_type", "symbol"):
                    raise ValueError("scope 必须是 all / overall / data_type / symbol")
                q = CoverageQuery(CFG)
                rows = q.dashboard(scope=scope)
                text = json.dumps({"scope": scope, "summary": q.summary(),
                                   "rows": rows[:200], "count": len(rows)},
                                  ensure_ascii=False, default=str)
            elif name == "list_coverage_gaps":
                q = CoverageQuery(CFG)
                rows = q.gaps(
                    data_type=args.get("data_type"),
                    symbol=args.get("symbol"),
                    status=args.get("status"),
                    limit=int(args.get("limit", 20)))
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "get_source_health":
                rows = CoverageQuery(CFG).health()
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "get_source_health_dashboard":
                import json as _json

                cat0 = Catalog(CFG)
                try:
                    src_rows = cat0.query(
                        "SELECT source, count(*) AS rows, count(DISTINCT symbol) AS symbols, "
                        "max(trade_date) AS last_trade_date, max(fetched_at) AS last_fetched_at "
                        "FROM bronze_daily GROUP BY source ORDER BY source")
                except Exception:
                    src_rows = []
                fallbacks = []
                man_dir = CFG.meta / "runs"
                if man_dir.exists():
                    for f in sorted(man_dir.glob("*.json"))[-20:]:
                        try:
                            m = _json.loads(f.read_text(encoding="utf-8"))
                        except Exception:
                            continue
                        for fb in m.get("fallbacks") or []:
                            fallbacks.append({**fb, "run_id": m.get("run_id", f.stem)})
                text = _json.dumps({
                    "sources": src_rows,
                    "fallbacks": fallbacks[-20:],
                    "fallback_count": len(fallbacks),
                }, ensure_ascii=False, default=str)
            elif name == "list_backtest_runs":
                rows = BacktestQuery(CFG).performance(
                    strategy=args.get("strategy"), limit=int(args.get("limit", 20)))
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "get_backtest_equity":
                rows = BacktestQuery(CFG).equity(args["run_id"])
                text = json.dumps({"run_id": args["run_id"], "count": len(rows),
                                   "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "get_backtest_trades":
                kind = args.get("kind", "orders")
                if kind not in ("orders", "fills"):
                    raise ValueError("kind 必须是 orders / fills")
                q = BacktestQuery(CFG)
                fn = q.orders if kind == "orders" else q.fills
                rows = fn(args["run_id"], int(args.get("limit", 50)))
                text = json.dumps({"run_id": args["run_id"], "kind": kind,
                                   "count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "get_schedule_status":
                q = ScheduleQuery(CFG)
                rows = q.status(on_date=args.get("date"),
                                days=int(args.get("days", 10)))
                text = json.dumps({"summary": q.summary(
                    days=int(args.get("days", 10))), "count": len(rows),
                    "rows": rows[:200]}, ensure_ascii=False, default=str)
            elif name == "list_schedule_alerts":
                rows = ScheduleQuery(CFG).alerts(
                    level=args.get("level"), rule=args.get("rule"),
                    limit=int(args.get("limit", 50)))
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "list_schedule_runs":
                rows = ScheduleQuery(CFG).runs(
                    on_date=args.get("date"), task=args.get("task"),
                    limit=int(args.get("limit", 50)))
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "get_paper_status":
                s = PaperQuery(CFG).status(args.get("account", "paper-001"))
                text = json.dumps(s, ensure_ascii=False, default=str)
            elif name == "list_paper_positions":
                rows = PaperQuery(CFG).positions(
                    account_id=args.get("account", "paper-001"),
                    on_date=args.get("date"),
                    limit=int(args.get("limit", 100)))
                text = json.dumps({"count": len(rows), "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            elif name == "list_paper_trades":
                kind = args.get("kind", "fills")
                if kind not in ("orders", "fills"):
                    raise ValueError("kind 必须是 orders / fills")
                rows = PaperQuery(CFG).trades(
                    args.get("account", "paper-001"), kind=kind,
                    limit=int(args.get("limit", 50)))
                text = json.dumps({"account": args.get("account", "paper-001"),
                                   "kind": kind, "count": len(rows),
                                   "rows": rows[:200]},
                                  ensure_ascii=False, default=str)
            else:
                raise ValueError(f"未知工具 {name}")
            return _reply(mid, {"content": [{"type": "text", "text": text}], "isError": False})
        except Exception as e:  # noqa: BLE001
            return _reply(mid, {"content": [{"type": "text", "text": str(e)}], "isError": True})
    if mid is None:
        return None
    return _reply(mid, error=f"不支持的方法: {method}")


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        resp = _handle(msg)
        if resp is not None:
            sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
            sys.stdout.flush()
