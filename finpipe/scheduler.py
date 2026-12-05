"""调度与告警（v0.7）。

第 ⑥ 格：把 `coverage` / `backtest` 从「手动敲命令」变成
**按交易日自动刷新 + 异常自动告警 + 全程留痕**。

设计取舍：

- **零重依赖**：不引入 APScheduler。核心是一次纯函数式的 `tick()`，
  由系统 cron / systemd timer 在每个交易日 18:00 调用一次；
  `schedule-start` 只是可选的本地 loop。本地优先的数仓不该依赖常驻守护进程。
- **日历感知**：非交易日（周末 / 节假日）一律跳过，并落一行 `gold_schedule_status`
  说明「为什么没跑」，而不是静默不执行。
- **幂等**：`(trade_date, task_name)` 成功过就跳过；`--force` 才重跑。
  回测用确定性 run_id `sched-{date}-{strategy}`，重跑覆盖而非累积。
- **告警永远落盘**：冷却只抑制「渠道通知」，不抑制留痕。
  同一 `(rule, target)` 累计出现 N 次自动升级到 CRITICAL。
- **fail_fast**：前置任务失败，依赖它的任务 skipped，不带着脏数据继续跑。

三张表：
  silver_schedule_runs   每次 tick 每个任务一行
  silver_alert_events     每条告警一行（永不删改）
  gold_schedule_status    每个交易日一行的红黄绿灯
"""

from __future__ import annotations

import json
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol

from .config import Config
from .quality import Issue, QualityReport
from .store import Catalog, ParquetStore

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None

SCHEDULE_DATASETS = [
    "silver_schedule_runs", "silver_alert_events", "gold_schedule_status",
]
VALID_STATUS = ("success", "failed", "skipped", "dry_run")
VALID_LEVEL = ("WARN", "ERROR", "CRITICAL")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _d(v) -> date:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


def _parse_iso(s: str) -> datetime:
    try:
        return datetime.fromisoformat(str(s)).replace(tzinfo=None)
    except Exception:
        return datetime.min


def _lin(now: str) -> dict:
    return {"source": "scheduler", "data_version": "schedule-v0.7",
            "fetched_at": now}


# ─── 配置 ─────────────────────────────────────────────────────

@dataclass
class ScheduleConfig:
    timezone: str = "Asia/Shanghai"
    calendar_aware: bool = True
    allow_offday: bool = False
    lookback_days: int = 30
    max_retries: int = 2
    retry_backoff_seconds: float = 0.0
    fail_fast: bool = True
    strategies: list[str] = field(default_factory=lambda: ["equal_weight"])
    tasks: list[dict] = field(default_factory=list)
    channels: list[str] = field(default_factory=lambda: ["console", "file"])
    webhook_url: str | None = None
    cooldown_minutes: int = 30
    escalate_after: int = 3
    stale_days: int = 5
    rules: dict = field(default_factory=dict)
    # 行情刷新任务用：默认走真实源，失败降级到 baostock
    source: str = "demo"
    fallback_source: str | None = None
    symbols: list[str] = field(default_factory=lambda: ["600519.SH", "000001.SZ"])
    refresh_days: int = 10

    @classmethod
    def load(cls, cfg: Config, **overrides) -> "ScheduleConfig":
        y = cfg.load_yaml(cfg.schedule_file)
        s, a = y.get("scheduler") or {}, y.get("alerts") or {}
        base = cls(
            timezone=str(s.get("timezone", "Asia/Shanghai")),
            calendar_aware=bool(s.get("calendar_aware", True)),
            allow_offday=bool(s.get("allow_offday", False)),
            lookback_days=int(s.get("lookback_days", 30)),
            max_retries=int(s.get("max_retries", 2)),
            retry_backoff_seconds=float(s.get("retry_backoff_seconds", 0)),
            fail_fast=bool(s.get("fail_fast", True)),
            strategies=list(s.get("strategies") or ["equal_weight"]),
            tasks=[dict(t) for t in (y.get("tasks") or [])],
            channels=list(a.get("channels") or ["console", "file"]),
            webhook_url=a.get("webhook_url") or None,
            cooldown_minutes=int(a.get("cooldown_minutes", 30)),
            escalate_after=int(a.get("escalate_after", 3)),
            stale_days=int(a.get("stale_days", 5)),
            source=str(s.get("source", "demo")),
            fallback_source=(s.get("fallback_source") if s.get("fallback_source") is not None else None),
            symbols=list(s.get("symbols") or ["600519.SH", "000001.SZ"]),
            refresh_days=int(s.get("refresh_days", 10)),
            rules=dict(a.get("rules") or {}),
        )
        for k, v in overrides.items():
            if v is not None and hasattr(base, k):
                setattr(base, k, v)
        base.validate()
        return base

    def validate(self) -> None:
        if self.lookback_days < 1:
            raise ValueError("lookback_days 必须 >= 1")
        if self.max_retries < 0:
            raise ValueError("max_retries 不能为负")
        if self.escalate_after < 2:
            raise ValueError("escalate_after 必须 >= 2")
        if self.cooldown_minutes < 0:
            raise ValueError("cooldown_minutes 不能为负")
        if not self.tasks:
            raise ValueError("tasks 不能为空")
        names = [t["name"] for t in self.tasks]
        if len(names) != len(set(names)):
            raise ValueError("任务名不能重复")
        known = set(names)
        for t in self.tasks:
            if t.get("kind") not in ("coverage", "backtest", "health", "paper", "refresh"):
                raise ValueError(f"任务 {t['name']} 的 kind 不支持")
            for dep in t.get("depends_on") or []:
                if dep not in known:
                    raise ValueError(f"任务 {t['name']} 依赖了不存在的 {dep}")
        for c in self.channels:
            if c not in ("console", "file", "webhook"):
                raise ValueError(f"未知告警通道 {c}")
        for rule, level in self.rules.items():
            if level not in VALID_LEVEL[:2]:
                raise ValueError(f"规则 {rule} 的基础 level 必须是 WARN / ERROR")

    def today(self) -> date:
        if ZoneInfo is not None:
            try:
                return datetime.now(timezone.utc).astimezone(
                    ZoneInfo(self.timezone)).date()
            except Exception:
                pass
        return (datetime.now(timezone.utc) + timedelta(hours=8)).date()


# ─── 交易日历门禁 ─────────────────────────────────────────────

class TradingDayGate:
    """优先读落盘的真实日历视图；未物化时退回配置日历并给 WARN。

    「按交易日自动刷新」最容易错的地方就是直接 cron 每天跑——
    周末和节假日会产出语义为空的快照，还会把 coverage 的单一区间
    快照反复清空重写（ADR-020）。
    """

    def __init__(self, cfg: Config, conf: ScheduleConfig):
        self.cfg, self.conf = cfg, conf
        self.cat = Catalog(cfg)
        self.notes: list[str] = []
        self._from_view = "silver_trade_calendar" in set(self.cat.available())
        self._table: dict[date, bool] = {}
        from .universe import TradeCalendar
        self._fallback = TradeCalendar(cfg)
        if self._from_view:
            for r in self.cat.query(
                    "SELECT trade_date, is_open FROM silver_trade_calendar"):
                self._table[_d(r["trade_date"])] = bool(r["is_open"])
        else:
            self.notes.append("silver_trade_calendar 未物化，改用 trade_calendar.yaml 判定")

    def is_open(self, d: date) -> bool:
        if not self.conf.calendar_aware:
            return True
        if self._from_view and d in self._table:
            return self._table[d]
        # 视图只覆盖已物化区间；区间外（如 2024-01-01 元旦）必须查配置日历，
        # 不能简单判 weekday —— 否则法定假日会被当成交易日跑一轮空快照。
        self.notes.append(
            f"{d} 不在日历视图覆盖范围内，改用 trade_calendar.yaml 判定")
        return self._fallback.is_open(d)


# ─── 任务 ─────────────────────────────────────────────────────

@dataclass
class TaskOutcome:
    status: str = "success"
    detail: str = ""
    alerts: list[dict] = field(default_factory=list)


class TaskFailure(Exception):
    pass


class TaskContext:
    """一次 tick 的共享上下文：滚动窗口 + 复用的 BacktestDataFeed。

    三个策略共用同一个 feed（也就共用同一个 DuckDB 连接），
    避免每个策略各建一次 20 个 Parquet 视图（v0.6 ADR-024 的延续）。
    """

    def __init__(self, cfg: Config, conf: ScheduleConfig, trade_date: date,
                 gate: "TradingDayGate | None" = None):
        self.cfg, self.conf, self.trade_date = cfg, conf, trade_date
        self.end = trade_date
        self.start = trade_date - timedelta(days=conf.lookback_days)
        self.notes: list[str] = []
        self.data_max: date | None = None
        # 滚动窗口不能早于日历已物化区间，否则 calendar 类会凭空多出
        # 「应有但没落盘」的 cell，把覆盖率误判成缺口（v0.5 期望集合语义）。
        if gate is not None and gate._from_view and gate._table:
            lo, hi = min(gate._table), max(gate._table)
            self.data_max = hi
            if self.start < lo:
                self.notes.append(
                    f"滚动窗口起点 {self.start} 对齐到日历最早日 {lo}")
                self.start = lo
            if trade_date > hi:
                self.notes.append(
                    f"调度日 {trade_date} 超出已落盘数据末日 {hi}，按现有数据刷新")
        self._feed = None

    @property
    def start_s(self) -> str:
        return self.start.isoformat()

    @property
    def end_s(self) -> str:
        return self.end.isoformat()

    def feed(self):
        if self._feed is None:
            from .backtest import BacktestDataFeed
            self._feed = BacktestDataFeed(self.cfg, self.start_s, self.end_s)
        return self._feed

    def dispose(self) -> None:
        if self._feed is not None:
            self._feed.dispose()
            self._feed = None


class ScheduledTask(Protocol):
    name: str
    kind: str

    def run(self, ctx: TaskContext) -> TaskOutcome: ...


class CoverageTask:
    name, kind = "coverage", "coverage"

    def run(self, ctx):
        from .coverage_ledger import CoverageComputer
        res = CoverageComputer(ctx.cfg).run(ctx.start_s, ctx.end_s)
        if res.report.errors:
            raise TaskFailure(f"覆盖度台账校验 ERROR {res.report.errors}")
        alerts = []
        if res.overall_light == "红":
            alerts.append(dict(rule="coverage_red", target="overall",
                               message=f"总覆盖率 {res.overall_ratio:.2%} 红灯"
                                       f" / {res.n_cells} cells"))
        elif res.overall_light == "黄":
            alerts.append(dict(rule="coverage_yellow", target="overall",
                               message=f"总覆盖率 {res.overall_ratio:.2%} 黄灯"))
        return TaskOutcome(
            "success",
            f"{res.overall_ratio:.2%} [{res.overall_light}] / {res.n_cells} cells"
            f" / ERROR {res.report.errors}",
            alerts)


class BacktestTask:
    name, kind = "backtest", "backtest"

    def run(self, ctx):
        from .backtest import BacktestConfig, BacktestEngine
        conf = BacktestConfig.load(ctx.cfg)
        eng = BacktestEngine(ctx.cfg)
        feed = ctx.feed()
        details, alerts = [], []
        for strategy in ctx.conf.strategies:
            # 确定性 run_id：同一交易日重跑覆盖，不累积历史 run
            rid = f"sched-{ctx.trade_date.isoformat()}-{strategy}"
            r = eng.run(strategy, ctx.start_s, ctx.end_s, conf=conf,
                        run_id=rid, feed=feed, audit=True)
            details.append(f"{strategy} {r.performance.total_return:+.2%}")
            if r.report.errors:
                alerts.append(dict(
                    rule="backtest_error", target=strategy,
                    message=f"{strategy} 校验 ERROR {r.report.errors} / run_id={rid}"))
        return TaskOutcome("success",
                           f"{len(details)} 策略 · " + " / ".join(details),
                           alerts)


class HealthTask:
    name, kind = "health", "health"

    def run(self, ctx):
        from .coverage_ledger import CoverageQuery
        rows = CoverageQuery(ctx.cfg).health()
        alerts = []
        for r in rows:
            target = f"{r['source']}/{r['data_type']}"
            if int(r["lag_days"]) > ctx.conf.stale_days:
                alerts.append(dict(rule="data_stale", target=target,
                                   message=f"滞后 {r['lag_days']} 天 "
                                           f"(阈值 {ctx.conf.stale_days})"))
            if r["light"] == "红":
                alerts.append(dict(rule="data_stale", target=target,
                                   message=f"源健康度红灯 score={r['health_score']}"))
        return TaskOutcome("success",
                           f"{len(rows)} 个源 / 滞后告警 {len(alerts)} 条",
                           alerts)


class PaperTask:
    """可选的调度驱动模拟盘推进（默认 enabled=false，见 configs/schedule.yaml）。

    账户事实只追加，与「通用派生层刷新」语义不同，所以默认不挂进调度：
    改 enabled=true 即启用，代码路径与 `paper-run` 完全一致。
    """

    name, kind = "paper", "paper"

    def run(self, ctx):
        from .paper import PaperRunner, PaperConfig, PaperQuery
        conf = PaperConfig.load(ctx.cfg)
        res = PaperRunner(ctx.cfg, conf).run(
            end=ctx.trade_date, feed=ctx.feed())
        if res.report.errors:
            raise TaskFailure(f"模拟盘校验 ERROR {res.report.errors}")
        alerts = []
        detail = f"{len(res.steps)} 日增量推进"
        if res.steps:
            rec = PaperQuery(ctx.cfg).reconcile(
                conf=conf, start=conf.start_date,
                end=ctx.trade_date.isoformat())
            detail += (f" / 逐日对账 aligned={rec['aligned']} "
                       f"diff={rec['max_abs_diff']:.6f}")
            if not rec["aligned"]:
                alerts.append(dict(
                    rule="paper_reconcile_drift", target=conf.account_id,
                    message=f"模拟盘与回测逐日净值不一致，"
                            f"max_abs_diff={rec['max_abs_diff']}"))
        else:
            detail += "（无新交易日，幂等跳过）"
        return TaskOutcome("success", detail, alerts)


class RefreshTask:
    """按交易日刷新真实行情（L0→L1），失败自动降级并留痕。"""
    name, kind = "refresh", "refresh"

    def run(self, ctx):
        from datetime import timedelta

        from .pipeline import DailyPipeline
        end = ctx.trade_date
        start = end - timedelta(days=ctx.conf.refresh_days)
        pipe = DailyPipeline(ctx.cfg, ctx.conf.source)
        res = pipe.run(ctx.conf.symbols, start.isoformat(), end.isoformat(),
                       fallback_source=ctx.conf.fallback_source)
        if res.report.errors:
            raise TaskFailure(f"刷新后质量校验 ERROR {res.report.errors}")
        alerts = []
        for f in res.fallbacks:
            alerts.append(dict(rule="source_fallback", target=f["symbol"],
                               message=f"{f['from']} 失败，已用 {f['to']}: {f['error']}"))
        out = f"{res.rows} 行 / {len(ctx.conf.symbols)} 只 / 源 {ctx.conf.source}"
        if res.fallbacks:
            out += f" / 降级 {len(res.fallbacks)}"
        return TaskOutcome("success", out, alerts)


TASK_CLASSES: dict[str, type] = {
    "coverage": CoverageTask,
    "refresh": RefreshTask,
    "backtest": BacktestTask,
    "health": HealthTask,
    "paper": PaperTask,
}


# ─── 告警 ─────────────────────────────────────────────────────

class AlertManager:
    """告警永远落盘；冷却只抑制渠道通知，不抑制留痕。

    occurrence 按 (rule, target) 累计（跨交易日），达到 escalate_after
    自动升级到 CRITICAL。这样「同一个问题反复出现」不会被冷却机制藏起来。
    """

    def __init__(self, cfg: Config, conf: ScheduleConfig, trade_date: date,
                 dry_run: bool = False):
        self.cfg, self.conf, self.trade_date = cfg, conf, trade_date
        self.dry_run = dry_run
        self.events: list[dict] = []
        self._occ: dict[str, int] = {}
        self._last_notified: dict[str, datetime] = {}
        self._load_history()

    def _load_history(self) -> None:
        cat = Catalog(self.cfg)
        if "silver_alert_events" not in set(cat.available()):
            return
        for r in cat.query(
                "SELECT rule, target, occurrence, created_at, suppressed "
                "FROM silver_alert_events"):
            key = f"{r['rule']}|{r['target']}"
            self._occ[key] = max(self._occ.get(key, 0), int(r["occurrence"]))
            if not r["suppressed"]:
                ts = _parse_iso(r["created_at"])
                if ts > self._last_notified.get(key, datetime.min):
                    self._last_notified[key] = ts

    def emit(self, rule: str, target: str, message: str,
             level: str | None = None) -> dict:
        base = level or self.conf.rules.get(rule, "WARN")
        key = f"{rule}|{target}"
        occ = self._occ.get(key, 0) + 1
        self._occ[key] = occ
        escalated = occ >= self.conf.escalate_after
        final_level = "CRITICAL" if escalated else base

        now_dt = datetime.now(timezone.utc).replace(tzinfo=None)
        last = self._last_notified.get(key)
        cooldown_hit = (last is not None and
                        (now_dt - last).total_seconds() < self.conf.cooldown_minutes * 60)
        # 升级必须通知；其余重复只在冷却期内静默（仍落盘）
        suppressed = bool(cooldown_hit and not escalated)

        ev = {
            "alert_id": f"al-{_now()}-{uuid.uuid4().hex[:8]}",
            "trade_date": self.trade_date,
            "rule": rule, "target": target, "level": final_level,
            "message": message, "occurrence": occ,
            "escalated": escalated, "suppressed": suppressed,
            "dedup_key": key, "channels": ",".join(self.conf.channels),
            "created_at": _iso(), "acknowledged": False,
        }
        self.events.append(ev)
        if not suppressed:
            self._last_notified[key] = now_dt
            self._notify(ev)
        return ev

    def _notify(self, ev: dict) -> None:
        if self.dry_run:
            return
        tag = "CRITICAL" if ev["escalated"] else ev["level"]
        line = (f"[{tag}] {ev['rule']} · {ev['target']} · {ev['message']}"
                f" (第 {ev['occurrence']} 次)")
        for ch in self.conf.channels:
            if ch == "console":
                print(f"  ⚠ {line}")
            elif ch == "file":
                d = self.cfg.meta / "alerts"
                d.mkdir(parents=True, exist_ok=True)
                with (d / f"{self.trade_date.isoformat()}.jsonl").open(
                        "a", encoding="utf-8") as f:
                    f.write(json.dumps(ev, ensure_ascii=False, default=str) + "\n")
            elif ch == "webhook" and self.conf.webhook_url:
                # 存根：默认不发网络请求；只有显式配置 url 才尝试。
                self._webhook(ev)

    def _webhook(self, ev: dict) -> None:
        import urllib.request
        try:
            req = urllib.request.Request(
                self.conf.webhook_url,
                data=json.dumps(ev, ensure_ascii=False, default=str).encode("utf-8"),
                headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=3) as resp:
                resp.read()
        except Exception as e:  # 网络失败不能拖垮调度
            print(f"  [WARN] webhook 发送失败: {e}")

    def persist(self, now: str) -> None:
        if self.dry_run or not self.events:
            return
        ParquetStore(self.cfg).write(
            "silver", "silver_alert_events",
            [{**e, **_lin(now)} for e in self.events],
            self.trade_date.isoformat())


# ─── 结果 ─────────────────────────────────────────────────────

@dataclass
class TickResult:
    trade_date: date
    is_trading_day: bool
    dry_run: bool
    tasks: list[dict] = field(default_factory=list)
    alerts: list[dict] = field(default_factory=list)
    light: str = "绿"
    duration_ms: int = 0
    note: str = ""
    report: QualityReport = field(default_factory=QualityReport)

    @property
    def succeeded(self) -> int:
        return sum(t["status"] == "success" for t in self.tasks)

    @property
    def failed(self) -> int:
        return sum(t["status"] == "failed" for t in self.tasks)

    @property
    def skipped(self) -> int:
        return sum(t["status"] == "skipped" for t in self.tasks)

    def render(self) -> str:
        head = (f"✓ schedule tick | {self.trade_date} "
                f"({'交易日' if self.is_trading_day else '非交易日'})"
                f"{' [DRY-RUN]' if self.dry_run else ''} | 灯 {self.light}"
                f" | 耗时 {self.duration_ms} ms")
        lines = [head]
        if self.note:
            lines.append(f"  {self.note}")
        lines.append(f"  任务 {len(self.tasks)} 个: 成功 {self.succeeded} "
                     f"/ 失败 {self.failed} / 跳过 {self.skipped}")
        for t in self.tasks:
            mark = {"success": "●", "failed": "○", "skipped": "◐",
                    "dry_run": "◇"}.get(t["status"], "?")
            extra = f" · {t['detail']}" if t.get("detail") else ""
            lines.append(f"    {mark} {t['task_name']:20s} {t['status']:8s}{extra}")
        if self.alerts:
            lines.append(f"  告警 {len(self.alerts)} 条:")
            for a in self.alerts[:8]:
                lines.append(f"    [{a['level']}] {a['rule']} · {a['target']} "
                             f"· 第{a['occurrence']}次"
                             f"{' [升级]' if a['escalated'] else ''}"
                             f"{' [通知抑制]' if a['suppressed'] else ''}")
        else:
            lines.append("  告警 0 条")
        lines.append("  " + self.report.render().replace("\n", "\n  "))
        return "\n".join(lines)


# ─── 调度器 ───────────────────────────────────────────────────

class Scheduler:
    """一次 tick = 一次完整判定。由外部 timer 驱动，本身无常驻状态。"""

    def __init__(self, cfg: Config | None = None,
                 conf: ScheduleConfig | None = None):
        self.cfg = cfg or Config()
        self.cfg.init_dirs()
        self.conf = conf or ScheduleConfig.load(self.cfg)
        self.store = ParquetStore(self.cfg)
        self.cat = Catalog(self.cfg)

    def _succeeded_today(self, trade_date: date) -> set[str]:
        """一次查询取出当日已成功的任务名（视图只重建一次）。"""
        if "silver_schedule_runs" not in set(self.cat.available()):
            return set()
        rows = self.cat.query_params(
            "SELECT task_name, status, finished_at FROM silver_schedule_runs "
            "WHERE trade_date = CAST(? AS DATE) ORDER BY finished_at",
            [trade_date])
        latest: dict[str, str] = {}
        for r in rows:
            latest[r["task_name"]] = r["status"]
        return {k for k, v in latest.items() if v == "success"}

    def tick(self, on_date: str | date | None = None,
             dry_run: bool = False, force: bool = False,
             only: str | None = None) -> TickResult:
        t0 = time.time()
        d = _d(on_date) if on_date else self.conf.today()
        gate = TradingDayGate(self.cfg, self.conf)
        is_open = gate.is_open(d)
        note = "; ".join(gate.notes)

        if not is_open and not self.conf.allow_offday:
            tasks = [{"task_name": t["name"], "status": "skipped",
                      "detail": "非交易日，按日历门禁跳过", "attempts": 0}
                     for t in self.conf.tasks]
            res = TickResult(d, False, dry_run, tasks, [], "绿",
                             int((time.time() - t0) * 1000), note or "非交易日")
            res.report = check_schedule([], [], self._status_row(res), self.conf)
            if not dry_run:
                self._persist_runs(res, [])
                # 非交易日也必须留一行看板，回答「今天为什么没跑」，
                # 而不是静默跳过让运维以为调度挂了。
                self.store.write("gold", "gold_schedule_status",
                                 [self._status_row(res)], d.isoformat())
            return res
        if not is_open and self.conf.allow_offday:
            note = (note + "; " if note else "") + "allow_offday=true 强制在非交易日执行"

        ctx = TaskContext(self.cfg, self.conf, d, gate=gate)
        if ctx.notes:
            note = (note + "; " if note else "") + "; ".join(ctx.notes)
        alerter = AlertManager(self.cfg, self.conf, d, dry_run)
        done_today = self._succeeded_today(d)
        if not is_open and self.conf.allow_offday:
            alerter.emit("offday_forced", "calendar",
                         f"{d} 非交易日被强制调度", "WARN")

        task_rows: list[dict] = []
        failed_names: set[str] = set()
        try:
            for spec in self.conf.tasks:
                name, kind = spec["name"], spec["kind"]
                started, attempts, err = _iso(), 0, ""
                row = {"trade_date": d, "task_name": name,
                       "status": "skipped", "detail": "", "attempts": 0,
                       "started_at": started, "finished_at": started,
                       "duration_ms": 0, "error_message": "",
                       "is_trading_day": is_open, "dry_run": dry_run}

                if only and name != only:
                    row["detail"] = f"--only {only}，未选中"
                    task_rows.append(row)
                    continue
                if not spec.get("enabled", True):
                    row["detail"] = "任务未启用"
                    task_rows.append(row)
                    continue
                if dry_run:
                    row.update(status="dry_run", detail="dry-run，仅输出计划")
                    task_rows.append(row)
                    continue
                if not force and name in done_today:
                    row["detail"] = "幂等：本交易日已成功"
                    task_rows.append(row)
                    continue
                deps = spec.get("depends_on") or []
                blocked = failed_names & set(deps) if not only else set()
                if self.conf.fail_fast and blocked:
                    row["detail"] = f"前置任务失败: {', '.join(sorted(blocked))}"
                    task_rows.append(row)
                    continue

                ts = time.time()
                outcome = None
                last_exc = None
                for attempt in range(1, self.conf.max_retries + 2):
                    attempts = attempt
                    try:
                        outcome = TASK_CLASSES[kind]().run(ctx)
                        break
                    except Exception as e:
                        last_exc = e
                        if attempt <= self.conf.max_retries and self.conf.retry_backoff_seconds:
                            time.sleep(self.conf.retry_backoff_seconds)
                row["attempts"] = attempts
                row["duration_ms"] = int((time.time() - ts) * 1000)
                row["finished_at"] = _iso()
                if outcome is None:
                    err = f"{type(last_exc).__name__}: {last_exc}" if last_exc else "未知失败"
                    row.update(status="failed", error_message=err,
                               detail=f"{attempts} 次尝试均失败")
                    failed_names.add(name)
                    alerter.emit("task_failed", name, err)
                else:
                    row.update(status=outcome.status, detail=outcome.detail)
                    for a in outcome.alerts:
                        alerter.emit(**a)
                task_rows.append(row)
        finally:
            ctx.dispose()

        tasks_simple = [{"task_name": r["task_name"], "status": r["status"],
                         "detail": r["detail"]} for r in task_rows]
        alerts = alerter.events if not dry_run else []
        level_counts = [a["level"] for a in alerts]
        if (any(r["status"] == "failed" for r in task_rows)
                or "CRITICAL" in level_counts or "ERROR" in level_counts):
            light = "红"
        elif "WARN" in level_counts or any(
                r["status"] == "skipped" and r["detail"] and
                "幂等" not in r["detail"] and "--only" not in r["detail"]
                and "未启用" not in r["detail"] for r in task_rows):
            light = "黄"
        else:
            light = "绿"

        res = TickResult(d, is_open, dry_run, tasks_simple, alerts, light,
                         int((time.time() - t0) * 1000), note)
        status_row = self._status_row(res)
        res.report = check_schedule(task_rows, alerts, status_row, self.conf)
        if not dry_run:
            self._persist_runs(res, task_rows)
            alerter.persist(_now())
            self.store.write("gold", "gold_schedule_status", [status_row],
                             d.isoformat())
        return res

    def _status_row(self, res: TickResult) -> dict:
        return {
            "trade_date": res.trade_date,
            "is_trading_day": res.is_trading_day,
            "tasks_total": len(res.tasks),
            "succeeded": res.succeeded, "failed": res.failed,
            "skipped": res.skipped, "alerts": len(res.alerts),
            "critical_alerts": sum(a["level"] == "CRITICAL" for a in res.alerts),
            "duration_ms": res.duration_ms, "light": res.light,
            "note": res.note, "generated_at": _iso(), **_lin(_now()),
        }

    def _persist_runs(self, res: TickResult, task_rows: list[dict]) -> None:
        now = _now()
        rows = []
        for r in (task_rows or [{"task_name": t["task_name"], "status": "skipped",
                                "detail": t.get("detail", "非交易日"),
                                "attempts": 0, "started_at": _iso(),
                                "finished_at": _iso(), "duration_ms": 0,
                                "error_message": "", "is_trading_day": False,
                                "dry_run": res.dry_run} for t in res.tasks]):
            rows.append({
                "trade_date": res.trade_date,
                "task_name": r["task_name"], "status": r["status"],
                "attempts": int(r.get("attempts", 0)),
                "started_at": r.get("started_at", _iso()),
                "finished_at": r.get("finished_at", _iso()),
                "duration_ms": int(r.get("duration_ms", 0)),
                "error_message": r.get("error_message", ""),
                "detail": r.get("detail", ""),
                "is_trading_day": bool(r.get("is_trading_day", res.is_trading_day)),
                "dry_run": bool(r.get("dry_run", res.dry_run)),
                **_lin(now),
            })
        self.store.write("silver", "silver_schedule_runs", rows,
                         res.trade_date.isoformat())

    def run_loop(self, interval_seconds: float = 60,
                 max_ticks: int | None = None,
                 dry_run: bool = False) -> int:
        """可选的本地 loop。生产环境更推荐系统 cron 调 `finpipe schedule`。"""
        n = 0
        while max_ticks is None or n < max_ticks:
            res = self.tick(dry_run=dry_run)
            print(res.render())
            n += 1
            if max_ticks is None or n < max_ticks:
                time.sleep(interval_seconds)
        return n


# ─── 质量校验 ─────────────────────────────────────────────────

def check_schedule(run_rows: list[dict], alert_rows: list[dict],
                   status_row: dict, conf: ScheduleConfig) -> QualityReport:
    """调度层自身校验：状态枚举、灯与失败一致、升级、非交易日门禁。"""
    out: list[Issue] = []
    seen: set[tuple] = set()
    for r in run_rows:
        key = (r["trade_date"], r["task_name"])
        if key in seen:
            out.append(Issue("ERROR", "sched_duplicate_task", None,
                             f"{key[1]} 在同一 tick 出现多次"))
        seen.add(key)
        if r["status"] not in VALID_STATUS:
            out.append(Issue("ERROR", "sched_invalid_status", None,
                             f"{key[1]} 未知 status={r['status']}"))
        if r["status"] == "failed" and not r.get("error_message"):
            out.append(Issue("ERROR", "sched_failed_without_error", None,
                             f"{key[1]} 失败但无错误信息"))

    occ: dict[str, int] = {}
    for a in alert_rows:
        if a["level"] not in VALID_LEVEL:
            out.append(Issue("ERROR", "sched_invalid_level", None,
                             f"未知 level={a['level']}"))
        k = a["dedup_key"]
        n = occ.get(k, 0) + 1
        occ[k] = n
        if int(a["occurrence"]) < n:
            out.append(Issue("ERROR", "sched_occurrence_regress", None,
                             f"{k} occurrence 未单调递增"))
        want = int(a["occurrence"]) >= conf.escalate_after
        if bool(a["escalated"]) != want:
            out.append(Issue("ERROR", "sched_escalation_mismatch", None,
                             f"{k} 第{a['occurrence']}次 升级标记错误"))
        if a["escalated"] and a["level"] != "CRITICAL":
            out.append(Issue("ERROR", "sched_escalation_level", None,
                             f"{k} 已升级但 level={a['level']}"))

    # fail_fast：有失败任务时，声明依赖的任务必须 skipped
    failed = {r["task_name"] for r in run_rows if r["status"] == "failed"}
    for spec in conf.tasks:
        for dep in spec.get("depends_on") or []:
            if dep in failed:
                hit = next((r for r in run_rows
                            if r["task_name"] == spec["name"]), None)
                if hit and hit["status"] != "skipped" and conf.fail_fast:
                    out.append(Issue("ERROR", "sched_fail_fast_violation", None,
                                     f"{spec['name']} 前置失败却仍执行"))

    total = int(status_row.get("tasks_total", 0))
    parts = sum(int(status_row.get(k, 0))
                for k in ("succeeded", "failed", "skipped"))
    parts += sum(r["status"] == "dry_run" for r in run_rows)
    if total and parts != total:
        out.append(Issue("ERROR", "sched_status_sum", None,
                         f"任务状态合计 {parts} ≠ {total}"))
    if (not status_row.get("is_trading_day")
            and int(status_row.get("succeeded", 0)) > 0
            and not conf.allow_offday):
        out.append(Issue("ERROR", "sched_offday_executed", None,
                         "非交易日却有任务执行"))
    want_light = "红" if (int(status_row.get("failed", 0)) > 0 or
                          any(a["level"] in ("ERROR", "CRITICAL")
                              for a in alert_rows)) else "绿"
    if want_light == "红" and status_row.get("light") != "红":
        out.append(Issue("ERROR", "sched_light_mismatch", None,
                         "有失败/ERROR 告警却未亮红灯"))
    return QualityReport(checked_rows=len(run_rows) + len(alert_rows), issues=out)


# ─── 查询接口 ─────────────────────────────────────────────────

class ScheduleQuery:
    """调度看板 / 运行台账 / 告警的只读查询（CLI / MCP 共用）。"""

    def __init__(self, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.catalog = Catalog(self.cfg)

    def _q(self, sql: str, params: list,
           allow_missing: bool = True) -> list[dict]:
        """查询只读台账。「还没跑过调度」「零告警」都是正常状态，
        缺表时返回空列表，不该抛错让 CLI / MCP 误报失败。"""
        needed = set(re.findall(r"\b((?:bronze|silver|gold)_\w+)\b", sql))
        missing = sorted(needed - set(self.catalog.available()))
        if missing:
            if allow_missing:
                return []
            raise RuntimeError(
                f"缺少数据集 {', '.join(missing)}；先执行: python -m finpipe schedule")
        return self.catalog.query_params(sql, params)

    def status(self, on_date: str | date | None = None,
               days: int = 10) -> list[dict]:
        if on_date:
            return self._q(
                "SELECT * FROM gold_schedule_status "
                "WHERE trade_date = CAST(? AS DATE)", [_d(on_date)])
        return self._q(
            "SELECT * FROM gold_schedule_status "
            "ORDER BY trade_date DESC LIMIT ?", [int(days)])

    def runs(self, on_date: str | date | None = None,
             task: str | None = None, limit: int = 50) -> list[dict]:
        sql = "SELECT * FROM silver_schedule_runs WHERE 1=1 "
        params: list = []
        if on_date:
            sql += " AND trade_date = CAST(? AS DATE) "; params.append(_d(on_date))
        if task:
            sql += " AND task_name = ? "; params.append(task)
        sql += " ORDER BY trade_date DESC, task_name LIMIT ?"
        params.append(int(limit))
        return self._q(sql, params)

    def alerts(self, level: str | None = None, rule: str | None = None,
               trade_date: str | date | None = None,
               limit: int = 50) -> list[dict]:
        sql = "SELECT * FROM silver_alert_events WHERE 1=1 "
        params: list = []
        if level:
            if level not in VALID_LEVEL:
                raise ValueError(f"level 必须是 {VALID_LEVEL} 之一")
            sql += " AND level = ? "; params.append(level)
        if rule:
            sql += " AND rule = ? "; params.append(rule)
        if trade_date:
            sql += " AND trade_date = CAST(? AS DATE) "
            params.append(_d(trade_date))
        sql += " ORDER BY created_at DESC, alert_id DESC LIMIT ?"
        params.append(int(limit))
        return self._q(sql, params)

    def summary(self, days: int = 10) -> dict:
        rows = self.status(days=days)
        if not rows:
            return {}
        return {
            "days": len(rows),
            "trading_days": sum(bool(r["is_trading_day"]) for r in rows),
            "tasks_succeeded": sum(int(r["succeeded"]) for r in rows),
            "tasks_failed": sum(int(r["failed"]) for r in rows),
            "alerts": sum(int(r["alerts"]) for r in rows),
            "red_days": sum(r["light"] == "红" for r in rows),
            "latest": rows[0],
        }
