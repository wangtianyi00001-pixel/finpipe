"""调度层：交易日门禁、幂等、失败升级、fail_fast。"""
from __future__ import annotations

from finpipe.scheduler import ScheduleConfig, ScheduleQuery, Scheduler


def test_non_trading_day_skips_everything(seeded):
    r = Scheduler(seeded).tick("2024-01-06")   # 周六
    assert r.skipped > 0
    assert r.succeeded == 0
    assert r.failed == 0


def test_trading_day_runs_tasks(seeded):
    r = Scheduler(seeded).tick("2024-01-31")
    assert r.succeeded > 0
    assert r.failed == 0
    assert r.tasks


def test_second_tick_is_idempotent(seeded):
    Scheduler(seeded).tick("2024-01-31")
    again = Scheduler(seeded).tick("2024-01-31")
    assert again.skipped > 0


def test_repeated_failure_escalates_to_critical(seeded):
    conf = ScheduleConfig.load(seeded)
    conf.tasks = [{"name": "doomed", "kind": "backtest", "enabled": True, "depends_on": []},
                  {"name": "downstream", "kind": "health", "enabled": True, "depends_on": ["doomed"]}]
    conf.strategies = ["__no_such_strategy__"]
    conf.channels = []
    sched = Scheduler(seeded, conf)
    levels = []
    for _ in range(3):
        r = sched.tick("2024-01-30", force=True)
        levels.extend(a["level"] for a in r.alerts)
    assert "CRITICAL" in levels
    # fail_fast：上游失败时下游必须是 skipped
    runs = ScheduleQuery(seeded).runs(on_date="2024-01-30", limit=20)
    assert any(r["task_name"] == "downstream" and r["status"] != "ok" for r in runs)
