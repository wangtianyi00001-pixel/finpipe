"""MCP 层：协议握手、工具清单、只读闸门、必填参数。"""
from __future__ import annotations

import json

from finpipe.mcp_server import TOOLS, _handle


def _call(method, params=None, mid=1):
    return _handle({"jsonrpc": "2.0", "id": mid, "method": method, "params": params or {}})


def _text(resp) -> str:
    return resp["result"]["content"][0]["text"]


def test_initialize_identifies_server():
    resp = _call("initialize")
    info = resp["result"]["serverInfo"]
    assert info["name"] == "finpipe"
    assert "protocolVersion" in resp["result"]


def test_tools_list_matches_registry():
    resp = _call("tools/list")
    names = [t["name"] for t in resp["result"]["tools"]]
    assert len(names) == 22 == len(TOOLS)
    assert {"query_dataset", "query_pit_financial", "list_datasets", "get_source_health_dashboard"} <= set(names)


def test_unknown_method_returns_error():
    resp = _call("tools/nope")
    assert "error" in resp


def test_query_dataset_rejects_writes():
    for sql in (
        "INSERT INTO bronze_daily VALUES (1)",
        "UPDATE bronze_daily SET close = 1",
        "DELETE FROM bronze_daily",
        "DROP TABLE bronze_daily",
        "ATTACH 'x.duckdb'",
        "CREATE TABLE t (a INT)",
    ):
        resp = _call("tools/call", {"name": "query_dataset", "arguments": {"sql": sql}})
        assert resp["result"]["isError"] is True, sql
        assert "只读" in _text(resp)


def test_query_pit_financial_requires_as_of():
    resp = _call("tools/call", {"name": "query_pit_financial", "arguments": {"symbol": "600519.SH"}})
    assert resp["result"]["isError"] is True
    assert "as_of" in _text(resp)


def test_unknown_tool_returns_error():
    resp = _call("tools/call", {"name": "drop_everything", "arguments": {}})
    assert resp["result"]["isError"] is True
    assert "未知工具" in _text(resp)
