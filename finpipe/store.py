"""落盘层：L0 append-only / L1-L3 Parquet(zstd) 分片 / DuckDB 查询视图。

血缘三元组 (source, data_version, fetched_at) 由 pipeline 注入每一行，
出问题可定位「哪天从哪个源拉的哪一版」。
"""

from __future__ import annotations

import gzip
import json
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from .config import Config
from .schema import DATASET_KEYS, SCHEMAS


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


class RawStore:
    """L0：原始响应 append-only，永不修改。文件名自带时间戳+uuid，天然不覆盖。"""

    def __init__(self, cfg: Config):
        self.cfg = cfg

    def append(self, source: str, dataset: str, payload: list[dict],
               fetched_at: str, data_version: str, run_dt: str) -> Path:
        d = self.cfg.raw / f"source={source}" / f"dataset={dataset}" / f"dt={run_dt}"
        d.mkdir(parents=True, exist_ok=True)
        path = d / f"part-{_now()}-{uuid.uuid4().hex[:8]}.jsonl.gz"
        with gzip.open(path, "wt", encoding="utf-8") as f:
            for row in payload:
                f.write(json.dumps({
                    "source": source,
                    "data_version": data_version,
                    "fetched_at": fetched_at,
                    "payload": row,
                }, ensure_ascii=False, default=str) + "\n")
        return path


class ParquetStore:
    """L1-L3：按 dt 分区的 Parquet，zstd 压缩，schema 固定不靠隐式推断。"""

    def __init__(self, cfg: Config):
        self.cfg = cfg

    def write(self, layer: str, dataset: str, rows: list[dict], run_dt: str) -> Path:
        if not rows:
            return Path("")
        schema = SCHEMAS[dataset]
        table = pa.Table.from_pylist(rows, schema=schema)
        d = self.cfg.layer(layer) / dataset / f"dt={run_dt}"
        d.mkdir(parents=True, exist_ok=True)
        path = d / f"part-{_now()}-{uuid.uuid4().hex[:8]}.parquet"
        pq.write_table(table, path, compression="zstd", compression_level=3)
        return path

    def files(self, layer: str, dataset: str) -> list[Path]:
        return sorted((self.cfg.layer(layer) / dataset).glob("**/*.parquet"))

    def clear_partition(self, layer: str, dataset: str, run_dt: str) -> int:
        """清空某个 dt 分区，供「可重算的派生层」实现幂等重跑。

        L0 raw 永远不用这个方法——原始响应必须 append-only。
        """
        d = self.cfg.layer(layer) / dataset / f"dt={run_dt}"
        if not d.exists():
            return 0
        n = 0
        for f in d.glob("*.parquet"):
            f.unlink()
            n += 1
        return n


class Catalog:
    """DuckDB 零运维查询层：把每层数据集注册成视图，直接写 SQL。"""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.store = ParquetStore(cfg)

    @staticmethod
    def _referenced(sql: str) -> list[str]:
        """从 SQL 里抽取实际引用的数据集名，只给这些表建视图。

        v0.7 表增至 20 张，每次 query() 都 CREATE VIEW 全部数据集要 3s+，
        而一条 SQL 通常只用 1~2 张表。按需建视图不改变任何查询结果。
        """
        return [d for d in SCHEMAS
                if re.search(r"\b" + re.escape(d) + r"\b", sql)]

    def _views(self, con: duckdb.DuckDBPyConnection,
               datasets: list[str] | None = None) -> list[str]:
        views = []
        for dataset in (datasets if datasets is not None else SCHEMAS):
            layer = dataset.split("_")[0]  # bronze / silver / gold
            fs = self.store.files(layer, dataset)
            if not fs:
                continue
            pattern = str(self.cfg.layer(layer) / dataset / "**" / "*.parquet")
            keys = DATASET_KEYS.get(dataset)
            if keys:
                # filename 列带完整路径（含 dt 分区与写入时间戳），按它排序即可
                # 与 read_dataset() 的「路径排序后后写覆盖」保持同一语义。
                partition = ", ".join(f'"{k}"' for k in keys)
                con.execute(
                    f"CREATE OR REPLACE VIEW {dataset} AS "
                    f"SELECT * EXCLUDE (filename) FROM "
                    f"read_parquet('{pattern}', union_by_name=true, filename=true) "
                    f"QUALIFY ROW_NUMBER() OVER "
                    f"(PARTITION BY {partition} ORDER BY filename DESC) = 1"
                )
            else:
                con.execute(
                    f"CREATE OR REPLACE VIEW {dataset} AS "
                    f"SELECT * FROM read_parquet('{pattern}', union_by_name=true)"
                )
            views.append(dataset)
        return views

    def session(self, datasets: list[str] | None = None):
        """返回一个已建好视图的连接，供同一进程内多次查询复用。

        query()/query_params() 每次都新建内存库；回测 / 台账盘点这类
        「几十次小查询」的场景会被视图重建拖垮。session() 让调用方只付
        一次建视图成本。datasets 可指定只建哪几张表的视图（默认全部）。
        返回 (con, views)，调用方负责 con.close()。
        """
        con = duckdb.connect(":memory:")
        views = self._views(con, datasets)
        return con, views

    def query_on(self, con, sql: str, params: list | None = None) -> list[dict]:
        """在 session() 返回的连接上查询（不重建视图）。"""
        cur = con.execute(sql, params or [])
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def query(self, sql: str) -> list[dict]:
        con = duckdb.connect(":memory:")
        self._views(con, self._referenced(sql))
        try:
            cur = con.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            con.close()

    def query_params(self, sql: str, params: list) -> list[dict]:
        """参数化查询，供 MCP / 回测接口防注入使用。"""
        con = duckdb.connect(":memory:")
        self._views(con, self._referenced(sql))
        try:
            cur = con.execute(sql, params)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            con.close()

    def available(self) -> list[str]:
        """哪些数据集已有 parquet 分片 —— 纯文件系统判断，零 DuckDB 连接。

        旧实现会新建内存库并 CREATE VIEW 全部数据集，只为回答「有没有文件」。
        v0.7 表增至 20 张后，调度 / 台账 / 回测里几十次 available() 调用
        把它放大成主要瓶颈（单次 tick 68s → 见 ADR-025）。
        判定条件与 _views() 完全一致（有 .parquet 文件即注册视图）。
        """
        out = []
        for dataset in SCHEMAS:
            layer = dataset.split("_")[0]
            if self.store.files(layer, dataset):
                out.append(dataset)
        return out


def read_dataset(cfg: Config, layer: str, dataset: str,
                 symbols: list[str] | None = None,
                 start: str | None = None,
                 end: str | None = None) -> list[dict]:
    """读回某数据集全部 part 文件，并按 (symbol, trade_date) 去重。

    文件名自带 UTC 时间戳，路径排序后「后写覆盖先写」——这正面处理了
    v0.1 append 语义造成的重复行，让下游不必关心跑过几次。
    返回的 trade_date 保持 date 对象，便于直接写回 Arrow Schema。
    """
    import pyarrow.parquet as pq

    merged: dict[tuple, dict] = {}
    for f in ParquetStore(cfg).files(layer, dataset):
        for r in pq.read_table(f).to_pylist():
            key = (r.get("symbol"), str(r.get("trade_date")))
            merged[key] = r

    out = []
    for r in merged.values():
        d = str(r.get("trade_date"))
        if start and d < start:
            continue
        if end and d > end:
            continue
        if symbols is not None and r.get("symbol") not in symbols:
            continue
        out.append(r)
    return sorted(out, key=lambda x: (x.get("symbol", ""), str(x.get("trade_date"))))
