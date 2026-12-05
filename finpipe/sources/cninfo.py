"""巨潮真实财务源（v0.9）。

把「公告 → XBRL 事实 → 统一 Disclosure」这条链路真正落盘，且**不改
PITComputer 一行代码**：真实源只负责产出 `list[Disclosure]`。

三条硬约束（与项目其他红线同一规格）：

1. **披露日只认公告实际披露日**：`announcementTime` 是毫秒时间戳，必须按
   **Asia/Shanghai (UTC+8)** 换算成日期，不是 UTC、不是报告期结束日、不是
   文件 mtime、更不是抓取时间。缺披露日在 strict 模式下直接抛错。
2. **绝不伪造真实数据**：联网下载默认关闭；离线回放读的是用户自己放进
   `data/raw/cninfo/` 的原始文件。仓库里附的 `examples/cninfo_sample/` 是
   **自造的最小教学 XBRL**，明确标注非巨潮真实文件，不冒充真财报。
3. **解析失败不静默降级**：未映射科目、带维度的事实、PDF 未装解析器、
   缺元数据都留痕（WARN 或 ERROR），绝不悄悄回落到合成源。

两种模式共用同一个 XBRL 解析器：`fetch` 只是把公告下载到回放目录，之后
走完全相同的解析路径——避免「下载路径」与「回放路径」悄悄分叉。

参考接口形态（2026 年实测资料，字段以站点实际响应为准）：
  POST https://www.cninfo.com.cn/new/information/topSearch/query  → orgId
  POST https://www.cninfo.com.cn/new/hisAnnouncement/query        → 公告列表
  GET  https://static.cninfo.com.cn/ + adjunctUrl                  → 原文
orgId **一律走 topSearch**，禁止按市场规则自拼（自拼必踩「查 0 条」假阴）。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from ..config import Config
from ..quality import Issue
from .financial_sources import Disclosure, FinancialSource

CST = timezone(timedelta(hours=8))
PERIOD_RE = re.compile(r"^(\d{4})Q([1-4])$")


def _d(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


def _local(tag: str) -> str:
    """剥掉命名空间，兼容 cas:/ifrs-full:/ix: 与自定义前缀。"""
    return tag.rsplit("}", 1)[-1].rsplit(":", 1)[-1]


def _attr(elem, name: str) -> str | None:
    """属性也可能带命名空间，按 local-name 取。"""
    for k, v in elem.attrib.items():
        if _local(k) == name:
            return v
    return None


def _ms_to_cst_date(ms) -> date:
    """毫秒时间戳 → Asia/Shanghai 日期。用 UTC 会整体错一天。"""
    return datetime.fromtimestamp(int(ms) / 1000, tz=CST).date()


def _sha12(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()[:12]


def _num(text: str | None) -> float | None:
    if text is None:
        return None
    s = text.strip().replace(",", "").replace("，", "").replace(" ", "")
    if not s or s in ("-", "—", "nil", "N/A"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


# ─── 配置 ─────────────────────────────────────────────────────

@dataclass
class CninfoConfig:
    mode: str = "replay"
    fetch_enabled: bool = False
    require_env: str = "FINPIPE_CNINFO_FETCH"
    base_url: str = "https://www.cninfo.com.cn"
    static_base: str = "https://static.cninfo.com.cn/"
    query_path: str = "/new/hisAnnouncement/query"
    top_search_path: str = "/new/information/topSearch/query"
    column: str = "szse"
    tab_name: str = "fulltext"
    page_size: int = 30
    max_pages: int = 10
    request_interval_sec: float = 1.5
    timeout_sec: int = 20
    user_agent: str = "finpipe/0.9 (research; contact: local)"
    category_keywords: list[str] = field(default_factory=lambda: ["年度报告"])
    restatement_keywords: list[str] = field(
        default_factory=lambda: ["更正", "修订", "补充"])
    replay_dir: str = "data/raw/cninfo"
    meta_file: str = "announcements.json"
    xbrl_ext: list[str] = field(
        default_factory=lambda: [".xml", ".xbrl", ".ixbrl", ".html"])
    pdf_ext: list[str] = field(default_factory=lambda: [".pdf"])
    strict: bool = True
    allow_pdf_fallback: bool = False
    unit_scale: float = 100_000_000.0
    skip_dimensional: bool = True
    require_disclose_date: bool = True

    @classmethod
    def load(cls, cfg: Config) -> "CninfoConfig":
        y = cfg.load_yaml(cfg.cninfo_file)
        f, r, p = (y.get("fetch") or {}, y.get("replay") or {},
                   y.get("parse") or {})
        c = cls(
            mode=str(y.get("mode", "replay")),
            fetch_enabled=bool(f.get("enabled", False)),
            require_env=str(f.get("require_env", "FINPIPE_CNINFO_FETCH")),
            base_url=str(f.get("base_url", "https://www.cninfo.com.cn")),
            static_base=str(f.get("static_base", "https://static.cninfo.com.cn/")),
            query_path=str(f.get("query_path", "/new/hisAnnouncement/query")),
            top_search_path=str(f.get("top_search_path",
                                      "/new/information/topSearch/query")),
            column=str(f.get("column", "szse")),
            tab_name=str(f.get("tab_name", "fulltext")),
            page_size=int(f.get("page_size", 30)),
            max_pages=int(f.get("max_pages", 10)),
            request_interval_sec=float(f.get("request_interval_sec", 1.5)),
            timeout_sec=int(f.get("timeout_sec", 20)),
            user_agent=str(f.get("user_agent", "finpipe/0.9")),
            category_keywords=list(f.get("category_keywords") or ["年度报告"]),
            restatement_keywords=list(f.get("restatement_keywords") or []),
            replay_dir=str(r.get("dir", "raw/cninfo")),
            meta_file=str(r.get("meta_file", "announcements.json")),
            xbrl_ext=list(r.get("xbrl_ext") or [".xml", ".xbrl"]),
            pdf_ext=list(r.get("pdf_ext") or [".pdf"]),
            strict=bool(r.get("strict", True)),
            allow_pdf_fallback=bool(r.get("allow_pdf_fallback", False)),
            unit_scale=float(p.get("unit_scale", 100_000_000.0)),
            skip_dimensional=bool(p.get("skip_dimensional", True)),
            require_disclose_date=bool(p.get("require_disclose_date", True)),
        )
        c.validate()
        return c

    def validate(self) -> None:
        if self.mode not in ("replay", "fetch"):
            raise ValueError("cninfo.mode 必须是 replay / fetch")
        if self.unit_scale <= 0:
            raise ValueError("parse.unit_scale 必须 > 0")
        if self.page_size < 1 or self.max_pages < 1:
            raise ValueError("分页参数必须 >= 1")
        if self.request_interval_sec < 0:
            raise ValueError("request_interval_sec 不能为负")

    def replay_path(self, cfg: Config) -> Path:
        p = Path(self.replay_dir)
        return p if p.is_absolute() else cfg.root / p


# ─── 科目别名 ─────────────────────────────────────────────────

class ItemAlias:
    """元素名 / 中文标签 → finpipe item 枚举。上游变化改 YAML，不改代码。"""

    def __init__(self, cfg: Config):
        y = cfg.load_yaml(cfg.item_alias_file)
        self.items: dict[str, dict] = y.get("items") or {}
        self.unit_scale = float(y.get("default_unit_scale", 100_000_000.0))
        self.fallback_regex = bool(y.get("fallback_regex", False))
        self._exact = {
            name: item for item, spec in self.items.items()
            for name in (spec.get("exact_local_name") or [])
        }
        self._labels = {
            label: item for item, spec in self.items.items()
            for label in (spec.get("chinese_label") or [])
        }

    def resolve(self, local_name: str, label: str = "") -> str | None:
        if local_name in self._exact:
            return self._exact[local_name]
        # 中文标签可能是「一、营业总收入」这类带序号的列名
        for zh, item in self._labels.items():
            if zh in label or zh in local_name:
                return item
        return None

    @property
    def item_names(self) -> list[str]:
        return sorted(self.items)


# ─── XBRL 解析 ────────────────────────────────────────────────

@dataclass
class XbrlFact:
    local_name: str
    item: str | None
    value: float
    context_ref: str
    dimensional: bool = False
    unit_ref: str = ""
    scale: int = 0
    sign: int = 1
    decimals: str = ""


def _contexts(root) -> dict[str, tuple[bool, date | None]]:
    """context id → (是否带维度, 期末日期)。

    带 explicitMember / segment / scenario 的上下文是分部或产品明细，
    绝不能当合并报表数——这是真实 XBRL 最容易踩的坑。
    """
    out: dict[str, tuple[bool, date | None]] = {}
    for el in root.iter():
        if _local(el.tag) != "context":
            continue
        cid = _attr(el, "id") or ""
        dimensional = False
        period_end: date | None = None
        for sub in el.iter():
            ln = _local(sub.tag)
            if ln in ("explicitMember", "typedMember", "segment", "scenario"):
                dimensional = True
            if ln in ("instant", "endDate") and sub.text:
                try:
                    period_end = date.fromisoformat(sub.text.strip()[:10])
                except ValueError:
                    pass
        out[cid] = (dimensional, period_end)
    return out


def parse_xbrl(path: Path, alias: ItemAlias, conf: CninfoConfig
               ) -> tuple[list[XbrlFact], list[Issue]]:
    """解析 XBRL / iXBRL 实例文档，返回已归一的事实 + 解析留痕。

    只用标准库 xml.etree，不引入 Arelle / brel / Docling —— 这三层是
    「可选增强」，不是能跑起来的前提。真实站点若用压缩/加密实例文档，
    需要先在 cninfo-ingest 之前转成普通 XML。
    """
    issues: list[Issue] = []
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError as e:
        msg = f"{path.name} XML 解析失败: {e}"
        if conf.strict:
            raise ValueError(msg)
        issues.append(Issue("WARN", "cninfo_parse_failed", None, msg))
        return [], issues

    contexts = _contexts(root)
    facts: list[XbrlFact] = []
    seen: set[tuple] = set()

    structural = {"context", "unit", "entity", "identifier", "period",
                  "segment", "scenario", "explicitMember", "typedMember",
                  "startDate", "endDate", "instant", "measure", "xbrl",
                  "nonNumeric", "nonFraction", "references", "relationship"}
    for el in root.iter():
        ln = _local(el.tag)
        cref = _attr(el, "contextRef") or ""
        # 没有 contextRef 且不是 iXBRL 事实的元素 = 结构/标签，跳过
        is_inline = ln in ("nonFraction", "nonNumeric")
        if not cref and not is_inline:
            continue
        if ln in structural and not is_inline:
            continue
        if is_inline and ln == "nonNumeric":
            continue
        # 纯 XBRL 事实：元素名本身是概念名
        is_concept = ln in alias._exact
        raw_name = _attr(el, "name") or ln
        concept = _local(raw_name)
        if is_inline and concept not in alias._exact:
            # iXBRL 的 name 常带前缀：cas_NetProfit... / ifrs-full_ProfitLoss
            concept = concept.rsplit("_", 1)[-1] if "_" in concept else concept
        item = alias.resolve(concept, _attr(el, "label") or "")
        if item is None:
            # 有 contextRef 却没映射 = 疑似真实科目被漏掉，绝不静默吞掉
            issues.append(Issue(
                "WARN", "cninfo_unmapped_item", concept,
                f"{path.name} 元素 {concept} 未映射（改 financial_item_alias.yaml）"))
            continue
        val = _num(el.text)
        if val is None:
            continue
        scale = int(_attr(el, "scale") or 0)
        sign = -1 if (_attr(el, "sign") or "") == "-" else 1
        v = val * (10 ** scale) * sign / conf.unit_scale
        dimensional = contexts.get(cref, (False, None))[0]
        if dimensional and conf.skip_dimensional:
            issues.append(Issue(
                "WARN", "cninfo_dimensional_skipped", concept,
                f"{path.name} 上下文 {cref} 带维度成员，已跳过（非合并口径）"))
            continue
        key = (item, cref, v)
        if key in seen:
            continue
        seen.add(key)
        facts.append(XbrlFact(
            local_name=concept, item=item, value=v, context_ref=cref,
            dimensional=dimensional, unit_ref=_attr(el, "unitRef") or "",
            scale=scale, sign=sign, decimals=_attr(el, "decimals") or ""))
    return facts, issues


def parse_pdf(path: Path, conf: CninfoConfig) -> tuple[list[XbrlFact], list[Issue]]:
    """PDF 兜底。未启用或没装解析器时明确留痕，绝不伪造抽取结果。"""
    if not conf.allow_pdf_fallback:
        return [], [Issue(
            "WARN", "cninfo_pdf_skipped", None,
            f"{path.name} 是 PDF，allow_pdf_fallback=false；"
            "需 Docling/pdftotext 才能结构化，原始文件已保留待重放")]
    try:
        import subprocess
        out = subprocess.run(["pdftotext", "-layout", str(path), "-"],
                             capture_output=True, text=True, timeout=60)
        if out.returncode != 0:
            raise RuntimeError(out.stderr[:120])
        # 版面文本只做留痕，不猜科目值：猜错比没有更危险
        return [], [Issue(
            "WARN", "cninfo_pdf_text_only", None,
            f"{path.name} 已转文本 {len(out.stdout)} 字符，但版面科目抽取"
            "需人工映射，未生成任何 Disclosure")]
    except Exception as e:
        return [], [Issue("WARN", "cninfo_pdf_failed", None,
                          f"{path.name} PDF 解析失败: {e}")]


# ─── 公告元数据 ───────────────────────────────────────────────

@dataclass
class Announcement:
    symbol: str
    report_period: str
    disclose_date: date
    announcement_id: str
    file: str
    title: str = ""
    statement_type: str = "annual"
    is_restatement: bool = False
    url: str = ""

    def key(self) -> str:
        return f"{self.symbol}|{self.report_period}|{self.announcement_id}"


def load_announcements(meta_path: Path, conf: CninfoConfig
                       ) -> tuple[list[Announcement], dict, list[Issue]]:
    """读公告元数据。披露日只认公告时间，缺了就报错。"""
    issues: list[Issue] = []
    if not meta_path.exists():
        if conf.strict:
            raise FileNotFoundError(
                f"缺少公告元数据 {meta_path}；先执行 cninfo-ingest / cninfo-fetch，"
                "或把带 announcements.json 的原始公告放进回放目录")
        return [], {}, [Issue("WARN", "cninfo_meta_missing", None,
                              f"{meta_path} 不存在")]
    data = json.loads(meta_path.read_text(encoding="utf-8"))
    declared = dict(data.get("expected_versions") or {})
    if not declared:
        # 联网下载路径没有手写声明时，用 cninfo-ingest 先于物化独立扫描原始
        # 文件生成的 manifest 兜底（含文件哈希，能发现文件被删改）。
        mf = meta_path.parent / "manifest.json"
        if mf.exists():
            try:
                declared = dict((json.loads(mf.read_text(encoding="utf-8"))
                                 .get("expected_versions") or {}))
                issues.append(Issue(
                    "WARN", "cninfo_manifest_fallback", None,
                    "expected_versions 取自 manifest.json；真实源建议人工复核版本数"))
            except (ValueError, OSError):
                pass
    out: list[Announcement] = []
    for i, a in enumerate(data.get("announcements") or []):
        # 命门：优先毫秒时间戳按 UTC+8 换算，其次显式 disclose_date，
        # 绝不 fallback 到报告期结束日 / 文件 mtime / 抓取时间。
        ms = a.get("announcement_time_ms")
        if ms is not None:
            dd = _ms_to_cst_date(ms)
        elif a.get("disclose_date"):
            dd = _d(a["disclose_date"])
        else:
            msg = (f"公告 {a.get('announcement_id', i)} 缺披露日 "
                   "(announcement_time_ms / disclose_date)")
            if conf.strict or conf.require_disclose_date:
                raise ValueError(msg)
            issues.append(Issue("ERROR", "cninfo_missing_disclose_date", None, msg))
            continue
        period = str(a.get("report_period", ""))
        if not PERIOD_RE.match(period):
            msg = f"公告 {a.get('announcement_id', i)} 报告期 {period} 非 YYYYQn"
            if conf.strict:
                raise ValueError(msg)
            issues.append(Issue("ERROR", "cninfo_bad_period", None, msg))
            continue
        title = str(a.get("title", ""))
        out.append(Announcement(
            symbol=str(a["symbol"]), report_period=period, disclose_date=dd,
            announcement_id=str(a.get("announcement_id") or f"ANN-{i:04d}"),
            file=str(a["file"]), title=title,
            statement_type=str(a.get("statement_type") or "annual"),
            is_restatement=any(k in title for k in conf.restatement_keywords),
            url=str(a.get("url") or "")))
    return out, declared, issues


def check_cninfo(announcements: list[Announcement],
                 disclosures: list[Disclosure],
                 declared: dict[str, int],
                 issues: list[Issue],
                 conf: CninfoConfig) -> list[Issue]:
    """真实源专项校验（8 条）。返回 issues 副本，不改动入参。"""
    out = list(issues)
    seen: set[str] = set()
    for a in announcements:
        if a.key() in seen:
            out.append(Issue("ERROR", "cninfo_duplicate_announcement",
                             a.symbol, f"公告 {a.announcement_id} 重复"))
        seen.add(a.key())
        if not PERIOD_RE.match(a.report_period):
            out.append(Issue("ERROR", "cninfo_bad_period", a.symbol,
                             f"报告期 {a.report_period} 非法"))
        # 披露日不可能早于报告期结束（年报 4 月披露 3 月才结束的 Q1 除外，
        # 这里只拦「披露日年份 < 报告期年份」这种明显错锚）
        yr = int(a.report_period[:4])
        if a.disclose_date.year < yr:
            out.append(Issue("ERROR", "cninfo_disclose_year", a.symbol,
                             f"{a.report_period} 披露日 {a.disclose_date} 早于报告期年份"))
        if not a.file:
            out.append(Issue("ERROR", "cninfo_missing_file", a.symbol,
                             f"公告 {a.announcement_id} 缺原始文件"))
    # 版本数：从公告元数据独立声明，不靠解析结果自证
    actual: dict[str, int] = {}
    for d in disclosures:
        k = f"{d.symbol}|{d.report_period}|{d.item}"
        actual[k] = actual.get(k, 0) + 1
    for k, n in declared.items():
        if actual.get(k, 0) < n:
            out.append(Issue("ERROR", "cninfo_version_lost", k.split("|")[0],
                             f"{k} 声明 {n} 个版本，解析只得到 {actual.get(k, 0)} 个"))
    for d in disclosures:
        if d.value is None or d.value != d.value:  # NaN
            out.append(Issue("ERROR", "cninfo_bad_value", d.symbol,
                             f"{d.report_period}/{d.item} 数值异常"))
        if not d.note or "|" not in d.note:
            out.append(Issue("ERROR", "cninfo_lineage_missing", d.symbol,
                             f"{d.report_period}/{d.item} 缺公告血缘"))
    if not disclosures:
        out.append(Issue("ERROR", "cninfo_no_facts", None,
                         "解析得到 0 条 Disclosure（检查别名表与原始文件）"))
    return out


# ─── 联网客户端（默认关闭）────────────────────────────────────

class CninfoClient:
    """公告查询 + 原文下载。默认关闭，需配置 enabled + 环境变量双确认。

    站点接口未公开文档，参数形态来自公开实测资料；字段按多候选名兼容，
    解析不出来就报错，不猜。使用前请自行确认站点 ToS 与访问频率。
    """

    def __init__(self, cfg: Config, conf: CninfoConfig):
        self.cfg, self.conf = cfg, conf
        self._last_request = 0.0

    def _throttle(self) -> None:
        gap = self.conf.request_interval_sec
        wait = gap - (time.time() - self._last_request)
        if wait > 0:
            time.sleep(wait)
        self._last_request = time.time()

    def _post(self, path: str, form: dict) -> Any:
        self._throttle()
        url = self.conf.base_url.rstrip("/") + path
        body = urllib.parse.urlencode(form).encode("utf-8")
        req = urllib.request.Request(url, data=body, method="POST", headers={
            "User-Agent": self.conf.user_agent,
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Referer": self.conf.base_url + "/new/commonUrl/pageOfSearch?url=disclosure/list/search",
            "Accept": "application/json, text/plain, */*",
        })
        with urllib.request.urlopen(req, timeout=self.conf.timeout_sec) as r:
            raw = r.read().decode("utf-8", errors="replace")
        return json.loads(raw)

    def assert_enabled(self) -> None:
        if not self.conf.fetch_enabled:
            raise RuntimeError(
                "联网下载默认关闭：在 configs/cninfo.yaml 设 fetch.enabled=true")
        if os.environ.get(self.conf.require_env) != "1":
            raise RuntimeError(
                f"联网下载需二次确认：设置环境变量 {self.conf.require_env}=1；"
                "并请先确认巨潮站点 ToS 与访问频率合规")

    def top_search_org_id(self, symbol: str) -> str:
        """orgId 一律走 topSearch，禁止按市场规则自拼。"""
        code = symbol.split(".")[0]
        data = self._post(self.conf.top_search_path,
                          {"keyWord": code, "maxNum": 10})
        rows = data if isinstance(data, list) else (data.get("data") or [])
        for r in rows:
            if str(r.get("code", "")).zfill(6) == code and r.get("orgId"):
                return str(r["orgId"])
        raise RuntimeError(
            f"topSearch 未返回 {symbol} 的 orgId；不按市场规则自拼"
            "（自拼会踩「查 0 条」假阴），请检查站点响应")

    def query(self, symbol: str, org_id: str, start: date, end: date) -> list[dict]:
        column = "sse" if symbol.endswith(".SH") else self.conf.column
        out: list[dict] = []
        for page in range(1, self.conf.max_pages + 1):
            form = {
                "pageNum": page, "pageSize": self.conf.page_size,
                "column": column, "tabName": self.conf.tab_name,
                "stock": f"{symbol.split('.')[0]},{org_id}",
                "searchkey": "", "seDate": f"{start}~{end}",
                "category": "", "trade": "", "isHLtitle": "true",
            }
            data = self._post(self.conf.query_path, form)
            rows = data.get("announcements") or []
            out.extend(rows)
            total = int(data.get("totalAnnouncement") or 0)
            if not rows or len(out) >= total or len(rows) < self.conf.page_size:
                break
        return out

    @staticmethod
    def _title(a: dict) -> str:
        return re.sub(r"<[^>]+>", "", str(a.get("announcementTitle") or ""))

    @staticmethod
    def _time_ms(a: dict) -> int | None:
        v = a.get("announcementTime")
        if v is None:
            return None
        try:
            return int(v)
        except (TypeError, ValueError):
            return None

    def download(self, a: dict, dest_dir: Path) -> dict:
        adjunct = str(a.get("adjunctUrl") or "")
        if not adjunct:
            raise RuntimeError("公告缺 adjunctUrl，无法下载原文")
        url = self.conf.static_base.rstrip("/") + "/" + adjunct.lstrip("/")
        self._throttle()
        req = urllib.request.Request(url, headers={"User-Agent": self.conf.user_agent})
        with urllib.request.urlopen(req, timeout=self.conf.timeout_sec) as r:
            blob = r.read()
        name = adjunct.rsplit("/", 1)[-1] or f"ann-{int(time.time())}.pdf"
        dest = dest_dir / name
        dest.write_bytes(blob)
        return {"file": name, "url": url,
                "announcement_id": str(a.get("announcementId") or ""),
                "announcement_time_ms": self._time_ms(a),
                "title": self._title(a),
                "statement_type": self._statement_type(self._title(a))}

    @staticmethod
    def _statement_type(title: str) -> str:
        for kw, st in (("第一季度", "q1"), ("第三季度", "q3"),
                       ("半年度", "semi"), ("年度", "annual")):
            if kw in title:
                return st
        return "annual"


# ─── 数据源主体 ───────────────────────────────────────────────

class CninfoXbrlSource:
    """真实源：`fetch_disclosures()` 产出统一 Disclosure，PIT 引擎零改动。"""

    name = "cninfo_xbrl"

    def __init__(self, cfg: Config | None = None,
                 conf: CninfoConfig | None = None):
        self.cfg = cfg or Config()
        self.conf = conf or CninfoConfig.load(self.cfg)
        self.alias = ItemAlias(self.cfg)
        self.issues: list[Issue] = []
        self._cache: list[Disclosure] | None = None
        self._declared: dict[str, int] = {}

    def replay_dir(self) -> Path:
        return self.conf.replay_path(self.cfg)

    def _files(self) -> list[Path]:
        d = self.replay_dir()
        if not d.exists():
            return []
        exts = set(self.conf.xbrl_ext + self.conf.pdf_ext)
        return sorted(p for p in d.iterdir() if p.is_file()
                      and p.suffix.lower() in exts)

    def _parse_all(self) -> tuple[list[Disclosure], list[Announcement]]:
        meta, declared, issues = load_announcements(
            self.replay_dir() / self.conf.meta_file, self.conf)
        self.issues = list(issues)
        self._declared = declared
        by_name = {p.name: p for p in self._files()}
        disclosures: list[Disclosure] = []
        used: set[str] = set()
        for a in meta:
            p = by_name.get(a.file)
            if p is None:
                msg = f"公告 {a.announcement_id} 引用的原始文件 {a.file} 不存在"
                if self.conf.strict:
                    raise FileNotFoundError(msg)
                self.issues.append(Issue("WARN", "cninfo_file_missing",
                                         a.symbol, msg))
                continue
            used.add(p.name)
            if p.suffix.lower() in self.conf.pdf_ext:
                facts, iss = parse_pdf(p, self.conf)
            else:
                facts, iss = parse_xbrl(p, self.alias, self.conf)
            self.issues.extend(iss)
            digest = _sha12(p)
            for f in facts:
                if f.item is None:
                    continue
                disclosures.append(Disclosure(
                    symbol=a.symbol, report_period=a.report_period,
                    disclose_date=a.disclose_date,
                    statement_type=a.statement_type,
                    item=f.item, value=f.value,
                    note=(f"{a.announcement_id}|{digest}|{f.local_name}|"
                          f"{a.url or 'replay'}|"
                          f"{'restatement' if a.is_restatement else 'original'}")))
        for p in self._files():
            if p.name not in used:
                self.issues.append(Issue(
                    "WARN", "cninfo_orphan_file", None,
                    f"{p.name} 未被任何公告元数据引用，原始文件保留待补录"))
        return disclosures, meta

    def fetch_disclosures(self) -> list[Disclosure]:
        if self.conf.mode == "fetch":
            raise RuntimeError(
                "mode=fetch 只用于 cninfo-fetch 下载命令；下载完成后请把 "
                "mode 改回 replay 再跑 pit（两条路径共用同一解析器，避免分叉）")
        if self._cache is None:
            rows, meta = self._parse_all()
            self.issues = check_cninfo(meta, rows, self._declared,
                                       self.issues, self.conf)
            errs = [i for i in self.issues if i.level == "ERROR"]
            if errs:
                raise ValueError(
                    "巨潮源校验失败：\n  " +
                    "\n  ".join(f"{i.rule} · {i.detail}" for i in errs[:6]))
            self._cache = rows
        return self._cache

    def expected_versions(self) -> dict[str, int]:
        """期望版本数来自**公告元数据独立声明**，不是解析结果自证。"""
        if self._cache is None:
            self.fetch_disclosures()
        return dict(self._declared)

    def ingest_manifest(self) -> dict:
        """扫描原始文件，独立生成 manifest（版本数 + 文件哈希 + 披露日）。

        `cninfo-ingest` 用它把「原始文件清单」固化下来，之后
        `expected_versions()` 与解析结果形成双路径对照。
        """
        rows, meta = self._parse_all()
        versions: dict[str, int] = {}
        for d in rows:
            k = f"{d.symbol}|{d.report_period}|{d.item}"
            versions[k] = versions.get(k, 0) + 1
        manifest = {
            "generated_at": datetime.now(CST).isoformat(timespec="seconds"),
            "source": "cninfo_xbrl",
            "mode": self.conf.mode,
            "files": [
                {"name": p.name, "sha256_12": _sha12(p),
                 "size": p.stat().st_size}
                for p in self._files()
            ],
            "announcements": [
                {"announcement_id": a.announcement_id, "symbol": a.symbol,
                 "report_period": a.report_period,
                 "disclose_date": a.disclose_date.isoformat(),
                 "file": a.file, "restatement": a.is_restatement}
                for a in meta
            ],
            "expected_versions": versions,
            "issues": [{"level": i.level, "rule": i.rule,
                        "detail": i.detail} for i in self.issues],
        }
        dest = self.replay_dir() / "manifest.json"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(json.dumps(manifest, ensure_ascii=False, indent=2),
                        encoding="utf-8")
        return manifest


REGISTRY_NAME = "cninfo_xbrl"
