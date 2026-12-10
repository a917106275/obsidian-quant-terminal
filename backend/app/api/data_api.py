"""数据 API 路由
提供行情/指数/股票池/因子/财务/元数据/组件真实数据源查询接口。
"""
import math
import datetime as _dt

from fastapi import APIRouter, Query, HTTPException

from ..services import data_service as ds
from ..services import component_data as cd
from ..services import component_audit as ca
from ..services import data_standards as dstds
from .. import config

router = APIRouter(prefix="/api/data", tags=["数据"])


def _sane(obj):
    """把 numpy/NaN/NaT/Inf/pd.Timestamp 等转为 JSON 安全值。

    全面覆盖 dict/list/元组/标量，杜绝 records 里出现
    NaTType / float('nan') / numpy.int64 / Timestamp 导致序列化 500。
    """
    import numpy as np
    import pandas as pd
    if isinstance(obj, dict):
        return {k: _sane(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sane(v) for v in obj]
    if isinstance(obj, (pd.Timestamp, _dt.datetime, _dt.date)):
        return obj.isoformat() if not pd.isna(obj) else None
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating,)):
        return None if (math.isnan(float(obj)) or math.isinf(float(obj))) else float(obj)
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    try:
        if obj is pd.NA:
            return None
    except (ValueError, TypeError):
        pass
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if obj is None:
        return None
    # 其它 numpy 标量 / 未知对象：尝试 .item()，失败则尝试 str
    try:
        return _sane(obj.item())
    except (AttributeError, ValueError):
        # pd.NaT / 其它空值
        try:
            if bool(pd.isna(obj)):
                return None
        except (ValueError, TypeError):
            pass
        return obj


def _records(df, limit=None):
    """把 DataFrame 转成 JSON 安全的 records 列表。"""
    if df is None or len(df) == 0:
        return []
    sub = df.head(limit) if limit else df
    return _sane(sub.to_dict("records"))


@router.get("/meta")
def meta():
    """数据覆盖概览（前端用来判断真实数据是否就绪）。"""
    return _sane(ds.get_meta())


@router.get("/trading-dates")
def trading_dates(start: str = Query(None), end: str = Query(None)):
    return {"dates": ds.get_trading_dates(start, end)}


@router.get("/daily/{code}")
def daily(code: str, start: str = Query(None), end: str = Query(None), limit: int = Query(None)):
    df = ds.get_daily(code, start, end)
    if limit is not None and df is not None and len(df) > limit:
        df = df.tail(limit)
    return {
        "code": code,
        "records": _records(df),
    }


@router.get("/index/{code}")
def index_daily(code: str, start: str = Query(None), end: str = Query(None), limit: int = Query(None)):
    df = ds.get_index_daily(code, start, end)
    # IT-067 支持 limit：只返回最近 N 条（df 按交易日期升序），避免行情页每次拉取全历史拖慢加载
    if limit is not None and df is not None and len(df) > limit:
        df = df.tail(limit)
    return {
        "code": code,
        "name": config.INDEX_NAMES.get(code, code),
        "records": _records(df),
    }


@router.get("/5min/{code}")
def data_5min(code: str, start: str = Query(None), end: str = Query(None), limit: int = Query(None)):
    """IT-121 · 单只股票 5分钟K线（读 `行情.5分钟K线统一视图` 跨断口口径）。

    升序按 (交易日期, 时间标签)；limit>0 返回最近 N 根，供分钟K展示/分钟策略取数。
    「涨跌幅」在分钟K行多为 NULL，涨停/跌停判定由日K承担。
    """
    df = ds.get_5min(code, start, end, limit)
    return {
        "code": code,
        "records": _records(df),
    }


@router.get("/pool/{pool}")
def pool(pool: str):
    codes = ds.get_pool_codes(pool)
    return {"pool": pool, "count": len(codes), "codes": codes[:500]}


@router.get("/factors/{code}")
def factors(code: str, start: str = Query(None), end: str = Query(None)):
    df = ds.get_factors(code, start, end)
    return {"code": code, "records": _records(df)}


@router.get("/fundflow/{code}")
def fundflow(code: str, start: str = Query(None), end: str = Query(None)):
    df = ds.get_fund_flow(code, start, end)
    return {"code": code, "records": _records(df)}


@router.get("/financial/{code}")
def financial(code: str, periods: int = Query(8)):
    df = ds.get_financial(code, periods)
    return {"code": code, "records": _records(df)}


@router.get("/stocks")
def stocks():
    df = ds.get_stock_list()
    return {"count": int(len(df)), "records": _records(df, 2000)}


# ============================================================
# 组件 · 真实数据源管理（供前端「组件管理」tab 调用）
# 目标：让用户在画布上看到的每一个组件都明确其数据来源真实与否，
#       并能一键校验数据连通与真实数据，杜绝假数据。
# ============================================================


@router.get("/component-health")
def component_health():
    """返回全部组件的 数据源/可用性 一览 + 后端各数据源健康检查。
    前端据此渲染「组件管理」页，如实标注 真实/计算/无数据源。
    """
    return _sane({
        "components": cd.availability_map(),
        "system_health": cd.health(),
    })


@router.get("/component/{ctype}")
def component_data(ctype: str, code: str = Query(None),
                   start: str = Query(None), end: str = Query(None),
                   limit: int = Query(6)):
    """按组件类型拉取对应真实数据摘要，供前端「一键真实数据检测」使用。
    ctype 为画布组件 type（如 data/index/fin/flow…）。
    """
    return _sane(cd.query_component(ctype, code=code, start=start, end=end, limit=limit))


@router.get("/component-summary")
def component_summary(force: bool = Query(False)):
    """全组件数据「大概情况」概览：条数 / 覆盖 / 区间 / 四维结论。
    供组件库「数据源」单元格直接展示，轻量聚合查询，后端缓存 60s。
    """
    return _sane(cd.component_summary_map(force=force))


# ============================================================
# 组件体检中心 · 全体组件批量体检 + 报告存档
# ============================================================


@router.get("/component-audit/run")
def component_audit_run(trigger: str = Query("manual")):
    """一键全体体检：遍历全部组件做四维体检，汇总成报告并落库。
    trigger: manual / scheduled。
    """
    return _sane(ca.run_audit_guarded(trigger=trigger))


@router.get("/component-audit/list")
def component_audit_list(limit: int = Query(50)):
    """历史体检报告列表（不含逐组件明细）。"""
    return _sane(ca.list_reports(limit))


@router.get("/component-audit/{report_id}")
def component_audit_detail(report_id: str):
    """单份体检报告详情（含逐组件四维明细）。"""
    rec = ca.get_report(report_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="体检报告不存在")
    return _sane(rec)


@router.get("/component-audit-compare/latest")
def component_audit_compare():
    """组件级对比最近两份体检报告，标记每组件状态变化。"""
    return _sane(ca.compare_latest())


# ============================================================
# 数据正常标准 · 四维体检阈值（按组件类别内置默认 + 可调）
# ============================================================


@router.get("/standards")
def data_standards_get():
    """返回全部有真实数据源组件的生效标准（含类别默认 + 用户覆盖）。"""
    return _sane(dstds.get_all_standards())


@router.get("/standards/categories")
def data_standards_categories():
    """返回持久化在数据库里的各类别默认「判断标准」（新不新/够不够/能不能拉长回测/干不干净 的阈值）。"""
    return _sane(dstds.get_category_defaults())


@router.put("/standards/{type_key}")
def data_standards_update(type_key: str, body: dict):
    """保存某组件的标准覆盖（阈值可调）。body: {overrides:{...}} 或直接标准字段。"""
    overrides = body.get("overrides", body)
    allowed = {"fresh_ok", "fresh_warn_hi", "min_rows", "min_codes", "span_years"}
    clean = {k: v for k, v in overrides.items() if k in allowed and v is not None}
    return _sane(dstds.save_override(type_key, clean))


@router.delete("/standards/{type_key}")
def data_standards_delete(type_key: str):
    """清除某组件的标准覆盖（恢复类别默认）。"""
    return _sane(dstds.clear_override(type_key))


# ============================================================
# 数据全生命周期 · 数据管理中枢
# （数据源统一维护 / 一键数据清洗 / 清洗报告 / 启停 / 总览）
# ============================================================
from ..services import data_lifecycle as dlife


@router.get("/lifecycle/overview")
def lifecycle_overview():
    """数据管理中枢「总览」KPI 聚合。"""
    return _sane(dlife.overview())


@router.get("/lifecycle/catalog")
def lifecycle_catalog():
    """数据源统一注册表：catalog 元数据 + 核心表实时健康 + 平台启停状态。"""
    return _sane(dlife.catalog())


@router.get("/lifecycle/scope")
def lifecycle_scope():
    """每张核心数据表的数据范围（IT-090）：时间 min/max + 股票覆盖数 + 行数 + 主键重复。

    前端「数据源」Tab 据此动态渲染「范围」列，杜绝写死股票数/时间。
    """
    return _sane(dlife.scope())


@router.post("/lifecycle/source-status")
def lifecycle_source_status(body: dict):
    """平台启停维护：设置某数据源的「平台使用状态」。body: {table, enabled}。"""
    table = (body.get("table") or "").strip()
    enabled = bool(body.get("enabled", True))
    if not table:
        return {"ok": False, "msg": "缺少数据表名"}
    return _sane(dlife.set_source_status(table, enabled))


@router.post("/lifecycle/clean/run")
def lifecycle_clean_run(trigger: str = Query("manual")):
    """一键数据清洗检测：遍历核心表做表级质量检测，生成报告并落库。"""
    return _sane(dlife.run_clean(trigger=trigger))


@router.get("/lifecycle/clean/reports")
def lifecycle_clean_reports(limit: int = Query(50)):
    """历史数据清洗报告列表。"""
    return _sane(dlife.list_clean_reports(limit))


@router.get("/cockpit")
def data_cockpit():
    """数据健康驾驶舱聚合：一次返回平台最新交易日 / KPI / 数据资产矩阵 / 全景覆盖 /
    缺口风险 / 多源策略 / 更新节奏 / 最近清洗报告，供前端「数据健康驾驶舱」视图取数。

    纯只读聚合，复用 catalog/overview/scope/list_clean_reports，不建表不写库。
    """
    return _sane(dlife.cockpit())


@router.get("/lifecycle/clean/report/{report_id}")
def lifecycle_clean_report_detail(report_id: str):
    """单份数据清洗报告详情（含逐表检查项明细）。"""
    rec = dlife.clean_report_detail(report_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="清洗报告不存在")
    return _sane(rec)


@router.get("/lifecycle/clean/preview")
def lifecycle_clean_preview(table: str = Query(...), limit: int = Query(20)):
    """数据清洗预览：透明展示该表会被清洗掉的样本行（只读抽样）。"""
    return _sane(dlife.clean_preview(table, limit))


# ============================================================
# 数据源更新计划 + 运行台账 + 失败重试与手动（IT-080）
# 每个数据源可自选交易日更新时间点；下载失败自动重试，可手动重试/立即触发。
# ============================================================
from ..services import data_schedule as dschedule


@router.get("/lifecycle/schedule")
def lifecycle_schedule():
    """查询全部数据源更新计划（含最近一次任务状态与是否可自动调度）。"""
    return _sane(dschedule.list_schedules())


@router.post("/lifecycle/schedule")
def lifecycle_schedule_save(body: dict):
    """保存单个数据源的更新计划（UPSERT）。body: {数据源标识, 更新时间点, 运行日, 自动重试次数, 重试间隔分钟, 启用状态}。"""
    return _sane(dschedule.save_schedule(body))


@router.post("/lifecycle/update/run")
def lifecycle_update_run(body: dict):
    """手动/接口触发一次数据源更新。body: {数据源标识, 触发方式: manual|auto|retry}。"""
    source = (body.get("数据源标识") or "").strip()
    trigger = (body.get("触发方式") or "manual").strip()
    if not source:
        return {"success": False, "detail": "缺少数据源标识"}
    return _sane(dschedule.run_update(source, trigger=trigger))


@router.post("/lifecycle/update/retry")
def lifecycle_update_retry(body: dict):
    """对失败任务手动重试。body: {任务ID}。"""
    task_id = (body.get("任务ID") or "").strip()
    if not task_id:
        return {"success": False, "detail": "缺少任务ID"}
    return _sane(dschedule.retry_task(task_id))


@router.post("/lifecycle/update/run-all")
def lifecycle_update_run_all(body: dict):
    """一键补拉四类关键数据到最新（日K/5分钟K/资金流/核心因子）。

    按依赖安全顺序触发关键数据源；已有 running 任务的源跳过防并发。
    body 可选: {触发方式: manual|auto|retry}。
    """
    trigger = (body.get("触发方式") or "manual").strip()
    if trigger not in ("manual", "auto", "retry"):
        trigger = "manual"
    return _sane(dschedule.run_all_latest(trigger=trigger))


@router.get("/lifecycle/update/tasks")
def lifecycle_update_tasks(limit: int = Query(50), source: str = Query(""), status: str = Query("")):
    """运行台账：查询数据更新任务（按开始时间倒序），可按数据源/状态过滤。"""
    return _sane(dschedule.list_tasks(limit=limit, source=source, status=status))


@router.get("/lifecycle/dependencies")
def lifecycle_dependencies():
    """数据源依赖映射：数据源 → 衍生表 → 前端模块，更新后下游联动可见。"""
    return _sane(dschedule.dependencies())


# 中央多源策略层（IT-225-C · 每数据≥2源 + 优先级/可用性/速度切换 + 审计可前端可视）
from ..services import data_source_policy as dspol  # noqa: E402


@router.get("/source-policy")
def source_policy(force: bool = Query(False)):
    """多源策略总览：# 前端「数据源」Tab 据此渲染「每类目优先级链 + 各源实时延迟 +
    当前采用源 + 切换原因 + 最近源切换审计」。# 速度切换判据：主源探测延迟 > 阈值(默认
    2000ms) 或不可达 → 改用下一个可达源（用户「A接口慢就换第二个源」语义）。"""
    return _sane(dspol.overview(force=force, commit=True))