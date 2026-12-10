"""因子物化管线 API 路由（prefix /api/factor_materialize）

把「生命周期.因子」里 FC* 因子公式，批量物化为「因子.自定义因子」宽表真实列，
并把真实 IC/IR/IC趋势与「已物化」状态回写元数据，供因子库 & GA 因子池消费。

不沿用现成「本地可算 / 不可计算」标记：所有可物化性、字段映射(PIT)、求值、IC 校验
都由 factor_materializer.py 用本项目自己逻辑独立重新判定/计算。

端点一览：
  POST /api/factor_materialize/start    同步批量物化（小样本/一次性；返回统计）
  POST /api/factor_materialize/run_async 后台批量物化（返回 task_id，配合 status 轮询）
  GET  /api/factor_materialize/status?task_id=  查询后台任务进度
  GET  /api/factor_materialize/list    列出已物化到宽表的 fc_* 列
  POST /api/factor_materialize/classify 只做可物化性预判（干跑，不写库）
"""
from typing import Optional

from fastapi import APIRouter, Body, Query

from ..services import factor_materializer as fm

router = APIRouter(prefix="/api/factor_materialize", tags=["因子物化"])


@router.post("/start")
def start(payload: dict = Body(default=None)):
    """同步批量物化（小样本/一次性）。payload 可选：
    {
      filters: {ids:[...], max_factors:N},     # 限定候选；缺省=处理全部 FC*
      scope: {start, end, stocks:[...]},        # 数据区间/股票范围
      limit_days: N,                            # 只取最近 N 个交易日（快速小样本验证）
      force: bool,                              # 强制重算覆盖已有 fc_ 列
    }
    返回 {ok:[详情...], manual:N, errors:[...], total_candidate:N}。
    """
    p = payload or {}
    return fm.materialize_all_sync(
        filters=p.get("filters"),
        scope=p.get("scope"),
        limit_days=p.get("limit_days"),
        force=p.get("force", False),
    )


@router.post("/run_async")
def run_async(payload: dict = Body(default=None)):
    """后台批量物化（返回 {task_id}，配合 GET /status 轮询进度）。payload 同 start。"""
    p = payload or {}
    tid = fm.start_materialization(
        filters=p.get("filters"),
        scope=p.get("scope"),
        limit_days=p.get("limit_days"),
        force=p.get("force", False),
    )
    return {"task_id": tid}


@router.get("/status")
def status(task_id: Optional[str] = Query(default=None)):
    """查询后台物化任务进度。缺省 task_id 返回最近一个任务；无任务返回 None。"""
    if not task_id:
        t = fm.get_status(next(iter(fm._TASKS.keys()), None)) if fm._TASKS else None
        return t or {"status": "idle", "message": "暂无物化任务"}
    return fm.get_status(task_id) or {"status": "unknown", "message": "任务不存在"}


@router.get("/list")
def list_cols():
    """列出已物化到宽表的 fc_* 列（供前端/GA 核对已落库因子）。"""
    return {"columns": fm.list_materialized()}


@router.post("/classify")
def classify(payload: dict = Body(default=None)):
    """只做可物化性预判（干跑，不写库）。payload 可选 filters（同 start）。
    返回 {total, auto, manual, samples:[{fid,level,reason,eq}]}。
    """
    import duckdb as _dd
    from .. import config
    from ..db import dbc_write_lock  # IT-247-E 统一结果库 read_only=False 配置 + 写锁串行
    filters = (payload or {}).get("filters") or {}
    with dbc_write_lock:
        con = _dd.connect(config.BT_DB_PATH, read_only=False)
        try:
            rows = con.execute(
                """
                SELECT 因子ID, "公式/定义", 来源 FROM 生命周期.因子
                WHERE "因子ID" LIKE 'FC%' ORDER BY "因子ID"
                """).fetchall()
        finally:
            con.close()
    ids = [r[0] for r in rows]
    if filters.get("ids"):
        canvas = set(filters["ids"])
        ids = [i for i in ids if i in canvas]
    if filters.get("max_factors"):
        ids = ids[: filters["max_factors"]]
    by_fid = {r[0]: r for r in rows}
    auto = manual = 0
    samples = []
    for fid in ids:
        formula = by_fid[fid][1]
        source = by_fid[fid][2]
        level, reason, eq = fm.classify_compute(fid, formula, source)
        if level == "全自动":
            auto += 1
        else:
            manual += 1
        if len(samples) < (filters.get("sample_size") or 20):
            samples.append({"fid": fid, "level": level, "reason": reason, "eq": eq})
    return {"total": len(ids), "auto": auto, "manual": manual, "samples": samples}