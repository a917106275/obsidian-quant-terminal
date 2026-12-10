"""组合域 API 路由（IT-234-C）
因子组合 → 算法组合 → 组合寻优 → 进策略 全链路接口。
前端「组合工作台」按此契约调用；风格对齐 optimize_api / lifecycle_api（薄封装）。
"""
from fastapi import APIRouter, Body, HTTPException

from ..services import combo_service as cs

router = APIRouter(prefix="/api/combos", tags=["组合"])


# ---------- 因子组合 CRUD ----------

@router.post("/factor")
def create_factor_combo(payload: dict = Body(...)):
    """创建/更新因子组合（方向/IC权重由后端自动定）。"""
    res = cs.create_factor_combo(payload)
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "创建失败"))
    return res


@router.get("/factor")
def list_factor_combos(q: str = "", cat: str = "", health: str = "",
                       sort: str = "time", limit: int = 200):
    """组合库列表（搜索/筛选/排序，含最新评估摘要）。"""
    return cs.list_factor_combos(q=q, cat=cat, health=health, sort=sort, limit=limit)


@router.get("/factor/{cid}")
def get_factor_combo(cid: str):
    """组合详情（因子明细 + 最新评估 + 历史快照）。"""
    res = cs.get_factor_combo(cid)
    if not res.get("success"):
        raise HTTPException(404, res.get("detail", "组合不存在"))
    return res


@router.delete("/factor/{cid}")
def delete_factor_combo(cid: str):
    """软删除组合（is_deleted 留痕）。"""
    return cs.soft_delete_factor_combo(cid)


# ---------- 组合评估 ----------

@router.post("/{cid}/evaluate")
def evaluate_combo(cid: str):
    """触发组合级评估（后台线程，进度可查）。"""
    return cs.evaluate_combo(cid)


@router.get("/{cid}/eval/status")
def combo_eval_status(cid: str):
    """查询组合评估进度/结果（跨会话自动恢复）。"""
    return cs.combo_eval_status(cid)


# ---------- 算法组合 CRUD ----------

@router.post("/algorithm")
def create_algorithm_combo(payload: dict = Body(...)):
    """创建/更新算法组合包。"""
    res = cs.create_algorithm_combo(payload)
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "创建失败"))
    return res


@router.get("/algorithm")
def list_algorithm_combos(q: str = "", cat: str = ""):
    """算法组合库列表（内置模板自动种子）。"""
    return cs.list_algorithm_combos(q=q, cat=cat)


@router.delete("/algorithm/{aid}")
def delete_algorithm_combo(aid: str):
    """软删除算法组合。"""
    return cs.soft_delete_algorithm_combo(aid)


# ---------- 组合寻优 ----------

@router.post("/optimize")
def start_combo_optimize(preset: dict = Body(...)):
    """启动组合寻优（GA，候选因子池×算法包空间）。"""
    res = cs.start_combo_optimize(preset)
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "启动失败"))
    return res


@router.get("/optimize/progress")
def combo_optimize_progress():
    """查询组合寻优进度（代数/最优适应度/日志/Pareto 三档）。"""
    return cs.combo_optimize_progress()


@router.post("/optimize/stop")
def combo_optimize_stop():
    """中止组合寻优。"""
    return cs.combo_optimize_stop()


@router.get("/optimize/history")
def combo_optimize_history(limit: int = 20):
    """组合寻优历史（含 Pareto 三档解）。"""
    return cs.combo_optimize_history(limit=limit)


# ---------- 进策略 ----------

@router.post("/{cid}/to-strategy")
def combo_to_strategy(cid: str, payload: dict = Body(...)):
    """一键进策略：组合 → 画布节点 → 策略落库 + 因子映射写穿。
    payload: {algoId?, goal?, algoParams?}
    - IT-247-E：algoParams 为寻优三档解携带的算法参数（调仓/止损/止盈/持仓），
      直接映射为画布「仓位/风控/退出」节点，三档解拿到手即可进策略
    """
    return cs.combo_to_strategy(cid, algo_id=payload.get("algoId") or "",
                                goal=payload.get("goal") or "综合最优",
                                algo_params=payload.get("algoParams") or None)


# ---------- IT-236 衰减监控 ----------

@router.post("/decay-scan")
def combo_decay_scan():
    """衰减巡检：扫描所有活跃组合健康度，自动触发再寻优。

    返回 {scanned, triggered, details}。
    """
    return cs.combo_decay_scan()


# ---------- IT-239 算法参数搜索空间 ----------

@router.get("/algo-param-space")
def get_algo_param_space():
    """返回算法参数搜索空间（供前端展示可选值）。"""
    return cs._ALGO_PARAM_SPACE


@router.get("/algo-param-templates")
def list_algo_param_templates(q: str = "", risk: str = ""):
    """算法参数模板列表（行业标准打法，寻优页"参考打法"一键套用）。"""
    return cs.list_algo_param_templates(q=q, risk=risk)
