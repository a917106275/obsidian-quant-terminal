"""模块统一管理 API 路由（IT-009）
模块注册中心 / 生命周期 / 闸门中心 / 一键复用 / 批量模板 的后端接口。
供前端「模块统一管理」页调用。
"""
from fastapi import APIRouter, Body, HTTPException

from ..services import module_registry as mr

router = APIRouter(prefix="/api/module", tags=["模块统一管理"])


# ---------- 注册中心 ----------

@router.get("/registry")
def module_registry():
    """模块注册中心台账：12 模块 + 健康度 + 引用数 + 最新闸门状态。"""
    return mr.list_modules()


# ---------- 组件三本账对账（P0-B · IT-016） ----------

@router.post("/reconcile")
def reconcile_frontend(payload: dict = Body(...)):
    """对账前端组件目录与后端权威组件表「模块管理.组件」。
    payload: { frontend: [{type,cat,name}] }（前端 C_MODULES 产物）。
    返回 {total, registered, unregistered, unregistered_items, explain}。
    未注册组件即"账外组件"，前端摆了但后端无权威登记，标红待补。
    """
    frontend = payload.get("frontend") or []
    return mr.reconcile_frontend_catalog(frontend)


@router.post("/reconcile/apply")
def reconcile_apply(payload: dict = Body(...)):
    """一键补注册：把账外组件补录进后端权威组件表（幂等）。
    payload: { frontend: [{type,cat,name}] }
    返回 {added, skipped, added_count, explain}。
    """
    frontend = payload.get("frontend") or []
    res = mr.apply_reconcile_frontend(frontend)
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "补注册失败"))
    return res


@router.get("/registry/{module_id}")
def module_detail(module_id: str):
    """模块详情：身份 + 组成组件 + 做法 + 专属阀门配置 + 一键复用模板 + 引用。"""
    return mr.get_module(module_id)


@router.get("/registry/{module_id}/components")
def module_components(module_id: str):
    """查询某模块的组件组成。"""
    d = mr.get_module(module_id)
    if not d.get("success"):
        raise HTTPException(404, d.get("detail", "未知模块"))
    return {"success": True, "moduleId": module_id, "components": d["item"]["components"]}


@router.get("/registry/{module_id}/tree")
def module_tree(module_id: str):
    """模块三层分类树：总模块 → 做法族 → 做法（含组件组成图 + 模板 + 健康度）。"""
    res = mr.module_tree(module_id)
    if not res.get("success"):
        raise HTTPException(404, res.get("detail", "未知模块"))
    return res


# ---------- 生命周期 ----------

@router.post("/state")
def set_module_state(payload: dict = Body(...)):
    """更新模块生命周期状态（含准入门槛 + 闸门拦截 + 审计留痕）。"""
    mid = payload.get("moduleId")
    state = payload.get("state")
    if not mid or not state:
        raise HTTPException(400, "缺少 moduleId 或 state")
    res = mr.set_module_state(mid, state, payload.get("note") or "")
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "状态更新失败"))
    return res


@router.get("/trail")
def module_trail(module_id: str = "", limit: int = 50):
    """模块生命周期审计流。"""
    return mr.list_module_trail(module_id or None, limit)


# ---------- 前置质量（非回测 · 模块层自动质量检验） ----------

@router.get("/precheck")
def module_precheck_all():
    """所有模块前置质量聚合结果（组件健康度 → 模块层，红黄绿）。"""
    from ..services import module_precheck
    return module_precheck.get_all()


@router.get("/precheck/{module_id}")
def module_precheck_one(module_id: str):
    """单个模块前置质量聚合结果。"""
    from ..services import module_precheck
    return module_precheck.get_one(module_id)


@router.post("/precheck/run")
def module_precheck_run(payload: dict = Body(...)):
    """重新聚合模块前置质量（可指定单个 moduleId 或全部）。"""
    from ..services import module_precheck
    return module_precheck.run_precheck(payload.get("moduleId") or None)


# ---------- 闸门中心 ----------

@router.post("/gate/run")
def run_module_gate(payload: dict = Body(...)):
    """对单个模块跑专属闸门（模块管理页单独验证）。"""
    mid = payload.get("moduleId")
    if not mid:
        raise HTTPException(400, "缺少 moduleId")
    return mr.run_module_gate(mid, payload.get("report") or {}, payload.get("trigger_by") or "manual")


@router.get("/gate/history/{module_id}")
def module_gate_history(module_id: str, gate_id: str = "", limit: int = 20):
    """模块闸门验证台账历史。"""
    return mr.module_gate_history(module_id, gate_id, limit)


@router.get("/gate/latest/{module_id}")
def module_gate_latest(module_id: str):
    """模块闸门最新红黄绿状态。"""
    return mr.module_gate_latest(module_id)


# ---------- 一键复用 / 批量模板 ----------

@router.get("/palette")
def module_palette():
    """模块拖拽调色板（IT-032）：全部模块 + 整模块模板，供画布新手引导机架 / 连线释放选择器用。"""
    return mr.module_palette()


@router.get("/reuse/{module_id}")
def module_reuse(module_id: str):
    """一键复用：返回已验证模块的画布组件组成（nodes + edges）。"""
    res = mr.module_reuse(module_id)
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "复用失败"))
    return res


@router.post("/reuse/practice")
def practice_reuse(payload: dict = Body(...)):
    """按做法一键复用：以「具体做法」为粒度返回画布组件配方（nodes + edges）。"""
    mid = payload.get("moduleId")
    fam = payload.get("family") or payload.get("fam")
    idx = payload.get("idx")
    if not mid or not fam or idx is None:
        raise HTTPException(400, "缺少 moduleId / family / idx")
    return mr.practice_reuse(mid, fam, str(idx))


@router.post("/template/build")
def build_strategy_template(payload: dict = Body(...)):
    """批量模板：把已验证模块组合拼成一条策略配方（nodes + edges）。"""
    module_ids = payload.get("moduleIds") or []
    if not module_ids:
        raise HTTPException(400, "缺少 moduleIds")
    return mr.build_strategy_template(module_ids)