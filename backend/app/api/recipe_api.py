"""配方 R1-R5 实证 API 路由（/api/recipe）IT-016 主线D / P1-F

提供：配方列表（含证据态）、发起单配方实证（异步）、证据详情、全量批量实证。

设计要点：
  - POST /prove 只创建后台任务并返回（真实四段回测 + 三级闸门 + 模块专属闸门，不阻塞请求）
  - GET /evidence/{recipe_id} 返回证据态 + 进度（D8 时间感知，跨会话回落库证据态）
  - GET /list 前端配方卡片渲染证据态（待验证/已实证/未达标…），未达标由前端置灰/隐藏并推荐替代
  - 诚实红线：证据态只落真实证据；fail/样本外<0 → 未达标，绝不虚报
"""
from fastapi import APIRouter, Body, HTTPException

from ..services import recipe_proof as rp
from ..services import recipe_version_service as rvs
from ..services.recipe_nest_guard import guard_nested_expand

router = APIRouter(prefix="/api/recipe", tags=["配方 R1-R5 实证"])


@router.post("/nest-guard")
def nest_guard(payload: dict = Body(default={})):
    """IT-155 配方嵌套守卫·后端稳定接线（J-03 骨架非接线的休眠路径，统一从此过）。

    目的：让「做法组套做法组」的递归展开路径【任何客户端/后端】都统一经后端守卫，
    防止 (a) 嵌套深度超 MAX_RECIPE_NEST_DEPTH(=3) → 爆栈；(b) 做法引用形成有向环 → 死循环；
    (c) 引用未登记做法 → 悬空展开。当前配方均为扁平（深度=0、无递归引用），一律放行，不误伤。

    payload: {
      recipe_id:      当前要展开的做法 ID（仅用于报错定位，可空）
      edges:          本层做法引用的子做法/子组件边 [{from,to}]，可空
      depth:          当前嵌套层数（从 1 起，缺省 1）
      known_recipe_ids: 已登记做法 ID 集合（支持悬空引用检查），可缺省跳过
    }
    返回 {ok, recipe_id, depth, issues}。ok=False 时调用方必须停止展开（防御性阻断）。
    """
    edges = [e for e in (payload.get("edges") or []) if e and e.get("from") and e.get("to")]
    res = guard_nested_expand(
        payload.get("recipe_id") or "",
        edges=edges,
        depth=int(payload.get("depth") or 1),
        known_recipe_ids=payload.get("known_recipe_ids"),
    )
    return res


@router.get("/versions")
def list_recipe_versions():
    """J-02：做法模板版本血缘审计——当前版本列表 + 版本历史（做法ID + 版本 = 复合主键，只增不减）。
    供运维/研究员核对「某策略当初用的是哪版做法」，与策略快照里的 recipeId/recipeVer 对账。"""
    return rvs.list_recipe_versions()


@router.post("/versions/baseline")
def recipe_baseline():
    """J-02：幂等回填做法版本「初始基线」（已存在的 (做法ID,版本) 不重复插入；可重复调用无副作用）。"""
    return rvs.ensure_recipe_baseline()


@router.post("/versions/{recipe_id}/bump")
def bump_recipe_version(recipe_id: str, payload: dict = Body(default={})):
    """J-02：做法模板升版（版本单调递增，禁止回退/平级）。payload:{version, note?, by?}。
    写 `模块管理.做法版本历史` 留痕 + `流转记录` 审计。落块实例已冻结参数/连线，升版不影响已落策略回测。"""
    new_version = (payload.get("version") or "").strip()
    if not new_version:
        raise HTTPException(400, "缺少新版本（version），且必须高于当前版本。")
    res = rvs.bump_recipe_version(recipe_id, new_version,
                                  note=payload.get("note") or "",
                                  who=payload.get("by") or "系统")
    if not res.get("success"):
        raise HTTPException(400, res.get("error", "升版失败"))
    return res


@router.get("/list")
def list_recipes():
    """全部配方 + 当前证据态（@待验证 / ✅已实证 / ⏸未达标… + run_id 可溯源）。"""
    items = rp.list_recipes()
    return {"success": True, "count": len(items), "recipes": items}


@router.post("/prove")
def prove(payload: dict = Body(default={})):
    """发起单配方实证（后台执行）。payload:{recipe_id?, params?, seg?}"""
    recipe_id = (payload.get("recipe_id") or "").strip()
    if not recipe_id:
        raise HTTPException(400, "缺少配方 id（R1/R2/R3/R4/R5）。")
    if recipe_id not in rp._RECIPE_MAP:
        raise HTTPException(404, f"未知配方：{recipe_id}")
    res = rp.start_proof(recipe_id, params=payload.get("params"), seg=payload.get("seg"))
    if not res.get("success"):
        raise HTTPException(400, res.get("msg", "配方实证启动失败"))
    return {"recipe_id": recipe_id,
            "message": f"配方 {rp._RECIPE_MAP[recipe_id]['name']} 实证任务已启动，"
                       f"poll /api/recipe/evidence/{recipe_id} 查看进度。"}


@router.post("/prove/all")
def prove_all(payload: dict = Body(default={})):
    """批量实证 R1~R5（同步；大库耗时，一般仅用于维护人员/后台定时）。"""
    out = rp.run_all(params=payload.get("params"), seg=payload.get("seg"))
    return {"success": True, "count": len(out), "recipes": out}


@router.get("/evidence/{recipe_id}")
def get_evidence(recipe_id: str):
    """读取单配方证据（含证据态、进度、分段、闸门、run_id）。"""
    ev = rp.evidence(recipe_id)
    st = rp.proof_status(recipe_id)
    rec = rp._RECIPE_MAP.get(recipe_id)
    if rec and ev and not ev.get("状态") and ev.get("state") in (rp.STATE_PENDING,):
        pass
    return {
        "recipe_id": recipe_id,
        "recipe": rec,
        "running": st.get("running", False),
        "task": st.get("task"),
        "evidence": ev,
    }


@router.get("/struct/{recipe_id}")
def get_struct(recipe_id: str):
    """配方规格结构（组件映射 / 目标特征 / 组合关系），供前端卡片映射。"""
    rec = rp._RECIPE_MAP.get(recipe_id)
    if not rec:
        raise HTTPException(404, f"未知配方：{recipe_id}")
    return {"success": True, "recipe": rec}


@router.post("/recover")
def recover():
    """启动时把遗留「验证中」纠正为「错误·中断」（跨会话恢复，幂等）。"""
    return rp.recover_interrupted()