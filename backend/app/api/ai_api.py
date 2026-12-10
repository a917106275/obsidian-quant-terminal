"""AI Agent 监督 API 路由（IT-012 阶段E）
提供：模块质量监督 / 画布搭策建议 / 策略评估校验 三个接口。
供前端 AI 监督面板 / 画布 AI 助手 / 策略详情 AI 评估 调用。
"""
from fastapi import APIRouter, Body, HTTPException

from ..services import ai_supervisor, ai_creator, module_registry as mr
from ..gate.store import get_latest

router = APIRouter(prefix="/api/ai", tags=["AI Agent 监督"])


@router.get("/ready")
def ai_ready():
    """AI 监督能力就绪状态（前端据此展示是否降级为规则结论）。"""
    from .. import config
    return {
        "ready": ai_supervisor.llm_gateway.is_ready(),
        "enabled": bool(config.LLM_ENABLED),
        "model": config.LLM_MODEL,
    }


@router.post("/supervise/module")
def supervise_module(payload: dict = Body(...)):
    """AI 模块质量监督。
    payload: { moduleId: string }
    """
    mid = payload.get("moduleId")
    if not mid:
        raise HTTPException(400, "缺少 moduleId")
    mod = mr.get_module(mid)
    if not mod.get("success"):
        raise HTTPException(404, mod.get("detail", "未知模块"))
    item = mod["item"]
    latest = get_latest("module", mid)
    if isinstance(latest, dict) and "error" in latest:
        latest = {}
    return ai_supervisor.supervise_module(item, latest)


@router.post("/build/advice")
def build_advice(payload: dict = Body(...)):
    """画布 AI 搭策建议。
    payload: { nodes: [{type,title}], edges: [{from,to}], report?: object }
    """
    nodes = payload.get("nodes") or []
    edges = payload.get("edges") or []
    report = payload.get("report")
    return ai_supervisor.build_advice(nodes, edges, report)


@router.post("/evaluate/strategy")
def evaluate_strategy(payload: dict = Body(...)):
    """AI 策略评估校验。
    payload: { id: string, name?: string, report?: object }
    """
    sid = payload.get("id")
    if not sid:
        raise HTTPException(400, "缺少策略 id")
    strategy = {"id": sid, "name": payload.get("name") or f"策略 {sid}"}
    report = payload.get("report") or {}
    latest = get_latest("strategy", sid)
    if isinstance(latest, dict) and "error" in latest:
        latest = {}
    return ai_supervisor.evaluate_strategy(strategy, report, latest)


# ==================== AI 策略创作（全程提问式生成） ====================

@router.post("/create/start")
def ai_create_start(payload: dict = Body(...)):
    """AI 策略创作第一步：用户给目标 → AI 返回澄清问题。
    payload: { goal: string }
    """
    return ai_creator.start(payload.get("goal") or "")


@router.post("/create/build")
def ai_create_build(payload: dict = Body(...)):
    """AI 策略创作第二步：目标 + 回答 → AI 生成可加载画布的策略配方。
    payload: { goal: string, answers: [string] }
    """
    return ai_creator.build(payload.get("goal") or "", payload.get("answers") or [])