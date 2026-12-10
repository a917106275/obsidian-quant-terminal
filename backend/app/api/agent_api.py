"""完整 AGENT 编排 API 路由（/api/agent）IT-016 / IT-010

提供：一键启动 AGENT 任务、状态查询、暂停/恢复/停止、历史列表、任务详情（含沉淀配方）。

设计要点：
  - POST /run 只创建任务并返回 task_id（后台线程真实执行，不阻塞请求）
  - GET /status 返回 currentStage/stageProgress/overallProgress/logs/computedStages/isPausable/isStoppable
  - 控制类接口幂等 + 明确的状态文案（股民可读）
  - 未挂进 main.py（由参数 / 后续集成决定），import 零报错
"""
from fastapi import APIRouter, Body, HTTPException, Query

from ..services import agent_orchestrator as aor

router = APIRouter(prefix="/api/agent", tags=["AGENT 完整编排"])


@router.post("/run")
def run_agent(payload: dict = Body(...)):
    """启动一个 AGENT 编排任务（后台线程执行，立即返回 task_id）。

    payload:
      goal:              投资目标（如「追求年化400%」）
      risk:              可选风险档 aggressive/balanced/defensive（不填自动解析）
      style:             可选风格（不填自动解析）
      enableFactorEvolve:是否启用因子进化（后端无独立引擎时诚实降级）
      pool:              股票池关键词（沪深300/中证500/全市场…）
      start/end:         回测区间
      small:             是否小样本快跑（更少步骤跑通闭环）
    """
    goal = payload.get("goal") if payload else None
    if not goal or not str(goal).strip():
        raise HTTPException(400, "缺少投资目标 goal（如『追求年化400%』）。")
    res = aor.run(payload)
    return {"success": res.get("success", True), "task_id": res["task_id"],
            "status": res.get("status", "queued"),
            "message": "AGENT 任务已创建并排队，poll /api/agent/status/{task_id} 查看进度。"}


@router.get("/status/{task_id}")
def get_status(task_id: str):
    """查询任务状态。"""
    res = aor.status(task_id)
    if not res.get("success"):
        raise HTTPException(404, res.get("detail", "未知任务"))
    return res


@router.get("/history")
def get_history(limit: int = Query(50, ge=1, le=500)):
    """历史 AGENT 任务列表。"""
    return aor.history(limit)


@router.get("/history/{task_id}")
def get_detail(task_id: str):
    """任务详情 + 沉淀配方（含 recipe 装配的 nodes/edges/params/绩效/闸门证据）。"""
    res = aor.detail(task_id)
    if not res.get("success"):
        raise HTTPException(404, res.get("detail", "未知任务"))
    return res


@router.post("/pause/{task_id}")
def pause_task(task_id: str):
    """暂停任务（仅 running 可暂停）。"""
    return aor.pause(task_id)


@router.post("/resume/{task_id}")
def resume_task(task_id: str):
    """恢复已暂停任务。"""
    return aor.resume(task_id)


@router.post("/stop/{task_id}")
def stop_task(task_id: str):
    """停止任务（queued/running/paused 均可。"""
    return aor.stop(task_id)


@router.post("/recover")
def recover():
    """启动时把遗留 running 任务纠正为 interrupted（跨会话恢复）。"""
    return aor.recover_interrupted()