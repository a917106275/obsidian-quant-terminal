"""DAG 执行引擎 API 路由（IT-012 阶段C）
提供：连线拓扑校验 + 执行轨迹生成 + DAG 连线驱动回测。
供前端「提交回测」时附带画布拓扑，后端按连线真实执行。
"""
from fastapi import APIRouter, Body, HTTPException

from ..engine import dag_engine

router = APIRouter(prefix="/api/dag", tags=["DAG 执行引擎"])


@router.post("/validate")
def dag_validate(payload: dict = Body(...)):
    """校验画布连线拓扑：无环、端口契约连通、数据流完整。
    payload: { nodes: [{id,type}], edges: [{from,to}] }
    返回 {ok, issues, order}
    """
    from ..engine.dag_engine import _validate
    v = _validate(payload.get("nodes") or [], payload.get("edges") or [])
    return v


@router.post("/trace")
def dag_trace(payload: dict = Body(...)):
    """生成 DAG 执行轨迹（拓扑排序，证明哪条线被跑）。
    payload: { nodes: [{id,type}], edges: [{from,to}] }
    """
    return dag_engine.build_trace(payload.get("nodes") or [], payload.get("edges") or [])


@router.post("/fidelity")
def dag_fidelity(payload: dict = Body(...)):
    """画布忠实度评分：板比「画布设计的组件」是否真的在回测参数里留下生效证据。
    payload: {
      nodes: [{id,type,name}],
      edges: [{from,to}],        # IT-154 字段级契约审计
      params: {pool,start,end,topN,timing,position,feats,filters,risk_cfg,...}, # 前端 buildRealBtParams 产物
    }
    返回 {fidelity, executed, missing, fieldGaps, fieldPenalty, note, verdict}。仅评分，不重跑回测（供回测后回显）。
    """
    from ..engine.dag_engine import compute_fidelity
    return compute_fidelity(payload.get("nodes") or [],
                            payload.get("params") or {},
                            payload.get("edges") or [])


@router.post("/run")
def dag_run(payload: dict = Body(...)):
    """DAG 连线驱动回测：校验拓扑 → 合并参数 → 真实回测。
    payload: {
      nodes: [{id,type}],
      edges: [{from,to}],
      params: {pool,start,end,topN,...},  # 前端 buildRealBtParams 结果
    }
    返回 {ok, issues, trace, params, result}
    """
    nodes = payload.get("nodes") or []
    edges = payload.get("edges") or []
    params = payload.get("params") or {}
    return dag_engine.run(nodes, edges, params)