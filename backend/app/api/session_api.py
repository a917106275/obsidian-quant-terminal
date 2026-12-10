"""策略运行会话 API（IT-147）
记录 / 查询「策略 ↔ 回测运行」的运行上下文，供前端重进画布时还原日志与回测结果。
"""
from fastapi import APIRouter, Body, Query

from ..services import strategy_session

router = APIRouter(prefix="/api/strategy/session", tags=["策略运行会话"])


@router.post("/save")
def session_save(payload: dict = Body(...)):
    """写入/覆盖一次策略运行会话。payload: run_id/strategy_id/strategy_name/type/summary/logs。"""
    return strategy_session.save_session(payload)


@router.get("/{strategy_id}")
def session_list(strategy_id: str, limit: int = Query(10, ge=1, le=50)):
    """查某策略最近的运行会话（最新在前，含摘要+日志+run_id）。"""
    return strategy_session.list_sessions(strategy_id, limit)