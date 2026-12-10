# -*- coding: utf-8 -*-
"""IT-240 策略工厂 API。

前端入口：启动/查询/历史/产出策略/暂停/恢复/替补。
"""
from fastapi import APIRouter
from fastapi import Body

from ..services import factory_service as fs

router = APIRouter(prefix="/api/factory", tags=["策略工厂"])


@router.post("/start")
def factory_start(preset: dict = Body(...)):
    """启动一个策略工厂批次。preset: {goal?, topPool?, startMode?}"""
    return fs.start_batch(preset)


@router.get("/progress")
def factory_progress():
    """查询当前批次进度（环节/进度/日志）。"""
    return fs.batch_progress()


@router.get("/history")
def factory_history(limit: int = 20):
    """批次历史列表。"""
    return fs.batch_history(limit=limit)


@router.get("/strategies")
def factory_strategies(batch_id: str):
    """某批次产出策略列表。"""
    return fs.batch_strategies(batch_id)


@router.post("/pause/{batch_id}")
def factory_pause(batch_id: str):
    """暂停当前批次。"""
    return fs.pause_batch(batch_id)


@router.post("/resume/{batch_id}")
def factory_resume(batch_id: str):
    """断点续跑：从落库进度恢复批次。"""
    return fs.resume_batch(batch_id)


@router.post("/reoptimize/{strategy_id}")
def factory_reoptimize(strategy_id: str):
    """单策略手动触发替补再寻优（v1.0 登记占位）。"""
    return fs.reoptimize_strategy(strategy_id)