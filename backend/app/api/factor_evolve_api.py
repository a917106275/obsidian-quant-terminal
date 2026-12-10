"""因子遗传进化 API 路由（prefix /api/factor_evolve）

供前端「因子进化面板」调用：启动 → 轮询进度 → 取最优 → 历史查询。
后端引擎在 factor_evolve.py，这里只做薄封装（风格对齐 optimize_api.py）。

端点一览：
  POST /api/factor_evolve/run             启动进化（返回 task_id）
  GET  /api/factor_evolve/progress?task_id= 轮询指定任务进度（代数/最优适应度/日志）
  GET  /api/factor_evolve/best?task_id=    取指定任务最优进化因子
  GET  /api/factor_evolve/history          历史列表
  POST /api/factor_evolve/stop             放弃指定任务（body 带 task_id）
  POST /api/factor_evolve/pause            暂停指定任务（body 带 task_id）
  POST /api/factor_evolve/resume           恢复指定任务（body 带 task_id）

说明：任务与前端 task_id 对齐，杜绝多浏览器 tab 进度串线；task_id 缺省时
后端退化为「最近一个活跃任务」，保持向后兼容。
"""
from typing import Optional

from fastapi import APIRouter, Body, Query

from .. import db
from ..engine import factor_evolve as fe

router = APIRouter(prefix="/api/factor_evolve", tags=["因子进化"])


@router.post("/run")
def run(preset: dict = Body(...)):
    """启动一次因子进化。preset 对齐面板语义：
    {
      goal: "突破因子池天花板",                # 目标
      algo: {popSize, maxGen, crossRate, mutateRate, maxDepth},  # 算法参数
      split: {train: "2020-2023", valid: "2024-2025"},  # 双段区间（训练/验证）
      sample: {maxRows: 0},                    # 采样（0=不限）
      maxRegister: 1,                          # 本任务最多自动入库的新因子数
      basePool: ["ma5_ratio", ...]             # 可选：基础因子列池（缺省用内置全部）
    }
    """
    return fe.start(preset)


@router.get("/progress")
def progress(task_id: Optional[str] = Query(default=None)):
    """查询指定进化任务进度（缺省取最近活跃任务，供前端轮询）。"""
    return fe.progress(task_id)


@router.get("/best")
def best(task_id: Optional[str] = Query(default=None)):
    """取指定任务最优进化因子（含训练的 IC/IR/验证IC 指标）。"""
    return fe.best(task_id)


@router.post("/stop")
def stop(payload: dict = Body(default=None)):
    """放弃指定运行的进化任务（body 传 {"task_id": "..."}；缺省取最近活跃任务）。"""
    tid = (payload or {}).get("task_id")
    return fe.stop(tid)


@router.post("/pause")
def pause(payload: dict = Body(default=None)):
    """暂停指定运行的进化任务（body 传 {"task_id": "..."}；暂停中可继续或放弃）。"""
    tid = (payload or {}).get("task_id")
    return fe.pause(tid)


@router.post("/resume")
def resume(payload: dict = Body(default=None)):
    """恢复指定已暂停的进化任务（body 传 {"task_id": "..."}）。"""
    tid = (payload or {}).get("task_id")
    return fe.resume(tid)


@router.get("/history")
def history(limit: int = 20):
    """查询进化历史列表（从 因子.因子进化历史 表）。"""
    return fe.history(limit)


@router.get("/columns")
def evolve_columns():
    """只读：列出已入库的遗传进化因子列（ev_*），供前端回测/寻优入口展示可选。

    IT-127：进化因子经 register_evolved 写入「因子.自定义因子」的 ev_* 列后，
    前端需要知道有哪些可用因子才能把用户引导到「用它做横截面回测/组合寻优」。
    复用同进程动态发现（db.discover_ev_columns），只读、不写库、不改表不加列。
    返回 {success, columns:[...], count}；无进化因子时 columns 为空数组。
    """
    try:
        cols = db.discover_ev_columns()
        return {"success": True, "columns": cols or [], "count": len(cols or [])}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "columns": [], "count": 0, "message": str(e)}