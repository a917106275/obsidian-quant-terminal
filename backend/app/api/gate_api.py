"""三级强制质量闸门 API 路由（IT-009）
提供闸门运行、历史查询、状态查询接口。
供前端「闸门验证」面板 / 策略详情页 / 因子详情页调用。
"""
from fastapi import APIRouter, Body, HTTPException

from ..gate import GateEngine, GateStore
from ..gate.config import get_configured_gate_ids, load_gate_config

_engine = GateEngine()
router = APIRouter(prefix="/api/gate", tags=["闸门引擎"])


# ==================== 运行闸门 ====================

@router.post("/run/strategy")
def run_strategy_gate(payload: dict = Body(...)):
    """对策略运行完整三级闸门（数据质量 → 回测合规 → 过拟合 + 模块专属 + 策略总闸）。
    payload: {
      id: string,              # 策略ID
      report?: object,         # 回测/寻优报告（含 metrics/comply/overfit 等）
      trigger_by?: 'manual'|'lifecycle'|'scheduled',  # 触发方式
      nodes?: array,           # 画布节点（可选，不传则从生命周期库自动加载）
    }
    """
    sid = payload.get("id")
    if not sid:
        raise HTTPException(400, "缺少策略 id")
    report = payload.get("report") or {}
    trigger_by = payload.get("trigger_by") or "manual"
    nodes = payload.get("nodes")
    return _engine.run_for_strategy(sid, report, trigger_by, nodes)


@router.post("/run/factor")
def run_factor_gate(payload: dict = Body(...)):
    """对因子运行数据质量闸门。
    payload: { id: string, report?: object, trigger_by?: string }
    """
    fid = payload.get("id")
    if not fid:
        raise HTTPException(400, "缺少因子 id")
    report = payload.get("report") or {}
    trigger_by = payload.get("trigger_by") or "manual"
    return _engine.run_for_factor(fid, report, trigger_by)


@router.post("/run/module")
def run_module_gate(payload: dict = Body(...)):
    """对单个模块运行专属闸门（供模块管理页单独验证）。
    payload: {
      module_id: string,       # m01_stockpool / m02_selection_signal / ...
      report?: object,
      trigger_by?: string,
    }
    """
    module_id = payload.get("module_id")
    if not module_id:
        raise HTTPException(400, "缺少 module_id")
    report = payload.get("report") or {}
    trigger_by = payload.get("trigger_by") or "manual"
    return _engine.run_for_module(module_id, "module", module_id, report, trigger_by)


# ==================== 查询闸门结果 ====================

@router.get("/history/{target_type}/{target_id}")
def get_gate_history(target_type: str, target_id: str, gate_id: str = "", limit: int = 50):
    """查询某对象的历史闸门验证台账（统一 JSON 包装，GAP-002 修复）。
    target_type: strategy / factor / module
    target_id:  策略ID / 因子ID / 模块ID
    gate_id:    可选，按闸门筛选

    返回 {target_type, target_id, count, history:[...], latest:{gate_id:{verdict,summary}}, overall}
    - history: 原始台账 list（每次运行一条）
    - latest:  复用 get_latest 的最新红黄绿状态（与 /latest 同结构）
    - overall: 最新各闸门中最差的一个（pass<warn<fail，与前端 /latest 判定同口径）
    """
    from ..gate.store import get_history, get_latest

    rows = get_history(target_type, target_id, gate_id, limit)
    if isinstance(rows, dict) and "error" in rows:
        return {"error": rows["error"], "target_type": target_type, "target_id": target_id,
                "count": 0, "history": [], "latest": {}, "overall": "pass"}

    latest = get_latest(target_type, target_id)
    if isinstance(latest, dict) and "error" in latest:
        latest = {}

    _rank = {"pass": 0, "warn": 1, "fail": 2}
    overall = "pass"
    for _v in latest.values():
        vd = _v.get("verdict") if isinstance(_v, dict) else None
        if vd and _rank.get(vd, 99) > _rank.get(overall, 0):
            overall = vd

    return {
        "target_type": target_type,
        "target_id": target_id,
        "count": len(rows),
        "history": rows,
        "latest": latest,
        "overall": overall,
    }


@router.get("/latest/{target_type}/{target_id}")
def get_gate_latest(target_type: str, target_id: str):
    """查询某对象的最新闸门状态（红黄绿）。
    返回 {gate_id: {verdict, summary}}
    """
    return GateStore.get_latest(target_type, target_id)


@router.get("/result/{result_id}")
def get_gate_result(result_id: str):
    """查询单次闸门运行结果 + 逐项明细。"""
    r = GateStore.get_result(result_id)
    if r is None:
        raise HTTPException(404, "未找到该闸门结果")
    return r


# ==================== 闸门配置管理 ====================

@router.get("/list")
def list_gate_ids():
    """返回所有已注册的闸门 ID 列表（含通用 + 模块专属 + 策略级）。"""
    return {"gate_ids": get_configured_gate_ids()}


@router.get("/config/{target_type}/{target_id}")
def get_gate_config(target_type: str, target_id: str):
    """查询某对象已配置的闸门。"""
    return {"configs": GateStore.get_config(target_type, target_id)}


@router.post("/config")
def save_gate_config(payload: dict = Body(...)):
    """保存/更新某对象的闸门配置。
    payload: {
      target_type: string,
      target_id: string,
      gate_id: string,
      checks: array,      # 检查项配置
      enabled?: boolean,
    }
    """
    tt = payload.get("target_type")
    tid = payload.get("target_id")
    gid = payload.get("gate_id")
    checks = payload.get("checks") or []
    if not all([tt, tid, gid]):
        raise HTTPException(400, "缺少 target_type / target_id / gate_id")
    return GateStore.save_config(tt, tid, gid, checks, payload.get("enabled", True))


# ==================== 模块闸门详情 ====================

@router.get("/module/{module_id}")
def get_module_gate_config(module_id: str):
    """查询模块专属闸门配置详情（检查项、阈值、描述）。"""
    cfg = load_gate_config(module_id)
    if cfg is None:
        raise HTTPException(404, f"未找到模块闸门配置：{module_id}")
    return cfg