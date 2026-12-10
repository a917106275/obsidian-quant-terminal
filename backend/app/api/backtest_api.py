"""回测 API 路由
提供真实回测、结果保存/落库/历史查询接口。
供前端画布「运行策略」与「回测与绩效」页历史查询调用。
"""
from fastapi import APIRouter, Body, HTTPException

from ..engine import backtest_engine as be
from ..engine import minute_engine
from ..services import result_store

router = APIRouter(prefix="/api/backtest", tags=["回测"])


@router.post("/run")
def run(params: dict = Body(...)):
    """执行一次真实回测。params 需对齐前端画布组件语义。"""
    return be.run_backtest(params)


@router.post("/min5")
def min5(params: dict = Body(default={})):
    """IT-123 · 模型A 分钟回测（日内低吸→次日冲高止盈/止损）。

    单票·单仓轮动，锁死 A股 T+1（当日买入当日不可卖）+ 涨跌停（涨停禁买/跌停禁卖，用日K涨跌幅判定）。
    仅只读、不写库。params: code/start/end/low_buy_pct/take_profit/stop_loss/max_hold_days/init_cash/pos_pct
    """
    return minute_engine.run_minute_backtest(params or {})


@router.post("/save")
def save(payload: dict = Body(...)):
    """把前端已完成的一次回测报告落库（含 run_id 去重覆盖）。
    payload: {
      run_id: str,          # 回测批次ID（缺省自动生成）
      params: object,       # 运行入参（池/因子/区间等）
      report: object,       # 前端完整报告（rows/series/trades/verdict/btparam/bteng...）
    }
    """
    run_id = payload.get("run_id") or result_store.new_run_id()
    params = payload.get("params") or {}
    report = payload.get("report")
    if not report:
        raise HTTPException(status_code=400, detail="缺少 report")
    saved = result_store.save_report(run_id, params, report)
    return {"success": True, **saved}


@router.get("/results")
def results(limit: int = 50):
    """查询历史回测记录（列表视图）。"""
    return result_store.list_results(limit)


@router.get("/results/{run_id}")
def result_detail(run_id: str):
    """查询单个回测详情（含完整报告JSON，供前端整页复现）。"""
    rec = result_store.get_result(run_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="回测记录不存在")
    return rec