"""生命周期 API 路由
策略工厂一键生成、策略/因子生命周期状态流转、因子库增删改查的后端接口。
前端在每次创建/流转/删除时调用，将状态与数据持久化到 bt_results.duckdb。
"""
from fastapi import APIRouter, Body, HTTPException

from ..services import lifecycle_service as ls
from ..services import factor_import
from ..services import factor_validate
from ..services import strategy_backtest
from ..services import audit_service

router = APIRouter(prefix="/api/lifecycle", tags=["生命周期"])


# ---------- 策略 ----------

@router.post("/strategies/sync")
def sync_strategies(items: list = Body(...)):
    """批量 upsert 策略（策略工厂一键生成 / 画布保存时同步）。"""
    return ls.sync_strategies(items)


@router.get("/strategies")
def list_strategies(page: int = 0, size: int = 0, q: str = "", status: str = "",
                    type: str = "", source: str = "", sort: str = "time", dir: str = "auto", lite: bool = False):
    """查询策略列表（IT-066：后端权威 + 分页/搜索/筛选/排序/lite 轻量模式）。

    - page/size：分页（size<=0 全量返回，兼容旧调用）
    - q：模糊搜索 名称/类型/来源
    - status/type/source：精确筛选
    - sort：time(默认,更新时间)/name/ann(年化)/dd(回撤)/sharpe(夏普)
    - dir：auto(按字段语义最佳方向) / asc / desc，可手动覆盖排序方向
    - lite=true：剥离 nodes/edges，仅返回元数据+绩效（列表页轻量模式）
    """
    return ls.list_strategies(page=page, size=size, q=q, status=status,
                              type=type, source=source, sort=sort, dir=dir, lite=lite)


@router.get("/strategies/recommend")
def recommend_strategies(limit: int = 10, ann_min: float = None, sharpe_min: float = None,
                         dd_max: float = None, ex_min: float = None):
    """达标策略优先生成推荐（IT-066）。

    从真实回测表现中筛选达标策略（年化>0 · 夏普>0 · 最大回撤<40% · 超额>0），
    按综合评分（年化40%+夏普30%+回撤20%+超额10%）排序返回推荐清单。
    只读不写，未达标策略如实排除并返回达标标准。
    """
    return ls.recommend_strategies(limit=limit, ann_min=ann_min, sharpe_min=sharpe_min,
                                   dd_max=dd_max, ex_min=ex_min)


@router.get("/strategies/{sid}")
def get_strategy(sid: str):
    """按 ID 查询单个策略（含完整节点/连线）。

    用途：前端 localStorage 配额受限时只持久化策略元数据（剥离 nodes/edges），
    用户在画布打开某个策略时按需从这里回源补全完整结构，保证列表与打开解耦。
    """
    return ls.get_strategy(sid)


@router.post("/strategies/state")
def set_strategy_state(payload: dict = Body(...)):
    """更新某个策略的生命周期状态（含流转校验 + 审计）。"""
    sid = payload.get("id")
    state = payload.get("state")
    if not sid or not state:
        raise HTTPException(400, "缺少 id 或 state")
    res = ls.set_strategy_state(sid, state, payload.get("note") or "")
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "状态更新失败"))
    return res


@router.delete("/strategies/{sid}")
def delete_strategy(sid: str):
    """删除某个策略。"""
    return ls.delete_strategy(sid)


# ---------- 策略版本快照与回滚（J-01） ----------

@router.get("/strategies/{sid}/versions")
def list_strategy_versions(sid: str, limit: int = 100):
    """列出某策略的全量不可变版本快照（版本历史，倒序）。返回 items + currentVersion。"""
    return ls.list_strategy_versions(sid, limit=limit)


@router.get("/strategies/{sid}/versions/{version}")
def get_strategy_version(sid: str, version: int):
    """取某策略指定版本（version）的完整快照内容，供预览与作为回滚源。"""
    res = ls.get_strategy_version(sid, version)
    if not res.get("success"):
        raise HTTPException(404, res.get("detail", "版本不存在"))
    return res


@router.post("/strategies/rollback")
def rollback_strategy(payload: dict = Body(...)):
    """一键回滚：把策略恢复到指定版本快照。

    payload: {id, version, note?}。回滚本身记为【新版本】（版本单调递增 + 血缘锚点 + 审计留痕），
    保证可再回退、零历史丢失。返回 {fromVersion, toVersion, currentVersion}。
    """
    sid = payload.get("id")
    version = payload.get("version")
    if not sid or version is None:
        raise HTTPException(400, "缺少 id 或 version")
    res = ls.rollback_strategy(sid, int(version), payload.get("note") or "")
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "回滚失败"))
    return res


@router.post("/strategies/correct")
def correct_strategy(payload: dict = Body(...)):
    """D9 数据一致性纠正：把被数据否定的策略状态强制回退到建议态（含审计留痕）。"""
    sid = payload.get("id")
    to = payload.get("state")
    if not sid or not to:
        raise HTTPException(400, "缺少 id 或 state")
    res = ls.correct_strategy_state(sid, to, payload.get("note") or "")
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "纠正失败"))
    return res


# ---------- 因子 ----------

@router.post("/factors/sync")
def sync_factors(items: list = Body(...)):
    """批量 upsert 因子（因子库初始化 / 新增时同步）。"""
    return ls.sync_factors(items)


@router.get("/factors")
def list_factors(page: int = 0, size: int = 20, q: str = "", cat: str = "",
                 local: str = "", verify: str = "", sort: str = "default"):
    """分页/搜索/筛选/排序查询因子（IT-061：因子库按需拉取，支持 page/size/q/cat/local/verify/sort）。

    返回 {items, total, page, size, pages, counts}，counts 为全库阶段分布。"""
    return ls.list_factors(page=page, size=size, q=q, cat=cat,
                           local=local, verify=verify, sort=sort)


@router.get("/factors/meta")
def list_factor_meta():
    """轻量因子元数据（全量精简字段，供前端 localStorage 离线兜底 / 余模块统计，体积不超配额）。"""
    return ls.factor_meta()


@router.get("/factors/health")
def list_factor_health():
    """遗传进化因子健康监控（读「因子.因子衰减监控」最新日快照）。"""
    return ls.factor_health()


@router.get("/factors/pool")
def list_factor_pool(q: str = "", sort: str = "ic", limit: int = 500):
    """因子池（已入库 + 验证中）：含完整评估属性与白话结论，供画布因子池选择器使用。

    q 模糊搜索（名称/类别/白话/关键词）；sort=ic(默认)|ir|time；limit 上限 2000。
    IT-234 修正：必须注册在 /factors/{fid} 之前，否则静态路径 pool 会被动态段 {fid} 遮蔽。
    """
    return ls.list_factor_pool(q=q, sort=sort, limit=limit)


@router.get("/factors/{fid}")
def get_factor_detail(fid: str):
    """按因子ID取完整详情（公式/白话/计算说明/URL/本地可算/验证状态 + IC/IR/IC趋势）。

    IT-061：前端打开详情卡时单条拉取，避免把 8000 因子【重详情】常驻 localStorage 导致配额超限/卡死。
    注意：本路由须注册在 /factors/meta 之后（两段路径优先匹配更具体的 meta）。
    """
    return ls.get_factor_detail(fid)


@router.post("/factors/state")
def set_factor_state(payload: dict = Body(...)):
    """更新某个因子的生命周期状态（含流转校验 + 审计）。"""
    fid = payload.get("id")
    state = payload.get("state")
    if not fid or not state:
        raise HTTPException(400, "缺少 id 或 state")
    res = ls.set_factor_state(fid, state, payload.get("note") or "")
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "状态更新失败"))
    return res


@router.delete("/factors/{fid}")
def delete_factor(fid: str):
    """删除某个因子。"""
    return ls.delete_factor(fid)


@router.post("/factors/correct")
def correct_factor(payload: dict = Body(...)):
    """D9 数据一致性纠正：把被数据否定的因子状态强制回退到建议态（含审计留痕）。"""
    fid = payload.get("id")
    to = payload.get("state")
    if not fid or not to:
        raise HTTPException(400, "缺少 id 或 state")
    res = ls.correct_factor_state(fid, to, payload.get("note") or "")
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "纠正失败"))
    return res


# ---------- 策略真实回测（D8 真实运行证明） ----------

@router.post("/strategies/backtest/start")
def start_strategy_backtest(payload: dict = Body(...)):
    """启动策略真实回测任务（后台线程真实计算，非仅改状态）。
    payload: {id, params}，params 由前端从画布组件构建。"""
    sid = payload.get("id")
    params = payload.get("params") or {}
    if not sid:
        raise HTTPException(400, "缺少 id")
    return strategy_backtest.create_task(sid, params)


@router.get("/strategies/backtest/status/{sid}")
def strategy_backtest_status(sid: str):
    """查询策略回测任务状态：stage/progress/结果/用时；跨会话自动恢复。"""
    return strategy_backtest.get_task(sid)


# ---------- 因子真实 IC 校验（D8 真实运行证明） ----------

@router.post("/factors/batch-promote")
def batch_promote_factors():
    """按 IC/IR 双门槛批量推进剩余候选/验证中因子入库（IT-067）。

    扫描全库有真实 IC/IR 的因子，对每个候选/验证中因子判定：
      - 普通因子：|IC|>=0.03 且 |IR|>=0.15 双达标 → 候选→验证中→已入库
      - 特批白名单（综合得分 cu19 / 均线乖差 cu11）：豁免 IC、仍需 |IR|>=0.15，流转备注「用户特批」
      - 未达标 / 无真实 IC-IR 的因子：如实跳过并列明原因，绝不放低门槛凑数。
    """
    res = ls.batch_promote()
    if not res.get("success"):
        raise HTTPException(400, res.get("detail", "批量推进入库失败"))
    return res


@router.post("/factors/validate/start")
def start_factor_validation(payload: dict = Body(...)):
    """启动因子 IC 真实校验任务（后台线程真实计算，非模拟倒计时）。"""
    fid = payload.get("id")
    name = payload.get("name") or ""
    if not fid:
        raise HTTPException(400, "缺少 id")
    return factor_validate.create_task(fid, name)


@router.get("/factors/validate/status/{fid}")
def factor_validation_status(fid: str, name: str = ""):
    """查询因子验证任务状态：stage/progress/结果/用时；跨会话自动恢复。"""
    return factor_validate.get_task(fid, name)


@router.post("/factors/validate/batch/start")
def start_batch_validation():
    """启动批量 IC 校验：扫描全库有真实数据列的因子，后台线程串行真实计算 IC/IR/趋势。

    只校验有数据列的因子（au_* 自动导入 / cu* 用户导入）；无数据列的因子（如 FC* 算子
    派生因子）如实计入 uncomputable，绝不伪造 IC/IR。跨会话状态持久化到 DB。
    """
    return factor_validate.create_batch()


@router.get("/factors/validate/batch/status")
def batch_validation_status():
    """查询批量校验状态：status/progress/当前因子/成功失败计数/结果汇总；跨会话自动恢复。"""
    return factor_validate.batch_status()


@router.post("/factors/validate/batch/stop")
def stop_batch_validation():
    """请求停止批量校验（当前因子完成后停止，D8 用户可控）。"""
    return factor_validate.batch_stop()


# ---------- 因子源自动导入 ----------

@router.post("/factors/autoimport")
def auto_import_factors():
    """手动触发一次因子源增量导入：扫描因子目录，新因子自动入库/算 IC·IR/注册。"""
    return factor_import.run_import()


@router.get("/factors/autoimport/last")
def last_factor_import():
    """查询最近一次自动导入的结果。"""
    return factor_import.last_result()


@router.post("/factors/import/scan")
def scan_import_candidates():
    """人工复核·候选扫描（dry-run）：只识别「尚未入库」的新因子列给用户审核，不入库。"""
    return factor_import.scan_candidates()


@router.post("/factors/import/confirm")
def confirm_import_candidates(payload: dict = Body(...)):
    """人工复核·确认入库：只对用户勾选确认的候选列执行增量入库 + IC/IR 计算。

    payload: {cols: [列名...]}。cols 为空则跳过本次（不入库）。
    """
    cols = payload.get("cols") or []
    if not isinstance(cols, list):
        raise HTTPException(400, "cols 需为列名数组")
    return factor_import.confirm_import(cols)


# ---------- IT-234 因子池 / 策略×因子映射 / 衰减处置（ID-001 · ID-003） ----------
# 注：/factors/pool 已在 get_factor_detail(/factors/{fid}) 之前注册（见上），
# 防止静态路径 pool 被动态段 {fid} 遮蔽——FastAPI 按注册顺序匹配。

@router.get("/strategies/{sid}/factors")
def get_strategy_factors(sid: str):
    """策略用因子清单 + 权重 + 归因（映射表权威 + 画布兜底对账）。"""
    return ls.get_strategy_factors(sid)


@router.post("/strategies/{sid}/factors/sync")
def sync_strategy_factors(sid: str, payload: dict = Body(...)):
    """画布保存时同步策略×因子映射（幂等 UPSERT + 全量替换）。

    payload: {items: [{factorId, name, weight, weightMode}]}
    """
    items = payload.get("items") or []
    if not isinstance(items, list):
        raise HTTPException(400, "items 需为数组")
    return ls.sync_strategy_factors(sid, items)


@router.post("/factors/decay/action")
def factor_decay_action(payload: dict = Body(...)):
    """失效因子处置（ID-003）：衰减/失效因子 → 再进化(reevolve) / 淘汰(retire)。

    payload: {factorId, action, note?}
    """
    fid = payload.get("factorId") or ""
    action = payload.get("action") or ""
    note = payload.get("note") or ""
    if not fid or action not in ("reevolve", "retire"):
        raise HTTPException(400, "factorId 必填，action 须为 reevolve/retire")
    return ls.factor_decay_action(fid, action, note)


# ---------- 审计流 ----------

@router.get("/trail")
def list_trail(entity_type: str = "", limit: int = 50):
    """查询生命周期流转记录（审计流）。"""
    return ls.list_trail(entity_type or None, limit)


# ---------- IT-192 数据审计引擎 ----------

@router.get("/audit/rules")
def audit_rules():
    """只读查询全部数据审计规则（含停用），供审计配置查看。"""
    return audit_service.list_rules()


@router.get("/audit/logs")
def audit_logs(limit: int = 50):
    """只读查询最近数据审计日志（IT-192：审计引擎写 元数据.审计日志 的产出）。"""
    return audit_service.last_logs(limit)


@router.post("/audit/run")
def audit_run():
    """手动触发一次数据审计并写 元数据.审计日志（幂等、可重复调用）。"""
    return audit_service.run_audit()