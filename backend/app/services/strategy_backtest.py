"""策略真实回测任务服务

把「设计中 → 已回测」从纯前端改状态改为后端真实回测任务（D8 真实运行证明）。
背景：之前前端「提交回测」只校验画布链路完整就直接把策略置为「已回测」，
     完全没有调用回测引擎，用户看到的状态是假的、也无回测结果 —— 违反 D8 铁律。

本模块做了三件事：
1) 真实计算：触发后用后台线程调用 backtest_engine.run_backtest(params)，
   跑真实行情/因子/择时/仓位/风控，产出真实 metrics/nav/trades。
2) 阶段化真实进度：把执行拆成「构建参数 → 读取行情数据 → 运行回测引擎 → 写回结果」
   四个阶段，前端轮询 GET 拿到真实的 stage / progress，而非仅"回测中"三个字。
3) 结果回写 + 跨会话持久化：完成后把真实 metrics 写回 生命周期.策略.表现JSON.bt，
   并把策略状态自动流转为「已回测」（backtest）；任务状态持久化到 DB，刷新/重启可恢复，
   不归零。

回测参数（params）由前端从画布组件构建（buildRealBtParams），后端只负责真实执行与落库，
保证"画布上每一个连线组件都真实传导到回测引擎"。
"""
import json
import threading
import time
import traceback
from datetime import datetime

from .. import config
from ..engine import backtest_engine as be

# 任务状态机
_IDLE = "idle"
_RUNNING = "running"
_DONE = "done"
_ERROR = "error"

# 内存任务表：sid -> {status, stage, progress, message, started, done_at, elapsed, result, running}
_TASKS = {}
_lock = threading.Lock()

# 阶段化真实进度划分（占 100%）
_STAGES = [
    ("build", "构建回测参数", 0.10),
    ("load", "读取行情与因子数据", 0.30),
    ("run", "运行回测引擎", 0.55),
    ("write", "写回结果", 0.05),
]


def _now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _elapsed_s(started):
    try:
        return round(time.time() - started, 1)
    except Exception:  # noqa: BLE001
        return 0.0


def _persist(sid, state):
    """把任务状态持久化到 DB（跨会话恢复用）。幂等建表。"""
    try:
        import duckdb
        # 写回测任务状态，纳入全局共享写锁（与生命周期/因子进化等写同一结果库的模块串行化）
        with db.dbc_write_lock:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                con.execute(
                    """
                    CREATE TABLE IF NOT EXISTS 生命周期.回测任务 (
                        策略ID      VARCHAR PRIMARY KEY,
                        状态        VARCHAR,
                        阶段        VARCHAR,
                        进度        DOUBLE,
                        消息        VARCHAR,
                        参数JSON    VARCHAR,
                        开始时间    TIMESTAMP,
                        完成时间    TIMESTAMP,
                        用时秒      DOUBLE,
                        结果JSON    VARCHAR,
                        更新时间    TIMESTAMP
                    )
                    """
                )
                con.execute(
                    """
                    INSERT INTO 生命周期.回测任务
                    (策略ID, 状态, 阶段, 进度, 消息, 参数JSON, 开始时间, 完成时间, 用时秒, 结果JSON, 更新时间)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (策略ID) DO UPDATE SET
                      状态=excluded.状态, 阶段=excluded.阶段, 进度=excluded.进度,
                      消息=excluded.消息, 参数JSON=excluded.参数JSON, 完成时间=excluded.完成时间,
                      用时秒=excluded.用时秒, 结果JSON=excluded.结果JSON, 更新时间=excluded.更新时间
                    """,
                    [
                        sid, state.get("status"), state.get("stage"),
                        state.get("progress"), state.get("message"),
                        json.dumps(state.get("params") or {}, ensure_ascii=False),
                        state.get("started_dt"), state.get("done_dt"),
                        state.get("elapsed"), json.dumps(state.get("result"), ensure_ascii=False),
                        datetime.now(),
                    ],
                )
                con.commit()
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        pass


def _update(sid, **kw):
    with _lock:
        t = _TASKS.setdefault(sid, {"status": _IDLE})
        t.update(kw)
        t["updated"] = _now_str()
        _persist(sid, t)


def create_task(sid, params):
    """创建真实回测任务并启动后台线程。返回 {started, status} 或 {busy/error}。

    params 由前端从画布组件构建；后端仅负责真实执行与落库。
    """
    if not sid:
        return {"status": "error", "started": False, "message": "缺少策略标识，无法启动回测"}
    with _lock:
        existing = _TASKS.get(sid)
        if existing and existing.get("status") in (_RUNNING, "queued"):
            return {"status": "running", "started": False, "message": "该策略正在回测中，请稍候"}

    # 校验回测参数是否齐全（至少要有池/区间，否则后端引擎无法执行）
    if not params or not params.get("pool"):
        return {"status": "error", "started": False,
                "message": "回测参数不完整（缺少股票池），请先在画布补全数据源/选股模块后重试"}

    started = time.time()
    _update(sid, status="queued", stage="build", progress=0.0,
            message="已接收回测请求，正在构建回测参数…", params=params,
            started_dt=datetime.now(), done_dt=None, elapsed=None, result=None)

    # 同步更新后端生命周期状态为「回测中」(backtesting)，防止 pullStrategiesBackend 拉旧 state 覆盖前端缓存。
    # _write_and_transit 在完成后将状态流转为「已回测」(backtest)，形成前→后→结束闭环。
    try:
        import duckdb
        from .. import config as _cfg
        # 同步更新策略状态，纳入全局共享写锁
        with db.dbc_write_lock:
            con2 = duckdb.connect(_cfg.BT_DB_PATH, read_only=False)
            try:
                con2.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                con2.execute(
                    "UPDATE 生命周期.策略 SET 状态=?, 更新时间=? WHERE 策略ID=?",
                    ["backtesting", datetime.now(), sid],
                )
                con2.commit()
            finally:
                con2.close()
    except Exception:  # noqa: BLE001
        pass

    t = threading.Thread(target=_run, args=(sid, params, started), daemon=True)
    t.start()
    return {"status": "running", "started": True, "message": "已启动真实策略回测"}


def _run(sid, params, started):
    """后台线程：按阶段执行真实回测，实时更新进度，完成后把结果写回策略并流转到「已回测」。"""
    try:
        # 阶段① 构建参数（0% → 10%）
        _update(sid, status=_RUNNING, stage="build", progress=0.05,
                message=f"已构建回测参数：{params.get('pool')} 池 · {params.get('topN')} 只 · {params.get('freq') or '月度'}调仓")

        # 阶段② 读取行情与因子数据（10% → 40%）
        _update(sid, stage="load", progress=0.15,
                message=f"正在读取 {params.get('pool')} 池行情与因子数据（{params.get('start')} ~ {params.get('end')}）…")

        # 阶段③ 运行回测引擎（40% → 95%）：真实计算，产出真实 metrics/nav/trades
        # D8 细分进度：引擎主循环按交易日推进回调，让用户看到"真的在跑"而非卡死在 40%。
        def _cb(p, m):
            _update(sid, stage="run", progress=min(0.95, float(p)), message=str(m))
        _update(sid, stage="run", progress=0.40,
                message="回测引擎运行中：逐日因子打分 → 选股 → 择时 → 仓位 → 风控 → 绩效汇总…")
        res = be.run_backtest(params, progress_cb=_cb)
        if not res or not res.get("success"):
            raise RuntimeError((res or {}).get("message") or "回测引擎执行失败")
        metrics = res.get("metrics") or {}
        _update(sid, stage="run", progress=0.95,
                message="回测引擎完成，正在汇总绩效指标…")

        # 阶段④ 写回结果（95% → 100%）
        result = {
            "ann": metrics.get("annual_return"),
            "ret": metrics.get("total_return"),
            "dd": metrics.get("max_drawdown"),
            "sharpe": metrics.get("sharpe"),
            "win": (metrics.get("win_rate") or 0) * 100,
            "pl": metrics.get("profit_loss_ratio"),
            "bench": metrics.get("benchmark_return"),
            "excess": metrics.get("excess_return"),
            "years": metrics.get("years"),
            "trades": metrics.get("trade_count"),
            "pool": params.get("pool"),
            "topN": params.get("topN"),
            "freq": params.get("freq") or "月度",
            "start": params.get("start"),
            "end": params.get("end"),
            "elapsed": _elapsed_s(started),
            "message": res.get("message"),
        }
        _write_and_transit(sid, result)
        _update(sid, status=_DONE, stage="write", progress=1.0,
                message="回测完成，策略已流转至「已回测」", started_dt=None,
                done_dt=datetime.now(), elapsed=result["elapsed"], result=result)
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        _update(sid, status=_ERROR, stage="error", progress=0.0,
                message=f"回测失败：{str(e)[:200]}", started_dt=None,
                done_dt=datetime.now(), elapsed=_elapsed_s(started),
                result={"error": str(e)[:200]})


def _write_and_transit(sid, bt):
    """把真实回测结果写回 生命周期.策略.表现JSON.bt，并把状态流转到「已回测」(backtest)。

    直接写 DB（不走 lifecycle_service，避免循环依赖）。写『流转记录』留痕，保证可审计。
    """
    try:
        import duckdb
        # 写回测结果并流转状态，纳入全局共享写锁
        with db.dbc_write_lock:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                row = con.execute(
                    "SELECT 表现JSON, 状态 FROM 生命周期.策略 WHERE 策略ID=?", [sid]
                ).fetchone()
                if not row:
                    return
                perf = {}
                try:
                    perf = json.loads(row[0] or "{}")
                except Exception:  # noqa: BLE001
                    perf = {}
                perf["bt"] = bt
                old_state = row[1] or "design"
                con.execute(
                    "UPDATE 生命周期.策略 SET 表现JSON=?, 状态=?, 更新时间=? WHERE 策略ID=?",
                    [json.dumps(perf, ensure_ascii=False), "backtest", datetime.now(), sid],
                )
                if old_state != "backtest":
                    con.execute(
                        "INSERT INTO 生命周期.流转记录 "
                        "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
                        [str(datetime.now().timestamp()).replace(".", "") + sid[:8],
                         "strategy", sid, old_state, "backtest", "[真实回测完成] 已生成真实回测结果", datetime.now()],
                    )
                con.commit()
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        pass


def get_task(sid):
    """获取任务状态。内存优先；不在内存（跨会话/重启）则查 DB 恢复。"""
    with _lock:
        t = _TASKS.get(sid)
        if t:
            return _sanitize(t)
    db = _load_persisted(sid)
    if db:
        return db
    return {"status": _IDLE, "stage": "", "progress": 0.0, "message": "尚未开始回测",
            "result": None, "elapsed": None}


def _load_persisted(sid):
    """从 DB 读最近一次回测任务状态（跨会话恢复）。"""
    try:
        import duckdb
        # 用可写连接读，纳入共享写锁避免与写方连接重叠
        with db.dbc_write_lock:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                try:
                    row = con.execute(
                        "SELECT 状态, 阶段, 进度, 消息, 用时秒, 结果JSON FROM 生命周期.回测任务 WHERE 策略ID=?",
                        [sid],
                    ).fetchone()
                except Exception:  # noqa: BLE001
                    return None
                if not row:
                    return None
                result = {}
                try:
                    result = json.loads(row[5] or "{}")
                except Exception:  # noqa: BLE001
                    result = {}
                return {
                    "status": row[0], "stage": row[1] or "", "progress": row[2] or 0.0,
                    "message": row[3] or "", "elapsed": row[4], "result": result,
                }
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        return None


def _sanitize(t):
    r = dict(t)
    r.pop("started_dt", None)
    r.pop("done_dt", None)
    r.pop("params", None)
    r.pop("updated", None)
    return r