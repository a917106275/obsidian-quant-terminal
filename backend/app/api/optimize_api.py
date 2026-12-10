"""遗传寻优 API 路由
提供寻优任务的启动、进度轮询、最优结果、放弃、历史查询接口。
供前端「遗传寻优面板」三步流程（配置 → 运行进化 → 最优结果）调用。
"""
from fastapi import APIRouter, Body, HTTPException

from .. import config, db
from ..engine import optimize_engine as oe

router = APIRouter(prefix="/api/optimize", tags=["寻优"])


@router.post("/run")
def run(preset: dict = Body(...)):
    """启动一次遗传寻优。preset 需对齐前端面板语义：
    {
      goal: "综合最优",            # 综合最优 / 收益优先 / 稳定优先
      obj: {param: bool, factor: bool},   # 寻优对象
      algo: {popSize, maxGen, crossRate, mutateRate},  # 算法参数
      paramSpace: {topN[], stopLoss[], takeProfit[]},  # 参数空间
      factorPool: ["动量","价值",...],     # 因子候选池
      baseParams: {pool, start, end, fact_cfg, ...},   # 基础回测参数
      split: {train, valid, test, oos}    # 四段区间（可选）
    }
    """
    return oe.start(preset)


@router.get("/progress")
def progress():
    """查询当前寻优任务进度（供前端轮询曲线/日志）。"""
    return oe.progress()


@router.get("/best")
def best():
    """取当前任务最优结果（仅 done 时有效）。"""
    return oe.best()


@router.post("/stop")
def stop():
    """放弃当前运行的寻优任务。"""
    return oe.stop()


@router.post("/pause")
def pause():
    """暂停当前运行的寻优任务（暂停中可继续或放弃）。"""
    return oe.pause()


@router.post("/resume")
def resume():
    """恢复已暂停的寻优任务。"""
    return oe.resume()


@router.get("/history")
def history(limit: int = 20):
    """查询寻优历史记录（从 bt_results.duckdb 的 寻优历史 表）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = None
        try:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            rows = con.execute(
                """
                SELECT task_id, 运行时间, 目标, 参数寻优, 因子寻优, 种群大小, 最大代数,
                       最优适应度, 状态
                FROM 寻优历史
                ORDER BY 运行时间 DESC
                LIMIT ?
                """,
                [int(limit)],
            ).fetchall()
            cols = [d[0] for d in con.description]
            return {"success": True, "items": [dict(zip(cols, r)) for r in rows]}
        except Exception as e:  # noqa: BLE001
            # 表不存在或库不存在视为无历史，不报错
            return {"success": True, "items": [], "notice": str(e)[:200]}
        finally:
            if con:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass


@router.get("/history/{task_id}")
def history_detail(task_id: str):
    """查询单个寻优历史详情（含四段结果与完整预设）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = None
        try:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            row = con.execute(
                """
                SELECT task_id, 运行时间, 目标, 参数寻优, 因子寻优, 种群大小, 最大代数,
                       最优适应度, 状态, 最优参数JSON, 四段结果JSON, 完整预设JSON
                FROM 寻优历史
                WHERE task_id = ?
                """,
                [task_id],
            ).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="寻优记录不存在")
            cols = [d[0] for d in con.description]
            rec = dict(zip(cols, row))
            import json
            for k in ("最优参数JSON", "四段结果JSON", "完整预设JSON"):
                if rec.get(k):
                    try:
                        rec[k] = json.loads(rec[k])
                    except Exception:  # noqa: BLE001
                        pass
            return {"success": True, "record": rec}
        except HTTPException:
            raise
        except Exception as e:  # noqa: BLE001
            raise HTTPException(status_code=500, detail=str(e)[:300])
        finally:
            if con:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass