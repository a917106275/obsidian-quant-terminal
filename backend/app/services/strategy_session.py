"""策略运行会话持久化（IT-147）
记录「某一次策略回测的运行上下文」：策略ID ↔ 运行ID(run_id) ↔ 运行时间 ↔ 回测类型 ↔ 摘要 ↔ 日志快照。

用途：用户保存策略后重进画布，前端按 策略ID 回源最近一次会话——
  · 还原上次运行的日志（解决「重进策略日志不见」）；
  · 按 run_id 从 `回测历史` 回补完整报告，点亮「回测结果」按钮；
  · 展示最近一次回撤摘要卡（解决「画布页看不了本策略上次回撤记录」）。

表结构：`生命周期.策略运行会话`
  - 运行ID VARCHAR 主键（= 回测 run_id，全局唯一，一行为一次运行）
  - 策略ID VARCHAR（= 画布策略持久化 id，_curStrategyId）
  - 摘要JSON / 日志JSON 仅存快照，不重复存完整报告（完整报告按 run_id 从 `回测历史` 回源，避免重复占盘）
"""
import json
from datetime import datetime

from .. import db


def _ensure_tables(con):
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 生命周期.策略运行会话 (
            运行ID       VARCHAR PRIMARY KEY,
            策略ID       VARCHAR,
            策略名称     VARCHAR,
            运行时间     TIMESTAMP,
            回测类型     VARCHAR,
            摘要JSON     VARCHAR,
            日志JSON     VARCHAR,
            审计JSON     VARCHAR
        )
        """
    )
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_strat_session ON "
        " 生命周期.策略运行会话 (策略ID, 运行时间 DESC)"
    )


def _conn():
    con = db.bt_conn()
    _ensure_tables(con)
    return con


def _norm_finite(v):
    """归一化数值：None/NaN/Inf 统一转 None，避免 FastAPI JSON 序列化失败。"""
    if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
        return None
    return v


def save_session(payload):
    """写入/覆盖一次策略运行会话。

    payload: run_id, strategy_id, strategy_name, type, summary, logs。
    以 run_id 为主键 UPSERT（同一运行重复落库幂等不报错）。
    """
    run_id = (payload.get("run_id") or "").strip()
    if not run_id:
        return {"success": False, "error": "缺少 run_id"}
    strategy_id = (payload.get("strategy_id") or "").strip()
    if not strategy_id:
        return {"success": False, "error": "缺少 strategy_id"}
    summary = _norm_finite(payload.get("summary") or {})
    logs = payload.get("logs") or []
    with db.dbc_write_lock:
        con = _conn()
        try:
            con.execute(
                """
                INSERT INTO 生命周期.策略运行会话
                (运行ID, 策略ID, 策略名称, 运行时间, 回测类型, 摘要JSON, 日志JSON, 审计JSON)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (运行ID) DO UPDATE SET
                  策略ID=excluded.策略ID,
                  策略名称=excluded.策略名称,
                  运行时间=excluded.运行时间,
                  回测类型=excluded.回测类型,
                  摘要JSON=excluded.摘要JSON,
                  日志JSON=excluded.日志JSON,
                  审计JSON=excluded.审计JSON
                """,
                [
                    run_id,
                    strategy_id,
                    (payload.get("strategy_name") or "未命名策略"),
                    datetime.now(),
                    (payload.get("type") or "").strip(),
                    json.dumps(summary, ensure_ascii=False),
                    json.dumps(logs, ensure_ascii=False),
                    json.dumps({"source": "quant-backend", "ts": datetime.now().isoformat()},
                               ensure_ascii=False),
                ],
            )
            con.commit()
            return {"success": True, "run_id": run_id, "strategy_id": strategy_id}
        finally:
            con.close()


def list_sessions(strategy_id, limit=10):
    """查某策略最近的运行会话（最新在前）。

    每条只返回摘要 + 日志 + run_id（不含完整报告；完整报告由前端按 run_id 从 `回测历史` 回源）。
    未落表/无记录时返回空列表，绝不抛异常。
    """
    with db.dbc_write_lock:
        con = _conn()
        try:
            rows = con.execute(
                """
                SELECT 运行ID, 策略ID, 策略名称, 运行时间, 回测类型, 摘要JSON, 日志JSON, 审计JSON
                FROM 生命周期.策略运行会话
                WHERE 策略ID = ?
                ORDER BY 运行时间 DESC
                LIMIT ?
                """,
                [strategy_id, int(limit)],
            ).fetchall()
            cols = [d[0] for d in con.description]
            out = []
            for r in rows:
                rec = dict(zip(cols, r))
                try:
                    rec["摘要JSON"] = _norm_finite(json.loads(rec.get("摘要JSON") or "{}"))
                except Exception:  # noqa: BLE001
                    rec["摘要JSON"] = {}
                try:
                    rec["日志JSON"] = json.loads(rec.get("日志JSON") or "[]")
                except Exception:  # noqa: BLE001
                    rec["日志JSON"] = []
                out.append(rec)
            return {"count": len(out), "records": out}
        except Exception as e:  # noqa: BLE001
            return {"count": 0, "records": [], "error": str(e)}
        finally:
            con.close()