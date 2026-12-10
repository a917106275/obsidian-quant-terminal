"""闸门结果持久化 · gate_config / gate_result / gate_check 三表 + 幂等 + 留痕

建表在 bt_results.duckdb（可写结果库），独立于行情库。
每张表用 IF NOT EXISTS 幂等建表，支持重复运行不双写。
"""
import json
import uuid
from datetime import datetime

from .. import db


def _now():
    return datetime.now()


def _ensure_tables(con):
    """幂等建表（三张：gate_config / gate_result / gate_check）。"""
    con.execute("CREATE SCHEMA IF NOT EXISTS 闸门")

    # 1) gate_config：阀门配置（默认 + 用户覆盖）
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 闸门.gate_config (
            id          VARCHAR PRIMARY KEY,
            target_type VARCHAR,        -- module / strategy
            target_id   VARCHAR,        -- 模块号 或 策略id
            gate_id     VARCHAR,        -- data_qc / backtest_comply / overfit / m01..m12 / strategy_total
            enabled     BOOLEAN DEFAULT TRUE,
            checks      VARCHAR,        -- JSON 检查项数组（含阈值）
            updated_at  TIMESTAMP,
            created_at  TIMESTAMP
        )
        """
    )

    # 2) gate_result：每次闸门运行结果
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 闸门.gate_result (
            result_id    VARCHAR PRIMARY KEY,
            target_type  VARCHAR,
            target_id    VARCHAR,
            gate_id      VARCHAR,
            verdict      VARCHAR,       -- pass / warn / fail
            summary      VARCHAR,       -- 白话结论（"差在哪"）
            report_ref   VARCHAR,       -- 引用回测/评估报告 id
            trigger_by   VARCHAR,       -- manual / lifecycle / scheduled
            run_key      VARCHAR,       -- (target_id, gate_id, 输入快照hash) 去重
            checks_snapshot VARCHAR,    -- 输入快照 JSON
            created_at   TIMESTAMP
        )
        """
    )

    # 3) gate_check：逐项明细
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 闸门.gate_check (
            result_id   VARCHAR,
            check_id    VARCHAR,
            passed      BOOLEAN,
            message     VARCHAR,
            severity    VARCHAR,        -- warn / error
            checker_ver VARCHAR,        -- checker 版本
            PRIMARY KEY (result_id, check_id)
        )
        """
    )

    con.commit()


def _conn():
    con = db.bt_conn()
    _ensure_tables(con)
    return con


# ==================== gate_config CRUD ====================

def save_config(target_type, target_id, gate_id, checks, enabled=True):
    """保存/更新某对象的阀门配置。幂等 upsert。"""
    # 写闸门配置，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
    with db.dbc_write_lock:
        con = _conn()
        try:
            cid = f"{target_type}:{target_id}:{gate_id}"
            nowt = _now()
            con.execute(
                """
                INSERT INTO 闸门.gate_config (id, target_type, target_id, gate_id, enabled, checks, updated_at, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE SET
                    enabled=excluded.enabled, checks=excluded.checks, updated_at=excluded.updated_at
                """,
                [cid, target_type, target_id, gate_id, enabled,
                 json.dumps(checks, ensure_ascii=False), nowt, nowt],
            )
            con.commit()
            return {"success": True, "id": cid}
        except Exception as e:
            return {"success": False, "detail": str(e)[:300]}
        finally:
            con.close()


def get_config(target_type, target_id, gate_id=None):
    """查询某对象的阀门配置。gate_id=None 返回全部。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            sql = "SELECT * FROM 闸门.gate_config WHERE target_type=? AND target_id=?"
            params = [target_type, target_id]
            if gate_id:
                sql += " AND gate_id=?"
                params.append(gate_id)
            rows = con.execute(sql, params).fetchall()
            cols = [d[0] for d in con.description]
            return [dict(zip(cols, r)) for r in rows]
        except Exception as e:
            return {"error": str(e)[:300]}
        finally:
            con.close()


def list_gate_ids():
    """返回所有已注册的 gate_id 列表（去重）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            rows = con.execute("SELECT DISTINCT gate_id FROM 闸门.gate_config WHERE enabled=TRUE").fetchall()
            return [r[0] for r in rows]
        except Exception as e:
            return []
        finally:
            con.close()


# ==================== gate_result / gate_check 写入 ====================

def save_result(target_type, target_id, gate_id, verdict, summary,
                checks, report_ref="", trigger_by="manual", run_key="",
                checks_snapshot=None):
    """保存一次闸门运行结果 + 逐项明细。幂等：同 run_key 不双写。"""
    # 写闸门结果，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
    with db.dbc_write_lock:
        con = _conn()
        try:
            # 检查幂等
            if run_key:
                existing = con.execute(
                    "SELECT result_id FROM 闸门.gate_result WHERE run_key=?", [run_key]
                ).fetchone()
                if existing:
                    return {"success": True, "result_id": existing[0], "idempotent": True}

            result_id = str(uuid.uuid4())
            nowt = _now()
            con.execute(
                """
                INSERT INTO 闸门.gate_result (result_id, target_type, target_id, gate_id, verdict, summary,
                    report_ref, trigger_by, run_key, checks_snapshot, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [result_id, target_type, target_id, gate_id, verdict, summary,
                 report_ref, trigger_by, run_key,
                 json.dumps(checks_snapshot or {}, ensure_ascii=False), nowt],
            )

            # 逐项明细
            for c in (checks or []):
                con.execute(
                    """
                    INSERT INTO 闸门.gate_check (result_id, check_id, passed, message, severity, checker_ver)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    [result_id, c.get("check_id"), c.get("passed", False),
                     c.get("message", ""), c.get("severity", "error"),
                     c.get("checker_ver", "1.0")],
                )

            con.commit()
            return {"success": True, "result_id": result_id}
        except Exception as e:
            return {"success": False, "detail": str(e)[:300]}
        finally:
            con.close()


# ==================== 查询 ====================

def get_result(result_id):
    """查单次闸门结果 + 逐项明细。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            row = con.execute("SELECT * FROM 闸门.gate_result WHERE result_id=?", [result_id]).fetchone()
            if not row:
                return None
            cols = [d[0] for d in con.description]
            r = dict(zip(cols, row))
            checks = con.execute(
                "SELECT * FROM 闸门.gate_check WHERE result_id=?", [result_id]
            ).fetchall()
            ccols = [d[0] for d in con.description]
            r["checks"] = [dict(zip(ccols, c)) for c in checks]
            return r
        except Exception as e:
            return {"error": str(e)[:300]}
        finally:
            con.close()


def get_history(target_type, target_id, gate_id="", limit=50):
    """查历史闸门验证台账。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            sql = "SELECT * FROM 闸门.gate_result WHERE target_type=? AND target_id=?"
            params = [target_type, target_id]
            if gate_id:
                sql += " AND gate_id=?"
                params.append(gate_id)
            sql += " ORDER BY created_at DESC LIMIT ?"
            params.append(int(limit))
            rows = con.execute(sql, params).fetchall()
            if not rows:
                return []
            cols = [d[0] for d in con.description]
            return [dict(zip(cols, r)) for r in rows]
        except Exception as e:
            return {"error": str(e)[:300]}
        finally:
            con.close()


def get_latest(target_type, target_id):
    """查最新红线状态（红黄绿）。返回 {gate_id: {verdict, summary}}。

    闸门集合来源（并集）：
      1) gate_config 中已启用配置的 gate_id（模块/策略可预置）
      2) 已产生运行结果的 gate_id（gate_result 中 distinct）
    对策略尤其重要：策略默认不预置 config，靠门后又回填，因此必须并上
    gate_result 里真正跑过的闸门，否则前端会一直显示"未验证"。
    """
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            # 1) 已配置启用的闸门
            cfg_rows = con.execute(
                """
                SELECT DISTINCT gate_id FROM 闸门.gate_config
                WHERE target_type=? AND target_id=? AND enabled=TRUE
            """,
            [target_type, target_id],
        ).fetchall()
            # 2) 已产生运行结果的闸门（并集）
            run_rows = con.execute(
                """
                SELECT DISTINCT gate_id FROM 闸门.gate_result
                WHERE target_type=? AND target_id=?
                """,
                [target_type, target_id],
            ).fetchall()
            gate_ids = sorted({r[0] for r in cfg_rows} | {r[0] for r in run_rows})
            out = {}
            for gid in gate_ids:
                row = con.execute(
                    """
                    SELECT verdict, summary FROM 闸门.gate_result
                    WHERE target_type=? AND target_id=? AND gate_id=?
                    ORDER BY created_at DESC LIMIT 1
                    """,
                    [target_type, target_id, gid],
                ).fetchone()
                if row:
                    out[gid] = {"verdict": row[0], "summary": row[1]}
            return out
        except Exception as e:
            return {"error": str(e)[:300]}
        finally:
            con.close()