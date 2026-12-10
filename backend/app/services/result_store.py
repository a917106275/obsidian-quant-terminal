"""回测结果落库与历史查询
把前端「回测与绩效」报告的完整快照（含四段分段指标、真实净值曲线、交易明细、结论）
落库到独立可写的结果库（bt_results.duckdb），支持按 run_id 保存、列表、详情查询。

表结构：
  - 回测历史（run_id 为主键，一策略运行一条）
"""
import json
import uuid
from datetime import datetime

from .. import config, db


def _ensure_tables(con):
    """确保结果表存在（幂等）。"""
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 回测历史 (
            run_id        VARCHAR PRIMARY KEY,
            策略名称       VARCHAR,
            运行时间       TIMESTAMP,
            股票池         VARCHAR,
            因子类型       VARCHAR,
            阶段数         INTEGER,
            年化收益率     DOUBLE,
            最大回撤       DOUBLE,
            夏普比率       DOUBLE,
            胜率           DOUBLE,
            交易次数       INTEGER,
            参数JSON       VARCHAR,
            报告JSON       VARCHAR,
            审计JSON       VARCHAR,
            协议均值       DOUBLE,
            口径           VARCHAR,
            未达标段       VARCHAR
        )
        """
    )


def _conn():
    con = db.bt_conn()
    _ensure_tables(con)
    return con


def new_run_id(prefix="R"):
    """生成一个回测批次 ID，如 R20260810_143015_ab12。"""
    return (
        prefix
        + datetime.now().strftime("%Y%m%d_%H%M%S_")
        + uuid.uuid4().hex[:4]
    )


def _full_chain(report):
    """从 report.series（已按时间合并的完整净值曲线）算诚实的全链复利年化与最大回撤。

    用途：回测历史列表的『年化收益率』必须是可落袋的真实复利口径（series.strat 从首日到末日
    逐段等比衔接为一条净值曲线），绝不能用『多段年化均值』冒充整体收益（那是造假口径，曾产出一个
    虚高的 310%，不可作为策略年化展示）。series.dd 已是全链逐日回撤，取最小值即全链最大回撤。
    返回 (yearly_ann_pct, mdd_pct)；无法计算时返回 None。
    """
    try:
        series = report.get("series") or {}
        dates = series.get("dates") or []
        strat = series.get("strat") or []
        dd = series.get("dd") or []
        if len(dates) < 2 or not strat or not strat[0] or not strat[-1]:
            return None
        d0 = dates[0].replace("-", "")   # 形如 "26-06" -> "2606"（yymm）或 "2020-01" -> "202001"（yyyymm）
        d1 = dates[-1].replace("-", "")
        from datetime import date as _date

        def _ym(s):
            # 兼容两种年月格式：固定 4 位年(yyyymm) 或 2 位年(yymm，归入 2000 年代)
            if len(s) >= 6:
                return int(s[:4]), int(s[4:6])
            if len(s) == 4:
                return 2000 + int(s[:2]), int(s[2:4])
            return None

        sm = _ym(d0)
        em = _ym(d1)
        if not sm or not em:
            return None
        start = _date(sm[0], sm[1], 1)
        end = _date(em[0], em[1], 1)
        years = max((end - start).days, 1) / 365.0
        growth = float(strat[-1]) / float(strat[0])
        ann = (growth ** (1.0 / years) - 1.0) * 100.0
        mdd = min(dd) if dd else None
        return round(ann, 2), (round(mdd, 2) if mdd is not None else None)
    except Exception:  # noqa: BLE001
        return None


def _summary_from_report(report):
    """从前端报告 JSON 提取列表页所需的汇总指标（诚实口径，禁止均值冒充复利）。

    关键诚实修复（IT-047）：『年化收益率』改为 series 全链真实复利年化；『协议均值』单独列出
    四段年化均值（明确标注为"四段协议年化均值"，非复利）。分段尚未达标（年化为负）时会一并给出，
    供前端标红。禁止再把多段均值当作策略整体年化。
    """
    report = report or {}
    rows = report.get("rows") or []
    n = len(rows)
    if not rows:
        return {"阶段数": 0, "年化收益率": None, "最大回撤": None,
                "夏普比率": None, "胜率": None, "交易次数": 0,
                "协议均值": None, "口径": "无分段", "未达标段": []}
    chain = _full_chain(report)
    seg_mean = round(sum(r.get("ann") or 0 for r in rows) / n, 2)
    ann = (chain[0] if chain else None)
    mdd = (chain[1] if chain else None)
    if mdd is None:
        mdd = min(r.get("dd") or 0 for r in rows)
    return {
        "阶段数": n,
        "年化收益率": ann,                     # 诚实：全链真实复利年化（可为负）
        "最大回撤": mdd,                        # 诚实：全链最大回撤
        "夏普比率": round(sum(r.get("sharpe") or 0 for r in rows) / n, 2),
        "胜率": round(sum(r.get("win") or 0 for r in rows) / n, 1),
        "交易次数": len(report.get("trades") or []),
        "协议均值": seg_mean,                   # 诚实标注：四段协议年化均值（非复利，仅供协议对比）
        "口径": ("series全链复利" if chain else "分段均值(非复利)"),
        "未达标段": [r.get("range") or r.get("name") or str(i)
                   for i, r in enumerate(rows) if (r.get("ann") or 0) < 0],
    }


def save_report(run_id, params, report):
    """保存（或覆盖）一次回测报告。params 为运行入参，report 为前端完整报告。"""
    # 写回测历史，纳入全局共享写锁（与因子进化/配方实证/AGENT 等写同一结果库的模块串行化）
    with db.dbc_write_lock:
        con = _conn()
        try:
            s = _summary_from_report(report)
            pool = (report.get("btparam") or {}).get("benchmark") or params.get("pool") or ""
            factor = params.get("factor_type") or ""
            con.execute(
                """
                INSERT INTO 回测历史
                (run_id, 策略名称, 运行时间, 股票池, 因子类型, 阶段数,
                 年化收益率, 最大回撤, 夏普比率, 胜率, 交易次数,
                 参数JSON, 报告JSON, 审计JSON, 协议均值, 口径, 未达标段)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (run_id) DO UPDATE SET
                  策略名称=excluded.策略名称,
                  运行时间=excluded.运行时间,
                  股票池=excluded.股票池,
                  因子类型=excluded.因子类型,
                  阶段数=excluded.阶段数,
                  年化收益率=excluded.年化收益率,
                  最大回撤=excluded.最大回撤,
                  夏普比率=excluded.夏普比率,
                  胜率=excluded.胜率,
                  交易次数=excluded.交易次数,
                  参数JSON=excluded.参数JSON,
                  报告JSON=excluded.报告JSON,
                  审计JSON=excluded.审计JSON,
                  协议均值=excluded.协议均值,
                  口径=excluded.口径,
                  未达标段=excluded.未达标段
                """,
                [
                    run_id,
                    report.get("name") or "未命名策略",
                    datetime.now(),
                    str(pool or ""),
                    str(factor or ""),
                    s["阶段数"],
                    s["年化收益率"],
                    s["最大回撤"],
                    s["夏普比率"],
                    s["胜率"],
                    s["交易次数"],
                    json.dumps(params, ensure_ascii=False),
                    json.dumps(report, ensure_ascii=False),
                    json.dumps({"source": "quant-backend", "ts": datetime.now().isoformat()},
                               ensure_ascii=False),
                    s["协议均值"],
                    s["口径"],
                    json.dumps(s["未达标段"], ensure_ascii=False),
                ],
            )
            con.commit()
            return {"run_id": run_id}
        finally:
            con.close()


def list_results(limit=50):
    """查询历史回测记录（列表视图，不含完整报告JSON）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            rows = con.execute(
                """
                SELECT run_id, 策略名称, 运行时间, 股票池, 因子类型, 阶段数,
                       年化收益率, 最大回撤, 夏普比率, 胜率, 交易次数,
                       协议均值, 口径, 未达标段
                FROM 回测历史
                ORDER BY 运行时间 DESC
                LIMIT ?
                """,
                [limit],
            ).fetchall()
            cols = [d[0] for d in con.description]
            records = []
            for r in rows:
                rec = dict(zip(cols, r))
                # 归一化数值：None/NaN/Inf 统一转 None，避免 FastAPI JSON 序列化失败
                for k, v in rec.items():
                    if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
                        rec[k] = None
                records.append(rec)
            return {"count": len(records), "records": records}
        except Exception as e:  # noqa: BLE001
            return {"count": 0, "records": [], "error": str(e)}
        finally:
            con.close()


def get_result(run_id):
    """查询单个回测详情（含完整报告JSON，可供前端整页复现）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            row = con.execute(
                "SELECT * FROM 回测历史 WHERE run_id = ?",
                [run_id],
            ).fetchone()
            if row is None:
                return None
            cols = [d[0] for d in con.description]
            rec = dict(zip(cols, row))
            try:
                rec["报告JSON"] = json.loads(rec.get("报告JSON") or "{}")
            except Exception:  # noqa: BLE001
                rec["报告JSON"] = {}
            return rec
        finally:
            con.close()