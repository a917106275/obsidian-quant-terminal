"""数据审计日志运行器（IT-190 挂账落地）

背景：`元数据.审计规则` 中 AUDIT-001~008 审计规则框架已建（2026-06-19），但一直无运行器
执行这些规则并把结果写入 `元数据.审计日志`，导致审计日志表长期为空（IT-190 挂账）。

本模块职责：
  1. 只读读取 `元数据.审计规则` 中「是否启用」的规则；
  2. 逐条执行其「检查SQL」（重锚定后均返回单值违例计数）；
  3. 按 {@link _evaluate} 判定通过/不通过，映射 严重度 × 阈值 → 错误数/警告数；
  4. 将每条结果 append 写入 `元数据.审计日志`（追加、不删历史，日志ID含时间戳保唯一）。

设计约束（对齐项目铁律）：
  - 规则表是唯一权威：运行器只读不写规则，规则SQL的修订由一次性迁移脚本完成；
  - 主库写入纳入全局 dbc_write_lock，短时可写连接写完即关，不常驻持锁（不阻碍外部写库进程）；
  - 单条规则执行失败不阻断整批，记为该规则「执行失败」如实写入，绝不跳过；
  - 启动自动跑 + 可按需触发，全程零人工。
"""
import json
import logging
import threading
from datetime import datetime

import duckdb

from .. import config, db

_log = logging.getLogger("quant-audit")

# 规则 → 关联数据目录表（供 元数据.审计日志.目录ID 记录审计针对的数据对象）
_TARGET_MAP = {
    "AUDIT-001": "全库·information_schema.columns",
    "AUDIT-002": "行情.日K线不复权",
    "AUDIT-003": "行情.日K线不复权",
    "AUDIT-004": "行情.日K线不复权",
    "AUDIT-005": "行情.日K线不复权",
    "AUDIT-006": "行情.日K线不复权",
    "AUDIT-007": "行情.复权因子_ASOF",
    "AUDIT-008": "行情.日K线不复权",
}


def _query_violations(sql):
    """以只读连接执行检查SQL，返回单值违例数；SQL缺括号/列不存在等异常向上抛。
    约束：重锚定后的规则SQL均须返回单行单列（COUNT/聚合），杜绝返回明细导致物化大表。"""
    con = db.get_conn()
    try:
        cur = con.execute(sql)
        row = cur.fetchone()
        if row is None:
            return 0
        return int(row[0] or 0)
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass


def _evaluate(severity, threshold, violations):
    """按 严重度×阈值 判定。

    阈值语义：违例数 <= 阈值 记为「通过」；> 阈值 记为「不通过」。
    不通过时：致命/严重 → 记入错误数；警告/信息 → 记入警告数。（信息级仅计数不阻断）
    """
    thr = int(threshold) if threshold not in (None, "") else 0
    passed = violations <= thr
    errors = warnings = 0
    if not passed:
        if severity in ("致命", "严重", "错误"):
            errors = violations
        else:  # 警告/信息
            warnings = violations
    return passed, thr, errors, warnings


def _build_detail(rule, violations, passed, thr, exc=None):
    detail = {
        "审计维度": rule.get("审计维度"),
        "规则名称": rule.get("规则名称"),
        "严重度": rule.get("严重度"),
        "阈值": thr,
        "违例数": violations,
        "判定": ("通过" if passed else "不通过"),
        "检查SQL": rule.get("检查SQL"),
        "说明": rule.get("描述"),
        "运行时间": datetime.now().isoformat(timespec="seconds"),
    }
    if exc is not None:
        detail["判定"] = "执行失败"
        detail["错误"] = f"{type(exc).__name__}: {exc}"
    return detail


def run_audit():
    """执行一次全量审计并写日志，返回批次汇总（幂等、可重复调用）。"""
    # ① 只读读取启用规则
    rules = []
    con = db.get_conn()
    try:
        rows = con.execute(
            "SELECT 规则ID, 审计维度, 规则名称, 描述, 严重度, 检查SQL, 是否启用, 阈值 "
            "FROM 元数据.审计规则 WHERE 是否启用 ORDER BY 规则ID"
        ).fetchall()
        cols = [d[0] for d in con.description]
        rules = [dict(zip(cols, r)) for r in rows]
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass

    ts = datetime.now()
    stamp = ts.strftime("%Y%m%d%H%M%S%f")
    records = []
    summary = {"批次时间": ts.isoformat(timespec="seconds"),
               "规则总数": len(rules), "通过": 0, "不通过": 0, "执行失败": 0,
               "错误总合": 0, "警告总合": 0}

    for r in rules:
        rid = r["规则ID"]
        sql = r.get("检查SQL")
        severity = r.get("严重度") or "警告"
        violations, passed, exc = 0, False, None
        try:
            violations = _query_violations(sql)
            passed, thr, errors, warnings = _evaluate(severity, r.get("阈值"), violations)
        except Exception as e:  # noqa: BLE001 单条失败不阻断
            passed, thr, errors, warnings = False, 0, 1, 0
            exc = e
            summary["执行失败"] += 1
        records.append((
            f"{rid}_{stamp}",            # 日志ID（唯一主键）
            rid,
            _TARGET_MAP.get(rid, ""),
            ts,
            passed,
            json.dumps(_build_detail(r, violations, passed, thr, exc), ensure_ascii=False),
            errors,
            warnings,
        ))
        if exc is None:
            summary["通过" if passed else "不通过"] += 1
        summary["错误总合"] += errors
        summary["警告总合"] += warnings

    # ② 写日志：全局写锁 + 短时可写连接，写完即关
    try:
        with db.dbc_write_lock:
            wc = duckdb.connect(config.DB_PATH, read_only=False)
            try:
                wc.executemany(
                    "INSERT INTO 元数据.审计日志 "
                    "(日志ID, 规则ID, 目录ID, 运行时间, 通过, 详情, 错误数, 警告数) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT (日志ID) DO NOTHING",
                    records,
                )
                wc.commit()
                summary["已写入日志数"] = len(records)
            finally:
                try:
                    wc.close()
                except Exception:  # noqa: BLE001
                    pass
    except Exception as e:  # noqa: BLE001 写失败不阻断返回本次结果
        _log.warning("审计日志写入失败：%s", e)
        summary["已写入日志数"] = 0
        summary["写入错误"] = f"{type(e).__name__}: {e}"
    return summary


def last_logs(limit=50):
    """只读查询最近审计日志。"""
    con = db.get_conn()
    try:
        return con.execute(
            "SELECT 日志ID, 规则ID, 目录ID, 运行时间, 通过, 错误数, 警告数, 详情 "
            "FROM 元数据.审计日志 ORDER BY 运行时间 DESC, 规则ID LIMIT ?",
            [limit],
        ).df().to_dict(orient="records")
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass


def list_rules():
    """只读查询全部审计规则（含停用）。"""
    con = db.get_conn()
    try:
        return con.execute(
            "SELECT 规则ID, 审计维度, 规则名称, 描述, 严重度, 是否启用, 阈值, 检查SQL "
            "FROM 元数据.审计规则 ORDER BY 规则ID"
        ).df().to_dict(orient="records")
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass


def bootstrap():
    """后端启动首轮审计：后台线程异步执行，不阻塞启动，失败仅告警。"""
    def _once():
        try:
            s = run_audit()
            _log.info("启动首轮数据审计完成：通过%d/不通过%d/失败%d（写入%d）",
                      s.get("通过", 0), s.get("不通过", 0),
                      s.get("执行失败", 0), s.get("已写入日志数", 0))
        except Exception:  # noqa: BLE001
            _log.exception("启动首轮数据审计跳过（表缺失或锁占用，不阻断启动）")
    t = threading.Thread(target=_once, name="first-audit", daemon=True)
    t.start()