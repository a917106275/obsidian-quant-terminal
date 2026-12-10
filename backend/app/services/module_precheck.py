"""模块级前置质量（非回测）聚合 · IT-012 四层架构「模块层」自动质量检验

把「组件层」已存在的 7 维健康度（数据连通/源码实现/端口注册/新鲜度/够量/回测区间/干净度）
聚合到「模块层」，让每个模块在「还没跑回测」时也能给出红黄绿质量结论、能规模化进化。

此前模块闸门（m01..m12）全部依赖回测报告指标（IC/IR/覆盖率…），模块没回测时只能
「挂起」无法判定。本服务补齐第一层证据：模块质量 = 其挂载组件的 7 维健康度聚合，
按模块职责配不同权重。回测后再叠加蒙特卡洛/合规闸门。

判定口径（组件体检明细 latest report 为唯一真源，与组件库/检测按钮/审计中心一致）：
  - 单组件单维：err > warn > ok
  - 模块单维：取该模块所有组件该维最差
  - 模块总状态：任一「关键维」err → err；任一关键维 warn 或任意 err → warn；否则 ok
落库：bt_results.duckdb 的「模块管理.前置质量」。
"""
import json
from datetime import datetime

from .. import config, db


def _connect():
    import duckdb
    return duckdb.connect(config.BT_DB_PATH, read_only=False)


def _now():
    return datetime.now()


# ==================== 模块关键维权重（每一模块职责 → 哪些健康维最该被盯紧） ====================
# 关键维(err 即整模块 err)：与用户「给每个模块不同的质量标准」对齐。
# 说明：数据连通=后端连不连得上；源码实现=源码正不正常；端口注册=能不能接线；
#      新鲜度=数据新不新；够量=覆盖够不够；回测区间=能不能拉长回测；干净度=干不干净。
MODULE_KEY_DIMS = {
    "m01_stockpool":        ["back", "volume", "span", "clean"],   # 圈定干净股票：数据源+覆盖为重
    "m02_selection_signal": ["back", "impl"],                       # 高稳信号：源码计算正确性
    "m03_selection_logic":  ["back", "impl"],                       # 真挑名单：源码+连通
    "m04_timing":           ["back", "fresh"],                      # 真躲大跌：连通+新鲜
    "m05_trade_rule":       ["impl", "port"],                       # 贴实盘执行：源码+接线
    "m06_position":         ["back", "impl"],                       # 对齐目标：连通+源码
    "m07_risk_control":     ["back", "fresh"],                      # 压回撤：连通+新鲜
    "m08_preprocess":       ["impl", "clean"],                      # 清洗不引未来：源码+干净
    "m09_turnover_cost":    ["back", "volume"],                     # 成本真实：连通+覆盖
    "m10_attribution":      ["back", "span"],                       # 账目闭环：连通+区间
    "m11_data_governance":  ["back", "clean", "volume", "span"],    # 数据合规：数据源+干净+覆盖(重)
    "m12_multi_strategy":   ["back", "span"],                       # 组合分散：连通+区间
}

# 维度中文名（与组件体检明细表列名一致）
_DIM_CN = {
    "back": "数据连通", "impl": "源码实现", "port": "端口注册",
    "fresh": "新鲜度", "volume": "够量", "span": "回测区间", "clean": "干净度",
}
_DIMS = ["back", "impl", "port", "fresh", "volume", "span", "clean"]

# 状态优先级
_RANK = {"err": 2, "warn": 1, "ok": 0, "na": -1}


def _worst(states):
    states = [s for s in states if s in _RANK]
    if not states:
        return "na"
    return max(states, key=lambda s: _RANK[s])


def _ensure_table(con):
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.前置质量 (
            模块ID     VARCHAR PRIMARY KEY,
            模块号     VARCHAR,
            名称       VARCHAR,
            组件数     INTEGER,
            总状态     VARCHAR,        -- ok/warn/err/na
            关键维JSON VARCHAR,        -- {dim: 聚合状态}
            全维JSON   VARCHAR,        -- {dim: 聚合状态}
            结论       VARCHAR,
            明细JSON   VARCHAR,        -- 逐关键维白话说明
            回测后校验 VARCHAR,        -- 待回测/已叠加
            更新时间   TIMESTAMP
        )
        """
    )


def _module_components(con):
    """模块 → 组件 type 清单（来自模块管理.组件，单一真源）。"""
    try:
        rows = con.execute(
            "SELECT 模块ID, 组件type FROM 模块管理.组件"
        ).fetchall()
        m = {}
        for mid, t in rows:
            m.setdefault(mid, []).append(t)
        return m
    except Exception:  # noqa: BLE001
        return {}


def _latest_comp_health(con):
    """最新一次组件体检报告里，逐组件 7 维健康状态。"""
    try:
        row = con.execute(
            "SELECT report_id FROM 组件体检报告 ORDER BY 体检时间 DESC LIMIT 1"
        ).fetchone()
        if not row:
            return {}
        rid = row[0]
        rows = con.execute(
            "SELECT 组件type, 数据连通, 源码实现, 端口注册, 新鲜度, 够量, 回测区间, 干净度 "
            "FROM 组件体检明细 WHERE report_id=?", [rid]
        ).fetchall()
        out = {}
        for r in rows:
            out[r[0]] = {
                "back": r[1], "impl": r[2], "port": r[3],
                "fresh": r[4], "volume": r[5], "span": r[6], "clean": r[7],
            }
        return out
    except Exception:  # noqa: BLE001
        return {}


def _modules_meta():
    """模块权威主数据（与 module_registry.MODULES 对齐）。"""
    try:
        from . import module_registry as mr
        return {mid: (no, name) for mid, no, name, *_ in mr.MODULES}
    except Exception:  # noqa: BLE001
        return {}


def compute_all():
    """对 12 个模块逐一聚合前置质量，落库并返回全量结果。"""
    # 写模块前置质量，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
    with db.dbc_write_lock:
        con = _connect()
        try:
            con.execute("CREATE SCHEMA IF NOT EXISTS 模块管理")
            _ensure_table(con)
            comp_of = _module_components(con)
            health = _latest_comp_health(con)
            meta = _modules_meta()
            nowt = _now()
            out = []
            for mid in sorted(meta):
                no, name = meta[mid]
                comps = comp_of.get(mid, [])
                key_dims = MODULE_KEY_DIMS.get(mid, ["back", "impl"])
                # 无独立组件的跨模块强制模块（m09/m11 等）：不适用 → na
                if not comps:
                    item = {
                        "moduleId": mid, "moduleNo": no, "name": name,
                        "componentCount": 0, "overall": "na",
                        "keyDims": {}, "allDims": {}, "verdict": "跨模块强制闸门，由引擎统一校验（无独立画布组件）",
                        "detail": {}, "backtest": "待回测",
                    }
                    _persist(con, mid, no, name, item, nowt)
                    out.append(item)
                    continue

                # 聚合：模块单维 = 该模块所有组件该维最差；无体检数据的组件该维按 ok 算（不冤枉）
                all_dims, key_dims_state = {}, {}
                for dim in _DIMS:
                    statuses = []
                    for t in comps:
                        h = health.get(t, {})
                        statuses.append(h.get(dim, "ok"))
                    all_dims[dim] = _worst(statuses)
                for dim in key_dims:
                    key_dims_state[dim] = all_dims.get(dim, "na")

                # 总判定：关键维 err → err；关键维 warn 或任意 err → warn；否则 ok
                key_vals = list(key_dims_state.values())
                has_key_err = "err" in key_vals
                has_key_warn = "warn" in key_vals
                has_any_err = "err" in all_dims.values()
                if has_key_err:
                    overall = "err"
                elif has_key_warn or has_any_err:
                    overall = "warn"
                else:
                    overall = "ok"

                # 逐关键维白话说明
                detail = {}
                for dim in key_dims:
                    st = key_dims_state[dim]
                    cn = _DIM_CN[dim]
                    detail[cn] = {
                        "状态": {"ok": "正常", "warn": "警告", "err": "异常", "na": "不适用"}[st],
                        "说明": {
                            "ok": f"{cn}正常",
                            "warn": f"{cn}有组件未完全达标，需关注",
                            "err": f"{cn}有组件异常，是本模块质量标准的关键卡点",
                            "na": f"{cn}不适用",
                        }[st],
                    }

                verdict = {
                    "ok": f"模块「{name}」组件健康度全绿，前置质量达标，可进下一步",
                    "warn": f"模块「{name}」前置质量需关注：{('、'.join(cn for cn, d in detail.items() if d['状态']!='正常')) or '个别组件' }",
                    "err": f"模块「{name}」前置质量不过关：{('、'.join(cn for cn, d in detail.items() if d['状态']=='异常')) or '关键维异常'}，请先修复组件",
                }[overall]

                item = {
                    "moduleId": mid, "moduleNo": no, "name": name,
                    "componentCount": len(comps), "overall": overall,
                    "keyDims": key_dims_state, "allDims": all_dims,
                    "verdict": verdict, "detail": detail, "backtest": "待回测",
                }
                _persist(con, mid, no, name, item, nowt)
                out.append(item)
            return {"success": True, "items": out}
        finally:
            con.close()


def _persist(con, mid, no, name, item, nowt):
    con.execute(
        """
        INSERT INTO 模块管理.前置质量
        (模块ID, 模块号, 名称, 组件数, 总状态, 关键维JSON, 全维JSON, 结论, 明细JSON, 回测后校验, 更新时间)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (模块ID) DO UPDATE SET
          组件数=excluded.组件数, 总状态=excluded.总状态, 关键维JSON=excluded.关键维JSON,
          全维JSON=excluded.全维JSON, 结论=excluded.结论, 明细JSON=excluded.明细JSON,
          回测后校验=excluded.回测后校验, 更新时间=excluded.更新时间
        """,
        [
            mid, no, name, item["componentCount"], item["overall"],
            json.dumps(item["keyDims"], ensure_ascii=False),
            json.dumps(item["allDims"], ensure_ascii=False),
            item["verdict"], json.dumps(item["detail"], ensure_ascii=False),
            item["backtest"], nowt,
        ],
    )
    con.commit()


def _read_latest_all(con):
    """读库中最新一次聚合的全部模块前置质量（不重算）。"""
    try:
        rows = con.execute(
            "SELECT 模块ID, 模块号, 名称, 组件数, 总状态, 关键维JSON, 全维JSON, 结论, 明细JSON, 回测后校验, 更新时间 "
            "FROM 模块管理.前置质量"
        ).fetchall()
        cols = [d[0] for d in con.description]
        out = []
        for r in rows:
            d = dict(zip(cols, r))
            out.append({
                "moduleId": d["模块ID"], "moduleNo": d["模块号"], "name": d["名称"],
                "componentCount": d["组件数"], "overall": d["总状态"],
                "keyDims": json.loads(d["关键维JSON"] or "{}"),
                "allDims": json.loads(d["全维JSON"] or "{}"),
                "verdict": d["结论"], "detail": json.loads(d["明细JSON"] or "{}"),
                "backtest": d["回测后校验"],
                "updatedAt": (d["更新时间"].strftime("%m-%d %H:%M") if d["更新时间"] else ""),
            })
        return out
    except Exception:  # noqa: BLE001
        return []


def get_all():
    """读库中最新一次聚合结果（模块管理页加载用，不重算）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _connect()
        try:
            con.execute("CREATE SCHEMA IF NOT EXISTS 模块管理")
            _ensure_table(con)
            items = _read_latest_all(con)
            if not items:
                return compute_all()
            return {"success": True, "items": items}
        finally:
            con.close()


def get_one(module_id):
    """查某模块最新前置质量（读库，不重算）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _connect()
        try:
            con.execute("CREATE SCHEMA IF NOT EXISTS 模块管理")
            _ensure_table(con)
            for it in _read_latest_all(con):
                if it["moduleId"] == module_id:
                    return {"success": True, "item": it}
            # 未聚合过 → 重算一次
            return compute_all()
        finally:
            con.close()


def run_precheck(module_id=None):
    """重新聚合（单个或全部）模块前置质量，返回最新结果。"""
    res = compute_all()
    if module_id and res.get("success"):
        for it in res["items"]:
            if it["moduleId"] == module_id:
                return {"success": True, "item": it}
    return res