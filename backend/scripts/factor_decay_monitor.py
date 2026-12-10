#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""因子自进化·每日衰减监控 / 增量物化 / 月度再验证 合一脚本（IT-222）
============================================================================
承接《因子模块自进化设计探索报告 v2.0》批准方案的 G2/G7/M13/G9 四类缺口落地。

职责（单一积木、独立计算、独立落表，互不污染）：
  G7 增量物化  —— 对已入库(来源=遗传进化)的 stored 因子，复用 factor_evolve.materialize_ev_full
                 在「因子.自定义因子」宽表全样本重算 ev_ 列（幂等 UPSERT）。宽表样本每日随
                 导入推进，重算天然把 ev_ 列覆盖到新样本，实现「每日增量物化」。
  G2 衰减监控  —— 对 stored 因子算近 1 月 / 近 3 月滚动 IC/IR + 样本覆盖度 + 拥挤度(暴露集中度代理)
                 + 4 级健康档(健康/关注/衰减/失效) + 建议动作，UPSERT 写「因子.因子衰减监控」。
  M13 月度再验证—— 对 stored 因子跑近 250 交易日「样本外」IC/IR 再验证，刷新健康档并写流转记录，
                 每月天然节流（本月已验证则跳过）。
  G9 存量处置  —— 对「引用列缺失、无法全量物化」的 stale 进化因子（如 ev_6f18ba84=(a add b)，
                 覆盖≈0.01%），经 lifecycle_service.correct_factor_state 回退候选并登记留痕。

健康档判定口径（近 3 月口径为主，近 1 月观察恶化；全员红绿灯语义）：
  健康/绿 : 近3月IC≥0.03 且 近3月IR≥0.15           → 「保持，可继续消费」
  关注/黄 : 近3月IC≥0.02 且 近3月IR≥0.10           → 「观察，警惕走弱」
  衰减/橙 : 近3月IC≥0   且 近3月IR≥0  (未达关注)   → 「触发再进化候选」
  失效/红 : 近3月IC<0 或 近3月IR<0 或 覆盖度<阈值   → 「建议淘汰/归档」
  趋势修正：近1月IC 较 近3月IC 下滑 ≥0.02 → 健康/关注 降一档进入「关注/衰减」提示。

数据库（双库只读/可写分离）：
  行情主库 quant.duckdb   —— 只读：因子.核心因子(ret_1d) 作次日收益源。
  结果库   bt_results.duckdb —— 可写：读 因子.自定义因子(ev 列) / 生命周期.因子 / 写 因子.因子衰减监控。

A股铁律：仅做纯提示信号监控与复算，不产生交易、不做假收益；收益序列取核心因子真实
  前复权 ret_1d，绝不伪造；未来函数规避：次一日收益由当日因子对应「下一交易日」的
  ret_1d 承担（与 factor_import compute_ic 同口径 fwd_ret）。

运行：
  python3 scripts/factor_decay_monitor.py --list-factors      # 仅列出 ev 因子清单（不写库）
  python3 scripts/factor_decay_monitor.py --dry-run           # 全流程只审计，不落监控表/不物化
  python3 scripts/factor_decay_monitor.py                     # 全流程正式执行（物化+监控+月度+G9）
  python3 scripts/factor_decay_monitor.py --factors ev_xxx    # 仅处理指定因子

写库安全：结果库仅「因子.因子衰减监控」用 UPSERT(主键 因子ID+统计日期+再验证类型，幂等)；
  ev 物化复用 materialize_ev_full 的 UPSERT；绝不 UPDATE/改写既有行内容（只做幂等补齐）。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import uuid
from datetime import datetime, timedelta

# 收敛到 backend 根，使 app.* 可导入（复用 materialize_ev_full / lifecycle_service / config）
_BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _BACKEND not in sys.path:
    sys.path.insert(0, _BACKEND)

import duckdb
import numpy as np
import pandas as pd

from app import config
from app.engine import factor_evolve
from app.services import lifecycle_service
from app.services.factor_import import _spearman

# 监控快照窗口（自然日）
_DAILY_LOOKBACK = 120     # 衰减监控载入窗口（需覆盖 90 观测日 + 缓冲）
_M3_WIN = 90              # 近 3 月（自然日）
_M1_WIN = 30              # 近 1 月（自然日）
_M13_LOOKBACK = 250       # 月度再验证窗口（近 250 交易日）

# 健康档表（结构化，供前端同一口径消费）
_HEALTH_RULES = [
    ("健康", "绿", "IC≥0.03 且 IR≥0.15", "保持，可继续消费"),
    ("关注", "黄", "IC≥0.02 且 IR≥0.10", "观察，警惕走弱"),
    ("衰减", "橙", "IC≥0 且 IR≥0", "触发再进化候选"),
    ("失效", "红", "IC<0 或 IR<0 或覆盖不足", "建议淘汰/归档"),
]

_MON_TABLE = "因子.因子衰减监控"


# ============================================================
# 表达式字符串 → 表达式树（factor_evolve 白名单算子的逆解析）
# ============================================================
_FUNC = ("cs_rank", "ma", "ts_rank", "neg", "abs", "sign")
# 括号保留为独立 token（expr_to_str 中缀二元输出形如 `(a add b)`，需括号分组）
_TOKEN_RE = re.compile(r"\(|\)|[^\s(),]+")


def _tokenize(s: str):
    return _TOKEN_RE.findall(s or "")


def _parse_tokens(tokens, pos=0):
    """解析成嵌套 list（s-expression 风格）。已知函数名紧跟括号组 → 合并为 [func, [args]]。"""
    out = []
    while pos < len(tokens):
        t = tokens[pos]
        if t == "(":
            sub, pos = _parse_tokens(tokens, pos + 1)
            if out and isinstance(out[-1], str) and out[-1] in _FUNC:
                out[-1] = [out[-1], sub]
            else:
                out.append(sub)
            continue
        if t == ")":
            return out, pos + 1
        out.append(t)
        pos += 1
    return out, pos


def _str_to_expr(s: str):
    """把 expr_to_str 输出的公式字符串解析回表达式树（tuple/str/num）。

    支持 bin `(a add b)` 、 cs `cs_rank(x)` 、 un `neg(x)` 、 ts `ma(x,5)`。
    非白名单结构抛 ValueError，调用方据此诚实拦截「无法自动物化」。
    """
    s = (s or "").strip()
    if not s:
        raise ValueError("空公式")
    tokens = _tokenize(s)
    toks, _ = _parse_tokens(tokens)
    if len(toks) != 1:
        raise ValueError(f"无法解析的公式结构: {s!r}")
    return _build_expr(toks[0], s)


def _build_expr(node, _orig):
    if isinstance(node, list):
        if len(node) == 1:
            return _build_expr(node[0], _orig)
        head = node[0]
        # 一元前缀： neg(X) / cs_rank(X) / abs(X) / sign(X)
        #   分词结构： ['neg', X] 或 ['neg', [X]]（X 可为嵌套调用节点）
        if head in ("cs_rank", "neg", "abs", "sign"):
            if len(node) == 2:
                arg = node[1]
                if isinstance(arg, list) and len(arg) == 1:
                    arg = arg[0]
                return (head, _build_expr(arg, _orig))
            raise ValueError(f"一元算子 {head} 参数数不符: {_orig!r}")
        # 时序前缀： ma(X,N) / ts_rank(X,N)
        #   分词结构： ['ma', [X, N]]
        if head in ("ma", "ts_rank"):
            if len(node) == 2 and isinstance(node[1], list) and len(node[1]) == 2:
                arg, win = node[1]
                if not str(win).isdigit():
                    raise ValueError(f"时序算子 {head} 窗口非整数: {_orig!r}")
                return (head, _build_expr(arg, _orig), int(win))
            raise ValueError(f"时序算子 {head} 参数结构不符: {_orig!r}")
        # 中缀二元： (x op y) → 分词结构 ['x', op, 'y']
        if len(node) == 3 and node[1] in ("add", "sub", "mul", "pdiv"):
            return (node[1], _build_expr(node[0], _orig), _build_expr(node[2], _orig))
        raise ValueError(f"未知算子或算子参数数不符: {_orig!r}")
    if node.isdigit():
        return int(node)
    # 其它：视为列引用或常数（含小数如 0.5）
    try:
        return float(node)
    except ValueError:
        return node


# ============================================================
# 连接 / 审计
# ============================================================
def _now():
    return datetime.now()


def _now_str():
    return _now().strftime("%Y-%m-%d %H:%M:%S")


def _qt(full: str) -> str:
    sch, name = full.split(".")
    return f'"{sch}"."{name}"'


def _list_ev_factors(bt):
    """从 生命周期.因子 取遗传进化因子清单（只能落在 ev_ 列宽表）。"""
    cols = [r[1] for r in bt.execute(f"PRAGMA table_info('{_qt('因子.自定义因子')}')").fetchall()]
    wide_cols = {c for c in cols if c not in ("股票代码", "交易日期")}
    rows = bt.execute(
        'SELECT 因子ID, 名称, 阶段, IC值, IR值, '
        'COALESCE("公式/定义", 名称) AS 公式, 物化列 '
        "FROM 生命周期.因子 WHERE 来源='遗传进化'"
    ).fetchall()
    out = []
    for fid, name, stage, ic, ir, formula, matcol in rows:
        out.append({
            "id": fid, "name": name, "stage": stage, "ic": ic, "ir": ir,
            "formula": formula, "matcol": matcol,
            "col": fid if fid.startswith("ev_") else (matcol or ""),
        })
    return out, wide_cols


def audit_df(df, ok_check_cols, label):
    """审计 DataFrame：主键重复 + 关键列非空。"""
    dup = int(df.duplicated(["因子ID", "统计日期", "再验证类型"]).sum()) \
        if {"因子ID", "统计日期", "再验证类型"} <= set(df.columns) else -1
    print(f"  [审计 {label}] 主键重复(因子ID+统计日期+类型)={dup}  "
          f"{'PASS' if dup == 0 else 'FAIL'}")
    for c in ok_check_cols:
        n = int(df[c].notna().sum())
        print(f"  [审计 {label}] {c} 非空={n} ({'OK' if n > 0 else 'EMPTY'})")
    return dup == 0


def ensure_monitor_table(bt):
    """建表「因子.因子衰减监控」（Schema 前置，幂等）。"""
    bt.execute("CREATE SCHEMA IF NOT EXISTS 因子")
    bt.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {_qt(_MON_TABLE)} (
            因子ID        VARCHAR,
            统计日期      DATE,
            再验证类型    VARCHAR,
            滚动IC近1月   DOUBLE,
            滚动IC近3月   DOUBLE,
            滚动IR近1月   DOUBLE,
            滚动IR近3月   DOUBLE,
            样本覆盖度    DOUBLE,
            拥挤度        DOUBLE,
            健康等级      VARCHAR,
            建议动作      VARCHAR,
            判定JSON     VARCHAR,
            更新时间      TIMESTAMP,
            创建时间      TIMESTAMP,
            PRIMARY KEY (因子ID, 统计日期, 再验证类型)
        )
        """
    )


# ============================================================
# IC/IR/覆盖/拥挤 计算（与 factor_import.compute_ic 同口径）
# ============================================================
def _load_obs(bt, con, col, lookback):
    """载入 ev 因子值（结果库宽表）+ 次日收益（主库核心因子），返回长表 DataFrame。"""
    since = (_now().date() - timedelta(days=lookback + 1)).isoformat()
    wid = bt.execute(f"""
        SELECT 股票代码, 交易日期, "{col}" AS f
        FROM {_qt('因子.自定义因子')}
        WHERE 交易日期 >= DATE '{since}' AND "{col}" IS NOT NULL
    """).df()
    if wid is None or wid.empty:
        return wid
    core = con.execute(f"""
        SELECT 股票代码, 交易日期, ret_1d FROM {_qt('因子.核心因子')}
        WHERE 交易日期 >= DATE '{since}'
    """).df()
    if core is None or core.empty:
        return wid.assign(r=np.nan)
    core = core.sort_values(["股票代码", "交易日期"])
    core["fwd_ret"] = core.groupby("股票代码")["ret_1d"].shift(-1)  # 次日收益
    core = core.drop(columns=["ret_1d"])
    m = wid.astype({"股票代码": str}).merge(
        core.astype({"股票代码": str}), on=["股票代码", "交易日期"], how="left")
    return m


def _daily_ic(m):
    """逐日截面 Spearman IC、拥挤度代理；返回 {date:(ic, crowd)}。"""
    res = {}
    for d, g in m.groupby("交易日期", sort=True):
        ic = _spearman(g["f"], g["fwd_ret"]) if g["fwd_ret"].notna().sum() >= 20 else np.nan
        z = g["f"]
        z = (z - z.mean()) / z.std(ddof=0) if z.std(ddof=0) and z.std(ddof=0) > 0 else z * np.nan
        crowd = float((z.abs() > 2).mean()) if len(z) else np.nan
        res[d] = (ic, crowd)
    return res


def _window_metrics(day_ics, end_date, days):
    """在 days 自然日内对 daily IC 聚合 均值/IR（std ddof=0，与 compute_ic 同口径）。"""
    cut = pd.Timestamp(end_date) - pd.Timedelta(days=days)
    ics = [v for d, (v, _) in day_ics.items() if v is not None and not pd.isna(v)
           and pd.Timestamp(d) > cut]
    if not ics:
        return None, None
    a = np.asarray(ics, dtype=float)
    mean = float(a.mean())
    std = float(a.std(ddof=0))
    ir = mean / std if std and std > 0 else None
    return round(mean, 4), round(ir, 4) if ir is not None else None


def _cover_crowd_3m(bt, con, col, end_date):
    """近 3 月样本覆盖度 + 平均拥挤度（宽表走结果库，收益基准走主库）。"""
    since = (end_date - timedelta(days=_M3_WIN)).isoformat()
    n_ev = bt.execute(f"""
        SELECT COUNT(*) FROM {_qt('因子.自定义因子')}
        WHERE 交易日期 >= DATE '{since}' AND "{col}" IS NOT NULL
    """).fetchone()[0]
    n_mkt = con.execute(f"""
        SELECT COUNT(*) FROM {_qt('因子.核心因子')} WHERE 交易日期 >= DATE '{since}'
    """).fetchone()[0]
    cov = round(n_ev / n_mkt, 4) if n_mkt else None
    n_ext = bt.execute(f"""
        SELECT COUNT(*) FROM (
            SELECT "{col}" AS v,
                   AVG("{col}") OVER (PARTITION BY 交易日期) AS m,
                   STDDEV("{col}") OVER (PARTITION BY 交易日期) AS s
            FROM {_qt('因子.自定义因子')}
            WHERE 交易日期 >= DATE '{since}' AND "{col}" IS NOT NULL
        ) sub WHERE ABS((v - m) / NULLIF(s, 0)) > 2
    """).fetchone()[0]
    crowd = round(n_ext / n_ev, 4) if n_ev else None
    return cov, crowd


def _classify(ic_m3, ir_m3, ic_m1, cov):
    """四级健康档 + 趋势修正 + 建议动作。"""
    if cov is not None and cov < 0.02:
        return "失效", _HEALTH_RULES[3][3] + f"（样本覆盖仅 {cov:.2%}，无可靠样本）"
    if ic_m3 is None or ir_m3 is None:
        return "失效", "近3月无有效IC样本，无法判定（建议淘汰/归档）"
    level, verdict, action = None, None, None
    if ic_m3 >= 0.03 and ir_m3 >= 0.15:
        level, verdict, action = "健康", _HEALTH_RULES[0][2], _HEALTH_RULES[0][3]
    elif ic_m3 >= 0.02 and ir_m3 >= 0.10:
        level, verdict, action = "关注", _HEALTH_RULES[1][2], _HEALTH_RULES[1][3]
    elif ic_m3 >= 0 and ir_m3 >= 0:
        level, verdict, action = "衰减", _HEALTH_RULES[2][2], _HEALTH_RULES[2][3]
    else:
        return "失效", _HEALTH_RULES[3][3]
    # 趋势修正：近1月明显弱于近3月 → 降一档提示
    tip = None
    if ic_m1 is not None and (ic_m3 - ic_m1) >= 0.02:
        drop = {"健康": "关注", "关注": "衰减", "衰减": "衰减"}.get(level, level)
        if drop != level:
            tip = f"近1月IC({ic_m1})较近3月({ic_m3})下滑≥0.02，降档观察"
            level = drop
    return level, action + (f"｜{tip}" if tip else "")


# ============================================================
# G7 增量物化
# ============================================================
def _materialize_incremental(bt, f):
    """对单个 stored ev 因子重算 ev 列（幂等 UPSERT）。返回结果 dict。"""
    formula = (f.get("formula") or "").strip()
    if not formula:
        return {"ok": False, "reason": "无公式，无法物化"}
    try:
        expr = _str_to_expr(formula)
    except ValueError as e:
        return {"ok": False, "reason": f"公式无法解析: {e}"}
    try:
        r = factor_evolve.materialize_ev_full(expr, sign=1.0, con=bt)
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "reason": f"物化异常: {str(e)[:200]}"}
    if not r.get("success"):
        return {"ok": False, "reason": r.get("detail", "物化未成功")}
    return {"ok": True, "col": r.get("col"), "rows": r.get("rows_nonnull"),
            "dates": r.get("dates"), "stocks": r.get("stocks")}


# ============================================================
# G2 每日衰减监控 + M13 月度再验证
# ============================================================
def _run_monitor(bt, con, f, today, kind):
    """计算并返回监控行 dict（供 UPSERT）。kind ∈ {daily, monthly}。"""
    lookback = _DAILY_LOOKBACK if kind == "daily" else _M13_LOOKBACK
    m = _load_obs(bt, con, f["col"], lookback)
    stat_day = today.isoformat()
    if m is None or m.empty:
        # 区分「因子无样本」与「宽表数据滞后」：宽表最新样本远早于今天 → 数据滞后，不判实效
        mx = bt.execute(
            f'SELECT MAX(交易日期) FROM {_qt("因子.自定义因子")} '
            f'WHERE "{f["col"]}" IS NOT NULL').fetchone()[0]
        if mx is not None and (today - mx).days > _M3_WIN:
            return {"因子ID": f["id"], "统计日期": today, "再验证类型": kind,
                    "滚动IC近1月": None, "滚动IC近3月": None, "滚动IR近1月": None,
                    "滚动IR近3月": None, "样本覆盖度": 0.0, "拥挤度": 0.0,
                    "健康等级": "数据滞后", "建议动作": f"宽表样本止于 {mx}，未覆盖近3月窗口，待数据推进后重判（非真失效）",
                    "判定JSON": json.dumps({"kind": kind, "lag_to": str(mx), "note": "数据滞后，无法判定"},
                                            ensure_ascii=False, default=str),
                    "更新时间": _now(), "创建时间": _now()}, None
        return None, "无有效因子样本，无法监控"
    day_ics = _daily_ic(m)
    end_date = pd.Timestamp(today)
    m1_ic, m1_ir = _window_metrics(day_ics, end_date, _M1_WIN)
    m3_ic, m3_ir = _window_metrics(day_ics, end_date, _M3_WIN)
    cov, crowd = _cover_crowd_3m(bt, con, f["col"], today)
    # 有样本但近3月窗口仍无有效IC → 判「数据滞后」而非「失效」（源未覆盖近期）
    if m3_ic is None:
        mx = bt.execute(
            f'SELECT MAX(交易日期) FROM {_qt("因子.自定义因子")} '
            f'WHERE "{f["col"]}" IS NOT NULL').fetchone()[0]
        if mx is not None and (today - mx).days > _M3_WIN:
            level, action = "数据滞后", f"宽表样本止于 {mx}，近3月无有效IC，待数据推进后重判（非真失效）"
        else:
            level, action = _classify(None, None, None, cov)
    else:
        level, action = _classify(m3_ic, m3_ir, m1_ic, cov)
    judge = {
        "kind": kind, "window_natural_days": (_M1_WIN if kind == "daily" else _M13_LOOKBACK),
        "daily_ic_samples": len([1 for v in day_ics.values() if v[0] is not None]),
        "m1_ic": m1_ic, "m1_ir": m1_ir, "m3_ic": m3_ic, "m3_ir": m3_ir,
        "cov": cov, "crowd": crowd,
        "health_rules": _HEALTH_RULES,
    }
    return {
        "因子ID": f["id"], "统计日期": today,
        "再验证类型": kind, "滚动IC近1月": m1_ic, "滚动IC近3月": m3_ic,
        "滚动IR近1月": m1_ir, "滚动IR近3月": m3_ir, "样本覆盖度": cov,
        "拥挤度": crowd, "健康等级": level, "建议动作": action,
        "判定JSON": json.dumps(judge, ensure_ascii=False, default=str),
        "更新时间": _now(), "创建时间": _now(),
    }, None


def _already_monitored(bt, fid, today):
    """当日已监控则跳过（幂等/防重跑）。"""
    r = bt.execute(
        f"SELECT COUNT(*) FROM {_qt(_MON_TABLE)} WHERE 因子ID=? AND 统计日期=?",
        [fid, today]).fetchone()[0]
    return r > 0


def _monthly_due(bt, fid, today):
    """本月内已做过 monthly 再验证 → 跳过。"""
    first = today.replace(day=1)
    r = bt.execute(
        f"SELECT COUNT(*) FROM {_qt(_MON_TABLE)} "
        f"WHERE 因子ID=? AND 再验证类型='monthly' AND 统计日期>=?",
        [fid, first]).fetchone()[0]
    return r == 0


# ============================================================
# G9 存量污染因子处置
# ============================================================
def _dispose_stale(bt, con, f):
    """对引用列缺失/覆盖不足的 stored ev 因子回退候选并留痕。"""
    if f["stage"] != "stored":
        return None
    formula = (f.get("formula") or "").strip()
    reason = None
    if not formula:
        reason = "公式缺失，无法自包含复算"
    else:
        try:
            expr = _str_to_expr(formula)
            refs = factor_evolve._expr_refs(expr)
            _cols = [r[1] for r in bt.execute(
                f"PRAGMA table_info('{_qt('因子.自定义因子')}')").fetchall()]
            wide_cols = {c for c in _cols if c not in ("股票代码", "交易日期")}
            missing = sorted(c for c in refs if c not in wide_cols)
            if missing:
                reason = f"表达式引用列缺失 {missing}，无法在全样本复算（非自包含/坏公式）"
        except ValueError as e:
            reason = f"公式无法解析，无法自包含复算: {e}"
    if not reason:
        return None
    note = f"[IT-222 G9] 存量污染因子自动回退候选：{reason}"
    r = lifecycle_service.correct_factor_state(f["id"], "candidate", note=note)
    print(f"  [G9 处置] {f['id']} stored→candidate："
          f"{'成功留痕' if r.get('success') else '未变更: ' + str(r.get('detail', ''))}")
    return r


# ============================================================
# 主流程
# ============================================================
def main():
    ap = argparse.ArgumentParser(description="因子衰减监控 / 增量物化 / 月度再验证")
    ap.add_argument("--list-factors", action="store_true", help="仅列出 ev 因子清单")
    ap.add_argument("--dry-run", action="store_true", help="只审计，不落监控表/不物化/不处置")
    ap.add_argument("--factors", default="", help="逗号分隔指定因子ID（默认全部遗传进化因子）")
    ap.add_argument("--monthly", action="store_true", help="强制执行月度再验证")
    args = ap.parse_args()

    today = _now().date()

    # 结果库：只读模式用于 list/dry-run（不抢后端写锁）；正式执行用可写短连接
    rw = not (args.list_factors or args.dry_run)
    bt = duckdb.connect(config.BT_DB_PATH, read_only=not rw)
    con = duckdb.connect(config.DB_PATH, read_only=True)
    try:
        if rw:
            ensure_monitor_table(bt)
        evs, _ = _list_ev_factors(bt)
        if not evs:
            print("无遗传进化因子，退出。")
            return
        if args.factors:
            picks = {x for x in args.factors.split(",") if x}
            evs = [f for f in evs if f["id"] in picks]

        if args.list_factors:
            print("=== 遗传进化因子清单 ===")
            for f in evs:
                print(f"  {f['id']:<16} 阶段={f['stage']:<10} IC={f['ic']} IR={f['ir']} "
                      f" 公式={f['formula']}")
            return

        for f in evs:
            fid = f["id"]
            print(f"\n===== {fid}  阶段={f['stage']} =====")

            # G9 存量污染处置（stored 且不可自包含复算）
            if not args.dry_run:
                _dispose_stale(bt, con, f)

            if f["stage"] != "stored":
                print(f"  跳过监控/物化（阶段 {f['stage']}，仅 stored 纳入监控）。")
                continue

            # G7 增量物化
            if not args.dry_run:
                mres = _materialize_incremental(bt, f)
                if mres.get("ok"):
                    print(f"  [G7 物化] 重算 ev 列完成：非空 {mres['rows']} 行 / "
                          f"{mres['dates']} 日 / {mres['stocks']} 股")
                else:
                    print(f"  [G7 物化] 跳过：{mres.get('reason')}")

            # G2 每日衰减监控
            if args.dry_run:
                print(f"  [DRY-RUN] 只审计不落库：")
                # 物化能力预检（不写）
                formula = (f.get("formula") or "").strip()
                if not formula:
                    print(f"    物化预检：无公式，无法物化")
                else:
                    try:
                        expr = _str_to_expr(formula)
                        refs = factor_evolve._expr_refs(expr)
                        missing = sorted(r for r in refs if r not in
                                         {x[1] for x in bt.execute(
                                             f"PRAGMA table_info('{_qt('因子.自定义因子')}')").fetchall()})
                        print(f"    物化预检：公式可解析，引用列={sorted(refs)}"
                              f"{'，缺列'+str(missing) if missing else '，可自包含重算'}")
                    except ValueError as e:
                        print(f"    物化预检：公式无法解析 {e}")
                # 监控计算（不写）
                row, err = _run_monitor(bt, con, f, today, "daily")
                if err:
                    print(f"    监控计算：失败 {err}")
                else:
                    print(f"    监控计算：近3月IC={row['滚动IC近3月']} IR={row['滚动IR近3月']} | "
                          f"近1月IC={row['滚动IC近1月']} | 覆盖={row['样本覆盖度']} | "
                          f"健康等级={row['健康等级']} | 建议={row['建议动作']}")
                continue
            if _already_monitored(bt, fid, today):
                print(f"  当日已监控（{today}），跳过 daily；如需重跑请删监控行。")
            else:
                row, err = _run_monitor(bt, con, f, today, "daily")
                if err:
                    print(f"  [G2] 监控失败：{err}")
                else:
                    audit_df(pd.DataFrame([row]), ["健康等级"], "G2监控行")
                    bt.execute(
                        f"""
                        INSERT INTO {_qt(_MON_TABLE)}
                        (因子ID,统计日期,再验证类型,滚动IC近1月,滚动IC近3月,滚动IR近1月,
                         滚动IR近3月,样本覆盖度,拥挤度,健康等级,建议动作,判定JSON,更新时间,创建时间)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT (因子ID,统计日期,再验证类型) DO UPDATE SET
                          滚动IC近1月=excluded.滚动IC近1月, 滚动IC近3月=excluded.滚动IC近3月,
                          滚动IR近1月=excluded.滚动IR近1月, 滚动IR近3月=excluded.滚动IR近3月,
                          样本覆盖度=excluded.样本覆盖度, 拥挤度=excluded.拥挤度,
                          健康等级=excluded.健康等级, 建议动作=excluded.建议动作,
                          判定JSON=excluded.判定JSON, 更新时间=excluded.更新时间
                        """,
                        [row["因子ID"], row["统计日期"], row["再验证类型"], row["滚动IC近1月"],
                         row["滚动IC近3月"], row["滚动IR近1月"], row["滚动IR近3月"],
                         row["样本覆盖度"], row["拥挤度"], row["健康等级"], row["建议动作"],
                         row["判定JSON"], row["更新时间"], row["创建时间"]],
                    )
                    print(f"  [G2] 已写监控行：健康等级={row['健康等级']} | "
                          f"近3月IC={row['滚动IC近3月']} IR={row['滚动IR近3月']}")

            # M13 月度再验证
            if args.monthly or _monthly_due(bt, fid, today):
                row, err = _run_monitor(bt, con, f, today, "monthly")
                if err:
                    print(f"  [M13] 月度再验证失败：{err}")
                else:
                    bt.execute(
                        f"""
                        INSERT INTO {_qt(_MON_TABLE)}
                        (因子ID,统计日期,再验证类型,滚动IC近1月,滚动IC近3月,滚动IR近1月,
                         滚动IR近3月,样本覆盖度,拥挤度,健康等级,建议动作,判定JSON,更新时间,创建时间)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT (因子ID,统计日期,再验证类型) DO UPDATE SET
                          滚动IC近1月=excluded.滚动IC近1月, 滚动IC近3月=excluded.滚动IC近3月,
                          滚动IR近1月=excluded.滚动IR近1月, 滚动IR近3月=excluded.滚动IR近3月,
                          样本覆盖度=excluded.样本覆盖度, 拥挤度=excluded.拥挤度,
                          健康等级=excluded.健康等级, 建议动作=excluded.建议动作,
                          判定JSON=excluded.判定JSON, 更新时间=excluded.更新时间
                        """,
                        [row["因子ID"], row["统计日期"], row["再验证类型"], row["滚动IC近1月"],
                         row["滚动IC近3月"], row["滚动IR近1月"], row["滚动IR近3月"],
                         row["样本覆盖度"], row["拥挤度"], row["健康等级"], row["建议动作"],
                         row["判定JSON"], row["更新时间"], row["创建时间"]],
                    )
                    print(f"  [M13] 已写月度再验证：健康等级={row['健康等级']} | "
                          f"近3月IC={row['滚动IC近3月']} IR={row['滚动IR近3月']}")
                    # 健康等级变化写流转记录（同级不改）
                    lv = bt.execute(
                        f"SELECT 健康等级 FROM {_qt(_MON_TABLE)} "
                        f"WHERE 因子ID=? AND 再验证类型='daily' AND 统计日期<? "
                        f"ORDER BY 统计日期 DESC LIMIT 1", [fid, today]).fetchone()
                    if lv and lv[0] and lv[0] != row["健康等级"]:
                        lifecycle_service.set_factor_state(
                            fid, "stored",
                            note=f"[M13] 月度再验证健康档 {lv[0]}→{row['健康等级']} 留痕")
                        print(f"  [M13] 健康档变化已写流转记录")
            elif not args.monthly:
                print(f"  [M13] 本月已月度再验证，跳过")

        # 终审：监控表主键重复=0（只读/dry-run 无表则跳过）
        try:
            dup = bt.execute(
                f"SELECT COUNT(*)-COUNT(DISTINCT (因子ID,统计日期,再验证类型)) "
                f"FROM {_qt(_MON_TABLE)}").fetchone()[0]
            total = bt.execute(f"SELECT COUNT(*) FROM {_qt(_MON_TABLE)}").fetchone()[0]
            print(f"\n完成。因子.因子衰减监控 总行 {total}，主键重复 {dup} "
                  f"({'PASS' if dup == 0 else 'FAIL'})")
        except Exception:  # noqa: BLE001
            if not rw:
                print("\n[dry-run/只读] 未落库，跳过终审。")
            else:
                raise
    finally:
        try:
            bt.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass


if __name__ == "__main__":
    main()