#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""因子评估自动补齐服务（IT-234 · ID-002）
============================================================================
承接《因子域自进化闭环迭代设计 v1.0》4.1 评估层设计：让每个「有数据列」的因子
自动拥有完整评估档案（IC/IR 多窗口 + 换手 + 衰减 + 拥挤度 + 样本 + 覆盖度），
打开因子库即见、零手动，30 天内 IR 非空率 8% → ≥80%（有数据列因子）。

职责（单一积木、独立计算、独立落表，互不污染）：
  1. 评估计算 —— 对「物化列非空」的全部因子（含 candidate/validating/已物化/stored）
     计算完整评估档案：
       · IC值/IR值（近3月口径为主）+ 近1月IC + 近1年IC（多窗口判断支撑，D2）
       · 换手率月均（代理：近12月逐日截面排名变化率日均 × 21）
       · 衰减斜率（近6月每日IC 对时间线性回归斜率，正=增强 负=衰减）
       · 拥挤度（近3月暴露集中度 |z|>2 占比均值，与因子衰减监控同口径）
       · 样本量（近1年窗口有效样本数）+ 数据覆盖度（近3月宽表/核心因子行数比）
  2. 幂等写回 —— UPSERT 生命周期.因子 评估列 + INSERT 生命周期.因子评估快照（历史留痕，
     主键 (因子ID, 快照时间)，供多窗口评估对比与衰减趋势回溯）。
  3. 健康档判定 —— 复用 factor_decay_monitor._classify 四级健康档（健康/关注/衰减/失效），
     写入评估JSON，前端可直接展示「结论性输出」（D2 判断支撑）。

数据库（双库只读/可写分离）：
  行情主库 quant.duckdb      —— 只读：因子.核心因子(ret_1d) 作次日收益源（近1年窗口一次载入缓存）。
  结果库   bt_results.duckdb —— 可写：读 因子.自定义因子(物化列) / 生命周期.因子；写 评估列 + 评估快照。

A股铁律：次一日收益由当日因子对应「下一交易日」的 ret_1d 承担（fwd_ret=shift(-1)，
  与 factor_import.compute_ic / factor_decay_monitor 同口径，绝不引入未来函数）；
  仅做纯评估信号，不产生交易、不伪造收益；无数据/无样本如实留空，绝不造数。

运行：
  python3 factor_eval.py --dry-run           # 只审计不落库（列出待评估因子 + 评估计算预检）
  python3 factor_eval.py                     # 增量评估（默认：距上次评估 >7 天的有物化列因子）
  python3 factor_eval.py --factors FC0005    # 仅评估指定因子（逗号分隔）
  python3 factor_eval.py --force             # 强制全量重算（忽略最近验证时间）
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta

_BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _BACKEND not in sys.path:
    sys.path.insert(0, _BACKEND)

import duckdb
import numpy as np
import pandas as pd

from app import config
from app.services.factor_import import _spearman

# 评估窗口（自然日）
_Y1_WIN = 380          # 近 1 年载入窗口（需覆盖 250 观测日 + 缓冲）
_M12_WIN = 380         # 换手率月均窗口（近 12 月 ≈ 250 交易日）
_M6_WIN = 200          # 衰减斜率窗口（近 6 月 ≈ 120 交易日）
_M3_WIN = 100          # 近 3 月（自然日）
_M1_WIN = 35           # 近 1 月（自然日）
_MIN_CROSS = 20        # 单日截面有效样本下限（与 factor_decay_monitor 同口径）
_REFRESH_DAYS = 7      # 幂等刷新阈值：距上次评估 ≤7 天跳过（默认）

# 健康档口径（与 factor_decay_monitor._classify 完全一致，前端红绿灯语义统一）
_HEALTH_RULES = [
    ("健康", "绿", "IC≥0.03 且 IR≥0.15", "保持，可继续消费"),
    ("关注", "黄", "IC≥0.02 且 IR≥0.10", "观察，警惕走弱"),
    ("衰减", "橙", "IC≥0 且 IR≥0", "触发再进化候选"),
    ("失效", "红", "IC<0 或 IR<0 或覆盖不足", "建议淘汰/归档"),
]


def _now():
    return datetime.now()


def _qt(full: str) -> str:
    sch, name = full.split(".")
    return f'"{sch}"."{name}"'


# ============================================================
# 载入与指标计算（与 factor_decay_monitor 同口径）
# ============================================================
def _is_long_col(col: str) -> tuple[bool, str]:
    """判断物化列是否为长表格式 @long:因子ID，返回 (是长表, 因子ID)。"""
    s = str(col or "")
    if s.startswith("@long:"):
        return True, s[len("@long:"):]
    return False, ""


def _load_factor_col(bt, col, since):
    """载入单因子信号（支持宽表列名 / @long:因子ID 长表），返回 (股票代码,交易日期,因子值) 长表。"""
    is_long, fid = _is_long_col(col)
    if is_long:
        return bt.execute(
            f"SELECT 股票代码, 交易日期, 信号值 AS f "
            f"FROM {_qt('因子.因子信号')} "
            f"WHERE \"因子ID\" = ? AND 交易日期 >= ? AND 信号值 IS NOT NULL",
            [fid, since],
        ).df()
    # 宽表
    return bt.execute(
        f'SELECT 股票代码, 交易日期, "{col}" AS f '
        f"FROM {_qt('因子.自定义因子')} "
        f'WHERE 交易日期 >= ? AND "{col}" IS NOT NULL',
        [since],
    ).df()


def _load_core_once(con, since):
    """主库核心因子 ret_1d 近窗口一次载入，并派生次日收益 fwd_ret（全因子复用缓存）。"""
    core = con.execute(
        f"SELECT 股票代码, 交易日期, ret_1d FROM {_qt('因子.核心因子')} WHERE 交易日期 >= ?",
        [since],
    ).df()
    if core is None or core.empty:
        return None
    core = core.sort_values(["股票代码", "交易日期"])
    core["fwd_ret"] = core.groupby("股票代码")["ret_1d"].shift(-1)
    core = core.drop(columns=["ret_1d"])
    return core


def _daily_ic(m):
    """逐日截面 Spearman IC + 拥挤度代理（|z|>2 占比）；返回 {date:(ic, crowd)}。"""
    res = {}
    for d, g in m.groupby("交易日期", sort=True):
        ic = _spearman(g["f"], g["fwd_ret"]) if g["fwd_ret"].notna().sum() >= _MIN_CROSS else np.nan
        z = g["f"]
        z = (z - z.mean()) / z.std(ddof=0) if z.std(ddof=0) and z.std(ddof=0) > 0 else z * np.nan
        crowd = float((z.abs() > 2).mean()) if len(z) else np.nan
        res[d] = (ic, crowd)
    return res


def _window_metrics(day_ics, end_date, days):
    """days 自然日内 daily IC 聚合 均值/IR（std ddof=0，与 compute_ic 同口径）。"""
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


def _decay_slope(day_ics, end_date, days):
    """近 days 自然日 IC 对时间线性回归斜率（正=增强 负=衰减）。"""
    cut = pd.Timestamp(end_date) - pd.Timedelta(days=days)
    pts = [(pd.Timestamp(d), v) for d, (v, _) in day_ics.items()
           if v is not None and not pd.isna(v) and pd.Timestamp(d) > cut]
    if len(pts) < 20:
        return None
    x = np.arange(len(pts), dtype=float)
    y = np.asarray([v for _, v in pts], dtype=float)
    try:
        slope = float(np.polyfit(x, y, 1)[0])
    except Exception:  # noqa: BLE001
        return None
    return round(slope, 5)


def _turnover_monthly_avg(m, end_date, days):
    """换手率月均（代理口径）：近 days 自然日内逐日截面排名变化率日均值 × 21 ≈ 月均换手。

    语义：因子值截面排名相邻交易日的变化幅度，反映「用该因子调仓的换手成本代理」。
    排名变化率日均 0 = 完全不变（零换手），1 = 每天全换。×21 折算月均。
    """
    cut = pd.Timestamp(end_date) - pd.Timedelta(days=days)
    sub = m[pd.to_datetime(m["交易日期"]) > cut].copy()
    if sub.empty:
        return None
    sub = sub.dropna(subset=["f"])
    if len(sub) < 100:
        return None
    sub["r"] = sub.groupby("交易日期")["f"].rank(pct=True)
    # 按股票×日期排序，同股票相邻交易日排名变化率绝对值 → 全体均值（代理月均换手）
    sub = sub.sort_values(["股票代码", "交易日期"])
    sub["prev_r"] = sub.groupby("股票代码")["r"].shift(1)
    chg = (sub["r"] - sub["prev_r"]).abs().mean()
    if pd.isna(chg):
        return None
    return round(float(chg) * 21, 4)


def _cover_crowd_3m(bt, con, col, end_date):
    """近 3 月样本覆盖度 + 平均拥挤度（支持宽表/@long:长表，收益基准走主库）。"""
    since = (end_date - timedelta(days=_M3_WIN)).isoformat()
    is_long, fid = _is_long_col(col)
    if is_long:
        n_ev = bt.execute(
            f"SELECT COUNT(*) FROM {_qt('因子.因子信号')} "
            f"WHERE \"因子ID\" = ? AND 交易日期 >= DATE '{since}' AND 信号值 IS NOT NULL",
            [fid],
        ).fetchone()[0]
    else:
        n_ev = bt.execute(
            f'SELECT COUNT(*) FROM {_qt("因子.自定义因子")} '
            f"WHERE 交易日期 >= DATE '{since}' AND \"{col}\" IS NOT NULL"
        ).fetchone()[0]
    n_mkt = con.execute(
        f"SELECT COUNT(*) FROM {_qt('因子.核心因子')} WHERE 交易日期 >= DATE '{since}'"
    ).fetchone()[0]
    cov = round(n_ev / n_mkt, 4) if n_mkt else None
    if is_long:
        # 长表拥挤度：逐日截面 z-score |z|>2 占比均值
        df = bt.execute(
            f"SELECT 股票代码, 交易日期, 信号值 AS v FROM {_qt('因子.因子信号')} "
            f"WHERE \"因子ID\" = ? AND 交易日期 >= DATE '{since}' AND 信号值 IS NOT NULL",
            [fid],
        ).df()
        if df.empty:
            crowd = None
        else:
            df["z"] = df.groupby("交易日期")["v"].transform(
                lambda x: (x - x.mean()) / x.std(ddof=0) if x.std(ddof=0) > 0 else x * 0
            )
            n_ext = int((df["z"].abs() > 2).sum())
            crowd = round(n_ext / n_ev, 4) if n_ev else None
    else:
        n_ext = bt.execute(
            f'SELECT COUNT(*) FROM ('
            f'  SELECT "{col}" AS v, AVG("{col}") OVER (PARTITION BY 交易日期) AS m, '
            f'         STDDEV("{col}") OVER (PARTITION BY 交易日期) AS s '
            f"  FROM {_qt('因子.自定义因子')} WHERE 交易日期 >= DATE '{since}' AND \"{col}\" IS NOT NULL"
            f") sub WHERE ABS((v - m) / NULLIF(s, 0)) > 2"
        ).fetchone()[0]
        crowd = round(n_ext / n_ev, 4) if n_ev else None
    return cov, crowd


def _classify(ic_m3, ir_m3, ic_m1, cov):
    """四级健康档 + 趋势修正 + 建议动作（与 factor_decay_monitor._classify 同口径）。"""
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
    tip = None
    if ic_m1 is not None and (ic_m3 - ic_m1) >= 0.02:
        drop = {"健康": "关注", "关注": "衰减", "衰减": "衰减"}.get(level, level)
        if drop != level:
            tip = f"近1月IC({ic_m1})较近3月({ic_m3})下滑≥0.02，降档观察"
            level = drop
    return level, action + (f"｜{tip}" if tip else "")


# ============================================================
# 单因子评估
# ============================================================
def evaluate_one(bt, con, fid, name, col, core, end_date):
    """对单个因子计算完整评估档案。返回 dict（None 关键值=无数据如实留空）。"""
    m = _load_factor_col(bt, col, (end_date - timedelta(days=_Y1_WIN)).isoformat())
    if m is None or m.empty:
        return {"因子ID": fid, "名称": name, "物化列": col, "可评估": False,
                "原因": "宽表无该列样本", "评估JSON": None}
    m = m.astype({"股票代码": str}).merge(
        core.astype({"股票代码": str}), on=["股票代码", "交易日期"], how="left")
    m = m.dropna(subset=["f"])
    if m.empty or m["fwd_ret"].notna().sum() < _MIN_CROSS:
        return {"因子ID": fid, "名称": name, "物化列": col, "可评估": False,
                "原因": "有效样本不足", "评估JSON": None}
    day_ics = _daily_ic(m)
    ed = pd.Timestamp(end_date)
    m1_ic, m1_ir = _window_metrics(day_ics, ed, _M1_WIN)
    m3_ic, m3_ir = _window_metrics(day_ics, ed, _M3_WIN)
    y1_ic, y1_ir = _window_metrics(day_ics, ed, _Y1_WIN)
    slope = _decay_slope(day_ics, ed, _M6_WIN)
    turn = _turnover_monthly_avg(m, end_date, _M12_WIN)
    cov, crowd = _cover_crowd_3m(bt, con, col, end_date)
    n_sample = int(m["fwd_ret"].notna().sum())
    # 主档 IC/IR：近3月优先，无则退近1年，再无则 None（如实）
    ic_main, ir_main = m3_ic, m3_ir
    if ic_main is None:
        ic_main, ir_main = y1_ic, y1_ir
    level, action = _classify(m3_ic, m3_ir, m1_ic, cov)
    eval_json = {
        "ic": ic_main, "ir": ir_main,
        "m1_ic": m1_ic, "m3_ic": m3_ic, "y1_ic": y1_ic,
        "m1_ir": m1_ir, "m3_ir": m3_ir, "y1_ir": y1_ir,
        "turnover_monthly_avg": turn, "decay_slope": slope, "crowding": crowd,
        "n_sample": n_sample, "coverage": cov,
        "health": level, "action": action,
        "window_note": "自然日窗口：近1月=35d / 近3月=100d / 近1年=380d；拥挤度=暴露集中度|z|>2占比；"
                       "换手月均=逐日截面排名变化率日均×21（代理口径）",
    }
    return {
        "因子ID": fid, "名称": name, "物化列": col, "可评估": True,
        "IC值": ic_main, "IR值": ir_main,
        "近1月IC": m1_ic, "近3月IC": m3_ic, "近1年IC": y1_ic,
        "换手率月均": turn, "衰减斜率": slope, "拥挤度": crowd,
        "样本量": n_sample, "数据覆盖度": cov, "健康等级": level, "建议动作": action,
        "评估JSON": json.dumps(eval_json, ensure_ascii=False, default=str),
    }


# ============================================================
# 写回（生命周期.因子 评估列 + 生命周期.因子评估快照，幂等）
# ============================================================
def _write_back(bt, r, now_ts):
    if not r.get("可评估"):
        # 无数据因子：仅登记快照留痕（评估JSON 记录原因），不回写评估列（避免覆盖旧值）
        bt.execute(
            f"""
            INSERT INTO 生命周期.因子评估快照
            (因子ID,快照时间,IC值,IR值,近1月IC,近3月IC,近1年IC,换手率月均,衰减斜率,拥挤度,
             样本量,数据覆盖度,评估JSON,创建时间)
            VALUES (?,?,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,?,?)
            ON CONFLICT (因子ID,快照时间) DO UPDATE SET
              评估JSON=excluded.评估JSON, 创建时间=excluded.创建时间
            """,
            [r["因子ID"], now_ts, r["评估JSON"] or "{}", now_ts],
        )
        return
    bt.execute(
        f"""
        UPDATE 生命周期.因子 SET
          IC值=?, IR值=?, 样本量=?, 数据覆盖度=?, 最近验证时间=?,
          换手率月均=?, 衰减斜率=?, 拥挤度=?, 评估JSON=?, 健康等级=?, 建议动作=?, 更新时间=?
        WHERE 因子ID=?
        """,
        [r["IC值"], r["IR值"], r["样本量"], r["数据覆盖度"], now_ts,
         r["换手率月均"], r["衰减斜率"], r["拥挤度"], r["评估JSON"], r["健康等级"], r["建议动作"],
         now_ts, r["因子ID"]],
    )
    bt.execute(
        f"""
        INSERT INTO 生命周期.因子评估快照
        (因子ID,快照时间,IC值,IR值,近1月IC,近3月IC,近1年IC,换手率月均,衰减斜率,拥挤度,
         样本量,数据覆盖度,评估JSON,创建时间)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT (因子ID,快照时间) DO UPDATE SET
          IC值=excluded.IC值, IR值=excluded.IR值, 近1月IC=excluded.近1月IC,
          近3月IC=excluded.近3月IC, 近1年IC=excluded.近1年IC, 换手率月均=excluded.换手率月均,
          衰减斜率=excluded.衰减斜率, 拥挤度=excluded.拥挤度, 样本量=excluded.样本量,
          数据覆盖度=excluded.数据覆盖度, 评估JSON=excluded.评估JSON, 创建时间=excluded.创建时间
        """,
        [r["因子ID"], now_ts, r["IC值"], r["IR值"], r["近1月IC"], r["近3月IC"], r["近1年IC"],
         r["换手率月均"], r["衰减斜率"], r["拥挤度"], r["样本量"], r["数据覆盖度"],
         r["评估JSON"], now_ts],
    )


# ============================================================
# 主流程
# ============================================================
def _list_eval_factors(bt):
    """全部「物化列非空」因子（含 candidate/validating/已物化/stored），物化列=宽表列名。"""
    rows = bt.execute(
        "SELECT 因子ID, 名称, 阶段, 物化列, 最近验证时间 FROM 生命周期.因子 "
        "WHERE (物化列 IS NOT NULL AND 物化列 <> '') OR 因子ID LIKE 'ev\\_%' ESCAPE '\\' "
        "ORDER BY 阶段, 因子ID"
    ).fetchall()
    out = []
    for r in rows:
        col = r[3] or (r[0] if r[0].startswith("ev_") else "")
        if not col:
            continue
        out.append({"id": r[0], "name": r[1], "stage": r[2], "col": col, "last": r[4]})
    return out


def main():
    ap = argparse.ArgumentParser(description="因子评估自动补齐（ID-002）")
    ap.add_argument("--dry-run", action="store_true", help="只审计不落库")
    ap.add_argument("--factors", default="", help="逗号分隔指定因子ID（默认全部有物化列因子）")
    ap.add_argument("--force", action="store_true", help="强制全量重算（忽略最近验证时间）")
    ap.add_argument("--max-days", type=int, default=_REFRESH_DAYS,
                    help="距上次评估超过 N 天才重算（默认 7）")
    args = ap.parse_args()

    today = _now().date()
    now_ts = _now()
    cutoff = now_ts - timedelta(days=args.max_days)

    bt = duckdb.connect(config.BT_DB_PATH, read_only=args.dry_run)
    con = duckdb.connect(config.DB_PATH, read_only=True)
    t0 = time.time()
    try:
        fs = _list_eval_factors(bt)
        if args.factors:
            picks = {x for x in args.factors.split(",") if x}
            fs = [f for f in fs if f["id"] in picks]
        if not fs:
            print("无「物化列非空」因子，退出。")
            return

        # 幂等筛选：默认跳过最近评估过且未到刷新阈值的因子（--force 全量）
        todo = []
        for f in fs:
            if not args.force and f.get("last") and f["last"] > cutoff:
                print(f"  跳过 {f['id']}：最近验证 {f['last']}（<{args.max_days}天，幂等）")
                continue
            todo.append(f)
        if not todo:
            print(f"全部 {len(fs)} 个有物化列因子均处于幂等刷新窗口内（最近验证≤{args.max_days}天），无待评估。")
            return
        print(f"待评估因子：{len(todo)} / {len(fs)}（有物化列总 {len(fs)}）")

        # 核心因子一次载入（近1年窗口，全因子复用）
        core = _load_core_once(con, (today - timedelta(days=_Y1_WIN + 5)).isoformat())
        if core is None or core.empty:
            print("主库 因子.核心因子 无近1年数据，无法计算次日收益，退出。")
            return

        done, skipped = 0, 0
        for f in todo:
            fid = f["id"]
            r = evaluate_one(bt, con, fid, f["name"], f["col"], core, today)
            if not r.get("可评估"):
                skipped += 1
                print(f"  [跳过·{r.get('原因')}] {fid}")
                if not args.dry_run:
                    _write_back(bt, r, now_ts)
                continue
            h = r.get("健康等级", "?")
            print(f"  [评估] {fid:<18} 阶段={f['stage']:<8} IC={r['IC值']} IR={r['IR值']} "
                  f"近1月IC={r['近1月IC']} 覆盖={r['数据覆盖度']} 换手月均={r['换手率月均']} "
                  f"衰减={r['衰减斜率']} 拥挤={r['拥挤度']} 样本={r['样本量']} | {h}")
            if not args.dry_run:
                _write_back(bt, r, now_ts)
            done += 1
        if not args.dry_run:
            bt.commit()

        # 终审审计：评估快照主键重复=0；生命周期.因子 评估列非空统计
        print(f"\n完成。评估 {done} / 跳过无样本 {skipped}，耗时 {round(time.time()-t0, 1)}s")
        if not args.dry_run:
            dup = bt.execute(
                "SELECT COUNT(*)-COUNT(DISTINCT (因子ID,快照时间)) FROM 生命周期.因子评估快照").fetchone()[0]
            tot = bt.execute("SELECT COUNT(*) FROM 生命周期.因子评估快照").fetchone()[0]
            print(f"  因子评估快照 总行 {tot}，主键重复 {dup} ({'PASS' if dup == 0 else 'FAIL'})")
            n_ic = bt.execute("SELECT COUNT(*) FROM 生命周期.因子 WHERE IC值 IS NOT NULL").fetchone()[0]
            n_ir = bt.execute("SELECT COUNT(*) FROM 生命周期.因子 WHERE IR值 IS NOT NULL").fetchone()[0]
            n_col = bt.execute("SELECT COUNT(*) FROM 生命周期.因子 WHERE 物化列 IS NOT NULL AND 物化列<>''").fetchone()[0]
            print(f"  生命周期.因子：IC非空 {n_ic} / IR非空 {n_ir} / 有物化列 {n_col}")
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
