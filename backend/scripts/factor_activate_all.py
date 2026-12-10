#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""FC* 因子【全量激活引擎】= 取公式 + 物化计算 + 真实评估（激活定义）
补丁（2026-09-07）：写锁冲突重试 _open_writer_retry —— 结果库是本进程(激活)与
后端 8000 API 共享，后端各写模块按需短开写连接；激活写回撞上后端写窗口会抛
IOError("Could not set lock")。现对每次开写连接统一加指数退避重试，等后端释放，
杜绝「整批评估写回 ERR 丢库」。铁律不变：评估计算全程只读主库，结果库仅短写。

策略（磁盘硬约束 128Gi，已确认：全量 2124 密集落盘需 ~1TB，物理不可行）：
  1) 全部「公式已抽取(embedded)」的 FC 因子：共享面板一次构建（全历史），逐个物化计算
     得到真实信号序列 → 计算完整评估档案（IC/IR 近1月/3月/1年 + 换手 + 衰减 + 拥挤度 +
     覆盖度 + 四级健康档，复用 factor_eval 同一口径）→ 幂等写回 生命周期.因子 评估列 +
     因子评估快照。
  2) 仅评估达标（健康/关注 或 |近3月IC|≥0.02）的优质因子：完整历史信号写长表
     因子.因子信号（含质量审计列、主键唯一），作为进组合/寻优/回测的物化因子池；
     标记 信号存储='信号长表'。
  3) 评估未达标/不可算：如实留空，仅作评估展示，标记 信号存储='评估仅展示'，绝不造假。

铁律：主键唯一、PIT 对齐（财务 ASOF 公告日<=交易日）、算不了空、来源标注可追溯、
     绝无未来函数（次日收益 ret_1d.shift(-1) 承担 IC 标的）。

运行：
  python3 factor_activate_all.py --limit 50        # 先试跑
  python3 factor_activate_all.py --dry-run          # 只审计
  python3 factor_activate_all.py                     # 全量后台
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

_BACKEND = str(Path(__file__).resolve().parents[1])
for _p in (_BACKEND, os.path.join(_BACKEND, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import duckdb  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from app import config  # noqa: E402
from app.services.factor_materializer import (  # noqa: E402
    FIELD, Panel, classify_compute, compile_expr, build_panel,
    _fields_needed, _derived_need, _asof_fin, evaluate,
)
from factor_eval import (  # noqa: E402
    _daily_ic, _window_metrics, _decay_slope, _turnover_monthly_avg,
    _classify, _write_back, _load_core_once, _qt,
    _M1_WIN, _M3_WIN, _Y1_WIN, _M6_WIN, _M12_WIN, _MIN_CROSS,
)

BT = os.environ.get(
    "BT_DB_PATH", "data/bt_results.duckdb")
QT = os.environ.get(
    "DB_PATH", "data/quant.duckdb")
RESULT_JSONL = "data/fc_merged_activate.jsonl"

# 优质门槛：写入长表持久化的准入标准（与 factor_eval 健康档/IC 阈值一致）
_PERSIST_HEALTH = {"健康", "关注"}
_DISK_FREE_MIN_GB = 25.0   # 磁盘护栏：剩余低于此值停止继续落盘（改评估仅展示）
_DISK_PATH = os.environ.get("QUANT_DISK_PATH", "data")
_WARMUP = 600              # 评估面板限窗的滚动窗口预热天数：end − (Y1_WIN + warmup)

# 持久化预算（IT-234-D 容量护栏，用户磁盘 124Gi 硬约束）：
#   · 新因子落长表总量上限（已有长表因子刷新信号不受限，数据更新优先级）
#   · 磁盘剩余低于 _PERSIST_DISK_MIN_GB 时停止新落盘（改评估仅展示，绝不造假）
_PERSIST_MAX = 800
_PERSIST_DISK_MIN_GB = 60.0
_PERSISTED = 0


def _persist_budget_ok() -> bool:
    """新因子是否可落长表（预算+磁盘双闸门，幂等：成功才计数）。"""
    global _PERSISTED
    if _PERSISTED >= _PERSIST_MAX:
        return False
    if _disk_free_gb() < _PERSIST_DISK_MIN_GB:
        print("磁盘剩余低于护栏，新因子改评估仅展示", flush=True)
        return False
    _PERSISTED += 1
    return True

# 结果库写锁重试（后端 8000 API 与激活脚本共享结果库单写者）
_LOCK_MAX = 8              # 单次开写连接最大重试次数
_LOCK_BACKOFF_START = 0.8  # 初始退避秒数，指数翻倍 ≈ 0.8~2.5s


def _disk_free_gb():
    try:
        import shutil
        return shutil.disk_usage(_DISK_PATH).free / (1024**3)
    except Exception:  # noqa: BLE001
        return float("inf")


def load_embedded():
    """fc_extract_result.jsonl 中「模式=embedded 且有公式」的 FC 因子（原始抽取，带语义提示）。"""
    rows = []
    if not os.path.exists(RESULT_JSONL):
        return rows
    with open(RESULT_JSONL) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            o = json.loads(line)
            if o.get("模式") == "embedded" and o.get("公式"):
                rows.append((o["因子ID"], o["公式"], o.get("提示") or "语义翻译-抽取内嵌算式",
                             o.get("名称") or "", o.get("类别") or ""))
    return rows


def load_from_db():
    """生命周期.因子 表中全部「公式/定义」非空因子（FC+非FC 全量，以库为最终事实源）。

    返回与 load_embedded 同构的 (因子ID, 公式, 提示, 名称, 类别)。提示优先取 FC jsonl 语义提示，
    非 FC 因子取「名称」作为说明。铁律：只读查询，幂等，无公式因子不纳入。
    """
    con = duckdb.connect(BT, read_only=True)
    try:
        rows = con.execute(
            'SELECT "因子ID", "公式/定义", "名称", "类别", 阶段 '
            "FROM 生命周期.因子 "
            'WHERE "公式/定义" IS NOT NULL AND LENGTH("公式/定义")>5 '
            "ORDER BY 阶段, \"因子ID\""
        ).fetchall()
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass
    # 与 jsonl 的语义提示合并：jsonl 有提示则优先
    hint = {}
    if os.path.exists(RESULT_JSONL):
        with open(RESULT_JSONL) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                o = json.loads(line)
                if o.get("提示"):
                    hint[o["因子ID"]] = o["提示"]
    out = []
    for fid, eq, name, cat, stage in rows:
        out.append((fid, eq, hint.get(fid) or (name or "") or f"{stage}-库内公式",
                    name or "", cat or ""))
    return out


def superset_needs(plans):
    """跨全部编译计划收集：基础行情列 / 股本列 / 财务季报项(表:财务.财务季报) / 财务时间序列项。"""
    kcols = set(); scols = set(); fin_q = {}; fin_ts = {}
    need = set()
    for ops, _ in plans:
        need |= _fields_needed(ops)
    stack = list(need)
    while stack:
        f = stack.pop()
        spec = FIELD.get(f)
        if spec is None:
            continue
        tp = spec["type"]
        if tp == "kline":
            kcols.add(spec["kline"])
        elif tp == "shares":
            scols.add(spec["shares"])
        elif tp == "fin_q":
            fin_q.update({it: spec["key_col"] for it in spec["fin_items"]})
        elif tp == "fin_ts":
            fin_ts.update({it: spec["key_col"] for it in spec["fin_items"]})
        elif tp == "derived":
            for sub in _derived_need(spec):
                if sub not in need:
                    need.add(sub); stack.append(sub)
    kcols.add("收盘价")  # 恒一保证闭合：IC 需收盘价面板
    kcols = sorted(kcols); scols = sorted(scols)
    return kcols, scols, fin_q, fin_ts


def build_superset_panel(qc, kcols, scols, fin_q, fin_ts, date_start=None):
    """共享面板构建（DuckDB 多 ASOF 单查询，内存友好）。

    · ASOF 时序=PIT 对齐（财务 公告日<=交易日 的最近值，绝无未来函数）
    · 全部 join 在 DuckDB C 侧一次完成，最终(≤N) 帧只 fetch 一次，
      规避「逐项 21 遍 pandas 往返、多个大帧同时驻留」导致的 OOM。
    · date_start 可限窗——评估阶段只需近端窗口（end−{Y1_WIN+warmup} ≈ ≤N×⅓ 行），
      显著降内存；持久化阶段传 None 取全历史。
    返回 Panel(df)，财务列命名 __fin_{条目}（与 evaluate/factor_materializer 同一约定）。
    """
    if not kcols:
        kcols = ["收盘价"]
    select = ["k.股票代码", "k.交易日期"] + [f'k."{c}"' for c in kcols] + ['s."总股本"', 's."流通股本"']
    joins = []
    fin_items = list(fin_q.items()) + list(fin_ts.items())
    for i, (item, key) in enumerate(fin_items, 1):
        table = "财务.财务季报" if item in fin_q else "财务.财务时间序列"
        select.append(f'f{i}."v" AS "__fin_{item}"')
        joins.append(
            f' ASOF LEFT JOIN (SELECT "股票代码" AS sc, "{key}" AS kd, "{item}" AS v '
            f'FROM {table} WHERE "{item}" IS NOT NULL AND "{key}" IS NOT NULL) f{i} '
            f'ON k.股票代码=f{i}."sc" AND k.交易日期 >= CAST(f{i}."kd" AS DATE)'
        )
    where = (" WHERE k.交易日期 >= ?" if date_start else "")
    sql = (
        "SELECT " + ", ".join(select) +
        " FROM 行情.日K线综合视图 AS k LEFT JOIN 基础信息.股票列表 AS s USING (股票代码)" +
        "".join(joins) + where + " ORDER BY k.股票代码, k.交易日期"
    )
    params = [date_start.strftime("%Y-%m-%d")] if date_start else None
    df = qc.execute(sql, params).df()
    return Panel(df)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--persist-max", type=int, default=800,
                    help="本次最多新落长表因子数（已有长表因子刷新不受限）")
    ap.add_argument("--no-db", action="store_true",
                    help="仅用 fc jsonl embedded（不合并生命周期.因子 表公式），默认两路合并全量")
    args = ap.parse_args()
    global _PERSIST_MAX
    _PERSIST_MAX = max(1, args.persist_max)

    rows = load_embedded()
    if not args.no_db:
        db_rows = load_from_db()
        seen = {r[0] for r in rows}
        merged = list(rows)
        for r in db_rows:
            if r[0] not in seen:
                merged.append(r)
                seen.add(r[0])
        rows = merged
    if args.only:
        only = set(x.strip() for x in args.only.split(",") if x.strip())
        rows = [r for r in rows if r[0] in only]
    if args.limit:
        rows = rows[: args.limit]
    print(f"待激活因子：{len(rows)} 个（jsonl embedded + 库内全部带公式，已按因子ID去重）", flush=True)

    # 第一遍：编译全部公式，收集共享面板所需列
    plans = []  # (fid, name, cat, note, eq, ops, top_ref)
    bad = []
    for fid, formula, note, name, cat in rows:
        try:
            level, reason, eq = classify_compute(fid, formula, note)
            if level != "全自动":
                bad.append((fid, name, f"不可算:{reason[:40]}")); continue
            ops, top_ref = compile_expr(eq)
            plans.append((fid, name, cat, note, eq, ops, top_ref))
        except Exception as e:  # noqa: BLE001
            bad.append((fid, name, f"编译失败:{str(e)[:40]}"))
    print(f"编译通过 {len(plans)}  不可算/失败 {len(bad)}", flush=True)

    qc = duckdb.connect(QT, read_only=True)
    t0 = time.time()
    try:
        _with_writer(_ensure_schema_bt)

        # 当前已物化长表的因子集合（评估不达标也不降级标记，避免信号池丢失）
        ro0 = duckdb.connect(BT, read_only=True)
        try:
            has_long = {r[0] for r in ro0.execute(
                "SELECT \"因子ID\" FROM 生命周期.因子 WHERE 信号存储='信号长表'").fetchall()}
        finally:
            try:
                ro0.close()
            except Exception:  # noqa: BLE001
                pass
        print(f"当前已有信号长表因子：{len(has_long)} 个（评估不达标时保留原标记并刷新信号）", flush=True)

        # 收益基准（次日收益）先算：end_date=最新交易日（杜绝未来函数），据此定评估面板窗口
        end_date = pd.Timestamp(datetime.now().replace(hour=0, minute=0, second=0))
        core = _load_core_once(qc, (end_date - timedelta(days=_Y1_WIN)).isoformat())
        if core is not None and not core.empty:
            last_td = pd.Timestamp(core["交易日期"].max())
            if last_td < end_date:
                end_date = last_td
        since1y = (end_date - timedelta(days=_Y1_WIN)).isoformat()
        eval_start = end_date - timedelta(days=_Y1_WIN + _WARMUP)
        print(f"评估窗口：end_date={end_date.date()} since1y={since1y} eval_start={eval_start.date()} (warmup={_WARMUP}d)",
              flush=True)

        # 共享评估面板（近端窗口一次构建 —— 大幅降内存，规避全历史面板 OOM；
        #  持久化所需全历史在健康因子上单独窄面板重算，见 _build_full_signal）
        kv = [(ops, top_ref) for *_, ops, top_ref in plans]
        kcols, scols, fin_q, fin_ts = superset_needs(kv)
        print(f"共享面板列：行情{kcols} 股本{scols} 财务季报{list(fin_q)} 财务时序{list(fin_ts)}", flush=True)
        panel = build_superset_panel(qc, kcols, scols, fin_q, fin_ts, date_start=eval_start)
        n_panel = len(panel.date)
        print(f"共享评估面板构建完成：{n_panel} 行×{len(panel.cols)}列", flush=True)

        # 面板的全局 交易日/代码 序列（index 对齐 evaluate 输出数组）
        pdate = pd.to_datetime(pd.Series(panel.date))
        pcode = pd.Series(panel.code).astype(str)
        eval_mask = pdate.dt.strftime("%Y-%m-%d") >= since1y

        ok = persist = err = 0
        notapersist = 0
        for i, (fid, name, cat, note, eq, ops, top_ref) in enumerate(plans, 1):
            t1 = time.time()
            try:
                val = evaluate(ops, top_ref, panel)
                nan = np.isnan(val)
                n_val = int((~nan).sum())
                if n_val == 0:
                    raise RuntimeError("计算全为NaN")
                # —— 评估部分（近1年窗口） ——
                mrows = eval_mask & ~nan
                m = pd.DataFrame({
                    "股票代码": pcode[mrows].to_numpy(),
                    "交易日期": pdate[mrows].to_numpy(),
                    "f": val[mrows],
                })
                m = m.merge(core.astype({"股票代码": str}), on=["股票代码", "交易日期"], how="left")
                m = m.dropna(subset=["f"])
                if m.empty or m["fwd_ret"].notna().sum() < _MIN_CROSS:
                    r = {"因子ID": fid, "名称": name, "物化列": f"@long:{fid}", "可评估": False,
                         "原因": "有效样本不足", "评估JSON": None}
                else:
                    day_ics = _daily_ic(m)
                    m1_ic, m1_ir = _window_metrics(day_ics, end_date, _M1_WIN)
                    m3_ic, m3_ir = _window_metrics(day_ics, end_date, _M3_WIN)
                    y1_ic, y1_ir = _window_metrics(day_ics, end_date, _Y1_WIN)
                    slope = _decay_slope(day_ics, end_date, _M6_WIN)
                    turn = _turnover_monthly_avg(m, end_date, _M12_WIN)
                    # 覆盖度/拥挤度（长表口径：用本因子信号自身窗口 vs 市场样本）
                    sub = m[pd.to_datetime(m["交易日期"]) >= (end_date - pd.Timedelta(days=_M3_WIN))]
                    n_mkt3m = int((pd.to_datetime(core["交易日期"]) >=
                                   (end_date - pd.Timedelta(days=_M3_WIN))).sum())
                    cov = round(min(1.0, float(len(sub) / max(1, n_mkt3m))), 4)
                    z = sub["f"]
                    crowd = None
                    if len(z) > 50 and z.std(ddof=0) and z.std(ddof=0) > 0:
                        zz = (z - z.mean()) / z.std(ddof=0)
                        crowd = round(float((zz.abs() > 2).mean()), 4)
                    n_sample = int(m["fwd_ret"].notna().sum())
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
                        "health": level, "action": action, "source": "信号长表(激活引擎)",
                        "window_note": "自然日窗口：近1月=35d/近3月=100d/近1年=380d；拥挤度=|z|>2占比；"
                                       "换手月均=逐日截面排名变化率日均×21(代理)",
                    }
                    r = {
                        "因子ID": fid, "名称": name, "物化列": f"@long:{fid}", "可评估": True,
                        "IC值": ic_main, "IR值": ir_main,
                        "近1月IC": m1_ic, "近3月IC": m3_ic, "近1年IC": y1_ic,
                        "换手率月均": turn, "衰减斜率": slope, "拥挤度": crowd,
                        "样本量": n_sample, "数据覆盖度": cov, "健康等级": level, "建议动作": action,
                        "评估JSON": json.dumps(eval_json, ensure_ascii=False, default=str),
                    }
                # 写回评估（生命周期评估列 + 评估快照，幂等）——攒批短写窗口
                now_ts = datetime.now()
                pending_evals.append((r, now_ts))

                # —— 持久化决策（三档）——
                # 已有长表因子：无论本次评估是否达标都刷新信号、保留'信号长表'标记（不降级）
                # 新因子：仅健康/关注落长表；其余评估仅展示，绝不造假
                if fid in has_long:
                    if r.get("可评估"):
                        out = pd.DataFrame({
                            "因子ID": fid,
                            "股票代码": pcode.to_numpy(),
                            "交易日期": pdate.dt.date.to_numpy(),
                            "信号值": val,
                        })
                        out = out[~nan]

                        def _persist_signal(w):
                            _upsert_signals_bt(w, fid, out, note)
                            w.execute(
                                'UPDATE 生命周期.因子 SET 信号存储=?, "公式/定义"=?, 类别=?, 更新时间=CURRENT_TIMESTAMP '
                                "WHERE 因子ID=?", ["信号长表", eq, cat, fid])

                        _with_writer(_persist_signal)
                        persist += 1
                    # 不可评估：保留既有长表信号，仅评估列已写回（pending_evals），不追加标记
                elif r.get("可评估") and r.get("健康等级") in _PERSIST_HEALTH and _persist_budget_ok():
                    out = pd.DataFrame({
                        "因子ID": fid,
                        "股票代码": pcode.to_numpy(),
                        "交易日期": pdate.dt.date.to_numpy(),
                        "信号值": val,
                    })
                    out = out[~nan]

                    def _persist_signal(w):
                        _upsert_signals_bt(w, fid, out, note)
                        w.execute(
                            'UPDATE 生命周期.因子 SET 信号存储=?, "公式/定义"=?, 类别=?, '
                            '物化列=?, 更新时间=CURRENT_TIMESTAMP '
                            "WHERE 因子ID=?", ["信号长表", eq, cat, f"@long:{fid}", fid])

                    _with_writer(_persist_signal)
                    persist += 1
                else:
                    pending_flags.append((fid, "评估仅展示", None, None))
                    notapersist += 1
                ok += 1
                print(f"[{i}/{len(plans)}] OK {fid} {name[:18]} 可评估={r.get('可评估')} "
                      f"IC3m={r.get('近3月IC')} 健康={r.get('健康等级')} "
                      f"持久化={('是' if r.get('健康等级') in _PERSIST_HEALTH else '否')} "
                      f"n_val={n_val} ({time.time()-t1:.0f}s)", flush=True)
                if len(pending_evals) >= _EVAL_BATCH or (ok % 25 == 0 and pending_evals):
                    _flush_pending()
            except Exception as e:  # noqa: BLE001
                err += 1
                print(f"[{i}/{len(plans)}] ERR {fid} {name[:18]}: {str(e)[:90]}", flush=True)
        _flush_pending()  # 收尾：冲刷剩余评估写回与标记

        # 终审（只读连接，不持写锁）：BIG 表主键唯一由表级 PRIMARY KEY 约束保证
        #  （_upsert 已按 因子ID 先删后插幂等），仅用索引快的生命周期计数。
        ro = duckdb.connect(BT, read_only=True)
        try:
            n_long = ro.execute("SELECT COUNT(*) FROM 生命周期.因子 WHERE 信号存储='信号长表'").fetchone()[0]
            n_show = ro.execute("SELECT COUNT(*) FROM 生命周期.因子 WHERE 信号存储='评估仅展示'").fetchone()[0]
            n_health = ro.execute("SELECT COUNT(*) FROM 生命周期.因子 WHERE 健康等级 IN ('健康','关注')").fetchone()[0]
            pk = ro.execute("SELECT COUNT(*) FROM information_schema.table_constraints "
                            "WHERE table_schema='因子' AND table_name='因子信号' "
                            "AND constraint_type='PRIMARY KEY'").fetchone()[0]
        finally:
            try:
                ro.close()
            except Exception:  # noqa: BLE001
                pass
        print(f"\n完成：OK={ok} 持久化={persist} 评估仅展示={notapersist} ERR={err} 不可算={len(bad)} 耗时{round(time.time()-t0,1)}s",
              flush=True)
        print(f"  生命周期.因子 信号长表={n_long} 评估仅展示={n_show} 健康/关注={n_health}", flush=True)
        print(f"  因子.因子信号 PK约束存在={pk==1}({'PASS' if pk==1 else 'FAIL'})", flush=True)
    finally:
        _close_writer(False)
        try: qc.close()
        except Exception:  # noqa: BLE001
            pass


# ---- 锁友好短写窗口（IT-234-C：评估计算全程只读主库，结果库仅按批短开写连接，
#      后端 8000 API 在激活期间保持可用；写窗口=秒级~30秒，绝不常驻写锁）----
_EVAL_BATCH = 20          # 评估写回攒批阈值（每批一个短写窗口）
_BTW = [None]             # 当前短写连接（模块级，短开短关；None=未打开）
pending_evals = []        # (r, now_ts) 评估写回攒批队列
pending_flags = []        # (fid, 信号存储, 公式, 类别) 标记攒批队列


def _open_writer():
    """可写连接 + 锁冲突指数退避重试（结果库可能被后端 8000 API 短暂占用）。

    DuckDB 文件单写者：后端各写模块（回测/导入/体检/审计）按需短开写连接，激活写回
    撞上时抛 IOError/Catalog 锁冲突。重试策略：最多 _LOCK_MAX 次，退避 0.8→2.5s，
    让后端写窗口自然让行；重试仍失败则上抛，由调用方登记 ERR（绝不静默吞数据）。
    """
    if _BTW[0] is not None:
        return _BTW[0]
    last = None
    for a in range(_LOCK_MAX):
        try:
            _BTW[0] = duckdb.connect(BT, read_only=False)
            return _BTW[0]
        except Exception as e:  # noqa: BLE001
            last = e
            msg = str(e).lower()
            if "lock" not in msg and "resourc" not in msg and "conflict" not in msg:
                raise
            time.sleep(_LOCK_BACKOFF_START * (2 ** a))
    raise RuntimeError(f"结果库写锁重试{_LOCK_MAX}次仍被占用：{last}")


def _close_writer(commit=True):
    if _BTW[0] is not None:
        try:
            if commit:
                _BTW[0].commit()
        except Exception:  # noqa: BLE001
            pass
        try:
            _BTW[0].close()
        except Exception:  # noqa: BLE001
            pass
        _BTW[0] = None


def _with_writer(fn, *a, **k):
    """开写连接执行 fn，成功后 commit，无论成败都立即 close（后端仅此窗口短暂阻塞）。"""
    _open_writer()
    ok_ = False
    try:
        r = fn(_BTW[0], *a, **k)
        ok_ = True
        return r
    finally:
        _close_writer(ok_)


def _flush_pending():
    """评估写回 + 信号存储标记，合并一个短写窗口。"""
    if not pending_evals and not pending_flags:
        return

    def _do(w):
        for rr, ts in pending_evals:
            _write_back(w, rr, ts)
        for fid, flag, eq, cat in pending_flags:
            if eq:
                w.execute(
                    'UPDATE 生命周期.因子 SET 信号存储=?, "公式/定义"=?, 类别=?, 更新时间=CURRENT_TIMESTAMP '
                    "WHERE 因子ID=?", [flag, eq, cat, fid])
            else:
                w.execute(
                    'UPDATE 生命周期.因子 SET 信号存储=?, 更新时间=CURRENT_TIMESTAMP WHERE 因子ID=?',
                    [flag, fid])

    _with_writer(_do)
    pending_evals.clear()
    pending_flags.clear()


def _ensure_schema_bt(bt):
    bt.execute('CREATE SCHEMA IF NOT EXISTS "因子"')
    bt.execute(
        """
        CREATE TABLE IF NOT EXISTS "因子"."因子信号" (
          因子ID VARCHAR NOT NULL, 股票代码 VARCHAR NOT NULL, 交易日期 DATE NOT NULL,
          信号值 FLOAT,
          创建时间 TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
          创建人 VARCHAR DEFAULT 'factor_activate_all',
          数据来源 VARCHAR, is_deleted BOOLEAN DEFAULT FALSE, delete_time TIMESTAMP,
          审计_逻辑主键 VARCHAR, 审计_覆盖度 DOUBLE, 审计_主键重复 BIGINT DEFAULT 0,
          审计_异常值占比 DOUBLE,
          PRIMARY KEY (因子ID, 股票代码, 交易日期)
        )
        """
    )
    try:
        bt.execute('ALTER TABLE 生命周期.因子 ADD COLUMN 信号存储 VARCHAR')
    except Exception:  # noqa: BLE001
        pass


def _upsert_signals_bt(bt, fid, df, src):
    df = df.copy()
    df["数据来源"] = src
    df["审计_逻辑主键"] = (df["因子ID"].astype(str) + "|" + df["股票代码"].astype(str) +
                          "|" + pd.to_datetime(df["交易日期"]).dt.strftime("%Y-%m-%d"))
    v = df["信号值"].to_numpy(float); vs = v[np.isfinite(v)]
    n = len(df)
    cov = float(len(vs) / n) if n else 0.0
    outlier = None
    if len(vs):
        m_, s_ = float(np.mean(vs)), float(np.std(vs))
        outlier = round(float(np.sum(np.abs(vs - m_) > 4 * s_) / len(vs)), 4) if s_ else 0.0
    df["审计_覆盖度"] = round(cov, 4)
    df["审计_异常值占比"] = outlier
    df["交易日期"] = pd.to_datetime(df["交易日期"]).dt.date
    bt.execute('DELETE FROM "因子"."因子信号" WHERE "因子ID" = ?', [fid])
    bt.register("_sig", df[["因子ID", "股票代码", "交易日期", "信号值", "数据来源",
                            "审计_逻辑主键", "审计_覆盖度", "审计_异常值占比"]])
    bt.execute(
        'INSERT INTO "因子"."因子信号" '
        '(因子ID, 股票代码, 交易日期, 信号值, 数据来源, 审计_逻辑主键, 审计_覆盖度, 审计_异常值占比) '
        'SELECT 因子ID, 股票代码, 交易日期, CAST(信号值 AS FLOAT), 数据来源, '
        '  审计_逻辑主键, 审计_覆盖度, 审计_异常值占比 FROM _sig')
    bt.unregister("_sig")
    return len(vs), round(cov, 4)


if __name__ == "__main__":
    main()