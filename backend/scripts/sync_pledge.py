#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT231-B1 资金流.股权质押 同步脚本（单日增量 + 多日历史回填）
=============================================================
数据源 = akshare 东财口径（东方财富·数据中心·上市公司质押比例 stock_gpzy_pledge_ratio_em）
  接口按 TRADE_DATE 过滤返回「全市场某交易日质押比例快照」（每股一行：质押比例/质押股数/市值/笔数）。
  用于画布 pledge 组件「剔除高质押风险股」选股过滤。

诚实合规约束（IT231-B1-NOTE-PLEDGE）
  * 东财质押接口为「按周披露」的稀疏快照源（**非每日**）：实测快照日 = 每周最后交易日 ∪ 月末，
    2024-06-07~2026-09-24 共 120 个快照日、约 2200 行/日；相邻间隔以 7 天为主（101/119 处），
    仅有的 3 处长断口(11/11/14 天)全部是长假(国庆/春节)无交易日。
    故「按自然交易日逐日回填」必然大面积空返回——这是**源端披露口径**，不是数据缺口；
    评估覆盖率时分母应取「周数」而非「交易日数」（近 12 个月 51 个快照日 / 约 51.7 周 ≈ 98.6%）。
  * 偶发某日 result=None/瞬时断供。脚本绝不伪造缺失日：能拿到真实快照的交易日才落库，
    断供/无数据日如实跳过并记录，绝不补 0、绝不造伪历史序列。
  * 回填目标日期 = 行情.交易日历 中的真实交易日（复用全局交易日历，语义唯一，不臆造自然日）。
  * 单源（akshare/东财），不在 mootdx/pytdx 之内——东财独有另类数据集，如实标注 single-source。
  * UPSERT 唯一键 (股票代码, 交易日期)，staging 审计 + 终审重复=0，幂等，绝不重复。
  * 落库前备份到 backup_IT229/。

字段单位（东财口径原文）：质押比例(%)=累计，质押股数=万股，质押市值=万元，质押笔数=笔，
  无限售/限售股质押数=万股，近一年涨跌幅=%。原值直存，不改口径、不换算。

用法：
  python3 sync_pledge.py --dry-run                 # 仅演练单日增量，不落库
  python3 sync_pledge.py                           # 默认：单日增量同步最新可得交易日快照（日更入口）
  python3 sync_pledge.py --backfill-months 12      # 回填近12个月（源按周披露，仅周度快照日有数，其余诚实跳过）
  python3 sync_pledge.py --backfill-months 12 --dry-run   # 演练回填计划：枚举交易日+预估，不落库
  python3 sync_pledge.py --dates 2026-09-11,2026-09-18,2026-09-24   # 显式日期回填（闭合日历之外漏数日）
  python3 sync_pledge.py --dates 2026-09-24 --force   # 强制重拉指定日（修复源端半量返回造成的残日）

为什么需要 --dates（根因记录 2026-09-27）：
  --backfill-months 的日期源是 行情.交易日历。若交易日历本身滞后（本次实测停在 2026-09-04），
  则日历之后的「真实可得快照日」永远进不了回填范围 —— 不是东财没数据，是枚举源没覆盖到。
  实测 2026-09-11/09-18/09-24 各约 2210~2212 行真实可得却被漏掉。
  --dates 绕开日历按显式日期直取，作为「日历滞后」场景的兜底入口；幂等、可重复跑。
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time

import duckdb

_syspath_backup = list(sys.path)
sys.path = [p for p in sys.path if "inspect" not in p.lower()]
import akshare as ak  # noqa: E402

sys.path = _syspath_backup

DB = "data/quant.duckdb"
BAK_DIR = "data/pipeline_scripts/backup_IT229"
TABLE = "资金流.股权质押"
BAK_FILE = os.path.join(BAK_DIR, f"pledge_{dt.date.today().strftime('%Y%m%d')}.csv")
MAX_BACK_DAYS = 12        # 单日增量：回退最多找 12 天内的最新可得交易日
MAX_RETRY = 3             # 对接口瞬时限流/断供做重试（东财偶发 NoneType 属瞬态）
RETRY_SLEEP = 1.5         # 秒

# 东财质押快照字段 → 入库列（口径原文，见模块 docstring）
_FIELDS = [
    "股票代码", "股票简称", "所属行业", "所属行业代码",
    "质押比例", "质押股数", "质押市值", "质押笔数",
    "无限售股质押数", "限售股质押数", "近一年涨跌幅",
]
_COLS = "交易日期, 股票代码, 股票简称, 所属行业, 所属行业代码, 质押比例, 质押股数, 质押市值, 质押笔数, 无限售股质押数, 限售股质押数, 近一年涨跌幅"


def _num(v):
    try:
        if v is None or (isinstance(v, float) and v != v):
            return None
        f = float(v)
        return int(f) if f == int(f) else f
    except Exception:  # noqa: BLE001
        return None


def fetch_snapshot(date: str) -> tuple[list[dict], str]:
    """拉取指定交易日(YYYYMMDD)的全市场质押快照。返回 (rows, 实际交易日期ISO)。

    无该日数据 result=None 即抛异常 → 一律视为该日断供返回 ([], None)，绝不异常冒泡。
    """
    rows = []
    actual = None
    for _ in range(MAX_RETRY):
        try:
            df = ak.stock_gpzy_pledge_ratio_em(date=date)
            if df is None or df.empty:
                return [], None
            for _, r in df.iterrows():
                code = str(r.get("股票代码", "")).strip()
                if not code.isdigit() or len(code) != 6:
                    continue
                rows.append({
                    "股票代码": code,
                    "股票简称": str(r.get("股票简称", "")).strip(),
                    "所属行业": str(r.get("所属行业", "")).strip(),
                    "所属行业代码": str(r.get("所属行业代码", "")).strip(),
                    "质押比例": _num(r.get("质押比例")),
                    "质押股数": _num(r.get("质押股数")),
                    "质押市值": _num(r.get("质押市值")),
                    "质押笔数": _num(r.get("质押笔数")),
                    "无限售股质押数": _num(r.get("无限售股质押数")),
                    "限售股质押数": _num(r.get("限售股质押数")),
                    "近一年涨跌幅": _num(r.get("近一年涨跌幅")),
                })
            d = str(r.get("交易日期", ""))[:10]
            actual = d if len(d) == 10 else f"{date[:4]}-{date[4:6]}-{date[6:]}"
            return rows, actual
        except Exception:  # noqa: BLE001  瞬时限流/断供 → 重试
            time.sleep(RETRY_SLEEP)
    return [], None


def _rec_tuple(actual, r):
    return (actual, r["股票代码"], r["股票简称"], r["所属行业"], r["所属行业代码"],
            r["质押比例"], r["质押股数"], r["质押市值"], r["质押笔数"],
            r["无限售股质押数"], r["限售股质押数"], r["近一年涨跌幅"])


def backup(con):
    os.makedirs(BAK_DIR, exist_ok=True)
    con.execute(f"COPY (SELECT * FROM {TABLE}) TO '{BAK_FILE}' (FORMAT CSV, HEADER)")
    print(f"[备份] {TABLE} → {BAK_FILE}")


def _upsert(con, recs, dry_run):
    """把 recs(12元组列表) UPSERT 进主表。沿用 staging→UPDATE(COALESCE)+INSERT(仅新增) 保守模式：
    不覆盖主表已有值的可靠字段、绝不重复。返回 (已存在, 新增) 行数。"""
    stg = "_staging_pledge"
    con.execute(f"DROP TABLE IF EXISTS {stg}")
    # 必须显式带 PRIMARY KEY：INSERT OR REPLACE(upsert) 需 UNIQUE/PK 冲突列；
    # 用 CREATE TABLE AS ... WHERE 1=0 复制结构会丢失 PK，导致 BinderError。
    con.execute(f"""
        CREATE TABLE {stg}(
            交易日期 DATE, 股票代码 VARCHAR, 股票简称 VARCHAR,
            所属行业 VARCHAR, 所属行业代码 VARCHAR,
            质押比例 DOUBLE, 质押股数 DOUBLE, 质押市值 DOUBLE, 质押笔数 BIGINT,
            无限售股质押数 DOUBLE, 限售股质押数 DOUBLE, 近一年涨跌幅 DOUBLE,
            PRIMARY KEY (股票代码, 交易日期))
    """)
    con.executemany(f"INSERT OR REPLACE INTO {stg} ({_COLS}) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", recs)

    dup = con.execute(
        f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {stg} GROUP BY 1,2 HAVING COUNT(*)>1)"
    ).fetchone()[0]
    n_stage = con.execute(f"SELECT COUNT(*) FROM {stg}").fetchone()[0]
    assert dup == 0, f"staging 重复 {dup}"
    print(f"[审计] 本次快照 {n_stage} 条, staging 重复 {dup}")

    if dry_run:
        con.execute(f"DROP TABLE IF EXISTS {stg}")
        return 0, n_stage

    backup(con)
    n_ins = con.execute(
        f"SELECT COUNT(*) FROM {stg} s LEFT JOIN {TABLE} t USING (股票代码,交易日期)"
        f" WHERE t.股票代码 IS NULL").fetchone()[0]
    n_upd = n_stage - n_ins
    con.execute(f"""
        UPDATE {TABLE} t SET
            股票简称 = s.股票简称, 所属行业 = s.所属行业, 所属行业代码 = s.所属行业代码,
            质押比例 = COALESCE(s.质押比例, t.质押比例),
            质押股数 = COALESCE(s.质押股数, t.质押股数),
            质押市值 = COALESCE(s.质押市值, t.质押市值),
            质押笔数 = COALESCE(s.质押笔数, t.质押笔数),
            无限售股质押数 = COALESCE(s.无限售股质押数, t.无限售股质押数),
            限售股质押数 = COALESCE(s.限售股质押数, t.限售股质押数),
            近一年涨跌幅 = COALESCE(s.近一年涨跌幅, t.近一年涨跌幅)
        FROM {stg} s
        WHERE t.股票代码 = s.股票代码 AND t.交易日期 = s.交易日期
    """)
    con.execute(f"""
        INSERT INTO {TABLE} ({_COLS})
        SELECT s.交易日期, s.股票代码, s.股票简称, s.所属行业, s.所属行业代码,
               s.质押比例, s.质押股数, s.质押市值, s.质押笔数,
               s.无限售股质押数, s.限售股质押数, s.近一年涨跌幅
        FROM {stg} s
        LEFT JOIN {TABLE} t USING (股票代码,交易日期)
        WHERE t.股票代码 IS NULL
    """)
    con.execute(f"DROP TABLE IF EXISTS {stg}")
    final_dup = con.execute(
        f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {TABLE} GROUP BY 1,2 HAVING COUNT(*)>1)"
    ).fetchone()[0]
    assert final_dup == 0, f"终审重复 {final_dup}"
    mx = con.execute(f"SELECT MAX(交易日期) FROM {TABLE}").fetchone()[0]
    print(f"[落库] 更新 {n_upd} 行, 新增 {n_ins} 行")
    print(f"[终审] {TABLE} 重复={final_dup}, 全表 {con.execute(f'SELECT COUNT(*) FROM {TABLE}').fetchone()[0]} 行, 最新 {mx} ✅")
    return n_upd, n_ins


def _run_single_increment(con, dry_run):
    """单日增量：从今天起回退 MAX_BACK_DAYS 天，取第一个非空快照 UPSERT。"""
    rows, actual, tried = [], None, []
    for k in range(0, MAX_BACK_DAYS):
        d = (dt.date.today() - dt.timedelta(days=k)).strftime("%Y%m%d")
        tried.append(d)
        rows, actual = fetch_snapshot(d)
        if rows:
            break
        time.sleep(0.3)
    if not rows:
        print(f"[断供] 近 {MAX_BACK_DAYS} 天({tried})东财质押接口均无可得数据，诚实不落库。")
        return
    print(f"[单日增量] 快照交易日 {actual}")
    _upsert(con, [_rec_tuple(actual, r) for r in rows], dry_run)


def _run_backfill(con, months, dry_run, force=False):
    """多日回填：枚举行情.交易日历 近 N 个月的每个真实交易日，逐日拉真实快照，累积后一次 UPSERT。
    断供日诚实跳过并记录；幂等（同日期重复跑不产生重复行）。
    跳过规则以「日期是否已存在」为粒度：只对整日缺失的日期自动续补；
    若某日曾部分落库（源端半量返回/中断），该日不会被自动修复，须用 --force 重拉。"""
    start = dt.date.today() - dt.timedelta(days=months * 31)
    cal = con.execute(
        f"SELECT 交易日期 FROM 行情.交易日历 WHERE 交易日期 BETWEEN ? AND ? ORDER BY 交易日期",
        [start.isoformat(), dt.date.today().isoformat()]).fetchall()
    if not cal:
        print(f"[回填] 交易日历近 {months} 个月无交易日，中断。")
        return
    all_dates = [str(r[0])[:10] for r in cal]
    # 幂等：跳过主表已覆盖的交易日（避免重复拉取/误覆盖）；--force 时忽略跳过，全量重拉修复
    covered = {str(r[0])[:10] for r in con.execute(
        f"SELECT DISTINCT 交易日期 FROM {TABLE}").fetchall()}
    todo = all_dates if force else [d for d in all_dates if d not in covered]
    print(f"[回填] 近 {months} 个月交易日共 {len(all_dates)} 个，主表已覆盖 {len(covered)} 个，"
          f"本次待拉取 {len(todo)} 个{'（--force 强制全量重拉）' if force else ''}")
    if not todo:
        print("[回填] 待拉取列表为空（已全部覆盖），无需执行。")
        return

    recs, done, failed = [], [], []
    for d in todo:
        d_compact = d.replace("-", "")
        rows, actual = fetch_snapshot(d_compact)
        if not rows:
            failed.append(d)  # 断供诚实记录
            print(f"[回填] {d} 断供，诚实跳过")
            continue
        for r in rows:
            recs.append(_rec_tuple(actual, r))
        done.append(actual)
        time.sleep(0.3)

    print(f"[回填] 成功 {len(done)} 日, 断供 {len(failed)} 日, 合计 {len(recs)} 条快照记录")
    if failed:
        print(f"[回填-断供清单] {failed}（如实不伪造，可后续重跑自动续补）")
    if recs:
        _upsert(con, recs, dry_run)


def _run_dates(con, dates, dry_run, force=False):
    """显式日期回填：绕开 行情.交易日历，按给定日期列表逐日拉真实快照。
    用于闭合「日历滞后于实际可得快照」造成的漏数日。幂等；断供日诚实跳过不伪造。
    --force 时忽略「已覆盖即跳过」，对指定日重拉修复（应对源端半量返回导致的残日）。"""
    covered = {str(r[0])[:10] for r in con.execute(
        f"SELECT DISTINCT 交易日期 FROM {TABLE}").fetchall()}
    todo = dates if force else [d for d in dates if d not in covered]
    print(f"[指定日回填] 指定 {len(dates)} 日，主表已覆盖 {len(dates) - len(todo)} 日，"
          f"本次待拉取 {len(todo)} 日{'（--force 强制重拉）' if force else ''}")
    if not todo:
        print("[指定日回填] 待拉取列表为空（已全部覆盖），无需执行。")
        return

    recs, done, failed = [], [], []
    for d in todo:
        rows, actual = fetch_snapshot(d.replace("-", ""))
        if not rows:
            failed.append(d)  # 断供诚实记录
            print(f"[指定日回填] {d} 断供，诚实跳过")
            continue
        for r in rows:
            recs.append(_rec_tuple(actual, r))
        done.append(actual)
        time.sleep(0.3)

    print(f"[指定日回填] 成功 {len(done)} 日, 断供 {len(failed)} 日, 合计 {len(recs)} 条快照记录")
    if failed:
        print(f"[指定日回填-断供清单] {failed}（如实不伪造，可后续重跑自动续补）")
    if recs:
        _upsert(con, recs, dry_run)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--backfill-months", type=int, default=0,
                    help="回填近 N 个月真实质押快照(默认0=仅单日增量)。幂等；仅整日缺失可自动续补，残日需 --force。")
    ap.add_argument("--dates", type=str, default="",
                    help="逗号分隔的显式交易日 YYYY-MM-DD，绕开交易日历直取(闭合日历滞后造成的漏数日)。")
    ap.add_argument("--force", action="store_true",
                    help="忽略「已覆盖即跳过」，对目标日期重拉并 UPSERT（修复源端半量返回造成的残日）。")
    args = ap.parse_args()
    dates = [d.strip() for d in args.dates.split(",") if d.strip()]

    print(f"[{dt.datetime.now()}] 股权质押同步启动 (backfill_months={args.backfill_months}, dates={len(dates)}个, force={args.force}, dry_run={args.dry_run})")
    con = duckdb.connect(DB, read_only=False)
    try:
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {TABLE}(
                交易日期 DATE, 股票代码 VARCHAR, 股票简称 VARCHAR,
                所属行业 VARCHAR, 所属行业代码 VARCHAR,
                质押比例 DOUBLE, 质押股数 DOUBLE, 质押市值 DOUBLE, 质押笔数 BIGINT,
                无限售股质押数 DOUBLE, 限售股质押数 DOUBLE, 近一年涨跌幅 DOUBLE,
                PRIMARY KEY (股票代码, 交易日期))
        """)
        if dates:
            _run_dates(con, dates, args.dry_run, args.force)
        elif args.backfill_months and args.backfill_months > 0:
            _run_backfill(con, args.backfill_months, args.dry_run, args.force)
        else:
            _run_single_increment(con, args.dry_run)
    finally:
        con.close()


if __name__ == "__main__":
    main()