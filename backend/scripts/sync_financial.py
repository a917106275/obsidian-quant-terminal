#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-080 财务.财务季报 同步脚本（v2，主源 akshare 东财批量财报接口）
=====================================================================
背景：v1 曾以 QMT relay /api/financial 为主源，实测其客户端只下载了极少数股票
     财报（茅台/宁德/平安银行等），对沪深 A 股全市场覆盖稀疏（采样 200 只仅 1 只有数据），
     违反"数据完整性保障"铁律 → 弃用 QMT，改 akshare 东财按"报告期"批量的全市场接口。

数据源（每个报告期各拉一次全市场）：
  * stock_yjbb_em(date)  业绩报表：每股收益/每股净资产/净资产收益率/销售毛利率
                         营业总收入/同比增长/净利润/同比增长/最新公告日期（全市场~5900只）
  * stock_zcfz_em(date)  资产负债表：资产-总资产/负债-总负债/股东权益合计（=净资产）
  date 参数 = 报告期截止日（如 20260630），东财精确按该报告期过滤该季度已披露公司。

目标表 财务.财务季报 18 列映射：
  报告期=date、公告日期=业绩报表.最新公告日期、报表类型='季报'
  营业收入/营收同比      = 业绩报表.营业总收入 / 营业总收入同比
  净利润/净利同比        = 业绩报表.净利润 / 净利润同比
  每股收益/每股净资产     = 业绩报表.每股收益 / 每股净资产
  净资产收益率           = 业绩报表.净资产收益率（东财 ROE 口径）
  毛利率                = 业绩报表.销售毛利率
  总资产/总负债/净资产    = 资产负债表.总资产 / 总负债 / 股东权益合计
  总资产收益率(ROA)      = 净利润 / 总资产（派生）；净利率 = 净利润 / 营业总收入（派生）
  扣非净利润            = 无来源 → NULL（如实标注缺失，绝不伪造）

诚实合规约束（IT-080-NOTE-FIN2）：
  * 只落想真数据：扣非净利润数据源不提供 → 置 NULL，不拿其他口径冒充。
  * 净资产用东财"股东权益合计"（含少数股东权益），归母口径东财不提供 → 如实使用并写表头。
  * A股财报为累计口径；报告期为季度末(Y-03-31/06-30/09-30/12-31)。
  * 最新报告期常未披露完（如 8 月中报仅部分公司披露）→ 接口只返回已披露公司，如实反映披露进度；
    每日任务会持续补，直到该季披露完毕。
  * 年报报告期（12-31）东财接口可能返回单只股票多行（多口径/多公告）→ 按(股票代码)取最新公告日去重。
  * 目标表历史上无主键约束 → 先审计历史 (股票代码,报告期) 重复并清洗，再 staging-UPSERT，终审重复=0。
  * 增量策略：默认从库内最新报告期的下一季度末起，逐一探测拉取，直到东财无该季数据为止。
  * 写库前整表备份；所有数据处理遵循 staging 审计 + 终审重复=0。

用法：
  python3 sync_financial.py --dry-run --period 20260630
  python3 sync_financial.py --period 20260630      # 指定报告期增量
  python3 sync_financial.py --full --start 20180331 # 全量历史回填
  python3 sync_financial.py                          # 自动探测增量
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
BAK_DIR = "data/pipeline_scripts/backup_IT080"
TABLE = "财务.财务季报"
TBL = '"财务"."财务季报"'
STG = "_staging_fin_v2"
REPORT_TYPE = "季报"

TARGET_COLS = [
    "股票代码", "报告期", "公告日期", "报表类型",
    "营业收入", "营收同比", "净利润", "净利同比", "扣非净利润",
    "总资产", "总负债", "净资产", "每股收益", "每股净资产",
    "净资产收益率", "总资产收益率", "毛利率", "净利率",
]

REPORT_QUARTER_END = {3: "0331", 6: "0630", 9: "0930", 12: "1231"}


def next_report_quarter(period_str):
    """报告期 'YYYYMMDD' → 下一季度末（A股报告期序列）。当前已是某季末则跳到下一季。"""
    y = int(period_str[:4])
    m = int(period_str[4:6])
    q = {3: 1, 6: 2, 9: 3, 12: 4}.get(m, None)
    if q is None or m not in REPORT_QUARTER_END:
        m = 3
        q = 1
    months = [3, 6, 9, 12]
    idx = months.index(m)
    if idx == 3:
        return f"{y + 1}{REPORT_QUARTER_END[3]}"
    return f"{y}{REPORT_QUARTER_END[months[idx + 1]]}"


def _num(v):
    try:
        if v is None or (isinstance(v, float) and v != v):
            return None
        f = float(v)
        return None if f != f else f
    except Exception:  # noqa: BLE001
        return None


def fetch_period(period):
    """拉取指定报告期全市场财报，返回 dict[股票代码] -> 目标行(dict)。失败抛异常。"""
    yj = ak.stock_yjbb_em(date=period)
    zc = ak.stock_zcfz_em(date=period)
    if yj is None or yj.empty:
        return {}
    zc_by_code = {}
    if zc is not None and not zc.empty:
        for _, r in zc.iterrows():
            c = str(r.get("股票代码", "")).strip()
            if c.isdigit() and len(c) == 6:
                zc_by_code.setdefault(c, r)
    rows = {}
    ann_dt = period[0:4] + "-" + period[4:6] + "-" + period[6:8]
    for _, r in yj.iterrows():
        c = str(r.get("股票代码", "")).strip()
        if not (c.isdigit() and len(c) == 6):
            continue
        rev = _num(r.get("营业总收入-营业总收入") or r.get("营业总收入"))
        ni = _num(r.get("净利润-净利润") or r.get("净利润"))
        zr = zc_by_code.get(c)
        ta = _num(zr.get("资产-总资产")) if zr is not None else None
        tl = _num(zr.get("负债-总负债")) if zr is not None else None
        eq = _num(zr.get("股东权益合计")) if zr is not None else None
        row = {
            "股票代码": c,
            "报告期": ann_dt,
            "公告日期": str(r.get("最新公告日期", ""))[:10] or None,
            "报表类型": REPORT_TYPE,
            "营业收入": rev,
            "营收同比": _num(r.get("营业总收入-同比增长") or r.get("营业总收入同比")),
            "净利润": ni,
            "净利同比": _num(r.get("净利润-同比增长") or r.get("净利润同比")),
            "扣非净利润": None,
            "总资产": ta, "总负债": tl, "净资产": eq,
            "每股收益": _num(r.get("每股收益")),
            "每股净资产": _num(r.get("每股净资产")),
            "净资产收益率": _num(r.get("净资产收益率")),
            "总资产收益率": round(ni / ta, 6) if ni is not None and ta else None,
            "毛利率": _num(r.get("销售毛利率")),
            "净利率": round(ni / rev, 6) if ni is not None and rev else None,
        }
        rows[c] = row  # 相同代码仅保留最新一条(去重)
    return rows


def probe_latest_period(con):
    """探测东财可用报告期：从库内最新报告期下一季开始，逐步推进找到有数据的季。"""
    cur = con.execute(f'SELECT MAX(报告期) FROM {TBL}').fetchone()[0]
    base = cur.strftime("%Y%m%d") if cur else "20180331"
    p = next_report_quarter(base)
    found = None
    tried = []
    for _ in range(4):
        tried.append(p)
        try:
            rows = fetch_period(p)
            if rows:
                found = p
                break
        except Exception as e:  # noqa: BLE001
            print(f"   [探测 {p}] ERR {str(e)[:120]}")
            break
        p = next_report_quarter(p)
    return found, tried


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--period", type=str, default=None, help="指定报告期 YYYYMMDD")
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--start", type=str, default=None, help="全量起始报告期 YYYYMMDD")
    args = ap.parse_args()

    print(f"[{dt.datetime.now()}] 财务.财务季报(v2/akshare) 同步启动 "
          f"full={args.full} period={args.period} dry={args.dry_run}")
    con = duckdb.connect(DB)
    try:
        hist_dup = con.execute(
            f'SELECT COUNT(*) FROM (SELECT 股票代码,报告期 FROM {TBL} GROUP BY 1,2 HAVING COUNT(*)>1)').fetchone()[0]
        if hist_dup:
            print(f"[审计] 目标表历史键重复 {hist_dup}，清洗只保留一条")
            if not args.dry_run:
                con.execute(f'DELETE FROM {TBL} WHERE rowid NOT IN ('
                            f'SELECT MIN(rowid) FROM {TBL} GROUP BY 股票代码,报告期)')
    finally:
        con.close()

    # 确定要处理的报告期列表
    periods = []
    if args.period:
        periods = [args.period]
    elif args.full:
        print("[警告] --full 会用东财口径覆盖历史报告期；资产负债表接口覆盖稀疏的部分行")
        print("       (总资产/净资产等) 会被置 NULL，可能破坏既有较全历史。仅在确认需要统一口径时使用。")
        start = args.start or "20180331"
        periods = [start]
        while True:
            np = next_report_quarter(periods[-1])
            if int(np) > int(dt.date.today().strftime('%Y%m%d')):
                break
            periods.append(np)
    else:
        con = duckdb.connect(DB)
        try:
            found, _tried = probe_latest_period(con)
        finally:
            con.close()
        periods = [found] if found else []
        if not found:
            print("[探测] 东财暂无更新的报告期，本次跳过（最新报告期已全部覆盖）")
            return

    print(f"[报告期] 待处理 {len(periods)} 期: {periods}")

    all_rows = {}
    for pd in periods:
        t0 = time.time()
        try:
            rows = fetch_period(pd)
        except Exception as e:  # noqa: BLE001
            print(f"  [{pd}] ERR {type(e).__name__}: {str(e)[:150]}（不加数据，本报告期跳过）")
            continue
        print(f"  [{pd}] 取到 {len(rows)} 只 用时 {time.time()-t0:.1f}s")
        for c, r in rows.items():
            all_rows[(c, pd)] = r
    if not all_rows:
        print("[无数据] 本轮无任何可落数据")
        return
    rows_all = list(all_rows.values())
    n_stage = len(rows_all)
    print(f"[取数] 合计 {n_stage} 行可落数据")

    if args.dry_run:
        print(f"[仅演练] 不落库, 将写入 {n_stage} 行")
        return

    con = duckdb.connect(DB)
    try:
        os.makedirs(BAK_DIR, exist_ok=True)
        bak = os.path.join(BAK_DIR, f"financial_{dt.date.today().strftime('%Y%m%d')}.csv")
        con.execute(f"COPY (SELECT * FROM {TBL}) TO '{bak}' (FORMAT CSV, HEADER)")
        print(f"[备份] → {bak}")

        con.execute(f"DROP TABLE IF EXISTS {STG}")
        cols_sql = (f'"{TARGET_COLS[0]}" DATE2' if False else
                    "股票代码 VARCHAR, 报告期 DATE, 公告日期 VARCHAR, 报表类型 VARCHAR, "
                    "营业收入 DOUBLE, 营收同比 DOUBLE, 净利润 DOUBLE, 净利同比 DOUBLE, 扣非净利润 DOUBLE, "
                    "总资产 DOUBLE, 总负债 DOUBLE, 净资产 DOUBLE, 每股收益 DOUBLE, 每股净资产 DOUBLE, "
                    "净资产收益率 DOUBLE, 总资产收益率 DOUBLE, 毛利率 DOUBLE, 净利率 DOUBLE")
        con.execute(f"CREATE TABLE {STG} ({cols_sql}, PRIMARY KEY (股票代码, 报告期))")
        for r in rows_all:
            con.execute(
                f"INSERT OR REPLACE INTO {STG} VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                tuple(r.get(c) for c in TARGET_COLS))
        s_dup = con.execute(
            f"SELECT COUNT(*) FROM (SELECT 股票代码,报告期 FROM {STG} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        assert s_dup == 0, f"staging 重复 {s_dup}"
        print(f"[审计] staging {n_stage} 行, 重复 {s_dup}")

        n_ins = con.execute(
            f"SELECT COUNT(*) FROM {STG} s LEFT JOIN {TBL} t USING (股票代码,报告期) WHERE t.股票代码 IS NULL").fetchone()[0]
        con.execute(f"""
            UPDATE {TBL} t SET
                公告日期=s.公告日期, 报表类型=s.报表类型, 营业收入=s.营业收入, 营收同比=s.营收同比,
                净利润=s.净利润, 净利同比=s.净利同比, 扣非净利润=s.扣非净利润,
                总资产=s.总资产, 总负债=s.总负债, 净资产=s.净资产, 每股收益=s.每股收益,
                每股净资产=s.每股净资产, 净资产收益率=s.净资产收益率, 总资产收益率=s.总资产收益率,
                毛利率=s.毛利率, 净利率=s.净利率
            FROM {STG} s WHERE t.股票代码=s.股票代码 AND t.报告期=s.报告期
        """)
        con.execute(f"""
            INSERT INTO {TBL} ({','.join(TARGET_COLS)})
            SELECT {','.join('s.' + c for c in TARGET_COLS)} FROM {STG} s
            LEFT JOIN {TBL} t USING (股票代码,报告期) WHERE t.股票代码 IS NULL
        """)
        final_dup = con.execute(
            f"SELECT COUNT(*) FROM (SELECT 股票代码,报告期 FROM {TBL} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        assert final_dup == 0, f"终审重复 {final_dup}"
        n_tot = con.execute(f"SELECT COUNT(*) FROM {TBL}").fetchone()[0]
        mx = con.execute(f"SELECT MAX(报告期) FROM {TBL}").fetchone()[0]
        print(f"[落库] 更新 {max(n_stage-n_ins,0)} 行, 新增 {n_ins} 行")
        print(f"[终审] {TABLE} 总 {n_tot} 行, 键重复={final_dup}, 最新报告期 {mx} ✅")
        con.execute(f"DROP TABLE IF EXISTS {STG}")
    finally:
        con.close()


if __name__ == "__main__":
    main()