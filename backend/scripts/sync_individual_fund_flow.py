#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-080 资金流.个股资金流日频 同步脚本
====================================
目标：以 akshare 东财 stock_fund_flow_individual（全市场当日资金流快照）为源，
     每日自动把「当日」全 A 股资金流写进专用表 资金流.个股资金流日频。

诚实合规约束（IT-080-NOTE-FUNDFLOW）：
  * 东财该接口为「当日实时排行」，只能拿当天，无法按历史日期回溯。
    → 本表从启用日起逐日累积，历史只能靠每日跑增量建立，绝不自作主张伪造历史。
  * 原「资金流.详细资金流」（Level2 买卖分离口径）历史 879 万行无法回溯重建，
    本轮停更、保留不动，数据源看板如实标注「Level2 不可自动回溯」。
  * 东财数值为中文单位字符串（'1.11亿'/'-318.84万'），统一解析为「元」（浮点）。
  * UPSERT 唯一键 (交易日期, 股票代码)；staging 审计 + 终审重复=0；写库前整表备份。

用法：
  python3 sync_individual_fund_flow.py --dry-run
  python3 sync_individual_fund_flow.py            # 默认：抓取当日写入（有)则UPSERT覆盖当日）
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import re
import sys

import duckdb

_syspath_backup = list(sys.path)
sys.path = [p for p in sys.path if "inspect" not in p.lower()]
import akshare as ak  # noqa: E402

sys.path = _syspath_backup

DB = "data/quant.duckdb"
BAK_DIR = "data/pipeline_scripts/backup_IT080"
TABLE = "资金流.个股资金流日频"
NOW = dt.datetime.now().isoformat(sep=" ", timespec="seconds")
BAK_FILE = os.path.join(BAK_DIR, f"individual_fund_flow_{dt.date.today().strftime('%Y%m%d')}.csv")


def _num_wan_yi(v):
    """把东财中文单位数值('1.11亿'/'318.84万'/'-318.84万'/None/'--')解析为元(浮点)。"""
    if v is None:
        return None
    s = str(v).strip().replace(",", "")
    if s in ("", "--", "-", "nan", "None"):
        return None
    m = re.match(r"^([+-]?\d+(?:\.\d+)?)\s*(亿|万)?$", s)
    if not m:
        return None
    num = float(m.group(1))
    unit = m.group(2)
    if unit == "亿":
        num *= 1e8
    elif unit == "万":
        num *= 1e4
    return round(num, 2)


def fetch_today():
    """拉取全市场当日资金流快照。返回行列表（东财原始行）。"""
    df = ak.stock_fund_flow_individual()
    if df is None or df.empty:
        return [], None
    return df, dt.date.today().isoformat()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    print(f"[{dt.datetime.now()}] 个股资金流日频 同步启动")
    df, trade_date = fetch_today()
    if df is None or df.empty:
        print("[警告] 东财接口无数据（可能非交易日/接口限流），跳过本轮")
        return

    con = duckdb.connect(DB, read_only=False)
    try:
        # 目标表不存在则建（规范中文表名 + 唯一主键）
        con.execute(f"CREATE TABLE IF NOT EXISTS {TABLE}("
                    "交易日期 DATE, 股票代码 VARCHAR, 股票简称 VARCHAR, "
                    "最新价 DOUBLE, 涨跌幅 DOUBLE, 换手率 DOUBLE, "
                    "流入资金 DOUBLE, 流出资金 DOUBLE, 净额 DOUBLE, 成交额 DOUBLE, 更新时间 TIMESTAMP, "
                    "PRIMARY KEY (交易日期, 股票代码))")

        stg = "_staging_ff"
        con.execute(f"DROP TABLE IF EXISTS {stg}")
        con.execute(f"CREATE TABLE {stg}("
                    "交易日期 DATE, 股票代码 VARCHAR, 股票简称 VARCHAR, "
                    "最新价 DOUBLE, 涨跌幅 DOUBLE, 换手率 DOUBLE, "
                    "流入资金 DOUBLE, 流出资金 DOUBLE, 净额 DOUBLE, 成交额 DOUBLE, 更新时间 TIMESTAMP, "
                    "PRIMARY KEY (交易日期, 股票代码))")
        now_ts = dt.datetime.now()

        rows = []
        for _, r in df.iterrows():
            code = str(r.get("股票代码", "")).strip()
            if not code.isdigit() or len(code) != 6:
                continue
            rows.append((
                trade_date, code, str(r.get("股票简称", "")).strip(),
                _num_wan_yi(r.get("最新价")), _num_wan_yi(r.get("涨跌幅")),
                _num_wan_yi(r.get("换手率")),
                _num_wan_yi(r.get("流入资金")), _num_wan_yi(r.get("流出资金")),
                _num_wan_yi(r.get("净额")), _num_wan_yi(r.get("成交额")), now_ts,
            ))
        n_stage = len(rows)
        if rows:
            con.executemany(f"INSERT OR REPLACE INTO {stg} VALUES (?,?,?,?,?,?,?,?,?,?,?)", rows)

        dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 交易日期,股票代码 FROM {stg} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        assert dup == 0, f"staging 重复 {dup}"
        print(f"[审计] 源 {n_stage} 行，staging 重复 {dup}")

        if not args.dry_run:
            os.makedirs(BAK_DIR, exist_ok=True)
            con.execute(f"COPY (SELECT * FROM {TABLE}) TO '{BAK_FILE}' (FORMAT CSV, HEADER)")
            print(f"[备份] {TABLE} → {BAK_FILE}")
            n_ins = con.execute(f"SELECT COUNT(*) FROM {stg} s LEFT JOIN {TABLE} t USING (交易日期,股票代码) WHERE t.股票代码 IS NULL").fetchone()[0]
            n_upd_need = n_stage - n_ins
            con.execute(f"""
                UPDATE {TABLE} t SET 股票简称=s.股票简称, 最新价=s.最新价, 涨跌幅=s.涨跌幅,
                    换手率=s.换手率, 流入资金=s.流入资金, 流出资金=s.流出资金,
                    净额=s.净额, 成交额=s.成交额, 更新时间=s.更新时间
                FROM {stg} s WHERE t.交易日期=s.交易日期 AND t.股票代码=s.股票代码
            """)
            con.execute(f"""
                INSERT INTO {TABLE} (交易日期,股票代码,股票简称,最新价,涨跌幅,换手率,
                                     流入资金,流出资金,净额,成交额,更新时间)
                SELECT s.交易日期,s.股票代码,s.股票简称,s.最新价,s.涨跌幅,s.换手率,
                       s.流入资金,s.流出资金,s.净额,s.成交额,s.更新时间
                FROM {stg} s LEFT JOIN {TABLE} t USING (交易日期,股票代码)
                WHERE t.股票代码 IS NULL
            """)
            final_dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 交易日期,股票代码 FROM {TABLE} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
            assert final_dup == 0, f"终审重复 {final_dup}"
            n_tot = con.execute(f"SELECT COUNT(*) FROM {TABLE}").fetchone()[0]
            print(f"[落库] 更新 {n_upd_need} 行, 新增 {n_ins} 行")
            print(f"[终审] {TABLE} 总行 {n_tot}, 重复={final_dup}, 最新 {trade_date} ✅")
        else:
            print("[仅演练] 不落库")
        con.execute(f"DROP TABLE IF EXISTS {stg}")
    finally:
        con.close()


if __name__ == "__main__":
    main()