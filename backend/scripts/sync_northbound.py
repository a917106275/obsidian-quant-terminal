#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-080 资金流.北向资金 同步脚本
===============================
数据源 = akshare stock_hsgt_hist_em（东财），同步沪深股通日频到 `资金流.北向资金`。

诚实合规约束（IT-080-NOTE-NORTHBOUND）：
  * 自 2024-08-16 起，内地交易所停止每日披露北向资金「当日成交净买额/买入额/卖出额/余额」，
    全网（含东财）仅返回 NaN 空壳。本脚本如实保留这些空壳（交易日期在、金额为 NULL），
    绝不伪造数值；历史（2024-08-16 前）真实净买额正常入库。
  * 净流入 空期间用「当日资金流入」（2024-08 前有效）兜底；2024-08 后两者皆 NaN → 留空。
  * UPSERT 唯一键 (交易日期, 市场, 数据类型)，staging 审计 + 终审重复=0。

用法：
  python3 sync_northbound.py --dry-run
  python3 sync_northbound.py --full
  python3 sync_northbound.py             # 默认全量历史刷新（单接口全量快）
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
TABLE = "资金流.北向资金"
BAK_FILE = os.path.join(BAK_DIR, f"northbound_{dt.date.today().strftime('%Y%m%d')}.csv")


def backup(con):
    os.makedirs(BAK_DIR, exist_ok=True)
    con.execute(f"COPY (SELECT * FROM {TABLE}) TO '{BAK_FILE}' (FORMAT CSV, HEADER)")
    print(f"[备份] {TABLE} → {BAK_FILE}")


def fetch_market(market: str):
    """拉取单市场（沪股通/深股通）日频北向数据。

    返回行列表 [(交易日期, 净流入, 买入额, 卖出额, 余额), ...]
    stock_hsgt_hist_em(symbol=沪股通/深股通) 列：
      日期, 当日成交净买额, 买入成交额, 卖出成交额, 历史累计净买额,
      当日资金流入, 当日余额, 持股市值, 领涨股, ...
    """
    df = ak.stock_hsgt_hist_em(symbol=market)
    if df is None or df.empty:
        return []
    rows = []
    for _, r in df.iterrows():
        d = str(r.get("日期", ""))
        if len(d) < 10:
            continue
        fund_in = _num(r.get("当日资金流入"))
        net = _num(r.get("当日成交净买额"))
        # 净流入：优先当日成交净买额（日频口径），空则用当日资金流入兜底
        net_val = net if fund_in is None else fund_in
        if net_val is None and net is None:
            net_val = None
        row = (
            d[:10],
            net_val if net is not None else (net_val if net_val is not None else None),
            _num(r.get("买入成交额")),
            _num(r.get("卖出成交额")),
            _num(r.get("当日余额")),
        )
        rows.append(row)
    return rows


def _num(v):
    try:
        if v is None:
            return None
        f = float(v)
        if f != f:  # NaN
            return None
        return round(f, 6) if abs(f) < 1e12 else f
    except Exception:  # noqa: BLE001
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    print(f"[{dt.datetime.now()}] 北向资金同步启动")
    con = duckdb.connect(DB, read_only=False)
    try:
        stg = "_staging_northbound"
        con.execute(f"CREATE TABLE IF NOT EXISTS {stg}("
                    "交易日期 DATE, 市场 VARCHAR, 数据类型 VARCHAR, "
                    "净流入 DOUBLE, 买入额 DOUBLE, 卖出额 DOUBLE, 余额 DOUBLE, 更新时间 TIMESTAMP, "
                    "PRIMARY KEY (交易日期, 市场, 数据类型))")
        con.execute(f"DELETE FROM {stg}")
        now_ts = dt.datetime.now()

        total = 0
        for market in ["沪股通", "深股通"]:
            rows = fetch_market(market)
            recs = [(r[0], market, "日频", r[1], r[2], r[3], r[4], now_ts) for r in rows]
            if recs:
                con.executemany(
                    f"INSERT OR REPLACE INTO {stg} VALUES (?,?,?,?,?,?,?,?)", recs)
            total += len(recs)
            real = sum(1 for r in recs if r[3] is not None)
            print(f"  [{market}] {len(recs)} 行（净额非空 {real}），最新 {recs[-1][0] if recs else '无'}")

        dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 交易日期,市场,数据类型 FROM {stg} GROUP BY 1,2,3 HAVING COUNT(*)>1)").fetchone()[0]
        assert dup == 0, f"staging 重复 {dup}"
        print(f"[审计] staging {total} 条, 重复 {dup}")

        if not args.dry_run:
            backup(con)
            # UPDATE 已有（合并更新时间）
            con.execute(f"""
                UPDATE {TABLE} t SET
                    净流入 = COALESCE(s.净流入, t.净流入),
                    买入额 = COALESCE(s.买入额, t.买入额),
                    卖出额 = COALESCE(s.卖出额, t.卖出额),
                    余额   = COALESCE(s.余额, t.余额),
                    更新时间 = s.更新时间
                FROM {stg} s
                WHERE t.交易日期 = s.交易日期 AND t.市场 = s.市场 AND t.数据类型 = s.数据类型
            """)
            n_upd = con.execute(f"SELECT COUNT(*) FROM {stg} s JOIN {TABLE} t USING (交易日期,市场,数据类型)").fetchone()[0]
            # INSERT 新股
            con.execute(f"""
                INSERT INTO {TABLE} (交易日期, 市场, 数据类型, 净流入, 买入额, 卖出额, 余额, 更新时间)
                SELECT s.交易日期, s.市场, s.数据类型, s.净流入, s.买入额, s.卖出额, s.余额, s.更新时间
                FROM {stg} s
                LEFT JOIN {TABLE} t USING (交易日期,市场,数据类型)
                WHERE t.交易日期 IS NULL
            """)
            n_ins = con.execute(f"SELECT COUNT(*) FROM {stg} s LEFT JOIN {TABLE} t USING (交易日期,市场,数据类型) WHERE t.交易日期 IS NULL").fetchone()[0]
            final_dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 交易日期,市场,数据类型 FROM {TABLE} GROUP BY 1,2,3 HAVING COUNT(*)>1)").fetchone()[0]
            assert final_dup == 0, f"终审重复 {final_dup}"
            mx = con.execute(f"SELECT MAX(交易日期) FROM {TABLE}").fetchone()[0]
            print(f"[落库] 更新 {n_upd} 行, 新增 {n_ins} 行")
            print(f"[终审] {TABLE} 重复={final_dup}, 最新 {mx} ✅")
        else:
            print("[仅演练] 不落库")
        con.execute(f"DROP TABLE IF EXISTS {stg}")
    finally:
        con.close()


if __name__ == "__main__":
    main()