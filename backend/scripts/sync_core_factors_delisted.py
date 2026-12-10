#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""退市股核心因子全历史补算脚本（修复生存者偏差 F2）
====================================================
目标：把「因子.核心因子」的计算域从「当前在市股票」扩展到「历史全量股票池(含退市)」。
     核心因子表的增量逻辑 `WHERE 交易日期 > base_date` 只补最新日期之后的行，
     对从未入库的退市股（历史数据全部早于 base_date）永远无法触达，故本脚本
     为这些缺口股票补算其完整历史窗口的核心因子。

复用 sync_core_factors.py 的物化口径（价格双轨：信号一律用前复权）：
  - 底层源：行情.日K线不复权(收盘/成交量/最高/最低) + 行情.复权因子_ASOF(复权因子)
  - adj = 不复权收盘 / 复权因子；daily 前复权收益率 = adj(T)/adj(T-1) - 1
  - ret_5d/10d/20d/60d/120d/250d = adj(T)/adj(T-n) - 1
  - vol_5d/10d/20d/60d = 近n日收益率样本标准差(ddof=1)×sqrt(252)
  - volume_ratio_5_20 = 近5日均量/近20日均量
  - momentum_reversal = ret_20d - ret_5d

【写库安全】staging 审计 → 备份正式表 → INSERT 缺失(唯一键，幂等) → 终审主键重复=0。
绝不 UPDATE/改写已存在行。仅补入，不影响已在市股票的任何既有数据。

【A股铁律】仅纯提示信号计算，不产生交易；不做涨跌停买卖/卖空判断（属回测层）。
"""
from __future__ import annotations

import argparse
import os
import time

import duckdb
import pandas as pd

DB = "data/quant.duckdb"
BAKDIR = "data/pipeline_scripts/backup_factor_sync"

TBL_CORE = '因子.核心因子'
TBL_RAW = '行情.日K线不复权'
TBL_ADJF = '行情.复权因子_ASOF'

RET_MAP = {"ret_1d": 1, "ret_5d": 5, "ret_10d": 10, "ret_20d": 20,
           "ret_60d": 60, "ret_120d": 120, "ret_250d": 250}
VOL_WINS = {"vol_5d": 5, "vol_10d": 10, "vol_20d": 20, "vol_60d": 60}
CORE_COLS = list(RET_MAP) + list(VOL_WINS) + ["volume_ratio_5_20", "momentum_reversal"]


def _qt(full: str) -> str:
    parts = full.split(".")
    return f'"{parts[0]}"."{parts[1]}"'


def missing_codes(con):
    """返回：在日K不复权中、但核心因子表中从未出现过的股票代码（退市股为主）。"""
    rows = con.execute(f"""
        SELECT DISTINCT r.股票代码
        FROM (SELECT DISTINCT 股票代码 FROM {_qt(TBL_RAW)}) r
        LEFT JOIN {_qt(TBL_CORE)} c USING(股票代码)
        WHERE c.股票代码 IS NULL
        ORDER BY r.股票代码
    """).fetchall()
    return [r[0] for r in rows]


def compute_full_history(con, codes):
    """为指定股票补算全历史核心因子（不设 base_date 截断）。"""
    con.register("__delisted", pd.DataFrame({"股票代码": codes}))
    ret_sqls = ",\n    ".join(
        f'adj/LAG(adj,{n}) OVER(PARTITION BY 股票代码 ORDER BY 交易日期) - 1 AS "{c}"'
        for c, n in RET_MAP.items())
    sql = f"""
    WITH apx AS (
        SELECT k.股票代码, k.交易日期,
               k.收盘价 / f.复权因子 AS adj,
               k.成交量
        FROM __delisted d
        JOIN {_qt(TBL_RAW)} k ON k.股票代码 = d.股票代码
        LEFT JOIN {_qt(TBL_ADJF)} f ON f.股票代码 = k.股票代码 AND f.交易日期 = k.交易日期
        WHERE k.收盘价 > 0 AND f.复权因子 > 0
    ),
    calc AS (
        SELECT 股票代码, 交易日期, adj, 成交量,
          adj/LAG(adj) OVER(PARTITION BY 股票代码 ORDER BY 交易日期) - 1 AS __r,
          {ret_sqls}
        FROM apx
    ),
    fin AS (
        SELECT 股票代码, 交易日期,
          {', '.join(f'"{c}"' for c in RET_MAP)},
          {', '.join(
            f'STDDEV_SAMP(__r) OVER(PARTITION BY 股票代码 ORDER BY 交易日期 ROWS BETWEEN {w-1} PRECEDING AND CURRENT ROW)*SQRT(252) AS "{c}"'
            for c, w in VOL_WINS.items())},
          (AVG(成交量)  OVER(PARTITION BY 股票代码 ORDER BY 交易日期 ROWS BETWEEN 4  PRECEDING AND CURRENT ROW) /
           AVG(成交量)  OVER(PARTITION BY 股票代码 ORDER BY 交易日期 ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)) AS "volume_ratio_5_20",
          ("ret_20d" - "ret_5d") AS "momentum_reversal"
        FROM calc
    )
    SELECT * FROM fin
    """
    df = con.execute(sql).df()
    con.unregister("__delisted")
    for c in CORE_COLS:
        num = pd.to_numeric(df[c], errors="coerce")
        df[c] = num.where(num.notna() & num.abs().lt(1e9))
    return df


def backup_tables(con, table):
    os.makedirs(BAKDIR, exist_ok=True)
    bak = os.path.join(BAKDIR, "factor_tables_" + time.strftime("%Y%m%d_%H%M%S") + ".duckdb")
    con.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
    try:
        sch, name = table.split(".")
        con.execute(f"CREATE SCHEMA IF NOT EXISTS bk.\"{sch}\"")
        con.execute(f"DROP TABLE IF EXISTS bk.\"{sch}\".\"{name}\"")
        con.execute(f'CREATE TABLE bk."{sch}"."{name}" AS SELECT * FROM {_qt(table)}')
        n = con.execute(f'SELECT COUNT(*) FROM bk."{sch}"."{name}"').fetchone()[0]
        print(f"  备份OK {table}  {n} 行")
    finally:
        con.execute("DETACH bk")
    print("  备份库:", bak, "MB:", round(os.path.getsize(bak) / 1024 / 1024, 1))
    return bak


def write_incremental(con, table, cols, df):
    key = ["股票代码", "交易日期"]
    sch, name = table.split(".")
    stag = f'"{sch}"."__sync_delisted_staging"'
    col_defs = ", ".join(['"股票代码" VARCHAR', '"交易日期" DATE'] + [f'"{c}" DOUBLE' for c in cols])
    con.execute(f"DROP TABLE IF EXISTS {stag}")
    con.execute(f"CREATE TABLE {stag} ({col_defs})")
    con.register("__cand", df[key + cols])
    con.execute(f'INSERT INTO {stag} SELECT * FROM __cand')
    con.unregister("__cand")

    sdup = int(con.execute(
        f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {stag} GROUP BY 1,2 HAVING COUNT(*)>1)"
    ).fetchone()[0])
    print(f"  [staging 审计] 主键重复 = {sdup}  ({'PASS' if sdup==0 else 'FAIL'})")
    if sdup != 0:
        con.execute(f"DROP TABLE IF EXISTS {stag}")
        raise RuntimeError("staging 主键重复，拒绝落库")

    full_cols = key + cols
    col_list = ", ".join('"%s"' % c for c in full_cols)
    sel_cols = ", ".join('s."%s"' % c for c in full_cols)
    n_before = int(con.execute(f"SELECT COUNT(*) FROM {_qt(table)}").fetchone()[0])
    con.execute(f"""
        INSERT INTO {_qt(table)} ({col_list})
        SELECT {sel_cols} FROM {stag} s
        WHERE NOT EXISTS (
            SELECT 1 FROM {_qt(table)} w
            WHERE w.股票代码 = s.股票代码 AND w.交易日期 = s.交易日期)
    """)
    n_after = int(con.execute(f"SELECT COUNT(*) FROM {_qt(table)}").fetchone()[0])
    con.execute(f"DROP TABLE IF EXISTS {stag}")
    return n_after - n_before


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    con = duckdb.connect(DB)
    try:
        codes = missing_codes(con)
        print(f"检测到核心因子缺口股票 {len(codes)} 只（日K有数据但核心因子从未入库）")
        if not codes:
            print("无缺口，无需补算。")
            return
        print("缺口样本:", codes[:10])

        df = compute_full_history(con, codes)
        print(f"补算全历史候选 {len(df)} 行（{df['股票代码'].nunique()} 只）")

        # 审计
        dup = int(df.duplicated(subset=["股票代码", "交易日期"], keep=False).sum())
        print(f"  [审计] 主键重复 = {dup}  {'PASS' if dup==0 else 'FAIL'}")
        for c in list(RET_MAP)[:3]:
            print(f"  列 [{c}] 非空 {int(df[c].notna().sum())} / {len(df)}")
        if dup != 0:
            raise RuntimeError("候选主键重复")

        if args.dry_run:
            print("[DRY-RUN] 不落库。样本前 3 行：")
            print(df.head(3).to_string(index=False))
            return

        backup_tables(con, TBL_CORE)
        n = write_incremental(con, TBL_CORE, CORE_COLS, df)
        fdup = int(con.execute(
            f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {_qt(TBL_CORE)} GROUP BY 1,2 HAVING COUNT(*)>1)"
        ).fetchone()[0])
        tot = con.execute(f"SELECT COUNT(DISTINCT 股票代码) FROM {_qt(TBL_CORE)}").fetchone()[0]
        print(f"落库新增 {n} 行。终审主键重复={fdup}，核心因子现覆盖股票数={tot}")
    finally:
        con.close()


if __name__ == "__main__":
    main()