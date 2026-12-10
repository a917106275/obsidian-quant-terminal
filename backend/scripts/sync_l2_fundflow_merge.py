#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
L2 日频资金流 合并补齐脚本（IT-新迭代 · 重新合并）
====================================================
背景与审计结论（已在本会话完成交叉校验）：
  1. 「资金流.详细资金流」(879 万行, 2018~2026-06-05) 为权威 L2 逐笔分类母体：
       主力净流入 = 超大单净额 + 大单净额         （与「日频资金流」历史值 100% 一致）
       散户净流入 = 中单净额  + 小单净额          （与「日频资金流」历史值 100% 一致）
       超大≥3000手或≥90万 / 大≥1000手或≥30万 / 中≥200手或≥6万 / 小其余
       表内自洽：各单(买-卖)==净额、各类之和==总买卖、主键唯一、关键列无空值；
       与日K成交额对账 94.7%~98.3%（接近真实，覆盖非100%）。
  2. 「资金流.日频资金流」(403 万行) 只到 2026-05-08；
     权威详细资金流到 2026-06-05 → 存在 2026-05-11~06-05 可诚实补齐的空洞。
  3. 06-05 之后「详细资金流」亦断供（无新 L2 快照），大单动向/强度/通达信因子
     等列无确切公式定义且源断供 → 一律如实留 NULL，绝不编造。

本脚本行为：
  * staging 审计 → 备份正式表 → 对「日频资金流」缺失主键(股票代码,交易日期)
    但不含历史已有集合，仅补入：收盘价/主力净流入/散户净流入/振幅百分比。
  * 只 INSERT 缺失主键，绝不 UPDATE/改写已有行；终审断言重复=0。
  * 振幅 = (最高价-最低价)/前收盘价×100（与行情.振幅逐点验证一致）。

用法：
  python3 sync_l2_fundflow_merge.py --dry-run    # 仅审计，不落库
  python3 sync_l2_fundflow_merge.py              # 正式补齐
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import time

import duckdb
import pandas as pd

DB = "data/quant.duckdb"
BAKDIR = "data/pipeline_scripts/backup_l2merge"
T_DAILY = '"资金流"."日频资金流"'
T_DETAIL = '"资金流"."详细资金流"'
T_RAW = '"行情"."日K线不复权"'
T_CAL = '"行情"."交易日历"'

def _q(t: str) -> str:
    p = t.strip('"').split('|')
    return p[0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    con = duckdb.connect(DB, read_only=False)
    try:
        # 1) 计算缺失主键窗口：详细资金流有值、且落在 日频资金流 最大日期之后(断点续补)
        base_date = con.execute(f"SELECT MAX(交易日期) FROM {T_DAILY}").fetchone()[0]
        print(f"[窗口] 日频资金流 现最大日期 = {base_date}")

        # 2) staging：从详细资金流取 base_date 之后、主力/散户有值的全部 资金流行
        #    并左连接 日K不复权 补收盘价 + 现算振幅
        stg = "_staging_l2merge"
        con.execute(f"DROP TABLE IF EXISTS {stg}")
        con.execute(f"""
        CREATE TABLE {stg} AS
        SELECT d.股票代码, d.交易日期,
               k.收盘价,
               d.主力净流入,
               d.中单净额 + d.小单净额 AS 散户净流入,
               CASE WHEN ref.前收 > 0 THEN (k.最高价 - k.最低价)/ref.前收*100.0 END AS 振幅百分比
        FROM {T_DETAIL} d
        LEFT JOIN {T_RAW} k USING (股票代码, 交易日期)
        LEFT JOIN (
            SELECT 股票代码, 交易日期,
                   LAG(收盘价) OVER (PARTITION BY 股票代码 ORDER BY 交易日期) AS 前收
            FROM {T_RAW}
        ) ref USING (股票代码, 交易日期)
        WHERE d.交易日期 > DATE '{base_date}'
          AND d.主力净流入 IS NOT NULL
          AND d.中单净额 IS NOT NULL AND d.小单净额 IS NOT NULL
        """)

        # 3) 剔除已存在主键（幂等，绝不重复/覆盖）
        n_in_detail = con.execute(f"SELECT COUNT(*) FROM {stg}").fetchone()[0]
        con.execute(f"""
        DELETE FROM {stg} s USING {T_DAILY} t WHERE s.股票代码=t.股票代码 AND s.交易日期=t.交易日期
        """)
        n_missing = con.execute(f"SELECT COUNT(*) FROM {stg}").fetchone()[0]
        print(f"[staging] 详细资金流窗口 {n_in_detail} 行，剔除已存在后待补 {n_missing} 行")

        # 4) staging 审计
        dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {stg} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        assert dup == 0, f"staging 主键重复 {dup}"
        null_main = con.execute(f"SELECT COUNT(*) FROM {stg} WHERE 主力净流入 IS NULL").fetchone()[0]
        null_ret = con.execute(f"SELECT COUNT(*) FROM {stg} WHERE 散户净流入 IS NULL").fetchone()[0]
        inf = con.execute(f"""SELECT COUNT(*) FROM {stg}
            WHERE NOT ISFINITE(主力净流入) OR NOT ISFINITE(散户净流入)
               OR (振幅百分比 IS NOT NULL AND NOT ISFINITE(振幅百分比))""").fetchone()[0]
        print(f"[审计] 主键重复={dup}, 主力净流入空={null_main}, 散户净流入空={null_ret}, 非有限值={inf}")
        assert null_main == 0 and null_ret == 0 and inf == 0, "staging 数据质量不合格"
        daterange = con.execute(f"SELECT MIN(交易日期), MAX(交易日期) FROM {stg}").fetchone()
        ncode = con.execute(f"SELECT COUNT(DISTINCT 股票代码) FROM {stg}").fetchone()[0]
        print(f"[审计] 待补日期范围 {daterange[0]}~{daterange[1]}, 股票数 {ncode}")

        if args.dry_run:
            print("[仅演练] 未落库。")
            con.execute(f"DROP TABLE IF EXISTS {stg}")
            return

        # 5) 备份被测表
        os.makedirs(BAKDIR, exist_ok=True)
        bak = os.path.join(BAKDIR, f"daily_fundflow_{time.strftime('%Y%m%d_%H%M%S')}.duckdb")
        con.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
        con.execute(f'CREATE SCHEMA IF NOT EXISTS bk."资金流"')
        con.execute(f'DROP TABLE IF EXISTS bk."资金流"."日频资金流"')
        con.execute(f'CREATE TABLE bk."资金流"."日频资金流" AS SELECT * FROM {T_DAILY}')
        n_back = con.execute(f'SELECT COUNT(*) FROM bk."资金流"."日频资金流"').fetchone()[0]
        print(f"[备份] {n_back} 行 → {bak}")
        con.execute("DETACH bk")

        # 6) INSERT 缺失主键（只补 可验证列，其余断供列不写入即保留 NULL）
        con.execute(f"""
        INSERT INTO {T_DAILY} (交易日期, 股票代码, 收盘价, 主力净流入, 散户净流入, 振幅百分比)
        SELECT 交易日期, 股票代码, 收盘价, 主力净流入, 散户净流入, 振幅百分比 FROM {stg}
        """)

        # 7) 终审
        final_dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {T_DAILY} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        assert final_dup == 0, f"终审主键重复 {final_dup}"
        # 交叉验证补齐值再次对账(任抽)
        spot = con.execute(f"""
        SELECT SUM(CASE WHEN ABS(t.主力净流入-d.主力净流入)>0.5 THEN 1 ELSE 0 END) 主力不一致,
               SUM(CASE WHEN ABS(t.散户净流入-(d.中单净额+d.小单净额))>0.5 THEN 1 ELSE 0 END) 散户不一致
        FROM {T_DAILY} t JOIN {T_DETAIL} d USING (股票代码,交易日期)
        WHERE t.交易日期 > DATE '{base_date}'""").fetchone()
        print(f"[终审-交叉对账] 主力净流入不一致={spot[0]}, 散户净流入不一致={spot[1]}")
        n_tot = con.execute(f"SELECT COUNT(*) FROM {T_DAILY}").fetchone()[0]
        print(f"[落库] 新增 {n_missing} 行, 表总行 {n_tot}, 主键重复={final_dup}")
        con.execute(f"DROP TABLE IF EXISTS {stg}")
    finally:
        con.close()
    print("完成。")


if __name__ == "__main__":
    main()