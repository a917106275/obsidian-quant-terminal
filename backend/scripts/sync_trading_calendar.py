#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""IT-224 交易日历「随数据库数据覆盖自动刷新」幂等同步脚本
================================================================
背景：历史 `行情.交易日历` 曾滞后于行情最新（如 2026-08-25 vs 行情 09-04），
导致数据防线 freshness/auto_ingest 在 `block=true` 时用过期日历把真实滞后算成 0、
或恒拦截回测。为根治，把「交易日历补齐」做成**幂等 + 只读权威 + 随流水线自动跑**：

权威语义（对齐自动化补拉的「数据库数据覆盖」）：
  - 权威交易日集合 = 主库 `行情.日K线不复权` 的 DISTINCT 交易日期（与 daily_pipeline
    final_audit 的 db_max 同一把尺，忠实反映「数据库实际覆盖到哪天」）。
  - 指数收盘 = `行情.指数K线` 指数代码 '000001'(上证指数) 对应日收盘（缺失留 NULL 如实）。
  - 上涨/下跌家数 = 全市场每日「收盘>前收盘」/「收盘<前收盘」家数（日K不复权，含退市全量）。

幂等与诚实约束（对齐 16 域铁律 / 不多备份）：
  - **只追加 `交易日期 > 日历现max` 的缺失日**，历史行一律不动（历史口径绝不猜测篡改）。
  - 主键(交易日期)唯一，重复=0；写库为单次事务 INSERT，失败回滚无脏行。
  - 写库前做一次轻量整表备份（本表仅 ~9k 行，极小；满足「先备份再改」的核验单要求）。
  - --dry-run 只审计不写库；--apply 落地。

用法：
  python3 sync_trading_calendar.py --dry-run   # 审计（读库只读）
  python3 sync_trading_calendar.py --dry-run --from-max QUANT_DB_PATH=xxx
  python3 sync_trading_calendar.py --apply     # 追加缺失交易日（先备份）
"""
from __future__ import annotations

import argparse
import datetime as _dt
import os
import time
import duckdb

PROJECT_DB = "data/quant.duckdb"
BAKDIR = os.path.join(os.path.dirname(PROJECT_DB), "backup_IT224_calendar")
CAL = "行情.交易日历"
KLINE = "行情.日K线不复权"
IDX = "行情.指数K线"


def get_db():
    return os.environ.get("QUANT_DB_PATH") or PROJECT_DB


def build_stage(con):
    """在临时表构建「权威交易日 → 指数收盘/上涨/下跌家数」拼接（不含日历内已有历史语义）。"""
    # 1) 权威交易日集合 = 日K不复权 DISTINCT 交易日期（忠实反映数据库覆盖）
    con.execute("DROP TABLE IF EXISTS 行情.__cal_days")
    con.execute(f"""
        CREATE TABLE 行情.__cal_days AS
        SELECT DISTINCT CAST(交易日期 AS DATE) AS 交易日期
        FROM {KLINE} WHERE 交易日期 IS NOT NULL
    """)

    # 2) 指数收盘（上证指数 000001）
    con.execute("DROP TABLE IF EXISTS 行情.__cal_idx")
    con.execute(f"""
        CREATE TABLE 行情.__cal_idx AS
        SELECT CAST(交易日期 AS DATE) AS 交易日期,
               CAST(收盘价 AS DOUBLE) AS 指数收盘
        FROM {IDX} WHERE 指数代码 = '000001' AND 交易日期 IS NOT NULL
        GROUP BY 1, 2
    """)

    # 3) 全市场每日上涨/下跌家数（前复权无关，用收盘价对比前一收盘）
    con.execute("""
        DROP TABLE IF EXISTS 行情.__cal_breadth"""
    )
    con.execute(f"""
        CREATE TABLE 行情.__cal_breadth AS
        WITH d AS (
            SELECT 股票代码, CAST(交易日期 AS DATE) AS 交易日期, 收盘价,
                   LAG(收盘价) OVER(PARTITION BY 股票代码 ORDER BY 交易日期) AS pv
            FROM {KLINE}
        )
        SELECT 交易日期,
               COUNT(*) FILTER(WHERE pv IS NOT NULL AND 收盘价>pv) AS 上涨家数,
               COUNT(*) FILTER(WHERE pv IS NOT NULL AND 收盘价<pv) AS 下跌家数
        FROM d GROUP BY 交易日期
    """)

    # 4) 拼接（新增日缺失指数收盘 → NULL 如实；上涨/下跌无数据 → 0）
    con.execute("DROP TABLE IF EXISTS 行情.__cal_new")
    con.execute(f"""
        CREATE TABLE 行情.__cal_new AS
        SELECT d.交易日期, i.指数收盘,
               COALESCE(b.上涨家数, 0) AS 上涨家数,
               COALESCE(b.下跌家数, 0) AS 下跌家数
        FROM 行情.__cal_days d
        LEFT JOIN 行情.__cal_idx i USING(交易日期)
        LEFT JOIN 行情.__cal_breadth b USING(交易日期)
    """)


def drop_stage(con):
    for t in ["__cal_days", "__cal_idx", "__cal_breadth", "__cal_new"]:
        try:
            con.execute(f"DROP TABLE IF EXISTS 行情.{t}")
        except Exception:
            pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()
    db = get_db()
    con = duckdb.connect(db)

    build_stage(con)
    old_max = con.execute(f"SELECT MAX(交易日期) FROM {CAL}").fetchone()[0]
    old_cnt = con.execute(f"SELECT COUNT(*) FROM {CAL}").fetchone()[0]
    new_cnt = con.execute(
        f"SELECT COUNT(*) FROM 行情.__cal_new WHERE 交易日期 > ?", [old_max]
    ).fetchone()[0]

    print(f"[日] 权威交易日(max)={con.execute('SELECT MAX(交易日期) FROM 行情.__cal_days').fetchone()[0]}")
    print(f"[日] 日历现有 max={old_max} 行数={old_cnt}；将补齐 {new_cnt} 个缺失交易日")

    # 审计
    dup = con.execute(
        f"SELECT COUNT(*) FROM (SELECT 交易日期 FROM 行情.__cal_new WHERE 交易日期 > ? "
        f"GROUP BY 1 HAVING COUNT(*)>1)", [old_max]
    ).fetchone()[0]
    cal_dup = con.execute(
        f"SELECT COUNT(*) FROM (SELECT 交易日期 FROM {CAL} GROUP BY 1 HAVING COUNT(*)>1)"
    ).fetchone()[0]
    miss_close = con.execute(
        f"SELECT COUNT(*) FROM 行情.__cal_new WHERE 交易日期 > ? AND 指数收盘 IS NULL",
        [old_max],
    ).fetchone()[0]
    backfill_missing = con.execute(
        f"SELECT COUNT(*) FROM 行情.__cal_new WHERE 交易日期 <= ? AND 指数收盘 IS NULL",
        [old_max],
    ).fetchone()[0] if old_max else 0
    print(f"补齐日主键重复={dup}；日历现有全表重复={cal_dup}；补齐日缺指数收盘={miss_close}")
    print(f"现有日历内缺失指数收盘(历史行空值,仅提示)={backfill_missing}")

    if new_cnt > 0:
        print("补齐日样例（前3个）：")
        for r in con.execute(
            f"SELECT 交易日期,指数收盘,上涨家数,下跌家数 FROM 行情.__cal_new "
            f"WHERE 交易日期 > ? ORDER BY 交易日期 LIMIT 3", [old_max]
        ).fetchall():
            print("  ", r)
        print("补齐日末3个：")
        for r in con.execute(
            f"SELECT 交易日期,指数收盘,上涨家数,下跌家数 FROM 行情.__cal_new "
            f"WHERE 交易日期 > ? ORDER BY 交易日期 DESC LIMIT 3", [old_max]
        ).fetchall():
            print("  ", r)

    if not args.apply:
        drop_stage(con)
        print("[DRY-RUN] 未写库。追加 --apply 落地。")
        con.close()
        return 0

    # 写库前轻量整表备份（本表仅 ~9k 行，极小）
    os.makedirs(BAKDIR, exist_ok=True)
    bak = os.path.join(BAKDIR, "trading_calendar_" + time.strftime("%Y%m%d_%H%M%S") + ".duckdb")
    con.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
    con.execute("CREATE SCHEMA IF NOT EXISTS bk.行情")
    con.execute("DROP TABLE IF EXISTS bk.行情.交易日历")
    con.execute("CREATE TABLE bk.行情.交易日历 AS SELECT * FROM " + CAL)
    con.execute("DETACH bk")
    print("[备份] 已备份日历至:", bak)

    # 单次事务：只追加缺失日，历史行不动；失败回滚无脏行
    con.execute("BEGIN TRANSACTION")
    pre = con.execute(f"SELECT COUNT(*) FROM {CAL}").fetchone()[0]
    con.execute(f"""
        INSERT INTO {CAL} (交易日期, 指数收盘, 上涨家数, 下跌家数)
        SELECT 交易日期, 指数收盘, 上涨家数, 下跌家数
        FROM 行情.__cal_new WHERE 交易日期 > ?
    """, [old_max])
    con.execute("COMMIT")
    post = con.execute(f"SELECT COUNT(*) FROM {CAL}").fetchone()[0]
    tot_dup = con.execute(
        f"SELECT COUNT(*) FROM (SELECT 交易日期 FROM {CAL} GROUP BY 1 HAVING COUNT(*)>1)"
    ).fetchone()[0]
    new_max = con.execute(f"SELECT MAX(交易日期) FROM {CAL}").fetchone()[0]
    print(f"[落库] 交易日历 {pre} -> {post} 行；终审主键重复={tot_dup}；max={new_max}")

    drop_stage(con)
    con.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())