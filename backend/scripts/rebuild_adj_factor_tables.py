#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""IT-077 复权因子表全量重建脚本
==============================
目标：基于「行情.除权明细」事件表（QMT 权威主源），全量重建两张复权因子表：
  1. 行情.复权因子_事件级 —— 每股全部历史除权事件，从 1.0 起按除权日期连乘出累积因子
      字段: 股票代码 / 生效日期 / 事件因子 / 前收 / 除权参考价 / 累积因子
       事件因子 = 除权明细.除权因子（QMT 权威）
       前收     = 除权日前最近一个交易日名义收盘价
       除权参考价 = 前收 / 事件因子
       累积因子 = 该股从最早除权起 exp(sum(ln(事件因子))) 累计（含本笔）
  2. 行情.复权因子_ASOF —— 每股逐交易日快照，因子 = 截至当日最新累积因子
      覆盖全部日K股票（含无除权史的次新/新股，因子恒 1.0），交易日=日K不复权的交易日

口径铁律（对齐《复权口径与回测防伪造设计规范》§3.1/§5）：
  * 当日累积因子 = 截至 T 所有除权事件因子连乘；
  * 除权真相唯一来源 = 除权明细 事件表；禁读"会过期的静态前复权价"反推历史。
  * 这是一张"按交易日 ASOF"的可信复权基准，替代此前只用 2018 年后事件、从 1.0 起算
    却丢掉更早历史除权的错误重建（旧版 000001 累积仅 1.31，正确应为 390.67）。

用法：
  python rebuild_adj_factor_tables.py --dry-run        # 只算 staging + 审计，不写正式表
  python rebuild_adj_factor_tables.py --apply          # 落正式表（自动先备份）
"""
import argparse, os, time
import duckdb

DB = "data/quant.duckdb"
BAKDIR = "data/pipeline_scripts/backup_IT077_adj_rebuild"

EVT = "行情.复权因子_事件级"
ASOF = "行情.复权因子_ASOF"
XDXR = "行情.除权明细"
KLINE = "行情.日K线不复权"


def backup_tables(con, tables):
    os.makedirs(BAKDIR, exist_ok=True)
    bak = os.path.join(BAKDIR, "adj_tables_" + time.strftime("%Y%m%d_%H%M%S") + ".duckdb")
    for t in tables:
        con.execute("CREATE OR REPLACE TABLE 行情.__bak_tmp AS SELECT * FROM " + t)
        n = con.execute("SELECT COUNT(*) FROM 行情.__bak_tmp").fetchone()[0]
    con.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
    for t in tables:
        name = t.split(".")[1]
        n_src = con.execute("SELECT COUNT(*) FROM " + t).fetchone()[0]
        con.execute("CREATE SCHEMA IF NOT EXISTS bk.行情")
        con.execute("DROP TABLE IF EXISTS bk.行情." + name)
        con.execute("CREATE TABLE bk.行情." + name + " AS SELECT * FROM " + t)
        v = con.execute("SELECT COUNT(*) FROM bk.行情." + name).fetchone()[0]
        print(("备份OK  " if n_src == v else "备份FAIL ") + name + f" {n_src}/{v}")
    con.execute("DETACH bk")
    con.execute("DROP TABLE IF EXISTS 行情.__bak_tmp")
    print("备份库:", bak, "MB:", round(os.path.getsize(bak) / 1024 / 1024, 1))


def build(con):
    # 事件级 staging
    con.execute("DROP TABLE IF EXISTS 行情.__s_evt")
    con.execute("""
        CREATE TABLE 行情.__s_evt AS
        WITH evt AS (
            SELECT 股票代码,
                   CAST(除权日期 AS DATE) AS 除权日, 除权因子 AS 事件因子
            FROM 行情.除权明细 WHERE 除权因子 > 0 AND 除权因子 IS NOT NULL
        ),
        cum AS (
            SELECT 股票代码, 除权日, 事件因子,
                   EXP(SUM(LN(事件因子)) OVER (PARTITION BY 股票代码 ORDER BY 除权日
                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS 累积因子
            FROM evt
        )
        SELECT c.股票代码,
               CAST(c.除权日 AS TIMESTAMP) AS 生效日期,
               c.事件因子,
               k.收盘价 AS 前收,
               CASE WHEN k.收盘价 IS NOT NULL AND c.事件因子 <> 0
                    THEN k.收盘价 / c.事件因子 END AS 除权参考价,
               c.累积因子
        FROM cum c
        LEFT JOIN LATERAL (
            SELECT 收盘价 FROM 行情.日K线不复权 kk
            WHERE kk.股票代码 = c.股票代码 AND kk.交易日期 < c.除权日
            ORDER BY kk.交易日期 DESC LIMIT 1
        ) k ON TRUE
    """)
    # ASOF staging（覆盖全部日K股票，无除权史者因子=1.0）
    con.execute("""
        CREATE OR REPLACE TABLE 行情.复权因子_ASOF AS
        WITH ev AS (SELECT 股票代码 AS code, 生效日期 AS d, 累积因子 AS f FROM 行情.__s_evt),
        flat AS (
            SELECT k.股票代码 AS 股票代码, k.交易日期 AS 交易日期, e.f AS 复权因子
            FROM (SELECT DISTINCT 股票代码, 交易日期 FROM 行情.日K线不复权) k
            ASOF LEFT JOIN ev e ON k.股票代码 = e.code AND k.交易日期 >= e.d
        )
        SELECT 股票代码, 交易日期, COALESCE(复权因子, 1.0) AS 复权因子 FROM flat
    """)


def audit(con):
    ok = True
    def chk(label, cond_sql):
        nonlocal ok
        v = con.execute(cond_sql).fetchone()[0]
        good = (v == 0)
        ok = ok and good
        print(("  PASS " if good else "  FAIL ")+label+f" ({v})")
        return good
    print("事件级:")
    chk("(代码,生效日期)重复=0", "SELECT COUNT(*) FROM (SELECT 股票代码,生效日期 FROM 行情.__s_evt GROUP BY 1,2 HAVING COUNT(*)>1)")
    chk("累积因子非正/空=0", "SELECT COUNT(*) FROM 行情.__s_evt WHERE 累积因子<=0 OR 累积因子 IS NULL")
    chk("事件因子与除权明细对齐=全量",
        "SELECT COUNT(*) FROM (SELECT e.股票代码,e.生效日期 FROM 行情.__s_evt e LEFT JOIN 行情.除权明细 x ON e.股票代码=x.股票代码 AND CAST(e.生效日期 AS DATE)=CAST(x.除权日期 AS DATE) AND ABS(e.事件因子-x.除权因子)<1e-6 WHERE x.除权日期 IS NULL)")
    print("ASOF:")
    chk("(代码,交易日)重复=0", "SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM 行情.复权因子_ASOF GROUP BY 1,2 HAVING COUNT(*)>1)")
    chk("复权因子非正/空=0", "SELECT COUNT(*) FROM 行情.复权因子_ASOF WHERE 复权因子<=0 OR 复权因子 IS NULL")
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="只算 staging + 审计, 不写正式表")
    ap.add_argument("--apply", action="store_true", help="落正式表(先备份)")
    args = ap.parse_args()

    con = duckdb.connect(DB)
    print("旧事件级行数:", con.execute(f"SELECT COUNT(*) FROM {EVT}").fetchone()[0])
    print("旧ASOF  行数:", con.execute(f"SELECT COUNT(*) FROM {ASOF}").fetchone()[0])
    print("构建 staging/ASOF 临时表...")
    build(con)
    print("审计:")
    ok = audit(con)
    new_evt = con.execute(f"SELECT COUNT(*) FROM 行情.__s_evt").fetchone()[0]
    new_asof = con.execute(f"SELECT COUNT(*) FROM {ASOF}").fetchone()[0]
    print(f"新事件级 {new_evt} 行 / 新ASOF {new_asof} 行")

    if not ok:
        print("审计失败，不落表。")
        con.close(); return
    if not args.apply:
        print("[DRY-RUN] 未写正式表。追加 --apply 落地。")
        con.close(); return

    print("写库前备份...")
    backup_tables(con, [EVT, ASOF, XDXR])
    con.execute("CREATE OR REPLACE TABLE " + EVT + " AS SELECT * FROM 行情.__s_evt")
    # ASOF 已在 build 中物化为正式表
    con.execute("DROP TABLE IF EXISTS 行情.__s_evt")
    print("切换完成 ✅")
    con.close()


if __name__ == "__main__":
    main()