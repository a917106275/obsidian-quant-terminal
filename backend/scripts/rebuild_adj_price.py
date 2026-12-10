#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""IT-087 F1 前复权/后复权价表全量重建脚本
=========================================
背景：现「行情.日K线前复权/后复权」表陈旧(停06-22、仅3808股)、计算方式错误——
      前复权未按「每股最新累积因子归一」，等于存了未复权价(600519 06-17 应为1211 却存1240)。
目标：基于权威「复权因子_ASOF(到08-21)」+「日K线不复权(到08-21)」全量重建两张复权价表，
      覆盖全市场 5344 股、到最近交易日 08-21。
口径（对齐《复权口径与回测防伪造设计规范》《价格双轨制》）：
  后复权价 = 不复权价 × 当日累积因子          (累积因子从 1.0 连乘，单调不回看)
  前复权价 = 不复权价 × 当日累积因子 / 该股最新交易日累积因子 (归一至最新，最新日=不复权价)
  用 ASOF 因子快照（每股逐交易日），禁读“会过期的静态前复权价”反推。
  前复权用于信号(adj_)、不复权用于成交(raw_)；前复权价随新分红整体平移是正常特性。

用法：
  python3 rebuild_adj_price.py --dry-run   # staging+审计，不写库
  python3 rebuild_adj_price.py --apply     # 重建两表(先备份)
"""
from __future__ import annotations
import argparse, os, time
import duckdb

DB = "data/quant.duckdb"
BAKDIR = "data/pipeline_scripts/backup_IT087_adjprice"
QFQ = "行情.日K线前复权"
HFQ = "行情.日K线后复权"
ASOF = "行情.复权因子_ASOF"
RAW = "行情.日K线不复权"


def build(con):
    con.execute("DROP TABLE IF EXISTS 行情.__adj_hfq")
    con.execute("DROP TABLE IF EXISTS 行情.__adj_qfq")
    # 有效行口径: 剔除不复权中 715k 条 0/负价垃圾行(开盘/收盘<=0), 仅对价>0的真实成交日复权
    VALID_RAW = f"(SELECT * FROM {RAW} WHERE 开盘价>0 AND 收盘价>0 AND 最高价>0 AND 最低价>0)"
    # 后复权 staging（全套 OHLC 乘当日累积因子）
    con.execute(f"""
        CREATE TABLE 行情.__adj_hfq AS
        SELECT r.股票代码, r.交易日期,
               r.开盘价 * a.复权因子 AS 后复权开盘价,
               r.最高价 * a.复权因子 AS 后复权最高价,
               r.最低价 * a.复权因子 AS 后复权最低价,
               r.收盘价 * a.复权因子 AS 后复权收盘价
        FROM {VALID_RAW} r
        JOIN {ASOF} a ON a.股票代码=r.股票代码 AND a.交易日期=r.交易日期
    """)
    # 前复权 staging: 全套 OHLC 除以每股最新累积因子（取该股 ASOF 全域最大值=最新累积）
    con.execute(f"""
        CREATE TABLE 行情.__adj_qfq AS
        SELECT r.股票代码, r.交易日期,
               r.开盘价 * a.复权因子 / m.last_f AS 前复权开盘价,
               r.最高价 * a.复权因子 / m.last_f AS 前复权最高价,
               r.最低价 * a.复权因子 / m.last_f AS 前复权最低价,
               r.收盘价 * a.复权因子 / m.last_f AS 前复权收盘价
        FROM {VALID_RAW} r
        JOIN {ASOF} a ON a.股票代码=r.股票代码 AND a.交易日期=r.交易日期
        JOIN (SELECT 股票代码, MAX(复权因子) AS last_f FROM {ASOF}
              GROUP BY 股票代码) m ON m.股票代码 = r.股票代码
    """)


def audit(con):
    ok = True
    def chk(label, s):
        nonlocal ok
        v = con.execute(s).fetchone()[0]; g = (v == 0); ok = ok and g
        print(("  PASS " if g else "  FAIL ") + label + f" ({v})")
    chk("后复权 (代码,交易日)重复=0",
        "SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM 行情.__adj_hfq GROUP BY 1,2 HAVING COUNT(*)>1)")
    chk("前复权 (代码,交易日)重复=0",
        "SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM 行情.__adj_qfq GROUP BY 1,2 HAVING COUNT(*)>1)")
    chk("后复权价<=0 =0", "SELECT COUNT(*) FROM 行情.__adj_hfq WHERE 后复权收盘价<=0 OR 后复权收盘价 IS NULL")
    chk("前复权价<=0 =0", "SELECT COUNT(*) FROM 行情.__adj_qfq WHERE 前复权收盘价<=0 OR 前复权收盘价 IS NULL")
    chk("前复权 最新日=不复权价(本轮基准,±0.001)",
        "SELECT COUNT(*) FROM 行情.__adj_qfq a JOIN 行情.日K线不复权 r ON a.股票代码=r.股票代码 AND a.交易日期=r.交易日期 AND a.交易日期=(SELECT MAX(交易日期) FROM 行情.日K线不复权) WHERE ABS(a.前复权收盘价-r.收盘价)>0.001")
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()
    con = duckdb.connect(DB)
    print("旧前复权:" + str(con.execute(f"SELECT COUNT(*) FROM {QFQ}").fetchone()[0]) +
          " 旧后复权:" + str(con.execute(f"SELECT COUNT(*) FROM {HFQ}").fetchone()[0]))
    # 仅保留 OHLC 四价，这里先用收盘价复权系数统一换算全套 OHLC
    build(con)
    ok = audit(con)
    hq = con.execute("SELECT COUNT(DISTINCT 股票代码), MAX(交易日期) FROM 行情.__adj_hfq").fetchone()
    qq = con.execute("SELECT COUNT(DISTINCT 股票代码), MAX(交易日期) FROM 行情.__adj_qfq").fetchone()
    print(f"新后复权: {hq[0]} 股/到 {hq[1]}; 新前复权: {qq[0]} 股/到 {qq[1]}")

    if not ok:
        con.execute("DROP TABLE IF EXISTS 行情.__adj_hfq"); con.execute("DROP TABLE IF EXISTS 行情.__adj_qfq")
        print("审计失败，不落表。"); con.close(); return
    if not args.apply:
        con.execute("DROP TABLE IF EXISTS 行情.__adj_hfq"); con.execute("DROP TABLE IF EXISTS 行情.__adj_qfq")
        print("[DRY-RUN] 未写库。追加 --apply 落地。"); con.close(); return

    os.makedirs(BAKDIR, exist_ok=True)
    bak = os.path.join(BAKDIR, "adjprice_" + time.strftime("%Y%m%d_%H%M%S") + ".duckdb")
    con.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
    con.execute("CREATE SCHEMA IF NOT EXISTS bk.行情")
    for t, col in [(QFQ, "日K线前复权"), (HFQ, "日K线后复权")]:
        con.execute("DROP TABLE IF EXISTS bk.行情." + col)
        con.execute("CREATE TABLE bk.行情." + col + " AS SELECT * FROM " + t)
    con.execute("DETACH bk")
    print("备份库:", bak)

    VALID_RAW = f"(SELECT * FROM {RAW} WHERE 开盘价>0 AND 收盘价>0 AND 最高价>0 AND 最低价>0)"
    con.execute("DROP TABLE IF EXISTS " + QFQ)
    con.execute(f"""CREATE TABLE {QFQ} AS
        SELECT r.股票代码, r.交易日期,
               r.开盘价 * a.复权因子 / m.last_f AS 前复权开盘价,
               r.最高价 * a.复权因子 / m.last_f AS 前复权最高价,
               r.最低价 * a.复权因子 / m.last_f AS 前复权最低价,
               r.收盘价 * a.复权因子 / m.last_f AS 前复权收盘价
        FROM {VALID_RAW} r JOIN {ASOF} a ON a.股票代码=r.股票代码 AND a.交易日期=r.交易日期
        JOIN (SELECT 股票代码, MAX(复权因子) AS last_f FROM {ASOF} GROUP BY 股票代码) m
             ON m.股票代码=r.股票代码""")
    con.execute("DROP TABLE IF EXISTS " + HFQ)
    con.execute(f"""CREATE TABLE {HFQ} AS
        SELECT r.股票代码, r.交易日期,
               r.开盘价 * a.复权因子 AS 后复权开盘价,
               r.最高价 * a.复权因子 AS 后复权最高价,
               r.最低价 * a.复权因子 AS 后复权最低价,
               r.收盘价 * a.复权因子 AS 后复权收盘价
        FROM {VALID_RAW} r JOIN {ASOF} a ON a.股票代码=r.股票代码 AND a.交易日期=r.交易日期""")
    con.execute("DROP TABLE IF EXISTS 行情.__adj_hfq"); con.execute("DROP TABLE IF EXISTS 行情.__adj_qfq")

    # 终审
    for t in [QFQ, HFQ]:
        n = con.execute(f"SELECT COUNT(*), COUNT(DISTINCT 股票代码), MAX(交易日期) FROM {t}").fetchone()
        dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {t} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        print(f"[终审] {t}: 行数={n[0]} 股数={n[1]} max={n[2]} 重复={dup}")
    con.close()


if __name__ == "__main__":
    main()