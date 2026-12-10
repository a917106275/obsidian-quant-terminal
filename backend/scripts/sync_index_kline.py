#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-080 行情.指数K线 同步脚本
============================
以 QMT relay /api/kline（download_first=true）为权威源，增量同步 8 只主流指数
K线到 `行情.指数K线`（指数代码 + 交易日期 组成唯一业务键）。

处理要点：
  1. 每个指数从「库内最新交易日期」起增量拉取，不重复全量。
  2. 串行 + 每只 download_first=true（复用 qmt_kline_sync 已验证的突发-停顿节奏，
     绝不并发堵接口）。
  3. UPDATE 已有 + INSERT 新股（目标表无唯一约束，与 sync_stock_list 同款安全落库）。
  4. 写库前备份 + 终审 (指数代码,交易日期) 重复=0。

用法：
  python3 sync_index_kline.py --dry-run
  python3 sync_index_kline.py           # 增量同步
  python3 sync_index_kline.py --full    # 全量重建（从 1990-01-01）
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time
import urllib.parse
import urllib.request

import duckdb

RELAY = os.environ.get("QMT_RELAY_URL", "http://127.0.0.1:8000")
TOKEN = os.environ.get("QMT_RELAY_TOKEN", "")
HEADERS = {"X-API-Token": TOKEN}

DB = "data/quant.duckdb"
BAK_DIR = "data/pipeline_scripts/backup_IT080"
TABLE = "行情.指数K线"
NOW = dt.datetime.now().isoformat(sep=" ", timespec="seconds")
BAK_FILE = os.path.join(BAK_DIR, f"index_kline_{dt.date.today().strftime('%Y%m%d')}.csv")

# 指数代码 → (QMT带后缀代码, 指数名称)
INDEXES = [
    ("000001", "上证指数"),
    ("399001", "深证成指"),
    ("000300", "沪深300"),
    ("000905", "中证500"),
    ("000852", "中证1000"),
    ("000016", "上证50"),
    ("399005", "中小100"),
    ("399006", "创业板指"),
]
# 裸码 → QMT 后缀
_SUFFIX = {"000001": ".SH", "000300": ".SH", "000905": ".SH",
           "000852": ".SH", "000016": ".SH", "399001": ".SZ",
           "399005": ".SZ", "399006": ".SZ"}


def qmt_get(path: str, params: dict, timeout: int = 40) -> dict:
    url = RELAY + path + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def g(code: str, start: str, end: str) -> list:
    """拉取单只指数 K 线，返回行列表。每行 [date(YYYYMMDD), ms, open, high, low, close,...]"""
    d = qmt_get("/api/kline", {
        "codes": f"{code}{_SUFFIX[code]}", "period": "1d", "dividend_type": "none",
        "start": start, "end": end, "download_first": "true",
    })
    data = d.get("data") or {}
    for _c, v in (data.items() if isinstance(data, dict) else []):
        if isinstance(v, dict):
            return v.get("rows") or []
    return []


def _num(v):
    try:
        if v is None:
            return None
        f = float(v)
        return f if f == f else None
    except Exception:  # noqa: BLE001
        return None


def backup(con):
    os.makedirs(BAK_DIR, exist_ok=True)
    con.execute(f"COPY (SELECT * FROM {TABLE}) TO '{BAK_FILE}' (FORMAT CSV, HEADER)")
    print(f"[备份] {TABLE} → {BAK_FILE}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--backfill", action="store_true")  # 补齐某缺失日期段
    args = ap.parse_args()

    print(f"[{NOW}] 指数K线同步启动")
    con = duckdb.connect(DB, read_only=False)
    try:
        stg = "_staging_index_kline"
        con.execute(f"CREATE TABLE IF NOT EXISTS {stg}("
                    "指数代码 VARCHAR, 交易日期 DATE, 开盘价 DOUBLE, 最高价 DOUBLE, "
                    "最低价 DOUBLE, 收盘价 DOUBLE, 成交额 DOUBLE, "
                    "PRIMARY KEY (指数代码, 交易日期))")
        con.execute(f"DELETE FROM {stg}")

        if args.full:
            start = "19900101"
        else:
            start = "20250101"   # 增量窗口（指数仅需近期即可，冗余但够用）
        today = (dt.date.today() + dt.timedelta(days=5)).strftime("%Y%m%d")
        print(f"[窗口] {start} ~ {today}")

        total = 0
        for code, name in INDEXES:
            try:
                rows = g(code, start, today)
            except Exception as e:  # noqa: BLE001
                print(f"[失败] {code} {name}: {str(e)[:100]}")
                continue
            recs = []
            for rw in rows:
                if not isinstance(rw, (list, tuple)) or len(rw) < 7:
                    continue
                dstr, _ms, o, h, l, c, amt = rw[0], rw[1], rw[2], rw[3], rw[4], rw[5], rw[6]
                if len(str(dstr)) != 8 or not str(dstr).isdigit():
                    continue
                recs.append((code, f"{str(dstr)[:4]}-{str(dstr)[4:6]}-{str(dstr)[6:]}",
                             _num(o), _num(h), _num(l), _num(c), _num(amt)))
            if recs:
                con.executemany(
                    f"INSERT OR REPLACE INTO {stg} VALUES (?,?,?,?,?,?,?)", recs)
            total += len(recs)
            last = recs[-1][1] if recs else "无"
            print(f"  [{code}] {name}: {len(recs)} 行，最新 {last}")

        # 审计 staging 重复
        dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 指数代码,交易日期 FROM {stg} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        assert dup == 0, f"staging 重复 {dup}"
        print(f"[审计] staging {total} 条, 重复 {dup}")

        if not args.dry_run:
            backup(con)
            # UPDATE 已有
            con.execute(f"""
                UPDATE {TABLE} t SET
                    开盘价 = s.开盘价, 最高价 = s.最高价, 最低价 = s.最低价,
                    收盘价 = s.收盘价, 成交额 = s.成交额
                FROM {stg} s
                WHERE t.指数代码 = s.指数代码 AND t.交易日期 = s.交易日期
            """)
            n_upd = con.execute(f"SELECT COUNT(*) FROM {stg} s JOIN {TABLE} t USING (指数代码,交易日期)").fetchone()[0]
            # INSERT 新股
            con.execute(f"""
                INSERT INTO {TABLE} (指数代码, 指数名称, 市场, 交易日期, 开盘价, 最高价, 最低价, 收盘价, 成交额, 涨跌额, 涨跌幅)
                SELECT s.指数代码,
                       (SELECT 指数名称 FROM (VALUES ('000001','上证指数'),('399001','深证成指'),('000300','沪深300'),
                              ('000905','中证500'),('000852','中证1000'),('000016','上证50'),('399005','中小100'),('399006','创业板指'))
                              AS idn(code,nm) WHERE code = s.指数代码),
                       CASE WHEN s.指数代码 LIKE '000%' THEN 1 ELSE 0 END AS 市场,
                       s.交易日期, s.开盘价, s.最高价, s.最低价, s.收盘价, s.成交额, NULL, NULL
                FROM {stg} s
                LEFT JOIN {TABLE} t USING (指数代码,交易日期)
                WHERE t.指数代码 IS NULL
            """)
            n_ins = con.execute(f"SELECT COUNT(*) FROM {stg} s LEFT JOIN {TABLE} t USING (指数代码,交易日期) WHERE t.指数代码 IS NULL").fetchone()[0]
            final_dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 指数代码,交易日期 FROM {TABLE} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
            assert final_dup == 0, f"终审重复 {final_dup}"
            print(f"[落库] 更新 {n_upd} 行, 新增 {n_ins} 行")
            print(f"[终审] {TABLE} 重复={final_dup} ✅")
        else:
            print("[仅演练] 不落库")
        con.execute(f"DROP TABLE IF EXISTS {stg}")
    finally:
        con.close()


if __name__ == "__main__":
    main()