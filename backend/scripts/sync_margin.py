#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-080 资金流.融资融券 同步脚本
===============================
数据源 = akshare 双接口合成全市场融资融券明细：
  上交所 stock_margin_detail_sse（信用交易日内数据，T+0 可获取）
  深交所 stock_margin_detail_szse（融资融券明细，T+1 延迟）

诚实合规约束（IT-080-NOTE-MARGIN）：
  * 上交所当天可获取，深交所延迟一天——这是交易所发布节奏，脚本如实写入各自能拿到的最新日期，
    不强行补齐缺失日、不伪造。
  * UPSERT 唯一键 (股票代码, 交易日期)，staging 审计 + 终审重复=0。
  * 目标表「股票名称」与「证券简称」历史冗余，脚本两者同写（保持既有行内一致）。

用法：
  python3 sync_margin.py --dry-run
  python3 sync_margin.py --date 20260821   # 指定日期增量
  python3 sync_margin.py --full            # 全量历史回填（按日，逐日增量）
  python3 sync_margin.py                    # 默认：最新可获取日增量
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
TABLE = "资金流.融资融券"
BAK_FILE = os.path.join(BAK_DIR, f"margin_{dt.date.today().strftime('%Y%m%d')}.csv")


def _num(v):
    try:
        if v is None or (isinstance(v, float) and v != v):
            return None
        f = float(v)
        return int(f) if f == int(f) else f
    except Exception:  # noqa: BLE001
        return None


def fetch_sse(date: str):
    """上交所融资融券明细。date=YYYYMMDD。返回 (行列表, 实际日期)。

    akshare 对无数据日（周末/节假日/日期在未来）会抛 Length mismatch 或返回空 df，
    一律视为「该日无数据」→ 返回 ([], None) 让调用方回退到更早交易日。绝不异常冒泡。
    """
    try:
        df = ak.stock_margin_detail_sse(date=date)
    except Exception:  # noqa: BLE001  接口对该日无数据/暂不可用
        return [], None
    if df is None or df.empty:
        return [], None
    rows = []
    actual = None
    for _, r in df.iterrows():
        d = str(r.get("信用交易日期", ""))
        if len(d) >= 8:
            actual = f"{d[:4]}-{d[4:6]}-{d[6:8]}"
        code = str(r.get("标的证券代码", "")).strip()
        if not code.isdigit() or len(code) != 6:
            continue
        rows.append({
            "股票代码": code,
            "股票名称": str(r.get("标的证券简称", "")),
            "融资余额": _num(r.get("融资余额")),
            "融资买入额": _num(r.get("融资买入额")),
            "融资偿还额": _num(r.get("融资偿还额")),
            "融券余量": _num(r.get("融券余量")),
            "融券卖出量": _num(r.get("融券卖出量")),
            "融券偿还量": _num(r.get("融券偿还量")),
            "原始日期": d[:8] if d else None,
            "市场": "SH",
        })
    return rows, actual


def fetch_szse(date: str):
    """深交所融资融券明细（T+1 延迟）。date=YYYYMMDD。返回 (行列表, 实际日期)。

    akshare stock_margin_detail_szse 返回的列不含日期字段，接口传什么 date 就返回
    该日数据 → 实际日期 = 传入 date（T+1：今天应查昨天）。绝不可解析为 None。
    对无数据日/异常同理回退。
    """
    try:
        df = ak.stock_margin_detail_szse(date=date)
    except Exception:  # noqa: BLE001
        return [], None
    if df is None or df.empty:
        return [], None
    rows = []
    actual = f"{date[:4]}-{date[4:6]}-{date[6:]}"
    for _, r in df.iterrows():
        code = str(r.get("证券代码", "")).strip()
        if not code.isdigit() or len(code) not in (6,):
            code = code.zfill(6)
        if len(code) != 6:
            continue
        rows.append({
            "股票代码": code,
            "股票名称": str(r.get("证券简称", "")),
            "融资余额": _num(r.get("融资余额")),
            "融资买入额": _num(r.get("融资买入额")),
            "融资偿还额": None,              # szse 无此列
            "融券余量": _num(r.get("融券余量")),
            "融券卖出量": _num(r.get("融券卖出量")),
            "融券偿还量": None,
            "融券余额": _num(r.get("融券余额")),
            "融资融券余额": _num(r.get("融资融券余额")),
            "原始日期": date,
            "市场": "SZ",
        })
    return rows, actual


def backup(con):
    os.makedirs(BAK_DIR, exist_ok=True)
    con.execute(f"COPY (SELECT * FROM {TABLE}) TO '{BAK_FILE}' (FORMAT CSV, HEADER)")
    print(f"[备份] {TABLE} → {BAK_FILE}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--date", type=str, default=None, help="YYYYMMDD")
    ap.add_argument("--full", action="store_true")
    args = ap.parse_args()

    print(f"[{dt.datetime.now()}] 融资融券同步启动 target={args.date or '自动'}")
    con = duckdb.connect(DB, read_only=False)
    try:
        stg = "_staging_margin"
        con.execute(f"CREATE TABLE IF NOT EXISTS {stg}("
                    "股票代码 VARCHAR, 交易日期 DATE, 股票名称 VARCHAR, "
                    "融资余额 BIGINT, 融资买入额 BIGINT, 融资偿还额 DOUBLE, "
                    "融券余量 BIGINT, 融券卖出量 BIGINT, 融券偿还量 DOUBLE, "
                    "原始日期 VARCHAR, 市场 VARCHAR, 证券简称 VARCHAR, 融券余额 DOUBLE, 融资融券余额 DOUBLE, "
                    "PRIMARY KEY (股票代码, 交易日期))")
        con.execute(f"DELETE FROM {stg}")

        def ingest(rows, trade_date):
            _d = trade_date.replace("-", "")
            recs = [(r["股票代码"], trade_date, r["股票名称"], r.get("融资余额"), r.get("融资买入额"),
                     r.get("融资偿还额"), r.get("融券余量"), r.get("融券卖出量"), r.get("融券偿还量"),
                     _d, r["市场"], r.get("股票名称"), r.get("融券余额"), r.get("融资融券余额"))
                    for r in rows]
            if recs:
                con.executemany(f"INSERT OR REPLACE INTO {stg} VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", recs)
            return len(recs)

        # 全量模式：从库内最新日算起，逐日向前补（最多近 60 个交易日）
        if args.full:
            mx = con.execute(f"SELECT MAX(交易日期) FROM {TABLE}").fetchone()[0]
            start_d = (mx - dt.timedelta(days=30)).strftime("%Y%m%d") if mx else "20240101"
            print(f"[全量回填] 从 {start_d} 起逐日补")
            d = dt.date(*(int(start_d[:4]), int(start_d[4:6]), int(start_d[6:])))
            end_d = dt.date.today()
            total = 0
            while d <= end_d and (end_d - d).days <= 400:
                ds = d.strftime("%Y%m%d")
                sse_r, sse_d = fetch_sse(ds)
                sz_r, sz_d = fetch_szse(ds)
                if sse_r:
                    total += ingest(sse_r, sse_d or d.isoformat())
                if sz_r:
                    total += ingest(sz_r, sz_d or d.isoformat())
                if sse_r or sz_r:
                    print(f"  [{ds}] sse{len(sse_r)} sz{len(sz_r)}")
                d += dt.timedelta(days=1)
                time.sleep(0.2)
            print(f"[全量回填] 共 {total} 行")
        else:
            # 增量：两个市场各自回退到「API 能给的最新交易日」——绝不强行对齐、绝不伪造。
            #   上交所 T+0：从 target 起回退 0..5 天取第一个非空（遇周末/节假日/未披露自动找到最近可用日）。
            #   深交所 T+1：交易所次日才披露，从 target-1 起回退 1..6 天取第一个非空。
            # 诚实合规：这是交易所真实披露节奏，缺失的日不补、不伪造数值。
            sse_r, sse_d = [], None
            for sd in [(dt.date.today() - dt.timedelta(days=k)).strftime("%Y%m%d") for k in range(0, 6)]:
                sse_r, sse_d = fetch_sse(sd)
                if sse_r:
                    break
            sz_r, sz_d = [], None
            for sd in [(dt.date.today() - dt.timedelta(days=k)).strftime("%Y%m%d") for k in range(1, 7)]:
                sz_r, sz_d = fetch_szse(sd)
                if sz_r:
                    break
            n = ingest(sse_r, sse_d) if sse_r else 0
            n2 = ingest(sz_r, sz_d) if sz_r else 0
            print(f"[增量] 上交所 {n} 行（{sse_d}），深交所 {n2} 行（{sz_d}）")

        dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {stg} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        assert dup == 0, f"staging 重复 {dup}"
        n_stage = con.execute(f"SELECT COUNT(*) FROM {stg}").fetchone()[0]
        print(f"[审计] staging {n_stage} 条, 重复 {dup}")

        if not args.dry_run:
            backup(con)
            # 先算缺失(应新增)行数，再 UPDATE 已有行、INSERT 缺失行。
            # 绝不能 INSERT 后再 COUNT LEFT JOIN——那时 staging 已全部匹配、恒报 0。
            n_ins = con.execute(
                f"SELECT COUNT(*) FROM {stg} s LEFT JOIN {TABLE} t USING (股票代码,交易日期)"
                f" WHERE t.股票代码 IS NULL").fetchone()[0]
            n_upd = n_stage - n_ins  # staging 中非缺失的行 = 目标表已存在 → 本次更新它们
            con.execute(f"""
                UPDATE {TABLE} t SET
                    股票名称 = s.股票名称, 融资余额 = COALESCE(s.融资余额, t.融资余额),
                    融资买入额 = COALESCE(s.融资买入额, t.融资买入额),
                    融资偿还额 = COALESCE(s.融资偿还额, t.融资偿还额),
                    融券余量 = COALESCE(s.融券余量, t.融券余量),
                    融券卖出量 = COALESCE(s.融券卖出量, t.融券卖出量),
                    融券偿还量 = COALESCE(s.融券偿还量, t.融券偿还量),
                    原始日期 = s.原始日期, 市场 = s.市场, 证券简称 = s.证券简称,
                    融券余额 = COALESCE(s.融券余额, t.融券余额),
                    融资融券余额 = COALESCE(s.融资融券余额, t.融资融券余额)
                FROM {stg} s
                WHERE t.股票代码 = s.股票代码 AND t.交易日期 = s.交易日期
            """)
            con.execute(f"""
                INSERT INTO {TABLE} (股票代码, 交易日期, 股票名称, 融资余额, 融资买入额, 融资偿还额,
                                     融券余量, 融券卖出量, 融券偿还量, 原始日期, 市场, 证券简称, 融券余额, 融资融券余额)
                SELECT s.股票代码, s.交易日期, s.股票名称, s.融资余额, s.融资买入额, s.融资偿还额,
                       s.融券余量, s.融券卖出量, s.融券偿还量, s.原始日期, s.市场, s.证券简称, s.融券余额, s.融资融券余额
                FROM {stg} s
                LEFT JOIN {TABLE} t USING (股票代码,交易日期)
                WHERE t.股票代码 IS NULL
            """)
            final_dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {TABLE} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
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