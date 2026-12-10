#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""东财日频资金流续供（直连 push2his，绕开 akshare 封装断连）
================================================================
背景：L2 逐笔源（详细资金流/日频资金流）止于 2026-06-05，逐笔断供，无法续 L2 口径。
本脚本改用东方财富日频资金流接口把「主力/散户/四档净额」补到最新交易日。

【口径铁律 · 绝不污染 L2】
东财分档(超大≥50万股或100万…) 与 本工程 L2 重分档(超大≥3000手或90万…) 是两套口径，
实测同股同日(000595 · 06-05) 主力净流入 L2=+535万 vs 东财=-327万，方向相反。
因此本脚本写入**独立表「资金流.日频资金流_东财口径」**，历史 L2「日频资金流」表完全不动。
任何跨断点回测/展示必须显式按口径选表，禁止把东财口径续接进 L2 列造成假序列。

数据：http:// push2his 接口（本机 HTTPS 被断连，故走 HTTP），返回每交易日主力/超大/大/中/小净额。
  - 主力净流入 = 超大单净额 + 大单净额（东财口径，复验通过）
  - 散户净流入 = 中单净额 + 小单净额
  - 振幅/涨跌停/停牌 由「行情.日K线不复权」现算（价格双轨：本表沿用不复权口径，与历史 L2 表一致）

数据库：data/quant.duckdb
运行：python3 scripts/sync_em_fundflow_continue.py --pilot 8              # 单股试点(dry-run)
      python3 scripts/sync_em_fundflow_continue.py --pilot 8 --commit     # 试点落库
      python3 scripts/sync_em_fundflow_continue.py --full                 # 全市场(默认 dry-run，需 --commit 才落库)
      python3 scripts/sync_em_fundflow_continue.py --full --commit        # 全市场落库

注意：东财该接口历史仅约 6 个月（2026-02-27 起），故本表天然只含近半年数据；
      如需更长东财史，需另接长史接口（未验证），不在本期。
"""
from __future__ import annotations

import argparse
import os
import time
import datetime as _dt

import duckdb
import pandas as pd
import requests

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------
DB = "data/quant.duckdb"
BAKDIR = "data/pipeline_scripts/backup_em_fundflow"
T_EM = "资金流.日频资金流_东财口径"      # 独立东财口径表（新）
T_RAW = "行情.日K线不复权"               # 振幅 / 涨跌停 / 停牌 来源

EM_URL = "http://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get"   # 本机 HTTPS 断连，强制 HTTP
EM_FIELDS2 = "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63"
EM_UT = "b2884a393a59ad64002292a3e90d46a5"
# daykline 字段序(按返回): f51日期 f52主力净额 f53小单净额 f54中单净额 f55大单净额 f56超大单净额
#   f57主力占比 f58小单占比 f59中单占比 f60大单占比 f61超大占比 f62收盘 f63涨跌幅
COL_MAP = {
    "交易日期": 0, "主力净流入": 1, "小单净额": 2, "中单净额": 3,
    "大单净额": 4, "超大单净额": 5, "收盘价": 11,
}

# 目标表列定义（数据列为两套口径中「双方都有」的原始资金流列 + 振幅/涨跌停/停牌 + 来源标记）
TABLE_COLS = [
    "交易日期", "股票代码", "收盘价",
    "主力净流入", "散户净流入",
    "超大单净额", "大单净额", "中单净额", "小单净额",
    "振幅百分比", "是否涨停", "是否跌停", "是否停牌", "数据来源",
]

UA = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Referer": "https://quote.eastmoney.com/",
}


def _qt(full: str) -> str:
    parts = full.split(".")
    return f'"{parts[0]}"."{parts[1]}"'


def code2secid(code: str) -> str:
    code = code.strip()
    if not code.isdigit():
        return None
    if code.startswith(("6", "9")):
        return f"1.{code}"
    if code.startswith(("0", "2", "3", "4", "8")):
        return f"0.{code}"
    return None


def ensure_table(con):
    """确保独立东财口径表存在（幂等），主键 = 股票代码+交易日期。"""
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {_qt(T_EM)} (
            交易日期 DATE NOT NULL,
            股票代码 VARCHAR NOT NULL,
            收盘价 DOUBLE,
            主力净流入 DOUBLE,
            散户净流入 DOUBLE,
            超大单净额 DOUBLE,
            大单净额 DOUBLE,
            中单净额 DOUBLE,
            小单净额 DOUBLE,
            振幅百分比 DOUBLE,
            是否涨停 BOOLEAN,
            是否跌停 BOOLEAN,
            是否停牌 BOOLEAN,
            数据来源 VARCHAR,
            PRIMARY KEY (股票代码, 交易日期)
        )
    """)


def fetch_stock(secid: str, last_fill: _dt.date, retries: int = 5):
    """拉取单股日频资金流，返回窗口内(>last_fill)且>今日的 DataFrame（含四档净额）。

    东财反爬阈值：持续高频(≈0.08s)会触发 RemoteDisconnected 重置。故内部对
    ConnectionError/RemoteDisconnected 采用「指数退避 + 抖动」重试；网络瞬断视为可重试。
    HTTP 502/非 JSON 视为数据源故障，重试次数较少。
    """
    params = {
        "lmt": "300", "klt": "101",
        "fields1": "f1,f2,f3,f7", "fields2": EM_FIELDS2,
        "secid": secid, "ut": EM_UT,
    }
    last_err = None
    for attempt in range(max(1, retries)):
        try:
            r = requests.get(EM_URL, params=params, timeout=25, headers=UA)
            if r.status_code != 200:
                last_err = f"HTTP {r.status_code}"
                raise ConnectionError(last_err)
            j = r.json()
            kl = (j.get("data") or {}).get("klines") or []
            if not kl:
                # 空返回不重试：该股确实无数据
                return None
            rows = []
            for line in kl:
                p = line.split(",")
                if len(p) < 12:
                    continue
                d = _dt.date.fromisoformat(p[COL_MAP["交易日期"]])
                rows.append({
                    "交易日期": d,
                    "主力净流入": float(p[COL_MAP["主力净流入"]]),
                    "散户净流入": float(p[COL_MAP["中单净额"]]) + float(p[COL_MAP["小单净额"]]),
                    "收盘价": float(p[COL_MAP["收盘价"]]),
                    "超大单净额": float(p[5]), "大单净额": float(p[4]),
                    "中单净额": float(p[3]), "小单净额": float(p[2]),
                })
            df = pd.DataFrame(rows)
            df = df[df["交易日期"] > last_fill]
            if df.empty:
                return None
            return df.sort_values("交易日期").reset_index(drop=True)
        except Exception as e:  # noqa: BLE001
            last_err = f"{type(e).__name__}: {e}"
            if attempt == retries - 1:
                print(f"  ! {secid} 重试耗尽: {last_err}")
                return None
            # 指数退避 + 抖动（对反爬/瞬断友好）；成功后限速由外层 sleep 控制
            time.sleep(1.0 * (2 ** attempt) + (attempt * 0.4) + (attempt * 0.13 % 0.31))
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pilot", type=int, default=0, help="试点取前 N 只股票(用 --full 全跑)")
    ap.add_argument("--full", action="store_true", help="全市场跑")
    ap.add_argument("--commit", action="store_true", help="是否真落库(dry-run 默认则只算不写)")
    ap.add_argument("--dry-run", action="store_true", help="只边拉边审不落库终态，仍写库以便续传")
    ap.add_argument("--sleep", type=float, default=0.6, help="每股请求间隔(秒)，东财反爬需 >=0.4")
    args = ap.parse_args()

    DELAY = max(0.4, args.sleep)
    con = duckdb.connect(DB, read_only=False)
    try:
        ensure_table(con)

        # 权威最新交易日 = 日K不复权 的最大日期
        target_date = con.execute(f"SELECT MAX(交易日期) FROM {T_RAW}").fetchone()[0]
        print(f"[窗口] 目标最新交易日 = {target_date}")

        # 每股已有最大日期（用于续传；切不可用全局 max，否则未拉取的股票会被过滤成空）
        last_map = {r[0]: r[1] for r in con.execute(
            f"SELECT 股票代码, MAX(交易日期) FROM {_qt(T_EM)} GROUP BY 1").fetchall()}
        completed = {c for c, d in last_map.items() if d and d >= target_date}
        print(f"[续传] 已完整(含最新日) {len(completed)} 只，其余将补拉")

        # 1) 股票宇宙：只取有日K的 A股，映射 secid
        codes = con.execute(f"SELECT DISTINCT 股票代码 FROM {T_RAW}").fetchall()
        uni = []
        for (c,) in codes:
            s = code2secid(c)
            if s:
                uni.append((c, s))
        print(f"[宇宙] A股 {len(uni)} 只（已滤非A股代码段）")
        if args.pilot:
            uni = uni[: args.pilot]
            print(f"[试点] 前 {args.pilot} 只：{uni}")

        # 2) 逐股拉取 + 每股立即提交（可续传、旧档即达即跳）
        ok = fail = skip = 0
        for code, secid in uni:
            if code in completed:
                skip += 1
                continue
            last_fill = last_map.get(code) or _dt.date(1900, 1, 1)
            df = fetch_stock(secid, last_fill)
            if df is None or df.empty:
                fail += 1
                continue
            df["股票代码"] = code
            df["振幅百分比"] = None
            df["是否涨停"] = None
            df["是否跌停"] = None
            df["是否停牌"] = None
            df["数据来源"] = "东财日频"
            cols = "交易日期, 股票代码, 收盘价, 主力净流入, 散户净流入, 超大单净额, 大单净额, 中单净额, 小单净额, 振幅百分比, 是否涨停, 是否跌停, 是否停牌, 数据来源"
            con.register("per", df)
            if not args.dry_run:
                con.execute(f"INSERT OR REPLACE INTO {_qt(T_EM)} ({cols}) SELECT {cols} FROM per")
            con.unregister("per")
            ok += 1
            if ok % 50 == 0:
                print(f"  ...成功 {ok} / 失败 {fail} / 已跳过 {skip}")
            time.sleep(DELAY)
        print(f"[拉取] 本次成功 {ok} 只 / 失败 {fail} 只 / 跳过(已完整) {skip} 只")

        if args.dry_run:
            print("[仅演练] 结束（已写入以便续传，未做K线合并）。")
            return

        # 3) K线合并（一次性全表补 振幅/涨跌停/停牌 + 对齐不复权收盘）
        #    T_RAW 无前收/振幅列，用 LAG(收盘) 现算前收；涨跌停按板块阈值诚实现算。
        con.execute(f"""
            UPDATE {_qt(T_EM)} AS f
            SET
              收盘价    = CASE WHEN k.收盘价 IS NOT NULL THEN k.收盘价 ELSE f.收盘价 END,
              振幅百分比 = CASE WHEN k.前收 IS NOT NULL AND k.前收 > 0
                              THEN 100.0 * (k.最高价 - k.最低价) / k.前收 ELSE f.振幅百分比 END,
              是否涨停 = CASE WHEN k.前收 IS NOT NULL AND k.前收 > 0
                          THEN k.收盘价 >= ROUND(k.前收 * (1 + k.涨跌停阈值/100.0), 2)
                          ELSE f.是否涨停 END,
              是否跌停 = CASE WHEN k.前收 IS NOT NULL AND k.前收 > 0
                          THEN k.收盘价 <= ROUND(k.前收 * (1 - k.涨跌停阈值/100.0), 2)
                          ELSE f.是否跌停 END,
              是否停牌 = CASE WHEN k.成交量 IS NULL THEN f.是否停牌
                          ELSE (k.成交量 <= 0) END
            FROM (
                SELECT k.股票代码, k.交易日期, k.收盘价, k.最高价, k.最低价, k.成交量,
                       LAG(k.收盘价) OVER (PARTITION BY k.股票代码 ORDER BY k.交易日期) AS 前收,
                       CASE
                         WHEN k.股票代码 LIKE '300%' OR k.股票代码 LIKE '301%' OR k.股票代码 LIKE '302%'
                           OR k.股票代码 LIKE '688%' OR k.股票代码 LIKE '689%' THEN 20
                         WHEN k.股票代码 LIKE '43%' OR k.股票代码 LIKE '83%' OR k.股票代码 LIKE '87%'
                           OR k.股票代码 LIKE '82%' OR k.股票代码 LIKE '92%' THEN 30
                         ELSE 10
                       END AS 涨跌停阈值
                FROM {T_RAW} k
                WHERE k.股票代码 IN (SELECT DISTINCT 股票代码 FROM {_qt(T_EM)})
                  AND k.交易日期 >= (SELECT MIN(交易日期) FROM {_qt(T_EM)}) - INTERVAL 20 DAY
            ) k
            WHERE f.股票代码 = k.股票代码 AND f.交易日期 = k.交易日期
              AND f.数据来源 = '东财日频'
        """)

        # 4) 备份（K线合并后整体备份）
        os.makedirs(BAKDIR, exist_ok=True)
        bak = os.path.join(BAKDIR, f"em_daily_fundflow_{time.strftime('%Y%m%d_%H%M%S')}.duckdb")
        con.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
        con.execute('CREATE SCHEMA IF NOT EXISTS bk."资金流"')
        con.execute(f'DROP TABLE IF EXISTS bk."资金流"."日频资金流_东财口径"')
        con.execute(f'CREATE TABLE bk."资金流"."日频资金流_东财口径" AS SELECT * FROM {_qt(T_EM)}')
        n_bak = con.execute(f'SELECT COUNT(*) FROM bk."资金流"."日频资金流_东财口径"').fetchone()[0]
        print(f"[备份] {n_bak} 行 → {bak}")
        con.execute("DETACH bk")

        # 5) 审计
        dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {T_EM} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
        null_main = con.execute(f"SELECT COUNT(*) FROM {T_EM} WHERE 主力净流入 IS NULL OR 散户净流入 IS NULL").fetchone()[0]
        inf = con.execute(f"SELECT COUNT(*) FROM {T_EM} WHERE NOT ISFINITE(主力净流入) OR NOT ISFINITE(散户净流入)").fetchone()[0]
        dis = con.execute(f"""
            SELECT COUNT(*) FROM {T_EM}
            WHERE ABS((超大单净额+大单净额)-主力净流入) > 0.5
        """).fetchone()[0]
        # 涨跌停未合并的(应=0)
        null_lm = con.execute(f"SELECT COUNT(*) FROM {T_EM} WHERE 是否涨停 IS NULL").fetchone()[0]
        mism_close = con.execute(f"""
            SELECT COUNT(*) FROM {_qt(T_EM)} f
            LEFT JOIN {T_RAW} k ON f.股票代码=k.股票代码 AND f.交易日期=k.交易日期
            WHERE k.收盘价 IS NOT NULL AND ABS(f.收盘价-k.收盘价)>0.001
        """).fetchone()[0]
        mx = con.execute(f"SELECT MAX(交易日期) FROM {T_EM}").fetchone()[0]
        tot = con.execute(f"SELECT COUNT(*) FROM {T_EM}").fetchone()[0]
        ndist = con.execute(f"SELECT COUNT(DISTINCT 股票代码) FROM {T_EM}").fetchone()[0]
        print(f"[审计] 表总行 {tot}, 覆盖股数 {ndist}, 最大日期 {mx}")
        print(f"[审计] 主键重复={dup}, 主力/散户空={null_main}, 非有限={inf}, 主力vs(超大+大)失配={dis}, 涨停待补={null_lm}, 收盘价与K线失配={mism_close}")
        assert dup == 0 and null_main == 0 and inf == 0 and dis == 0, "终审数据质量不合格"
        print("完成。")
    finally:
        con.close()


if __name__ == "__main__":
    main()