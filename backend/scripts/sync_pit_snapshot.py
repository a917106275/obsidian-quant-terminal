#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""IT-224 pit_snapshot 独立历史时点样本快照（SCD 持久化落表 · 多调仓频率细粒度）
================================================================
背景：原 pit_snapshot 组件只返回「当前实时样本摘要」，未做 SCD 落表；后补齐「月末调仓网格」
SCD 持久化；本版本再升维为「多调仓频率」细粒度快照，支持 月度/季度/半年/年度 四种调仓网
格，对齐策略真实调仓频率的样本复现，兼顾存储克制（8 池 × 4 频率 ≈ 千级行）。

权威语义 = data_service.get_pool_codes(pool, date)：与回测引擎逐调仓日取成分同一把尺
（指数成分SCD → 残缺期回退时点在册全市场 → 全市场/创业板时点在册），天然消除幸存者偏差。

调仓网格 = 交易日历中每频率对应月份的最后一个交易日（asof 网格边界）：
  月度 = 每月；季度 = 3/6/9/12 月；半年 = 6/12 月；年度 = 12 月。

幂等与诚实约束（对齐 16 域铁律）：
  - 复合主键（样本池,调仓频率,快照日期）唯一；UPSERT 幂等；写库先整表轻量备份。
  - 只读权威：样本列表一律由 get_pool_codes 复算，绝不凭旧缓存猜测口径。
  - --dry-run 审计 / --apply 落地。旧表无「调仓频率」列时自动迁移：旧月末行归为'月度'，
    重建复合主键并保留原数据（不丢历史、可复算兜底）。

用法：
  python3 sync_pit_snapshot.py --dry-run                            # 审计（只读复算）
  python3 sync_pit_snapshot.py --apply --freq monthly               # 仅月度
  python3 sync_pit_snapshot.py --apply --freq quarterly,semiannual  # 季度+半年
  python3 sync_pit_snapshot.py --apply                              # 全频率（幂等补缺）
  python3 sync_pit_snapshot.py --apply --start 2018-01-01
"""
from __future__ import annotations

import argparse
import datetime as _dt
import os
import sys
import time
import duckdb

# 复用 app.services.data_service 的权威取池口径（须在 import app 前把后端根目录加入 sys.path）
_BACKEND_ROOT = "quant-backend"
if _BACKEND_ROOT not in sys.path:
    sys.path.insert(0, _BACKEND_ROOT)

from app import config  # noqa: E402
from app.services import data_service as dsv  # noqa: E402

DB = config.DB_PATH
BAKDIR = os.path.join(os.path.dirname(DB), "backup_IT224_pitsnapshot")
SCHEMA = "数据防线"
TABLE = f"{SCHEMA}.pit样本快照"
CAL = "行情.交易日历"

# 频率 → 中文标签 + 命中月份集合（当月最后交易日作为调仓日）
FREQS = [
    ("monthly", "月度", set(range(1, 13))),
    ("quarterly", "季度", {3, 6, 9, 12}),
    ("semiannual", "半年", {6, 12}),
    ("annual", "年度", {12}),
]

# 支持的样本池 → 指数代码（None 表示无单一指数，走并集/全市场口径）
# 与 data_service.get_pool_codes 支持的池子一一对齐（唯一口径，不增不删）
POOLS = [
    ("沪深300", "000300"),
    ("中证500", "000905"),
    ("中证1000", "000852"),
    ("上证50", "000016"),
    ("深证成指", "399001"),
    ("中证800", None),
    ("创业板指", None),
    ("全市场", None),
]


def _month_end_days(con, start):
    """每月最后一个交易日，返回升序 DATE 列表。"""
    sql = f"""
        SELECT MAX(CAST(交易日期 AS DATE)) AS 月末
        FROM {CAL} WHERE 交易日期 IS NOT NULL
        GROUP BY strftime(CAST(交易日期 AS DATE), '%Y-%m')
    """
    days = [r[0] for r in con.execute(sql).fetchall() if r[0] is not None]
    days = [d for d in days if d >= start]
    return sorted(days)


def _freq_filter(days, months):
    """把「月末日集合」按频率命中的月份筛选为对应调仓日集合。"""
    return [d for d in days if d.month in months]


def _snapshot(pool_key, index_code, date):
    """按 get_pool_codes 同一口径复算该池在该时点的样本，并诚实标注口径。"""
    codes = dsv.get_pool_codes(pool_key, date) or []
    label = "时点在册全市场"
    if index_code:
        if dsv.get_index_constituents_by_name(index_code, date):
            label = f"指数成分时点在册[{index_code}]"
        else:
            label = "残缺成分期·回退时点在册全市场"
    elif pool_key == "中证800":
        a = dsv.get_index_constituents_by_name("000300", date)
        b = dsv.get_index_constituents_by_name("000905", date)
        if a or b:
            label = "沪深300∪中证500 并集时点在册"
        else:
            label = "残缺成分期·回退时点在册全市场"
    return codes, label


def _has_freq_col(con_ro):
    try:
        rows = con_ro.execute(f"DESCRIBE {TABLE}").fetchall()
        cols = [r[0] for r in rows if r]
        return any("调仓频率" in str(c) for c in cols)
    except Exception:
        return False


def ensure_table_raw(con_w):
    """建表（含迁移）：复合主键（样本池,调仓频率,快照日期）唯一；中文规范，无重复列。"""
    con_w.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    _exists = con_w.execute(
        f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{SCHEMA}' "
        f"AND table_name='pit样本快照'").fetchone()[0]
    if _exists and not _has_freq_col(con_w):
        # 旧表（仅月末网格、无「调仓频率」列）迁移：旧月末行归为 '月度'，重建复合主键并保留原数据
        tmp = f"{SCHEMA}.pit样本快照_tmp"
        con_w.execute(f"DROP TABLE IF EXISTS {tmp}")
        con_w.execute(f"""
            CREATE TABLE {tmp} (
                样本池        VARCHAR   NOT NULL,
                调仓频率      VARCHAR   NOT NULL DEFAULT '月度',
                快照日期      DATE      NOT NULL,
                指数代码      VARCHAR,
                成分股票列表  VARCHAR[],
                样本总数      INTEGER,
                样本口径      VARCHAR,
                快照生成日期  DATE      NOT NULL DEFAULT CURRENT_DATE,
                PRIMARY KEY (样本池, 调仓频率, 快照日期)
            )""")
        con_w.execute(f"""
            INSERT INTO {tmp} (样本池, 调仓频率, 快照日期, 指数代码, 成分股票列表, 样本总数, 样本口径, 快照生成日期)
            SELECT 样本池, '月度', 快照日期, 指数代码, 成分股票列表, 样本总数, 样本口径, 快照生成日期
            FROM {TABLE}""")
        con_w.execute(f"DROP TABLE {TABLE}")
        con_w.execute(f"ALTER TABLE {tmp} RENAME TO pit样本快照")
        print("[迁移] 旧表已升维为（样本池,调仓频率,快照日期）复合主键，旧月末行归为'月度'")

    con_w.execute(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            样本池        VARCHAR   NOT NULL,
            调仓频率      VARCHAR   NOT NULL DEFAULT '月度',
            快照日期      DATE      NOT NULL,
            指数代码      VARCHAR,
            成分股票列表  VARCHAR[],
            样本总数      INTEGER,
            样本口径      VARCHAR,
            快照生成日期  DATE      NOT NULL DEFAULT CURRENT_DATE,
            PRIMARY KEY (样本池, 调仓频率, 快照日期)
        )""")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--start", default="2018-01-01", help="回填起始日期(含)，默认2018-01-01")
    ap.add_argument("--freq", default="all",
                    help="逗号分隔频率: monthly,quarterly,semiannual,annual；默认 all=四种全量(幂等补缺)")
    args = ap.parse_args()
    start = _dt.date.fromisoformat(args.start)

    if args.freq.strip().lower() in ("all", "全部", ""):
        freq_sel = FREQS
    else:
        names = {f[0]: f for f in FREQS}
        freq_sel = [names[x.strip().lower()] for x in args.freq.split(",") if x.strip().lower() in names]
        if not freq_sel:
            print("!! 未识别有效频率，请用 monthly/quarterly/semiannual/annual 组合。")
            return 2

    # 读取阶段全走「临时 RO 连接」，绝不与 dsv 的 RO 读连接同时持有 RW 连接
    # （DuckDB 文件级锁：同文件 RW + RO 同进程并存会报 different configuration）。
    con_r = duckdb.connect(DB, read_only=True)
    month_ends = _month_end_days(con_r, start)
    existing = {}
    try:
        rows = con_r.execute(f"SELECT 样本池, 调仓频率, 快照日期 FROM {TABLE}").fetchall()
        for p, f, d in rows:
            existing.setdefault((p, f), set()).add(d)
    except Exception:
        existing = {}
    con_r.close()

    per_freq = {f[0]: _freq_filter(month_ends, f[2]) for f in freq_sel}
    total_grid = sum(len(v) for v in per_freq.values())
    print(f"[快照] 调仓日网格 {start} ~ 今日 共 {total_grid} 条(逐频率)；样本池 {len(POOLS)} 个；频率 {[f[0] for f in freq_sel]}")

    to_do = []
    for pool_key, idx in POOLS:
        for fkey, flbl, _m in freq_sel:
            for d in per_freq[fkey]:
                if (pool_key, flbl) in existing and d in existing[(pool_key, flbl)]:
                    continue
                to_do.append((pool_key, idx, flbl, d))
    print(f"[快照] 本次待计算(增量缺行) {len(to_do)} 条")

    if not args.apply:
        print("[DRY-RUN] 演示前 5 条（未写库）：")
        for pool_key, idx, flbl, d in to_do[:5]:
            codes, label = _snapshot(pool_key, idx, d)
            print(f"   {pool_key} {flbl} {d} 样本数={len(codes)} 口径={label}")
        print(f"[DRY-RUN] 共需计算 {len(to_do)} 条；追加 --apply 落地。")
        return 0

    # 建表/迁移 + 整表轻量备份（一次性，短暂 RW）
    con_w = duckdb.connect(DB)
    ensure_table_raw(con_w)
    os.makedirs(BAKDIR, exist_ok=True)
    bak = os.path.join(BAKDIR, "pit_snapshot_" + time.strftime("%Y%m%d_%H%M%S") + ".duckdb")
    con_w.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
    con_w.execute(f"CREATE SCHEMA IF NOT EXISTS bk.{SCHEMA}")
    con_w.execute(f"DROP TABLE IF EXISTS bk.{TABLE}")
    con_w.execute(f"CREATE TABLE bk.{TABLE} AS SELECT * FROM {TABLE}")
    con_w.execute("DETACH bk")
    con_w.close()
    print(f"[备份] 已备份 pit样本快照 至: {bak}")

    done = 0
    for pool_key, idx in POOLS:
        pool_todo = [t for t in to_do if t[0] == pool_key]
        if not pool_todo:
            continue
        computed = []
        for _, _, flbl, d in pool_todo:
            codes, label = _snapshot(pool_key, idx, d)
            computed.append((pool_key, flbl, d, idx, list(codes), len(codes), label))
        con_w = duckdb.connect(DB)
        con_w.execute("BEGIN TRANSACTION")
        for pk, flbl, d, ic, cf, ntot, lbl in computed:
            con_w.execute(
                f"""INSERT INTO {TABLE} (样本池, 调仓频率, 快照日期, 指数代码, 成分股票列表, 样本总数, 样本口径)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (样本池, 调仓频率, 快照日期) DO UPDATE SET
                        指数代码=excluded.指数代码, 成分股票列表=excluded.成分股票列表,
                        样本总数=excluded.样本总数, 样本口径=excluded.样本口径,
                        快照生成日期=excluded.快照生成日期""",
                [pk, flbl, d, ic, cf, ntot, lbl],
            )
        con_w.execute("COMMIT")
        con_w.close()
        done += len(computed)
        print(f"[落库] {pool_key} {len(computed)} 条完成")

    # 终审（写库全部结束后，RO 只读断言唯一性/覆盖/空样本）
    con2 = duckdb.connect(DB, read_only=True)
    dup = con2.execute(
        f"SELECT COUNT(*) FROM (SELECT 样本池, 调仓频率, 快照日期 FROM {TABLE} GROUP BY 1,2,3 HAVING COUNT(*)>1)"
    ).fetchone()[0]
    total = con2.execute(f"SELECT COUNT(*) FROM {TABLE}").fetchone()[0]
    per = con2.execute(
        f"SELECT 样本池, 调仓频率, COUNT(*) n, MAX(快照日期) FROM {TABLE} GROUP BY 1,2 ORDER BY 1,2"
    ).fetchall()
    bad = con2.execute(f"SELECT COUNT(*) FROM {TABLE} WHERE 样本总数 <= 0").fetchone()[0]
    con2.close()
    print(f"[落库] 本次新增/更新 {done} 条；全表 {total} 行；主键重复={dup}；空样本(总数<=0)={bad}")
    for p, f, n, m in per:
        print(f"   {p:6s} {f:4s} 快照 {n:4d} 个，最新 {m}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())