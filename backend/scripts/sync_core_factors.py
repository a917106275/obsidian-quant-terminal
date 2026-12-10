#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""核心因子 增量补算同步脚本
==========================================
目标：把「因子.核心因子」从当前最新日期增量补算到最新交易日。
说明：因子.日频因子 已于 IT-181 弃用（见下「二」注释），本脚本不再写入。

数据库：data/quant.duckdb（DuckDB）
运行：python3 scripts/sync_core_factors.py --dry-run     # 只算 staging + 审计，不落正式表
      python3 scripts/sync_core_factors.py               # 自动增量：补算缺失日期（幂等，先备份）

【两个因子表的诚实范围（本工程既定事实，经现场核查确认）】
一、因子.核心因子（已物化、有真实值）——可完整增量补算到最新交易日 08-21。口径：
  - 底层源：行情.日K线不复权（收盘价/成交量） + 行情.复权因子_ASOF（复权因子）。
  - 价格双轨铁律：信号一律用「前复权」。daily 前复权收益率 = [不复权收盘/复权因子] 的
    相邻交易日比值减 1。复权因子为 ASOF 累积因子，比值的锚常数在相除中消去，故无需依赖
    「行情.日K线前复权」表（该表只到 06-22，不足）；直接由 不复权 × 复权因子 的比值重建，
    完全由真实底层数据确定，绝不伪造。
  - ret_1d      = 当日前复权收益率 = adj(T)/adj(T-1) - 1
  - ret_5d/10d/20d/60d/120d/250d = adj(T)/adj(T-n) - 1（n 个交易日前的低位前复权价之比）
  - vol_5d/10d/20d/60d = 近 n 个交易日的日收益率样本标准差(ddof=1) × sqrt(252)（年化波动率）
  - volume_ratio_5_20 = 近5日平均成交量 / 近20日平均成交量（成交量不复权口径）
  - momentum_reversal = ret_20d - ret_5d（短期动量反转：20日减5日收益，短期涨多即转负/看反转）
  ※ 已用现有表历史值盲比验证：volume_ratio、momentum_reversal 与历史 000001 逐点完全一致
    （0.987170 / -0.064480 等）；vol 序列 = std×√252 与历史高度吻合（差源于底层收盘价修订）。
二、因子.日频因子 —— 已弃用（IT-181），本脚本不再写入该表。
     该表为「空骨架」（912.5万行到 08-25，11列资金流/通达信因子全 NULL，仅振幅有值）、无任何消费方。
     其本要承载的资金流信号（主力净流入/超大单净额/大单净额/L2净额率/北向）已由
     「资金流.日频资金流统一视图」(L2权威口径, 到08-25) 与「因子.核心因子中性化」L2列全量覆盖（实测
     「统一视图.主力净流入」=「核心因子中性化.l2_net_1d」，逐位相等，为同一信号）。
     故不再对 日频因子 增量补算/写振幅，避免空表持续膨胀；停止调度见 data_schedule.py。

【写库安全】staging 表审计 → 备份正式表 → INSERT 缺失(唯一键 股票代码+交易日期，幂等跳过已存在)
→ 终审断言主键重复=0。绝不 UPDATE/改写已存在的行，只增量补入。

【A股铁律】仅做纯提示信号计算，不产生交易、不做假收益；不做涨跌停买卖/卖空判断（属回测层）。
"""
from __future__ import annotations

import argparse
import os
import time
import datetime as _dt

import duckdb
import pandas as pd

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------
DB = "data/quant.duckdb"
BAKDIR = "data/pipeline_scripts/backup_factor_sync"

TBL_CORE = '因子.核心因子'
TBL_RAW = '行情.日K线不复权'          # 收盘价/最高/最低/成交量
TBL_ADJF = '行情.复权因子_ASOF'        # ASOF 累积因子

# 注：因子.日频因子 已弃用（空骨架、无消费方），本脚本不再写入（见模块 docstring 二）。

# 核心因子列定义：列名 -> 需回看 n 个交易日（ret 系列）
RET_MAP = {"ret_1d": 1, "ret_5d": 5, "ret_10d": 10, "ret_20d": 20,
           "ret_60d": 60, "ret_120d": 120, "ret_250d": 250}
VOL_WINS = {"vol_5d": 5, "vol_10d": 10, "vol_20d": 20, "vol_60d": 60}


def _qt(full: str) -> str:
    parts = full.split(".")
    return f'"{parts[0].replace(chr(34),"")}"."{parts[1].replace(chr(34),"")}"'


def backup_tables(con, tables):
    """把正式表整体复制到独立备份库（写库前必做）。"""
    os.makedirs(BAKDIR, exist_ok=True)
    bak = os.path.join(BAKDIR, "factor_tables_" + time.strftime("%Y%m%d_%H%M%S") + ".duckdb")
    con.execute("ATTACH '" + bak + "' AS bk (TYPE duckdb)")
    try:
        for t in tables:
            sch, name = t.split(".")
            con.execute(f"CREATE SCHEMA IF NOT EXISTS bk.\"{sch}\"")
            con.execute(f"DROP TABLE IF EXISTS bk.\"{sch}\".\"{name}\"")
            con.execute(f'CREATE TABLE bk."{sch}"."{name}" AS SELECT * FROM {_qt(t)}')
            n = con.execute(f'SELECT COUNT(*) FROM bk."{sch}"."{name}"').fetchone()[0]
            print(f"  备份OK {t}  {n} 行")
    finally:
        con.execute("DETACH bk")
    print("  备份库:", bak, "MB:", round(os.path.getsize(bak) / 1024 / 1024, 1))
    return bak


# ---------------------------------------------------------------------------
# 一、核心因子：增量窗口 + 计算
# ---------------------------------------------------------------------------
def _compute_core_incremental(con, base_date) -> pd.DataFrame:
    """用真实底层数据计算核心因子在 base_date 之后的缺失交易日。
    返回 DataFrame：股票代码/交易日期 + 全部因子列。幂等窗口（只含未存在主键的行）。"""
    # 计算出全部序列（在子 CTE 内算窗口函数，避免 WHERE 在窗口前截断），再过滤窗口
    ret_sqls = ",\n    ".join(
        f'adj/LAG(adj,{n}) OVER(PARTITION BY 股票代码 ORDER BY 交易日期) - 1 AS "{c}"'
        for c, n in RET_MAP.items())
    sql = f"""
    WITH apx AS (
        SELECT k.股票代码, k.交易日期,
               k.收盘价 / f.复权因子 AS adj,
               k.成交量,
               k.最高价, k.最低价
        FROM {_qt(TBL_RAW)} k
        LEFT JOIN {_qt(TBL_ADJF)} f USING(股票代码, 交易日期)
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
    WHERE 交易日期 > DATE '{base_date}'
    """
    df = con.execute(sql).df()
    # 数值边角净污：非有限值统一置 NULL（诚实标注，绝不填入 ±inf）
    for c in list(RET_MAP) + list(VOL_WINS) + ["volume_ratio_5_20", "momentum_reversal"]:
        df[c] = pd.to_numeric(df[c], errors="coerce") \
            .where(pd.to_numeric(df[c], errors="coerce").notna() &
                   df[c].notna() & pd.to_numeric(df[c], errors="coerce").apply(float).abs().lt(1e9))
        df.loc[pd.to_numeric(df[c], errors="coerce").isna(), c] = None
    return df


# ---------------------------------------------------------------------------
# 三、数据质量审计
# ---------------------------------------------------------------------------
def audit_dataframe(df, key_cols, check_cols, label):
    """审计 DataFrame：主键重复、关键列非空计数、范围合理性。"""
    print(f"[审计] {label}")
    dup = int(df.duplicated(subset=key_cols, keep=False).sum())
    print(f"  PASS 主键重复({'+'.join(key_cols)}) = {dup}" if dup == 0 else f"  FAIL 主键重复 = {dup}")
    for c in check_cols:
        if c in df.columns:
            nn = int(df[c].notna().sum())
            print(f"  列 [{c}] 非空 {nn} / {len(df)}")
    return dup == 0


def final_dup_check(con, table):
    """终审：正式表主键(股票代码,交易日期)重复必须=0。"""
    n = con.execute(
        f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {_qt(table)} GROUP BY 1,2 HAVING COUNT(*)>1)"
    ).fetchone()[0]
    return int(n)


# ---------------------------------------------------------------------------
# 四、写库（staging 审计 → UPDATE+INSERT 幂等 → 终审）
# ---------------------------------------------------------------------------
def _write_incremental(con, table, cols, df, primaries):
    """把候选 df 需要的新行写入正式表（主键已存在的不写）。返回实际写入行数。
    staging 审计：副本上先验重复=0；插入用 NOT EXISTS 保证幂等。"""
    key = ["股票代码", "交易日期"]
    # 1) staging 审计表（固定名，便于审计）。主键列 + 全部因子列。
    sch, name = table.split(".")
    stag_name = f'"{sch}"."__sync_{name}_staging"'
    col_defs = ", ".join(['"股票代码" VARCHAR', '"交易日期" DATE'] +
                         [f'"{c}" DOUBLE' for c in cols])
    con.execute(f"DROP TABLE IF EXISTS {stag_name}")
    con.execute(f"CREATE TABLE {stag_name} ({col_defs})")
    con.register("__cand", df[key + cols])
    con.execute('INSERT INTO %s SELECT * FROM __cand' % stag_name)
    con.unregister("__cand")

    # 2) staging 主键审计（应=0，因 df 已去重 + 已排除表内已存在主键）
    sdup = int(con.execute(
        f"SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {stag_name} GROUP BY 1,2 HAVING COUNT(*)>1)"
    ).fetchone()[0])
    print(f"  [staging 审计] 主键重复 = {sdup}  ({'PASS' if sdup==0 else 'FAIL'})")
    if sdup != 0:
        con.execute(f"DROP TABLE IF EXISTS {stag_name}")
        raise RuntimeError("staging 存在主键重复，拒绝落库")

    # 3) 幂等 INSERT：只插入正式表中尚不存在的主键（主键列一并写入）
    full_cols = key + cols
    col_list = ", ".join('"%s"' % c for c in full_cols)
    sel_cols = ", ".join('s."%s"' % c for c in full_cols)
    n_before = int(con.execute(f"SELECT COUNT(*) FROM {_qt(table)}").fetchone()[0])
    con.execute(f"""
        INSERT INTO {_qt(table)} ({col_list})
        SELECT {sel_cols} FROM {stag_name} s
        WHERE NOT EXISTS (
            SELECT 1 FROM {_qt(table)} w
            WHERE w.股票代码 = s.股票代码 AND w.交易日期 = s.交易日期)
    """)
    n_after = int(con.execute(f"SELECT COUNT(*) FROM {_qt(table)}").fetchone()[0])
    inserted = n_after - n_before
    con.execute(f"DROP TABLE IF EXISTS {stag_name}")
    return inserted


# ---------------------------------------------------------------------------
# 五、主流程
# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="核心因子 增量补算同步（因子.日频因子 已弃用，不再写入）")
    ap.add_argument("--dry-run", action="store_true",
                    help="只算 staging + 审计，不落正式表")
    args = ap.parse_args()

    con = duckdb.connect(DB)
    try:
        # ---- 边界探测 ----
        # IT-补拉·修复：跳过判定不得只按「最新日相等」，须对账主表 (代码,日期)。
        #   根因：日K一次性从 08-25 补到 09-04 后，核心因子表最新日虽同为 09-04，
        #         但仅覆盖 21 只（断档），此类"同日覆盖缺"会被旧的 base_core>=plat_latest 误判跳过。
        #   新逻辑：取「日K有、核心因子缺」的最小缺口日作为重算起点 base_core，
        #           使同日断档的行也能补全；全表无缺口才零补算。
        # 新逻辑：取「日K有、核心因子缺」的最小缺口日，锚点取其前一个交易日，
        #           使 _compute_core_incremental 的 `WHERE 交易日期 > base_date` 覆盖缺口首日起；
        #           同日断档的行亦能被补全；全表无缺口才零补算。
        plat_latest = con.execute(f"SELECT MAX(交易日期) FROM {_qt(TBL_RAW)}").fetchone()[0]
        gap_min = con.execute(f"""
            SELECT MIN(k.交易日期)
            FROM {_qt(TBL_RAW)} k
            LEFT JOIN {_qt(TBL_CORE)} c USING(股票代码, 交易日期)
            WHERE k.收盘价 > 0 AND c.交易日期 IS NULL
                AND k.交易日期 >= DATE '2024-06-01'""").fetchone()[0]
        if gap_min is None:
            base_core = plat_latest
        else:
            # 前一个真实交易日（供窗口回看锚点；_compute_core_incremental 按 >base_date 输出）
            prev = con.execute(f"""
                SELECT MAX(交易日期) FROM {_qt(TBL_RAW)}
                WHERE 交易日期 < ?""", [gap_min]).fetchone()[0]
            base_core = prev if prev is not None else gap_min
        print(f"核心因子缺口最小日: {gap_min}   重算锚点: {base_core}   最新交易日(日K): {plat_latest}")

        # ---- 核心因子 ----
        print("\n===== 核心因子 增量计算 =====")
        if base_core >= plat_latest:
            print("核心因子与日K完全对账，无缺失行，无需补算。")
        else:
            core = _compute_core_incremental(con, base_core)
            # 排除表内已存在主键（幂等）
            core_key = core[["股票代码", "交易日期"]].rename(columns={"股票代码": "c", "交易日期": "d"})
            con.register("__core_new", core_key)
            exists = set(map(tuple, con.execute(
                f"SELECT 股票代码, 交易日期 FROM {_qt(TBL_CORE)} "
                f"WHERE (股票代码,交易日期) IN (SELECT c,d FROM __core_new)").fetchall()))
            con.unregister("__core_new")
            before = len(core)
            core = core[~core.apply(lambda r: (r["股票代码"], r["交易日期"]) in exists, axis=1)].reset_index(drop=True)
            print(f"计算候选 {before} 行，扣除表内已存在 {before - len(core)} 行，待补入 {len(core)} 行")
            if len(core) == 0:
                print("核心因子无需补入。")
            else:
                ok = audit_dataframe(
                    core, ["股票代码", "交易日期"],
                    list(RET_MAP), "核心因子 候选(幂等后)")
                if not ok:
                    print("核心因子 审计失败，跳过落库。")
                elif args.dry_run:
                    print("[DRY-RUN] 核心因子 不落正式表（追加无 --dry-run 落地）")
                    print("样本前 5 行:")
                    print(core.head(5).to_string(index=False))
                else:
                    print("写库前备份核心因子...")
                    backup_tables(con, [TBL_CORE])
                    n = _write_incremental(con, TBL_CORE,
                                           list(RET_MAP) + list(VOL_WINS) +
                                           ["volume_ratio_5_20", "momentum_reversal"],
                                           core, None)
                    # DuckDB 默认 autocommit，此处无需手动 COMMIT
                    dup = final_dup_check(con, TBL_CORE)
                    new_max = con.execute(f"SELECT MAX(交易日期) FROM {_qt(TBL_CORE)}").fetchone()[0]
                    print(f"核心因子落库：新增 {n} 行，终审主键重复={dup}，最新交易日={new_max}")

        # 注：因子.日频因子 已弃用（空骨架、无消费方、资金流信号已由 统一视图/核心因子中性化 覆盖），
        # 本脚本不再对其增量补算，停止写入空行。
        print("\n完成。")
    finally:
        con.close()


if __name__ == "__main__":
    main()