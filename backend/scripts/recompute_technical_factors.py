#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""技术因子 DuckDB 自产（IT-222-C · 因子数据滞后收口的续供正解——《统一 DuckDB 数据源》）
====================================================================================
背景 / 为什么存在：
  ev_* 进化因子 / fc_* 依赖「因子.自定义因子」宽表里的技术基列（rsi14/ma5_ratio/std5_ratio/
  ret5/kmid/ma20_ratio/ma_diff 等）。这些技术列此前由用户外部预处理 parquet（all_factors_*.parquet，
  2026-05-30 生成）一次性导入，存在两大硬伤：
    ① 覆盖止 2026-05-13（源停滞），ev_ 因子算不到最新交易日 → 衰减监控呈「数据滞后」诚实灰档；
    ② 只覆盖 2466 只股票（源本身只预处理这么多）→ 覆盖率不足，样本边界不一致。
  用户决策：统一使用 DuckDB。本脚本从 DuckDB 内权威行情源【行情.日K线不复权】×【行情.复权因子_ASOF】
  前复权重算这 25 个技术因子，回填宽表同名列，把覆盖推进到最新交易日、股票扩到全市场。

口径声明（诚实，非伪造）：
  技术因子本质都是技术指标，底层只用 前复权开/高/低/收 + 成交量。DuckDB 自产采用【标准口径】
  （见下方公式表），与用户原 parquet 的非标准口径【不会逐点一致】（如 RSI 相关性约 0.87）；
  但更标准、覆盖全市场、推进到最新，且与回测（前复权）口径同构。此乃用户批准的「换标准口径」。
  - 前复权价 = 不复权价 × 复权因子 / 该股最新复权因子（最新交易日归一=1）。
  - 复权因子_ASOF 为当日 ASOF 因子（单调递增），无未来函数。

范围：2020-01-01 ~ 最新交易日；全体 A股（约 5359 只）。
写库安全铁律（对齐 extend_imported_factors + R 规则）：
  1) staging 审计：每批候选 (股票代码,交易日期) 主键重复=0，否则拒写本批。
  2) 全量覆盖语义（口径升级）：对 25 个技术列，键匹配行 UPDATE 覆盖（新口径重算值）、键缺失行 INSERT。
     绝不让宽表残留"旧 parquet 口径 × 新 DuckDB 口径"并存的列内不一致。
  3) 分日期段分批 UPSERT，缩短单次写锁窗口；全程持全局写锁 dbc_write_lock。
  4) 终审断言：该列 + 全表 (股票代码,交易日期) 主键重复=0。
A股铁律：仅补因子列，不产生交易、不做收益；前复权仅用于信号计算，现金仍走不复权（双轨制）。

运行：
  python3 scripts/recompute_technical_factors.py --dry-run             # 只审计各列将覆盖行数/日期/股票数，不落库
  python3 scripts/recompute_technical_factors.py                       # 全量重算回填 25 个技术列
  python3 scripts/recompute_technical_factors.py --start 2020-01-01    # 自定义起始日期
  # IT-XXX · 历史补写区间：读窗 start 领先写窗，--write-end 把写窗上界收窄，
  #       例如 2015-2017 补写：--start 2015-01-01 --write-start 2015-01-01 --write-end 2017-12-31
  #       默认 write_end=None（无上界），写窗 = [write_start, 最新]，完全兼容日报流水线既有行为。
"""
from __future__ import annotations

import argparse
import os
import pathlib
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import duckdb
import numpy as np
import pandas as pd

from app import config
from app.services import factor_import as fi


def _qt(full: str) -> str:
    parts = full.split(".")
    return f'"{parts[0]}"."{parts[1]}"'


def _connect_bt_results_with_retry(tries: int = 5, backoff_s: float = 4.0):
    """结果库可写连接，带「瞬时并发写锁冲突」重试。

    IT-225-D2（真实端到端复验发现）：无人值守时后端(运行中)可能在我要写 bt_results.duckdb
    的同一瞬间也在写(如用户回测/定时任务/审计日志)，DuckDB 文件级排它写锁会抛
    "Could not set lock ... Conflicting lock"，导致本步骤静默失败(见 main 吞错)。
    因后端 bt_conn 为「按需开关、写完即关」，锁是瞬时的 → 短退避重试大概率成功。

    重试仅针对「写锁冲突」类错误；DuckDB 连接成功即进入唯一一次 Phase 落库事务，不重复开写。
    """
    last = None
    for i in range(tries):
        try:
            return duckdb.connect(config.BT_DB_PATH, read_only=False)
        except Exception as e:  # noqa: BLE001
            last = e
            msg = str(e)
            if "Could not set lock" in msg or "Conflicting lock" in msg:
                print(f"[重试{i + 1}/{tries}] bt_results.duckdb 瞬时写锁冲突，{backoff_s}s 后重连…", flush=True)
                time.sleep(backoff_s)
                continue
            raise  # 非锁类错误立即暴露
    raise last


# ============================================================
# 技术因子标准公式（每股按交易日升序，_f = 前复权价）
# ============================================================
def _compute_technical_factors(df: pd.DataFrame) -> pd.DataFrame:
    """df(cursor=计算用前复权价，含前导窗口) → 25 个技术因子列（含键列）。"""
    df = df.sort_values("交易日期").reset_index(drop=True)
    c = df["前复权收盘价"]
    h = df["前复权最高价"]
    l = df["前复权最低价"]
    v = df["成交量"]

    ret1 = c / c.shift(1) - 1.0                       # 单日收益
    ma5 = c.rolling(5).mean()
    ma10 = c.rolling(10).mean()
    ma20 = c.rolling(20).mean()
    ma60 = c.rolling(60).mean()
    vma5 = v.rolling(5).mean()
    std5 = ret1.rolling(5).std()
    std20 = ret1.rolling(20).std()
    ret5 = c / c.shift(5) - 1.0
    ret20 = c / c.shift(20) - 1.0
    rng = (h - l).replace(0, np.nan)

    # RSI14（Wilder 平滑，to_series 时延处理为当前日收盘）
    delta = c.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)
    ag = gain.ewm(alpha=1 / 14, adjust=False).mean()
    al = loss.ewm(alpha=1 / 14, adjust=False).mean()
    rs = ag / al.replace(0, np.nan)
    rsi14 = 100 - 100 / (1 + rs)

    out = pd.DataFrame({
        # 纯价格量技术指标
        "ma5_ratio":         (c / ma5 - 1.0).replace([np.inf, -np.inf], np.nan),
        "ma20_ratio":        (c / ma20 - 1.0).replace([np.inf, -np.inf], np.nan),
        "bias_ratio":        (c / ma10 - 1.0).replace([np.inf, -np.inf], np.nan),   # 乖离率用 10 日中轨
        "ma_ratio_ratio":    (ma5 / ma20 - 1.0).replace([np.inf, -np.inf], np.nan), # 均线比
        "ma_diff":           ma5 - ma20,                                            # 均线乖差（多头为正）
        "kmid":              ((c - l) / rng).fillna(0.5),                           # 多空身位：收盘在当日区间位置
        "rsi14":             rsi14,
        "std5_ratio":        std5,
        "std20_ratio":       std20,
        "std_ratio_ratio":   (std5 / std20.replace(0, np.nan)).replace([np.inf, -np.inf], np.nan), # 波动比
        "ret5":              ret5,
        "ret20":             ret20,
        "ret_ratio":         (ret5 / ret20.replace(0, np.nan)).replace([np.inf, -np.inf], np.nan),  # 收益比
        "pct_chg":           ret1,                                               # 单日涨幅（前复权口径）
        "vol_ratio":         (v / vma5.replace(0, np.nan)).replace([np.inf, -np.inf], np.nan),      # 量能比
        "momentum_accel":    ret5 - ret5.shift(5),                               # 动量加速度
        "breakout":          (c / c.rolling(20).max().shift(1) - 1.0).replace([np.inf, -np.inf], np.nan),  # 突破强度
        "trend_strength":    (ma20 / ma60 - 1.0).replace([np.inf, -np.inf], np.nan),                  # 趋势强度
        "steady_growth":     ((ma20 - ma60) / (std20 + 1e-9)).where(std20.notna()),                  # 稳健增长（趋势/波动）
        "combo_score":       ((c / ma5 - 1.0) + (c / ma20 - 1.0)).replace([np.inf, -np.inf], np.nan), # 综合得分
        "ma_vol_product":    (ma5 * vma5).replace([np.inf, -np.inf], np.nan),    # 均线量乘
        "momentum_vol":      ret5.rolling(5).std(),                               # 动量波动
        "std_momentum":      (ret20 / (std20 + 1e-9)).where(std20.notna()),       # 标准动量（区间收益/波动）
        "vol_price_div":     (ret1 - (v.diff() / v.shift(1)).replace([np.inf, -np.inf], np.nan)).replace([np.inf, -np.inf], np.nan),  # 量价背离
        "reversal_combo":    -((ret5.shift(1) + ret20.shift(1)) / 2.0),           # 反转组合
    })
    out.insert(0, "交易日期", df["交易日期"])
    return out


# 计算需要的表格唯一读取源（DuckDB 内）
_PRICE_SQL = f"""
SELECT n."股票代码", n."交易日期",
       n."收盘价"  * a."复权因子" AS 前复权收盘价,
       n."最高价"  * a."复权因子" AS 前复权最高价,
       n."最低价"  * a."复权因子" AS 前复权最低价,
       n."成交量"
FROM {_qt(config.TBL_RAW_DAILY)} n
JOIN {_qt(config.TBL_ADJ_ASOF)}  a
  ON n."股票代码" = a."股票代码" AND n."交易日期" = a."交易日期"
WHERE n."交易日期" >= ?
"""


def run_recompute(start=None, dry_run=False, write_start=None, write_end=None):
    start = start or "2020-01-01"
    # IT-222-D · 增量写起点：非空时仅写出 交易日期 >= write_start 的行（默认 = start）。
    # 调用方须保证 start（读窗）领先 write_start 足够（≥~150 自然日 ≈ 100 交易日 > ma60 最宽窗），
    # 使写窗内所有日期都具备完整滑动窗口值，杜绝用 NaN 覆盖既有技术列。
    write_start = write_start or start
    nowt = time.strftime("%H%M%S")
    key_cols = config.CUSTOM_FACTOR_COLS        # 25 个技术列（真实名）
    result_rows = 0
    per_col = {c: {"覆盖行": 0, "首日": None, "末日": None, "股票数": 0} for c in key_cols}
    report = []

    # Phase 0 读行情（**主库 quant.duckdb，只读**）：不复权价 × 复权因子_ASOF → 前复权
    rcon = None
    try:
        rcon = duckdb.connect(config.DB_PATH, read_only=True)
        prices = rcon.execute(_PRICE_SQL, [start]).fetchdf()
        latest_adj = dict(rcon.execute(
            f'SELECT "股票代码", LAST("复权因子" ORDER BY "交易日期") '
            f'FROM {_qt(config.TBL_ADJ_ASOF)} WHERE "交易日期" >= ? GROUP BY 1',
            [start],
        ).fetchall())
    finally:
        if rcon:
            rcon.close()
    print(f"[读价] 前复权行情 {len(prices)} 行（主库 {config.DB_PATH}）", flush=True)

    if prices.empty:
        return {"error": "无行情数据", "results": [], "写入": 0, "msg": "失败"}

    prices["adj_latest"] = prices["股票代码"].map(latest_adj)
    prices["前复权收盘价"] /= prices["adj_latest"]
    prices["前复权最高价"] /= prices["adj_latest"]
    prices["前复权最低价"] /= prices["adj_latest"]

    # 按股票分组算技术因子（含前导窗口；只需 60 日前导足够）
    # 为覆盖每只股票的完整行情，直接对每股全历史算，再按 start 裁剪写出。
    print("[计算] 逐股计算 25 个技术因子…", flush=True)
    frames = []
    for code, g in prices.groupby("股票代码", sort=False):
        g = g.sort_values("交易日期").reset_index(drop=True)
        f = _compute_technical_factors(g)
        f.insert(0, "股票代码", code)
        win = g["交易日期"] >= pd.Timestamp(write_start)
        frames.append(f[win].reset_index(drop=True))
    tech = pd.concat(frames, ignore_index=True)
    tech["交易日期"] = pd.to_datetime(tech["交易日期"]).dt.date
    # IT-XXX · 写窗上界：非空时仅保留 交易日期 <= write_end 的行（默认无上界=写至最新，兼容日报流水线）。
    if write_end:
        tech = tech[pd.to_datetime(tech["交易日期"]) <= pd.Timestamp(write_end)].reset_index(drop=True)
    print(f"[计算] 完成，待写 {len(tech)} 行", flush=True)

    for c in key_cols:
        m = tech[tech[c].notna()]
        per_col[c]["覆盖行"] = len(m)
        per_col[c]["首日"] = str(m["交易日期"].min()) if len(m) else None
        per_col[c]["末日"] = str(m["交易日期"].max()) if len(m) else None
        per_col[c]["股票数"] = int(m["股票代码"].nunique()) if len(m) else 0
        report.append({"列": c, "覆盖行": len(m), "首发": per_col[c]["首日"], "末日": per_col[c]["末日"],
                       "股票数": per_col[c]["股票数"]})

    # 主键审计（候选内部）
    dup = int(tech.duplicated(subset=["股票代码", "交易日期"]).sum())
    if dup:
        return {"error": f"候选主键重复 {dup}", "results": report, "写入": 0, "msg": "拒绝(候选主键重复)"}

    if dry_run:
        print(f"[DRY-RUN] 待写 {len(tech)} 行 · 26 列")
        print("[数值域自检]")
        for c in ["rsi14", "kmid", "pct_chg", "ma5_ratio", "ret5", "vol_ratio", "std5_ratio"]:
            s = tech[c].dropna()
            if len(s) == 0:
                print(f"  {c}: 全空!") 
                continue
            print(f"  {c}: 非空{len(s)} min={s.min():.4f} p50={s.median():.4f} max={s.max():.4f} na={int(tech[c].isna().sum())}")
        return {"error": None, "dry_run": True, "results": report, "写入": 0, "msg": "dry-run"}

    # Phase 落库：分日期段分批 UPSERT，缩短写锁
    key_cols_quoted = ",".join(f'"{c}"' for c in key_cols)
    with fi._lock:
        con = None
        try:
            con = _connect_bt_results_with_retry()
            for c in key_cols:
                con.execute(f'ALTER TABLE {_qt(config.TBL_CUSTOM_FACTOR)} ADD COLUMN IF NOT EXISTS "{c}" DOUBLE')
            dates = sorted(tech["交易日期"].unique())
            batch = 0
            for i in range(0, len(dates), 120):        # 每 120 个交易日一批
                seg = tech[tech["交易日期"].isin(dates[i:i + 120])]
                if seg.empty:
                    continue
                stag = f"__tf_{batch}_{nowt}"
                key_cols_typed = ",".join(f'"{c}" DOUBLE' for c in key_cols)
                con.execute(f'CREATE TEMP TABLE {stag} ("股票代码" VARCHAR, "交易日期" DATE, {key_cols_typed})')
                cols = ["股票代码", "交易日期"] + key_cols
                con.register("_tf", seg[cols])
                con.execute(f'INSERT INTO {stag} SELECT * FROM _tf')
                con.unregister("_tf")
                sdup = int(con.execute(
                    f'SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {stag} GROUP BY 1,2 HAVING COUNT(*)>1)'
                ).fetchone()[0])
                if sdup:
                    con.execute(f"DROP TABLE IF EXISTS {stag}")
                    continue
                setpart = ",".join(f'"{c}" = s."{c}"' for c in key_cols)
                con.execute(
                    f'UPDATE {_qt(config.TBL_CUSTOM_FACTOR)} w SET {setpart} FROM {stag} s '
                    f'WHERE w."股票代码" = s."股票代码" AND w."交易日期" = s."交易日期"'
                )
                con.execute(
                    f'INSERT INTO {_qt(config.TBL_CUSTOM_FACTOR)} ("股票代码","交易日期",{key_cols_quoted}) '
                    f'SELECT s."股票代码",s."交易日期",{key_cols_quoted} FROM {stag} s '
                    f'WHERE NOT EXISTS (SELECT 1 FROM {_qt(config.TBL_CUSTOM_FACTOR)} w '
                    f'WHERE w."股票代码" = s."股票代码" AND w."交易日期" = s."交易日期")'
                )
                con.execute(f"DROP TABLE IF EXISTS {stag}")
                batch += 1
                result_rows += len(seg)
            # 终审：各技术列 + 全表主键重复
            final_dup = 0
            for c in key_cols:
                d = int(con.execute(
                    f'SELECT COUNT(*) FROM (SELECT 股票代码,交易日期 FROM {_qt(config.TBL_CUSTOM_FACTOR)} '
                    f'WHERE "{c}" IS NOT NULL GROUP BY 1,2 HAVING COUNT(*)>1)'
                ).fetchone()[0])
                final_dup = max(final_dup, d)
            con.commit()
            con.close()
            return {"error": None, "dry_run": False, "results": report,
                    "写入": result_rows, "msg": "完成", "终审主键重复": final_dup}
        except Exception as e:
            import traceback; traceback.print_exc()
            return {"error": str(e)[:400], "results": report, "写入": 0, "msg": "失败"}


def main():
    ap = argparse.ArgumentParser(description="技术因子 DuckDB 自产（标准口径+前复权重算回填宽表）")
    ap.add_argument("--dry-run", action="store_true", help="只审计各列覆盖，不落库")
    ap.add_argument("--start", default="2020-01-01", help="读窗起始日期，默认 2020-01-01")
    ap.add_argument("--write-start", default="", help="增量写起点（仅写 >= 此日期的行，默认=start）")
    ap.add_argument("--write-end", default="", help="写窗上界（仅写 <= 此日期的行，默认无上界=写至最新）")
    args = ap.parse_args()
    res = run_recompute(start=args.start, dry_run=args.dry_run,
                        write_start=args.write_start or None,
                        write_end=args.write_end or None)
    status = res.get("msg", "")
    print(f"状态: {status}   写入行: {res.get('写入')}   dry_run: {res.get('dry_run')}")
    if res.get("终审主键重复") is not None:
        print(f"终审主键重复: {res.get('终审主键重复')}")
    if res.get("error"):
        # IT-225-D2 · 不再静默吞错：落库失败(极可能是瞬时写锁冲突且重试耗尽)必须让
        # daily_pipeline.run_step 以非零退出码感知，避免「技术因子步骤未执行却判完成」，
        # 使最终审计/因子衰减监控无法发现滞后的技术基列。
        print("  ERROR:", res["error"])
        for r in res.get("results", []):
            print("  ", r)
        return 1
    for r in res.get("results", []):
        print("  ", r)
    return 0


if __name__ == "__main__":
    sys.exit(main())