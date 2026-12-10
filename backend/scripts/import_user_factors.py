"""用户自定义因子导入脚本

将 量化项目/all_factors_extended.parquet 中的 25 个技术因子
导入系统统一结果库（bt_results.duckdb）：
  1) 「因子.自定义因子」表：存储全量因子时序数据（股票代码/交易日期 + 25 个因子列）
  2) 「生命周期.因子」表：注册因子元数据（名称/类别/阶段/IC值/来源），供因子库前端展示

用法：
  python scripts/import_user_factors.py

说明：
  - 股票代码统一为 6 位数字（去掉 .SZ/.SH 后缀），与系统行情库口径一致
  - IC 值 = 因子当日横截面取值 与 次日收益 的逐日 Spearman 相关系数均值（真实计算，非伪造）
  - 幂等：重复运行会先清空再重建「因子.自定义因子」，生命周期元数据 upsert
"""
import json
import pathlib
import sys
import traceback
from datetime import datetime

import duckdb
import numpy as np
import pandas as pd

# 项目根目录（脚本位于 quant-backend/scripts/）
BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from app import config  # noqa: E402

# 注意（IT-222-C）：本脚本为「外部 parquet 时代」的技术因子导入旧路径，
# 源文件 all_factors_extended.parquet 已于 IT-222-C 整体废除删除、统一 DuckDB 数据源；
# 技术因子现由 scripts/recompute_technical_factors.py 从 DuckDB 内权威行情前复权重算回填。
# 禁止运行本脚本（其内含 DROP TABLE 重建「因子.自定义因子」宽表的破坏性逻辑，会清空空库数据）。
PARQUET = "量化项目/all_factors_extended.parquet"
BT_DB = config.BT_DB_PATH


def _guard_deprecated():
    """/废弃护栏/：源 parquet 已删除，一旦运行即拦截，不得 DROP 重建宽表。"""
    if not pathlib.Path(PARQUET).exists():
        raise SystemExit(
            f"[废弃护栏] 外部 parquet 源已不在（{PARQUET}）。IT-222-C 已统一 DuckDB 数据源，"
            f"技术因子请改由 scripts/recompute_technical_factors.py 从 DuckDB 重算，严禁运行本旧导入脚本"
        )


def _norm_code(ts_code):
    """ts_code（如 000006.SZ）→ 6 位数字股票代码（000006）。"""
    s = str(ts_code)
    if "." in s:
        s = s.split(".")[0]
    return s.zfill(6)


def _spearman(a, b):
    """手工 Spearman 秩相关（避免依赖 scipy）：对两序列分别排秩后求 Pearson。"""
    a = pd.Series(a.values, index=a.index)
    b = pd.Series(b.values, index=b.index)
    mask = a.notna() & b.notna()
    a, b = a[mask], b[mask]
    if len(a) < 20:
        return np.nan
    ra = a.rank(method="average").astype(float)
    rb = b.rank(method="average").astype(float)
    ra = ra - ra.mean()
    rb = rb - rb.mean()
    denom = float(np.sqrt((ra * ra).sum() * (rb * rb).sum()))
    if denom == 0:
        return np.nan
    return float((ra * rb).sum() / denom)


def _period_mean(series, end_date, days):
    """取某日期前 days 天（含）范围内的 IC 均值；不足则退化为全期均值。"""
    if end_date is None or series is None or len(series) == 0:
        return None
    win = series[series.index <= end_date]
    if len(win) == 0:
        return None
    cutoff = win.index.max() - pd.Timedelta(days=days)
    sub = win[win.index >= cutoff]
    if len(sub) < 5:  # 样本太少不具代表性，退回全期
        return round(float(win.mean()), 4)
    return round(float(sub.mean()), 4)


def compute_ic(df, factor_cols):
    """逐日横截面 Spearman IC：因子值 与 次日收益 的秩相关。

    返回 {col: {mean, ir, trend:{m1,m3,all}}}：
      mean  全期 IC 均值（选股准不准）
      ir    = 全期 IC 均值 / IC 标准差（IC 稳不稳，行业共识 IR>0.5 为优）
      trend 近1月 / 近3月 / 全期 的 IC 均值（看 IC 是变强还是衰减）
    """
    # 次日收益（按股票分组，当日 close 相对次日的收益）
    df = df.sort_values(["ts_code_norm", "date"])
    df["fwd_ret"] = df.groupby("ts_code_norm")["close"].transform(
        lambda s: s.shift(-1) / s - 1.0
    )
    dkey = df["date"].astype(str)
    ret = df["fwd_ret"]
    res = {}
    end_date = pd.to_datetime(df["date"].max())
    for col in factor_cols:
        vals = (
            pd.DataFrame({"f": df[col], "r": ret, "d": dkey})
            .groupby("d")
            .apply(lambda g: _spearman(g["f"], g["r"]), include_groups=False)
        )
        clean = vals.dropna()
        if len(clean) == 0:
            res[col] = {"mean": None, "ir": None, "trend": None}
            continue
        mean = float(clean.mean())
        std = float(clean.std(ddof=0))
        ir = round(mean / std, 4) if std and std > 0 else None
        ts = clean.copy()
        try:
            ts.index = pd.to_datetime(ts.index)
        except Exception:  # noqa: BLE001
            ts = clean
        res[col] = {
            "mean": round(mean, 4),
            "ir": ir,
            "trend": {
                "m1": _period_mean(ts, end_date, 30),
                "m3": _period_mean(ts, end_date, 90),
                "all": round(mean, 4),
            },
        }
    return res


def main():
    _guard_deprecated()
    print(">>> 读取 parquet:", PARQUET)
    df = pd.read_parquet(PARQUET)
    if "ts_code" not in df.columns or "date" not in df.columns:
        raise SystemExit("parquet 缺少 ts_code/date 列，无法导入")
    df["ts_code_norm"] = df["ts_code"].map(_norm_code)

    factor_cols = [c for c in config.CUSTOM_FACTOR_COLS if c in df.columns]
    if not factor_cols:
        raise SystemExit("parquet 中未找到任何已登记的自定义因子列")
    missing = [c for c in config.CUSTOM_FACTOR_COLS if c not in df.columns]
    if missing:
        print(">>> 提示：以下已登记因子在 parquet 中不存在，将跳过：", missing)

    print(f">>> 因子列数: {len(factor_cols)}，数据行数: {len(df)}，股票数: {df['ts_code_norm'].nunique()}")
    print(">>> 计算 IC/IR（逐日横截面 Spearman，因子 vs 次日收益）...")
    ic_map = compute_ic(df, factor_cols)
    for col in factor_cols:
        s = ic_map.get(col) or {}
        print(f"    {config.CUSTOM_FACTORS.get(col, col):<8} = IC {s.get('mean')} · IR {s.get('ir')}")

    # 组装数据表（交易日期 转成 Python date，避免 DuckDB 类型转换失败）
    out = pd.DataFrame({
        "股票代码": df["ts_code_norm"],
        "交易日期": df["date"].dt.date,
    })
    for col in factor_cols:
        out[col] = df[col].astype("float64")

    con = duckdb.connect(BT_DB, read_only=False)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
        con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
        # 幂等重建数据表
        con.execute(f"DROP TABLE IF EXISTS {config.TBL_CUSTOM_FACTOR}")
        cols_sql = "股票代码 VARCHAR, 交易日期 DATE, " + ", ".join(f"{c} DOUBLE" for c in factor_cols)
        con.execute(f"CREATE TABLE {config.TBL_CUSTOM_FACTOR} ({cols_sql})")
        con.executemany(
            f"INSERT INTO {config.TBL_CUSTOM_FACTOR} VALUES ({','.join(['?']*(2+len(factor_cols)))})",
            out.to_records(index=False).tolist(),
        )
        print(f">>> 数据表 {config.TBL_CUSTOM_FACTOR} 写入行数: {len(out)}")

        # 生命周期元数据 upsert
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS 生命周期.因子 (
                因子ID      VARCHAR PRIMARY KEY,
                名称        VARCHAR,
                类别        VARCHAR,
                阶段        VARCHAR,
                IC值        DOUBLE,
                IR值        DOUBLE,
                IC趋势JSON  VARCHAR,
                关键词JSON   VARCHAR,
                来源        VARCHAR,
                更新时间    TIMESTAMP,
                创建时间    TIMESTAMP
            )
            """
        )
        # 兼容旧库：已存在但缺 IR/趋势列时补列（幂等迁移）
        con.execute("ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS IR值 DOUBLE")
        con.execute("ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS IC趋势JSON VARCHAR")
        nowt = datetime.now()
        for i, col in enumerate(factor_cols, 1):
            fid = f"cu{i}"
            # 列名 → 中文名（反向查找统一映射）
            cname = next((k for k, v in config.CUSTOM_FACTORS.items() if v == col), col)
            st = ic_map.get(col) or {}
            ic = st.get("mean")
            ir = st.get("ir")
            ic_trend_json = json.dumps(st.get("trend") or {}, ensure_ascii=False)
            con.execute(
                """
                INSERT INTO 生命周期.因子 (因子ID,名称,类别,阶段,IC值,IR值,IC趋势JSON,关键词JSON,来源,更新时间,创建时间)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT (因子ID) DO UPDATE SET
                  名称=excluded.名称, 类别=excluded.类别, 阶段=excluded.阶段,
                  IC值=excluded.IC值, IR值=excluded.IR值, IC趋势JSON=excluded.IC趋势JSON,
                  关键词JSON=excluded.关键词JSON, 来源=excluded.来源,
                  更新时间=excluded.更新时间
                """,
                [fid, f"{cname}", "技术", "candidate", ic, ir, ic_trend_json,
                 '["技术","用户导入"]', "用户导入", nowt, nowt],
            )
        con.commit()
        print(f">>> 生命周期.因子 注册因子数: {len(factor_cols)}")
    finally:
        con.close()

    print(">>> 导入完成 ✅")


if __name__ == "__main__":
    try:
        main()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        sys.exit(1)