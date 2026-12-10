"""批量因子 IC 计算（诚实真实口径）
读取真实行情/因子数据，为 factor_master 中每个可算因子计算：
  逐日横截面 Spearman IC（因子当日 vs 次日收益）→ IC均值 / IR / IC趋势(近1月/3月/全期)。
无未来函数：因子值 t 日预测 t+1 日收益。
技术指标（MACD/KDJ/BOLL/CCI/OBV/ATR/52周新高/涨停强度）由 日K视图 OHLCV 诚实派生；
基本面/动量/资金 因子直接取 核心因子中性化 真实列；
量价/乖离/RSI 等取 自定义因子 宽表真实列。

输出 tools/factor_ic_result.json，供入库审核。以下是只读脚本，不写库。

用法：python3 tools/reproduce_factor_ic.py [--window-start 2021-01-01] [--limit 全部或小数目的股票数(调试)]
"""
import argparse, json, os, sys, time

import duckdb
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backend"))
from app.services.factor_import import compute_ic  # noqa: E402
from factor_master import FACTOR_MASTER  # noqa: E402

QUANT_DB = "data/quant.duckdb"
BT_DB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                     "data/bt_results.duckdb")

# 中性化表可算列映射（factor key → 列）
NEUT_COL = {}
CUSTOM_COL = {}
DERIVED_COL = {}
for (key, name, cat, nt, src, col, rank, plain) in FACTOR_MASTER:
    if src == "neut" and col:
        NEUT_COL[key] = col
    elif src == "custom" and col:
        CUSTOM_COL[key] = col
    elif src == "derived" and col:
        DERIVED_COL[key] = col


def derive_technicals(df):
    """对 OHLCV 长表按股票派生技术指标。df 需含 股票代码/交易日期/收盘价/最高价/最低价/成交量/涨跌幅。"""
    df = df.sort_values(["股票代码", "交易日期"])
    g = df.groupby("股票代码", group_keys=False)

    df["macd_dif"] = g.apply(lambda s: _ema(s["收盘价"], 12) - _ema(s["收盘价"], 26), include_groups=False)
    # KDJ
    def _kdj(s):
        low9 = s["最低价"].rolling(9).min()
        high9 = s["最高价"].rolling(9).max()
        rsv = (s["收盘价"] - low9) / (high9 - low9).replace(0, np.nan) * 100
        k = rsv.ewm(com=2, adjust=False).mean()
        return k
    df["kdj_k"] = g.apply(_kdj, include_groups=False)
    # BOLL Z
    def _boll(s):
        mid = s["收盘价"].rolling(20).mean()
        sd = s["收盘价"].rolling(20).std()
        return (s["收盘价"] - mid) / sd.replace(0, np.nan)
    df["boll_z"] = g.apply(_boll, include_groups=False)
    # CCI
    def _cci(s):
        tp = (s["最高价"] + s["最低价"] + s["收盘价"]) / 3
        m = tp.rolling(20).mean()
        md = (tp - m).abs().rolling(20).mean()
        return (tp - m) / md.replace(0, np.nan) / 0.015
    df["cci"] = g.apply(_cci, include_groups=False)
    # OBV（归一化：OBV / 成交量求和，跨股票可比）
    def _obv(s):
        obv = (np.sign(s["收盘价"].diff()).fillna(0) * s["成交量"]).cumsum()
        return obv / (s["成交量"].rolling(120).sum().replace(0, np.nan))
    df["obv"] = g.apply(_obv, include_groups=False)
    # ATR14
    def _atr(s):
        h = s["最高价"]; l = s["最低价"]; c = s["收盘价"].shift()
        tr = pd.concat([(h - l), (h - c).abs(), (l - c).abs()], axis=1).max(axis=1)
        atr = tr.ewm(span=14, adjust=False).mean()
        return atr / s["收盘价"].replace(0, np.nan)
    df["atr14"] = g.apply(_atr, include_groups=False)
    # 52周新高：收盘价 / 252日最高 - 1
    df["high52"] = df["收盘价"] / df.groupby("股票代码")["收盘价"].transform(lambda s: s.rolling(252).max()).replace(0, np.nan) - 1
    # 涨停强度：近5日涨停占比（涨跌幅≥9.5）
    df["_limit"] = (df["涨跌幅"] >= 9.5).astype(float)
    df["limitup5"] = df.groupby("股票代码")["_limit"].transform(lambda s: s.rolling(5).mean())
    df.drop(columns=["_limit"], inplace=True)
    return df


def _ema(s, n):
    return s.ewm(span=n, adjust=False).mean()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window-start", default="2021-01-01")
    ap.add_argument("--limit", type=int, default=0, help="调试：只取前 N 只股票")
    args = ap.parse_args()

    q = duckdb.connect(QUANT_DB, read_only=True)
    b = duckdb.connect(BT_DB, read_only=True)
    t0 = time.time()
    print("加载日K视图 OHLCV（2018起，含技术指标热机）...")
    sql = """
        SELECT 股票代码, 交易日期, 开盘价, 最高价, 最低价, 收盘价, 成交量, 成交额, 涨跌幅
        FROM 行情.日K线综合视图
        WHERE 交易日期 >= '2018-01-01'
    """
    if args.limit:
        stocks = [r[0] for r in q.execute(
            "SELECT DISTINCT 股票代码 FROM 行情.日K线综合视图 WHERE 交易日期>='2021-01-01' LIMIT ?", [args.limit]).fetchall()]
        sql = "SELECT * FROM (" + sql + ") WHERE 股票代码 IN (%s)" % ",".join("'%s'" % s for s in stocks)
    base = q.execute(sql).fetchdf()
    print(f"  基础OHLCV: {len(base)} 行, {base['股票代码'].nunique()} 只, {time.time()-t0:.1f}s")

    print("派生技术指标...")
    base = derive_technicals(base)
    print(f"  派生完成 {len(base)} 行, {time.time()-t0:.1f}s")

    # 中性化列：一次取全部所需列
    neut_keys = list(NEUT_COL.keys())
    if neut_keys:
        cols = ["股票代码", "交易日期"] + [NEUT_COL[k] for k in neut_keys]
        print("加载 核心因子中性化 列...")
        dfn = q.execute(
            "SELECT " + ", ".join(cols) + " FROM 因子.核心因子中性化 WHERE 交易日期 >= '2018-01-01'"
        ).fetchdf()
        base = base.merge(dfn, on=["股票代码", "交易日期"], how="left")
        print(f"  中性化合并完成 {len(base)} 行, {time.time()-t0:.1f}s")
    # 自定义宽表列
    cust_keys = list(CUSTOM_COL.keys())
    if cust_keys:
        cols = ["股票代码", "交易日期"] + [CUSTOM_COL[k] for k in cust_keys]
        print("加载 自定义因子 宽表列...")
        try:
            dfc = b.execute(
                "SELECT " + ", ".join('"' + c + '"' for c in cols) + " FROM 因子.自定义因子"
            ).fetchdf()
            base = base.merge(dfc, on=["股票代码", "交易日期"], how="left")
            print(f"  自定义宽表合并完成 {len(base)} 行, {time.time()-t0:.1f}s")
        except Exception as e:  # noqa: BLE001
            print(f"  宽表读取失败: {e}")

    # 组装 compute_ic 需要的命名
    dfI = base.rename(columns={"股票代码": "ts_code_norm", "交易日期": "date", "收盘价": "close"})
    # 过滤到 IC 报告窗口（技术指标已在全历史算好）
    win_start = pd.Timestamp(args.window_start)
    dfW = dfI[dfI["date"] >= win_start].copy()
    print(f"IC报告窗口 {args.window_start}~{dfW['date'].max().date()}: {len(dfW)} 行")

    # 每因子算 IC
    result = {}
    factor_cols = []
    key_to_col = {}
    for key in list(NEUT_COL) + list(CUSTOM_COL) + list(DERIVED_COL):
        col = NEUT_COL.get(key) or CUSTOM_COL.get(key) or DERIVED_COL.get(key)
        if col not in dfW.columns:
            continue
        factor_cols.append(col)
        key_to_col[col] = key
    print(f"计算 {len(factor_cols)} 个因子的逐日 IC...")
    ic_map = compute_ic(dfW, factor_cols)
    _master = {f[0]: f for f in FACTOR_MASTER}
    for col, r in ic_map.items():
        key = key_to_col.get(col)
        m = _master.get(key)
        if not m or r.get("mean") is None:
            continue
        result[key] = {
            "name": m[1], "cat": m[2], "node_type": m[3], "col": col,
            "rank": m[6], "ic": r.get("mean"), "ir": r.get("ir"),
            "trend": r.get("trend") or {}, "samples": int(len(dfW)),
        }
    # 无数据/战术类补充标注
    for (key, name, cat, nt, src, col, rank, plain) in FACTOR_MASTER:
        if key in result:
            result[key]["plain"] = plain
            continue
        if src == "none":
            result[key] = {"name": name, "cat": cat, "node_type": nt, "col": None,
                           "ic": None, "ir": None, "trend": {}, "samples": 0,
                           "note": "暂无对应真实数据列，需补充数据后计算", "plain": plain}
        elif src == "tactic":
            result[key] = {"name": name, "cat": cat, "node_type": nt, "col": None,
                           "ic": None, "ir": None, "trend": {}, "samples": 0,
                           "note": "战术/模型类，无单一横截面IC", "plain": plain}

    out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "factor_ic_result.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=1)
    q.close(); b.close()
    print(f"完成: 计算出 {sum(1 for v in result.values() if v.get('ic') is not None)} 个真实IC, "
          f"共 {len(result)} 个因子 → {out}，用时 {time.time()-t0:.1f}s")
    for v in result.values():
        if v.get("ic") is not None:
            print(f"  {v['name']:8s} IC={v['ic']:+.4f} IR={v['ir']} m1={v['trend'].get('m1')} m3={v['trend'].get('m3')}")
        else:
            print(f"  {v['name']:8s} [无IC] {v.get('note','')}")


if __name__ == "__main__":
    main()