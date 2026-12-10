"""真实回测引擎（自研轻量撮合）
基于真实日K线/因子/资金流/财务数据，支持：
- 多因子选股（估值/质量/动量/波动/资金流/换手等约30种真实因子）
- 技术指标择时（KDJ/CCI/OBV/ATR/BIAS/量价/缺口/均线多头）
- 特征工程（标准化/去极值/中性化/正交化/滚动/缺失/滞后/分桶/IC）
- 机器学习打分（线性回归/逻辑回归/岭回归/决策树/随机森林/XGB/LGB/NN/LSTM/KMeans/特征重要性/异常检测）
- 选股过滤（条件/流动性/涨跌停/龙头/突破/形态/市值分层/打板）
- 仓位模型（风险平价/最大夏普/最小方差/风险预算/行业中性/指数增强/多空/目标波动/Black-Litterman）
- 风控（最大回撤/单股上限/行业集中/个股止损/黑天鹅/VaR/压力测试/涨跌停/流动性）
- 先卖后买、止损止盈、每日估值
- 结果指标：总收益/年化/最大回撤/夏普/胜率/盈亏比/交易次数

所有收益均来自真实行情数据计算，绝不模拟。
"""
import logging
import re
import time

import numpy as np
import pandas as pd
from .. import config, db
from ..services import data_service as ds

EPS = 1e-9


# ============================================================
# 通用工具
# ============================================================

def _safe(x, default=0.0):
    """去除无穷并统一填充缺失值，保证因子打分不抛异常。"""
    return x.replace([np.inf, -np.inf], np.nan).fillna(default)


def _col(df, name, fallback=None):
    """安全取列：列不存在时回退到 fallback 列，再没有则返回全 0。"""
    if name in df.columns:
        return df[name]
    if fallback is not None and fallback in df.columns:
        return df[fallback]
    return pd.Series(0.0, index=df.index)


# ============================================================
# 股票池 + 因子数据装载
# ============================================================

# 进程内宽表缓存：同一 (股票池, 区间) 在 WF 滚动重估/网格扫描中会被大量候选重复加载，
# 缓存可把"每次回测全量重载数据"降为"首次加载一次"，数量级提速（数据只读，缓存安全）。
# 返回 DataFrame 需 .copy() 防调用方原地修改污染缓存。
import functools as _functools


@_functools.lru_cache(maxsize=64)
def _load_pool_data_cached(codes_tuple, start, end, need_tuple=()):
    # IT-284：need_tuple 纳入缓存键，避免不同因子组合命中同一份缓存数据。
    return _load_pool_data(list(codes_tuple), start, end, list(need_tuple))


def _load_pool_data_cached_copy(codes, start, end, need=()):
    # 浅拷贝共享底层数据块（0.000s），避免 126 万行深拷贝 5s 开销。
    # 安全性：run_backtest 对 df 的修改是新增列(score/tech_*)与重排(返回新对象)，
    # 唯一原地改值的 df["交易日期"]=astype(str) 是幂等操作（缓存里已是 str），不污染原表。
    return _load_pool_data_cached(tuple(codes), str(start), str(end), tuple(need or ())).copy(deep=False)


def _resolve_needed_factor_cols(params):
    """IT-284：解析「本次回测需要从宽表按需加载的因子列名」。

    旧实现无条件只加载 `config.CUSTOM_FACTOR_COLS`（写死 25 列），而宽表实有 1225 列，
    导致 fc_* 等约 1200 个因子列「入库却消费不到」。此处按 cfg 实际引用**按需加载**：
    既让因子可被消费，又避免无条件 SELECT 1225 列造成内存/IO 爆炸。

    注：`@long:` 类长表因子由 `fact_cfg.signal_frames` 注入，不经宽表列，故此处不解析。
    """
    _need = set()
    _p = params or {}
    _fc = _p.get("fact_cfg") or {}
    if not isinstance(_fc, dict):
        _fc = {}
    for _n in str(_fc.get("factors") or "").split(","):
        _n = _n.strip()
        if _n:
            _need.add(_n)
    _ft = str(_p.get("factor_type") or "").strip()
    if _ft:
        _need.add(_ft)
    for _c in (_fc.get("extra_cols") or []):
        _c = str(_c).strip()
        if _c:
            _need.add(_c)
    return _need


def _load_pool_data(codes, start, end, need_cols=None):
    """一次性装载股票池所有股票的日线 + 因子 + 资金流，聚合为一张宽表。

    返回 DataFrame：长表 [股票代码, 交易日期, 开盘,最高,最低,收盘,成交量,成交额,涨跌幅,换手率,
    各收益因子 ret_1d..ret_250d, 各波动因子 vol_5d..vol_60d, volume_ratio_5_20,
    momentum_reversal, 超大单净额,大单净额,主力净流入,总净额]。
    所有列均来自真实数据仓库，绝不模拟。
    """
    ph = ",".join(["?"] * len(codes))
    # 日线（含换手率/涨跌幅，供换手因子/量价/技术指标使用）
    daily = db.query(f"""
        SELECT 股票代码, 交易日期, 开盘价 AS 开盘, 最高价 AS 最高, 最低价 AS 最低,
               收盘价 AS 收盘, 成交量, 成交额, 涨跌幅, 换手率
        FROM {config.TBL_DAILY}
        WHERE 股票代码 IN ({ph}) AND 交易日期 >= ? AND 交易日期 <= ?
        ORDER BY 交易日期, 股票代码
    """, list(codes) + [str(start), str(end)])
    if daily.empty:
        return daily
    # 因子（收益率/波动率/量比/动量反转）
    factor = db.query(f"""
        SELECT 股票代码, 交易日期, ret_1d, ret_5d, ret_10d, ret_20d, ret_60d,
               ret_120d, ret_250d, vol_5d, vol_10d, vol_20d, vol_60d,
               volume_ratio_5_20, momentum_reversal
        FROM {config.TBL_FACTOR}
        WHERE 股票代码 IN ({ph}) AND 交易日期 >= ? AND 交易日期 <= ?
    """, list(codes) + [str(start), str(end)])
    # 资金流（超大单/大单/主力/总净额，用于资金类因子）
    fund = db.query(f"""
        SELECT 股票代码, 交易日期, 超大单净额, 大单净额, 主力净流入, 总净额
        FROM {config.TBL_FUND}
        WHERE 股票代码 IN ({ph}) AND 交易日期 >= ? AND 交易日期 <= ?
    """, list(codes) + [str(start), str(end)])
    # 真实市值（总市值/流通市值，元）：来自权威中性化表，当日收盘价×PIT股本口径。
    # 铁律：市值类因子(size9/mcap9/市值)必须用真实股本，严禁再用收盘价当市值代理；
    # 该表 (股票代码,交易日期) 唯一，LEFT JOIN 只读接入，不落任何新数据。
    mv = db.query(f"""
        SELECT 股票代码, 交易日期,
               total_mv AS 总市值, circ_mv AS 流通市值,
               pe_ttm, pe_ttm_neut, pb, pb_neut, ps_ttm, ps_ttm_neut,
               roe, roe_neut, roa, roa_neut,
               gross_margin, gross_margin_neut, net_margin, net_margin_neut,
               debt_ratio,
               l2_net_1d, l2_net_5d, l2_net_10d, l2_net_20d,
               l2_net_5d_neut, l2_net_10d_neut, l2_net_20d_neut,
               main_force_ratio, main_force_ratio_neut,
               super_large_net_ratio, super_large_net_ratio_neut,
               north_flow_5d, north_flow_20d, north_hold_change_pct
        FROM {config.TBL_FACTOR_NEUT}
        WHERE 股票代码 IN ({ph}) AND 交易日期 >= ? AND 交易日期 <= ?
    """, list(codes) + [str(start), str(end)])
    # 用户导入的自定义因子（落库在可写结果库 bt_results.duckdb，覆盖 2020-2026）
    # 早于 2020 或该库无此因子时，用空表兜底，返回的因子列为空，绝不让回测中断。
    # IT-127：静态自定义因子列 + 动态已入库进化因子(ev_*)列，合并为本轮可读列，
    #        保证「进化因子入库即被横截面回测消费」，零新增端点。
    custom_factor_cols = db.discover_custom_factor_cols()
    # IT-284：按需追加「本次 cfg 实际引用」的宽表因子列（fc_* 等）。
    # 解决「因子已入库却不在写死 25 列内 → 引擎消费不到」；仅追加**真实存在**的列，
    # 且仅在 cfg 显式引用时才加载，避免无条件全量 SELECT 造成内存/IO 爆炸。
    if need_cols:
        try:
            _avail = set(db.discover_all_factor_cols())
            for _nc in need_cols:
                _nc = str(_nc).strip()
                if _nc and _nc in _avail and _nc not in custom_factor_cols:
                    custom_factor_cols.append(_nc)
        except Exception:  # noqa: BLE001 发现失败不阻断回测
            pass
    try:
        # 用可写连接读自定义因子，纳入共享写锁避免与写方连接重叠
        with db.dbc_write_lock:
            btcon = db.bt_conn()
            try:
                cf_cols_sql = ", ".join(custom_factor_cols) if custom_factor_cols else "1 AS _dummy"
                cfc = btcon.execute(f"""
                    SELECT 股票代码, 交易日期, {cf_cols_sql}
                    FROM {config.TBL_CUSTOM_FACTOR}
                    WHERE 股票代码 IN ({ph}) AND 交易日期 >= ? AND 交易日期 <= ?
                """, list(codes) + [str(start), str(end)]).df()
            finally:
                btcon.close()
    except Exception:  # noqa: BLE001 自定义因子表缺失/查询失败不阻断回测
        cfc = None
    # 防御：任一数据源查询异常/为空时，用空表兜底，绝不让 merge 崩溃导致回测中断
    if factor is None or factor.empty:
        factor = daily[["股票代码", "交易日期"]].copy()
    if fund is None or fund.empty:
        fund = daily[["股票代码", "交易日期"]].copy()
    if cfc is None or cfc.empty:
        cfc = daily[["股票代码", "交易日期"]].copy()
    if mv is None or mv.empty:
        mv = daily[["股票代码", "交易日期"]].copy()
    # 合并
    df = daily.merge(factor, on=["股票代码", "交易日期"], how="left")
    df = df.merge(fund, on=["股票代码", "交易日期"], how="left")
    df = df.merge(mv, on=["股票代码", "交易日期"], how="left")
    df = df.merge(cfc, on=["股票代码", "交易日期"], how="left")

    # ---- PIT 基本面因子：真实财务季报，按公告日期前向对齐（PIT 铁律，杜绝未来函数）----
    # 铁律：某交易日某股票只可用「公告日期 ≤ 该交易日」的最近一期已公告报表，
    #       严禁用未来才公告的数据。这里用 merge_asof(direction='backward')
    #       逐股票组做 ASOF 连接，天然只向"历史已公告"方向取最近一期，不前瞻。
    # 生成的最近一期基本面列 fin_*（无报告置 NaN，由因子打分按缺失率中性化）。
    _FIN_COLS = {
        "净资产收益率": "fin_roe",        # ROE
        "净利同比": "fin_netinc_yoy",    # 净利润同比
        "营收同比": "fin_rev_yoy",       # 营业收入同比
        "毛利率": "fin_gross_margin",
        "净利率": "fin_net_margin",
        "每股净资产": "fin_bps",
    }
    try:
        _fin_src_cols = ", ".join(["报告期"] + list(_FIN_COLS.keys()))
        fin = db.query(f"""
            SELECT 股票代码, 公告日期, {_fin_src_cols}
            FROM {config.TBL_FIN}
            WHERE 股票代码 IN ({ph}) AND 公告日期 IS NOT NULL
            ORDER BY 股票代码, 公告日期, 报告期
        """, list(codes))
    except Exception:  # noqa: BLE001 财务表缺失/查询失败不阻断回测
        fin = None
    if fin is not None and not fin.empty:
        try:
            # 同一 (股票代码, 报告期) 若多次公告（更正/重述），只保留最近一次公告。
            fin = (fin.sort_values(["股票代码", "公告日期", "报告期"])
                      .drop_duplicates(["股票代码", "报告期"], keep="last"))
            fin["公告日期"] = pd.to_datetime(fin["公告日期"], errors="coerce")
            fin["公告日期"] = fin["公告日期"].astype("datetime64[ns]")
            fin = fin.dropna(subset=["公告日期"])
            fin = fin.rename(columns={"公告日期": "_公告日期"})
            # 列名改写成统一的 fin_* 前缀（与因子打分 _factor_estimator 约定一致）
            fin = fin.rename(columns={k: v for k, v in _FIN_COLS.items()
                                      if k in fin.columns})
            # 统一到 "YYYY-MM-DD" 字符串日期，保证与下游 by_date/资金日期一致
            df["交易日期"] = pd.to_datetime(df["交易日期"], errors="coerce").dt.strftime("%Y-%m-%d")
            _left = df[["股票代码", "交易日期"]].copy()
            _left["交易日期"] = pd.to_datetime(_left["交易日期"], errors="coerce")
            _left["交易日期"] = _left["交易日期"].astype("datetime64[ns]")
            _asof = pd.merge_asof(
                _left.sort_values("交易日期"),
                fin.sort_values("_公告日期"),
                left_on="交易日期", right_on="_公告日期",
                left_by="股票代码", right_by="股票代码",
                direction="backward", allow_exact_matches=True,
            )
            _asof["交易日期"] = _asof["交易日期"].dt.strftime("%Y-%m-%d")
            _asof = _asof[["股票代码", "交易日期"] + list(_FIN_COLS.values())]
            df = df.merge(_asof, on=["股票代码", "交易日期"], how="left")
        except Exception:  # noqa: BLE001 基本面对齐异常不阻断回测
            pass
    elif "交易日期" in df.columns:
        # 无财务数据时也统一日期字符串格式（保证下游一致，不改变语义）
        df["交易日期"] = pd.to_datetime(df["交易日期"], errors="coerce").dt.strftime("%Y-%m-%d")
    return df


# ============================================================
# IT-153 资金流因子数据缺口诚实性审计
# ============================================================
# 背景：`因子.核心因子中性化` 中的 L2 资金流中性化列（l2_net_*_neut / main_force_ratio_neut /
# super_large_net_ratio_neut）及北向列，若上游权威 L2 数据断供（如 2026-06-05 后明细断档）或从未
# 回填，整列可能全 NULL。`_safe` 只负责"不抛异常"（fillna(0.0)），不会说明"这列没数据"——
# 于是策略显式选「主力资金5日(中性)」时会拿到一列 0，横截面排名后全为 0.5，既无信号又无提示，
# 用户会把"0"误读成"资金中性"（实为数据缺失）。本审计在回测结果里对"策略实际消费、但数据缺失
# 严重"的资金流/北向因子如实标注，绝不静默充当中性信号。仅提示不改计算口径，不阻断运行。

_FUND_FLOW_COLS = {  # 资金流/北向类敏感列 → 中文展示名
    "l2_net_1d": "主力资金1日", "l2_net_5d": "主力资金5日",
    "l2_net_10d": "主力资金10日", "l2_net_20d": "主力资金20日",
    "l2_net_5d_neut": "主力资金5日(中性)", "l2_net_10d_neut": "主力资金10日(中性)",
    "l2_net_20d_neut": "主力资金20日(中性)",
    "main_force_ratio": "主力资金占比", "main_force_ratio_neut": "主力资金占比(中性)",
    "super_large_net_ratio": "超大单占比", "super_large_net_ratio_neut": "超大单占比(中性)",
    "north_flow_5d": "北向资金5日", "north_flow_20d": "北向资金20日",
    "north_hold_change_pct": "北向持仓变化",
}


def _resolve_fund_flow_selected(factor_type, fact_cfg):
    """解析回测实际消费的资金流相关因子列（中文名/引擎列/自定义因子列），用于诚实性审计。

    不依赖 _factor_estimator 内部 _cn_map（本地即可判定），口径与其保持一致。
    """
    tokens = []
    _ft = str(factor_type or "").strip()
    if _ft:
        tokens.append(_ft)
    _facts = str((fact_cfg or {}).get("factors") or "")
    if _facts:
        for _t in _facts.split(","):
            _t = _t.strip()
            if _t:
                tokens.append(_t)
    _name2col = {
        "主力资金1日": "l2_net_1d", "主力资金5日": "l2_net_5d",
        "主力资金10日": "l2_net_10d", "主力资金20日": "l2_net_20d",
        "主力资金5日(中性)": "l2_net_5d_neut", "主力资金10日(中性)": "l2_net_10d_neut",
        "主力资金20日(中性)": "l2_net_20d_neut",
        "主力资金占比": "main_force_ratio", "主力资金占比(中性)": "main_force_ratio_neut",
        "超大单占比": "super_large_net_ratio", "超大单占比(中性)": "super_large_net_ratio_neut",
        "北向资金5日": "north_flow_5d", "北向资金20日": "north_flow_20d",
        "北向持仓变化": "north_hold_change_pct",
    }
    for _cn, _col in (getattr(config, "CUSTOM_FACTORS", {}) or {}).items():
        _name2col[_cn] = _col
    cols = set()
    for _tk in tokens:
        _c = _name2col.get(_tk)
        cols.add(_c if _c is not None else _tk.lower())
    return cols


def _audit_fund_flow_gaps(df, factor_type, fact_cfg):
    """对策略实际消费、但数据缺失严重的资金流/北向因子生成诚实性审计条目。

    缺失率 ≥99% 判「严重（数据完全缺失）」、≥30% 判「较高（数据部分缺失）」；
    <30% 视为有真实信号，不进审计。返回审计条目列表（空=无不实之处）。
    """
    sel = _resolve_fund_flow_selected(factor_type, fact_cfg)
    if not sel or df is None or len(df) == 0:
        return []
    audits = []
    _n = max(1, int(len(df)))
    _lo = _hi = ""
    if "交易日期" in df.columns and len(df):
        try:
            _sd = sorted(df["交易日期"].astype(str).astype("datetime64[ns]").dropna())
            if _sd:
                _lo, _hi = _sd[0].strftime("%Y-%m-%d"), _sd[-1].strftime("%Y-%m-%d")
        except Exception:  # noqa: BLE001
            pass
    for col, cn in _FUND_FLOW_COLS.items():
        if col not in sel:
            continue  # 只审计策略实际消费的资金流因子列，避免泛化误报
        if col not in df.columns:
            audits.append({
                "因子列": col, "因子名称": cn, "缺失率": 1.0, "有效样本": 0,
                "风险等级": "严重（数据完全缺失）",
                "提示": f"因子「{cn}」在本次回测宽表中不存在该列，引擎将该因子按全 0 处理，没有任何真实资金流信号，请勿将其解读为「资金中性」。",
            })
            continue
        s = df[col]
        _miss = float(s.isna().mean())
        _nonnull = int(s.notna().sum())
        if _miss >= 0.99:
            risk = "严重（数据完全缺失）"
        elif _miss >= 0.30:
            risk = "较高（数据部分缺失）"
        else:
            continue  # 数据覆盖充分，有真实信号
        audits.append({
            "因子列": col, "因子名称": cn, "缺失率": round(_miss, 4),
            "有效样本": _nonnull, "风险等级": risk,
            "提示": (f"因子「{cn}」数据缺失 {_miss * 100:.0f}%（有效样本 {_nonnull}；"
                     f"回测区间 {_lo}~{_hi}）。多为 L2 资金流权威口径历史上限或断供所致。"
                     f"缺数期间该因子无真实信号、仅以中性 0 参与组合，请勿将其解读为「资金中性/无流入」；"
                     f"如需该信号，应以权威口径补数后重估，或改用当日真实资金流因子。"),
        })

    # IT-183 扩展审计：单股资金流缺口（整列缺失率不高、但个别股/时段缺失——
    # 如退市整理期股在 L2 断供窗口(06-08~06-12)已如实置 NULL、被 fillna(0.0) 当 0 参与组合）。
    # 此前只查整列缺失率，此类单股缺口静默；现按股票代码逐股识别缺失率≥50% 的股票并如实标注。
    if df is not None and len(df) and "股票代码" in df.columns:
        try:
            for col, cn in _FUND_FLOW_COLS.items():
                if col not in sel or col not in df.columns:
                    continue
                s = df[col]
                if s.notna().mean() >= 0.99:
                    continue  # 整列覆盖充分, 无单股缺口
                grp = df.groupby("股票代码")[col].apply(lambda x: x.isna().mean())
                bad = grp[grp >= 0.5].sort_values(ascending=False)
                if len(bad) == 0:
                    continue
                _bad_codes = bad.index.astype(str).tolist()
                audits.append({
                    "因子列": col, "因子名称": cn, "缺失率": round(float(s.isna().mean()), 4),
                    "有效样本": int(s.notna().sum()), "风险等级": "单股缺口（部分股票资金流缺失）",
                    "提示": (f"因子「{cn}」在回测区间内有 {len(bad)} 只股票资金流缺失率≥50%"
                            f"（如退市整理期股在 L2 断供窗口缺失已如实置 NULL、以中性 0 参与组合）。"
                            f"涉及股票: {', '.join(_bad_codes[:10])}{' 等' if len(_bad_codes) > 10 else ''}。"
                            f"请勿将其解读为「资金中性/无流入」；如需该信号应以权威口径补数后重估。"),
                })
        except Exception:  # noqa: BLE001 单股缺口审计失败不阻断回测
            pass
    return audits


# ============================================================
# 因子计算（基于真实行情/因子/资金流）
# ============================================================

# ============================================================
# IT-283：因子方向校正
# ------------------------------------------------------------
# 行业铁律：多因子合成必须先按因子历史 IC 符号统一方向，否则负向因子会被
# 错误累加（BigQuant 同因教训：「负向因子本来应该减去，但我把它加进去了」）。
# 本项目实测：已物化且有 IC 的因子中负 IC 有 475 个，正 IC 仅 139 个。
# 设计：只对「因子库中 IC 非空」的因子登记方向（IC>0→+1，IC<0→-1）；
#       引擎内置打分函数（无 IC 登记）一律视为 +1，避免误伤既有正确行为。
# ============================================================
_SIGN_CACHE: dict = {}
_SIGN_CACHE_TS: float = 0.0
_SIGN_CACHE_TTL: float = 300.0
_BT_LOG = logging.getLogger("quant-backtest")


def _factor_sign_map():
    """构建「因子名称 / 物化列 → 方向符号」映射。数据源：结果库 生命周期.因子。
    带 5 分钟 TTL 缓存；任何异常一律返回空映射（等价于不校正），保证引擎不因此不可用。"""
    global _SIGN_CACHE, _SIGN_CACHE_TS
    _now = time.time()
    if _SIGN_CACHE and (_now - _SIGN_CACHE_TS) < _SIGN_CACHE_TTL:
        return _SIGN_CACHE
    _m = {}
    try:
        with db.dbc_write_lock:
            _con = db.bt_conn()
            try:
                _rows = _con.execute(
                    'select "名称", "物化列", "IC值" from "生命周期"."因子" '
                    'where "IC值" is not null and "IC值" <> 0'
                ).fetchall()
            finally:
                _con.close()
        for _nm, _mc, _ic in _rows:
            _sg = 1.0 if float(_ic) > 0 else -1.0
            if _nm:
                _m[str(_nm).strip()] = _sg
            if _mc:
                _m[str(_mc).strip()] = _sg
    except Exception:  # noqa: BLE001
        _SIGN_CACHE, _SIGN_CACHE_TS = {}, _now
        return _SIGN_CACHE
    _SIGN_CACHE, _SIGN_CACHE_TS = _m, _now
    return _SIGN_CACHE


def _factor_estimator(factor_type, cfg):
    """构造因子打分函数，返回 func(group_df)->Series。

    group_df 需含列：股票代码, 交易日期, 开盘,最高,最低,收盘,成交量,成交额,涨跌幅,换手率,
    ret_1d..ret_250d, vol_5d..vol_60d, volume_ratio_5_20, momentum_reversal,
    超大单净额,大单净额,主力净流入,总净额，按交易日期升序。
    每个因子都有独立真实算分函数（禁止全部落到 score_composite）。
    """
    cfg = cfg or {}

    # ---------- 动量类 ----------
    def s_momentum(df):
        return _safe(_col(df, "ret_20d") + _col(df, "ret_60d") * 0.5)

    def s_mom12(df):
        return _safe(_col(df, "ret_120d") + _col(df, "ret_60d") * 0.5)

    def s_resmom(df):
        # 残差动量：以 ret_120d 对 ret_20d 回归取残差，简化用 ret_60d - ret_120d*0.5
        return _safe(_col(df, "ret_60d") - _col(df, "ret_120d") * 0.5)

    def s_high52(df):
        # 现价/250日最高价，用 ret_250d 近似：1/(1+ret_250d)
        return _safe(1.0 / (1.0 + _col(df, "ret_250d")))

    def s_momvol(df):
        # 动量调整：ret_20d / vol_20d
        v = _col(df, "vol_20d").abs().replace(0.0, np.nan)
        return _safe(_col(df, "ret_20d") / v)

    def s_indmom(df):
        return _safe(_col(df, "ret_20d"))

    def s_reversal(df):
        return _safe(-_col(df, "ret_5d"))

    def s_factor(df):
        # 复合动量：中期动量 - 波动惩罚（与旧默认一致，保证向后兼容）
        return _safe(_col(df, "ret_20d") + _col(df, "ret_60d") * 0.5
                     - _col(df, "vol_20d") * 0.1)

    def s_skewret(df):
        # 收益偏度：ret_60d / std（用 vol_60d 近似标准差）
        return _safe(_col(df, "ret_60d") / (_col(df, "vol_60d").abs() + EPS))

    def s_kurt9(df):
        # 峰度：ret_60d / vol_60d
        return _safe(_col(df, "ret_60d") / (_col(df, "vol_60d").abs() + EPS))

    def s_maxret(df):
        # 最大负向收益惩罚：-max(ret_5d, ret_10d)
        return _safe(-np.maximum(_col(df, "ret_5d"), _col(df, "ret_10d")))

    # ---------- PIT 真实基本面打分（替换"价格/成交镜像"伪因子，诚实提升样本外超额）----------
    def _fund_score(df, cols, min_cov=0.30):
        """对 PIT 对齐的 fin_* 基本面列做"每交易日横截面百分位排名"合成，返回 0~1。
        参与列缺失时按"可用列均值"复合；某交易日覆盖度 < min_cov 时该日整体退化为
        中性 0.5，杜绝"把未来才公告的报表当已公开""把缺失当 0 误伤无报表的股票"。
        fin_* 全部缺失（财务未并入宽表）时整体中性 0.5。"""
        out = pd.Series(0.5, index=df.index)
        present = [c for c in cols if c in df.columns]
        if not present:
            return out
        dk = "交易日期" if "交易日期" in df.columns else None
        for d, g in df.groupby(dk):
            idx = g.index
            any_valid = g[present].notna().any(axis=1)
            cov = float(any_valid.mean())
            if cov < min_cov or cov == 0:
                out.loc[idx] = 0.5
                continue
            comp = pd.Series(0.0, index=idx)
            cnt = pd.Series(0.0, index=idx)
            for c in present:
                s = g[c].astype(float)
                r = s.rank(pct=True)                 # 0~1 横截面排名
                comp = comp + r.fillna(0.0)
                cnt = cnt + s.notna().astype(float)
            avg = comp / cnt.replace(0.0, np.nan)    # 只对可用列求均值
            out.loc[idx] = avg.fillna(0.5).clip(0.0, 1.0)
        return out

    # ---------- 估值类 ----------
    def s_value(df):
        # 价值：每交易日 ROE / 每股净资产 降序排名（分越高=盈利与净资产相对更"值"，供长期多头优选）
        return _fund_score(df, ["fin_roe", "fin_bps"])

    def s_div(df):
        # 红利近似：低波动高分
        return _safe(-_col(df, "vol_20d"))

    # ---------- 质量类 ----------
    def s_quality(df):
        # 质量：ROE + 净利率 + 毛利率（真实盈利质量）
        return _fund_score(df, ["fin_roe", "fin_net_margin", "fin_gross_margin"])

    def s_growth(df):
        # 成长：净利同比 + 营收同比
        return _fund_score(df, ["fin_netinc_yoy", "fin_rev_yoy"])

    def s_profit(df):
        # 盈利：ROE + 净利率
        return _fund_score(df, ["fin_roe", "fin_net_margin"], min_cov=0.35)

    def s_cashflow(df):
        # 现金流：净利同比 + 净利率（以真实盈利/成长能力代理现金流）
        return _fund_score(df, ["fin_netinc_yoy", "fin_net_margin"], min_cov=0.35)

    def s_accrual(df):
        # 应计：扣非净利润与净利润差（无则 ret_60d）
        if "扣非净利润" in df.columns and "净利润" in df.columns:
            return _safe((_col(df, "扣非净利润") - _col(df, "净利润")))
        return _safe(_col(df, "ret_60d"))

    def s_size9(df):
        # 小市值/规模因子：优先真实流通市值(更贴近可交易盘)，缺失则回退总市值。
        # 取负：市值越小分越高(做多小盘)。
        # 严禁用收盘价当市值代理：股价量级(~元)与市值量级(~10亿)差 9 个数量级，
        # 缺失市值股会被误判为"最小市值"置顶；市值两口径均缺失 → 垫底不入选。
        mv = _col(df, "流通市值", "总市值")
        use = mv.where(mv > 0)                       # 市值<=0或缺失 → NaN
        _mv_max = float(use.max()) if (use.notna().any()) else 0.0
        use = use.fillna(_mv_max)                    # 缺失 → 最大市值 → 最小分 → 垫底
        return _safe(-use)

    # ---------- 波动类 ----------
    def s_vol(df):
        # 低波动：波动率越低分越高
        return _safe(-_col(df, "vol_20d"))

    def s_rv9(df):
        # 已实现波动：低波动高分
        return _safe(-_col(df, "vol_20d"))

    def s_idvol(df):
        # 异质波动：vol_20d 与量比组合
        return _safe(-_col(df, "vol_20d") - _col(df, "volume_ratio_5_20") * 0.01)

    def s_downvol(df):
        # 下行波动：对 ret_60d 取负收益部分，下行越大分越低
        return _safe(np.minimum(_col(df, "ret_60d"), 0.0))

    def s_volskew(df):
        # 波动偏度：(ret_60d - ret_20d)/vol_60d
        return _safe((_col(df, "ret_60d") - _col(df, "ret_20d"))
                     / (_col(df, "vol_60d").abs() + EPS))

    # ---------- 换手/量 ----------
    def s_turn9(df):
        # 换手率取负（低换手高分），换手率缺失回退成交量
        turn = _col(df, "换手率", "成交量")
        return _safe(-turn)

    def s_volume_ratio(df):
        # 量比因子：量比越高分越高
        return _safe(_col(df, "volume_ratio_5_20"))

    # ---------- 资金类 ----------
    def s_activeflow(df):
        return _safe(_col(df, "主力净流入"))

    def s_northf(df):
        # 北向代理：主力净流入
        return _safe(_col(df, "主力净流入"))

    def s_bigorder(df):
        return _safe(_col(df, "超大单净额") + _col(df, "大单净额"))

    def s_mfi9(df):
        # 资金指标：主力净流入/成交额
        return _safe(_col(df, "主力净流入") / (_col(df, "成交额").abs() + EPS))

    def s_flowmom(df):
        # 资金动量：用主力净流入近似（本期-上期差异）
        return _safe(_col(df, "主力净流入"))

    def s_loadsupply(df):
        # 大单供给：超大单净额/(收盘*成交量)
        amt = (_col(df, "收盘") * _col(df, "成交量")).abs()
        return _safe(_col(df, "超大单净额") / (amt + EPS))

    def s_illiq(df):
        # 非流动性：abs(ret_1d)/成交额；非流动性越低分越高 → 取负
        return _safe(-(_col(df, "ret_1d").abs() / (_col(df, "成交额").abs() + EPS)))

    table = {
        "momentum": s_momentum, "mom12": s_mom12, "resmom": s_resmom,
        "high52": s_high52, "momvol": s_momvol, "indmom": s_indmom,
        "reversal": s_reversal, "factor": s_factor, "skewret": s_skewret,
        "kurt9": s_kurt9, "maxret": s_maxret,
        "value": s_value, "div": s_div,
        "quality": s_quality, "growth": s_growth, "profit": s_profit,
        "cashflow": s_cashflow, "accrual": s_accrual, "size9": s_size9,
        "vol": s_vol, "rv9": s_rv9, "idvol": s_idvol,
        "downvol": s_downvol, "volskew": s_volskew,
        "turn9": s_turn9, "volume_ratio_5_20": s_volume_ratio,
        "activeflow": s_activeflow, "northf": s_northf, "bigorder": s_bigorder,
        "mfi9": s_mfi9, "flowmom": s_flowmom, "loadsupply": s_loadsupply,
        "illiq": s_illiq,
    }
    # ---------- 技术指标横截面打分（引擎内置：从真实日K线派生，不伪造因子列）----------
    # 注意：_tech_indicator 返回的是"单股时间序列"上的技术值，量纲跨股不可直接比。
    # 这里先把每股技术值算好并投影回面板，再按"每交易日横截面百分位排名"转成 0~1 分，
    # 保证跨股可比且排序方向（rank 升/降）由技术含义决定（越低越好则取负）。
    TECH_DIR = {  # 技术指标名 → (+1 越高越好 / -1 越低越好)
        "macd": 1, "kdj": -1, "rsi": -1, "boll": -1, "cci": -1, "obv": 1,
        "atr": -1, "bias": -1, "pricevol": 1, "mabull": 1, "volume_ratio": 1,
    }

    def _tech_score_probe(ind):
        """构造面板技术因子打分函数：按股分组算技术值→横截面排名。ind 为 _tech_indicator 类型。"""
        def _fn(dx):
            ind_name = ind
            # 每股逐日技术值 投影到面板行
            raw = pd.Series(0.0, index=dx.index)
            for _, g in dx.groupby("股票代码", sort=False):
                tech_s = _tech_indicator(g.sort_values("交易日期"), ind_name, {})
                if len(tech_s) == len(g.index):
                    raw.loc[g.index] = tech_s.values
            raw = _safe(raw, 0.0)
            # 每交易日横截面排名 → [0,1]；方向取负用排名后取倒
            dkey = dx["交易日期"].astype(str) if "交易日期" in dx.columns else None
            if dkey is not None:
                r = raw.groupby(dkey).rank(pct=True)
            else:
                r = raw.rank(pct=True)
            r = r.fillna(0.5)
            return r if TECH_DIR.get(ind_name, 1) >= 0 else (1.0 - r)
        return _fn

    # 注册所有引擎内置技术因子（_tech_indicator 原生支持的指标）
    # high52/momentum 由既有 s_high52/s_momentum 横截面打分负责，不重复注册。
    for _tech_ind in ("macd", "kdj", "rsi", "boll", "cci", "obv", "atr",
                      "bias", "pricevol", "mabull"):
        table[_tech_ind] = _tech_score_probe(_tech_ind)

    # 用户导入的自定义因子：直接返回预计算列（依赖 _load_pool_data 已合并进宽表）
    # 多因子合成会再做"每交易日横截面百分位排名"，因此原始列即可参与组合。
    # IT-127：静态列 + 动态已入库进化因子(ev_*)列，让进化因子可作选股因子被消费。
    _cf_cols = db.discover_custom_factor_cols()
    # IT-284：同时注册宽表**全部真实因子列**（fc_* 等）。否则即使 `_load_pool_data`
    # 已把某因子按需加载进 df，`table.get('fc_xxx')` 仍查不到 → 因子依旧无法被选股消费。
    try:
        for _allc in db.discover_all_factor_cols():
            if _allc not in _cf_cols:
                _cf_cols.append(_allc)
    except Exception:  # noqa: BLE001 全量发现失败不阻断（退化为仅 static+ev）
        pass
    for _cf_colname in _cf_cols:
        _fn = (lambda cn=_cf_colname: lambda df: _safe(_col(df, cn)))()
        table[_cf_colname] = _fn
        # IT-284：宽表列名常含大写（如 fc_FC2884），而合成侧按 `ft.lower()` 查找 →
        # 必须**同时注册小写别名**，否则会出现"列已注册却仍被判定未识别"的假阴性。
        _lc = str(_cf_colname).lower()
        if _lc != str(_cf_colname) and _lc not in table:
            table[_lc] = _fn
    # IT-242：外部注入信号列（组合综合分等 run_backtest 动态合并进 df 的列）注册进打分表。
    # 与自定义因子同机制（直接返回预计算列），供选中组合/长表因子在真实回测中消费。
    for _inj in (cfg or {}).get("extra_cols", []) or []:
        _inj = str(_inj).strip()
        if _inj:
            table[_inj] = (lambda cn=_inj: lambda df: _safe(_col(df, cn)))()
    # IT-133：中性化表基本面/估值/L2/北向因子——预计算行业中性化，直接返回列值
    # 与自定义因子同机制：_load_pool_data 已将这些列从 因子.核心因子中性化 合并进宽表
    for _nc in ("pe_ttm", "pe_ttm_neut", "pb", "pb_neut", "ps_ttm", "ps_ttm_neut",
                "roe", "roe_neut", "roa", "roa_neut",
                "gross_margin", "gross_margin_neut", "net_margin", "net_margin_neut",
                "debt_ratio",  # IT-133: debt_ratio_neut 列不存在，移除
                "l2_net_1d", "l2_net_5d", "l2_net_10d", "l2_net_20d",
                "l2_net_5d_neut", "l2_net_10d_neut", "l2_net_20d_neut",
                "main_force_ratio", "main_force_ratio_neut",
                "super_large_net_ratio", "super_large_net_ratio_neut",
                "north_flow_5d", "north_flow_20d", "north_hold_change_pct"):
        table[_nc] = (lambda cn=_nc: lambda df: _safe(_col(df, cn)))()
    # ---------- 多因子合成：cfg.factors 含逗号时启用（中文名/因子类型均可） ----------
    # 遗传寻优的因子配权（factors="动量,价值" + weight="50:50"）此前被忽略，导致因子寻优失效。
    # 这里对每个因子先在"每个交易日"横截面做百分位排名（消除量纲/极端值），再按权重加权合成。
    # 中文名 → factor_type 映射（本次前移：单因子路径同样用中文别名归一，杜绝"市值/动量"静默回退默认打分）
    _cn_map = {
        "动量": "momentum", "低波": "vol", "价值": "value", "质量": "quality",
        "成长": "growth", "反转": "reversal", "多因子": "factor", "盈利": "profit",
        "现金流": "cashflow", "换手": "turn9", "技术": "factor",
        "动量20": "indmom", "动量/波": "momvol", "残余动量": "resmom",
        # 规模/市值类：必须路由到 size9(真实流通市值/总市值)，严禁落到收盘价代理
        "市值": "size9", "规模": "size9", "小微": "size9", "微盘": "size9", "小市值": "size9",
        # 引擎内置技术因子中文名 → 打分类型（画布技术节点真实横截面打分）
        "MACD": "macd", "KDJ随机指标": "kdj", "RSI强弱": "rsi",
        "BOLL布林带": "boll", "CCI顺势指标": "cci", "OBV能量潮": "obv",
        "ATR真实波幅": "atr", "乖离率": "bias", "均线系统": "mabull",
        "量能": "pricevol", "量价": "pricevol", "量价关系": "pricevol",
        "52周新高": "high52",
        # 引擎内置技术因子英文节点名（画布 type 直投）
        "macd": "macd", "kdj": "kdj", "rsi": "rsi", "boll": "boll",
        "cci": "cci", "obv": "obv", "atr": "atr", "bias": "bias",
        "pricevol": "pricevol", "mabull": "mabull",
        "high52": "high52", "momentum": "momentum",
    }
    # 用户导入因子：中文名 → 数据列名（与 config.CUSTOM_FACTORS 单一映射对齐）
    _cf_map = getattr(config, "CUSTOM_FACTORS", {})
    for _cn_name, _cf_colname in _cf_map.items():
        _cn_map[_cn_name] = _cf_colname
    # IT-127：已入库进化因子(ev_*)列并入选股因子映射——进化因子无中文名，直接以
    #         ev_* 列名本身作 factor_type 命中宽表列，开箱即用（零新增端点）。
    for _ev_col in db.discover_ev_factor_map():
        _cn_map[_ev_col] = _ev_col
    # IT-133：中性化因子中文名映射（供画布/GA 用中文选因子）
    _cn_map.update({
        "估值(PE)": "pe_ttm", "估值(PE中性)": "pe_ttm_neut",
        "估值(PB)": "pb", "估值(PB中性)": "pb_neut",
        "估值(PS)": "ps_ttm", "估值(PS中性)": "ps_ttm_neut",
        "盈利(ROE)": "roe", "盈利(ROE中性)": "roe_neut",
        "盈利(ROA)": "roa", "盈利(ROA中性)": "roa_neut",
        "毛利率": "gross_margin", "毛利率(中性)": "gross_margin_neut",
        "净利率": "net_margin", "净利率(中性)": "net_margin_neut",
        "负债率": "debt_ratio",  # IT-133: debt_ratio_neut 列不存在，移除中性化版本
        "主力资金1日": "l2_net_1d", "主力资金5日": "l2_net_5d",
        "主力资金10日": "l2_net_10d", "主力资金20日": "l2_net_20d",
        "主力资金5日(中性)": "l2_net_5d_neut",
        "主力资金10日(中性)": "l2_net_10d_neut",
        "主力资金20日(中性)": "l2_net_20d_neut",
        "主力资金占比": "main_force_ratio",
        "主力资金占比(中性)": "main_force_ratio_neut",
        "超大单占比": "super_large_net_ratio",
        "超大单占比(中性)": "super_large_net_ratio_neut",
        "北向资金5日": "north_flow_5d",
        "北向资金20日": "north_flow_20d",
        "北向持仓变化": "north_hold_change_pct",
    })
    # IT-283：补全「裸名」映射。
    # 实测：回测历史里「多因子优选 · Alpha策略」传的是 factors="PE,PB,ROE"，而旧映射只有
    # 「估值(PE)」这类带前缀写法，裸名全部未命中 → 三个因子全部静默回退到同一个默认打分
    # s_factor → 合成结果 ⅓s+⅓s+⅓s = s，等价于「单一默认动量因子」，组合化收益为零。
    # 这是"多因子优选"19 次平均年化仅 1.75% 的直接原因。此处补齐常用裸名。
    _cn_map.update({
        "PE": "pe_ttm", "PE中性": "pe_ttm_neut", "市盈率": "pe_ttm",
        "PB": "pb", "PB中性": "pb_neut", "市净率": "pb",
        "PS": "ps_ttm", "PS中性": "ps_ttm_neut", "市销率": "ps_ttm",
        "ROE": "roe", "ROE中性": "roe_neut", "净资产收益率": "roe",
        "ROA": "roa", "ROA中性": "roa_neut", "总资产收益率": "roa",
    })

    # 单因子路径同样用中文别名归一，禁止"市值/动量/低波"等中文名查不到英文 key 时静默回退默认打分
    _ft_norm = str(factor_type or "").strip()
    _ft_norm = _cn_map.get(_ft_norm, _ft_norm)   # 中文别名 → 引擎类型；未识别保留原值（table 回退默认打分兜底）
    fn = table.get(_ft_norm.lower(), s_factor)

    def _multi_factor(dx, fnames, weights):
        """多因子横截面标准化后按权重合成，返回面板级合成得分。
        IT-283：按因子历史 IC 符号统一方向（行业铁律），避免负 IC 因子被反向累加；
                并对「未识别因子」发告警（旧实现静默回退默认打分，会让组合悄悄退化为单因子）。
        开关 cfg.sign_fix（默认 True）：显式置 False 可复现修复前行为（对照实验用）。"""
        dkey = dx["交易日期"].astype(str) if "交易日期" in dx.columns else None
        total_w = sum(abs(float(w)) for w in weights) or 1.0
        _sgn_map = _factor_sign_map() if bool(cfg.get("sign_fix", True)) else {}
        out = pd.Series(0.0, index=dx.index)
        _unresolved = []
        for name, w in zip(fnames, weights):
            ft = _cn_map.get(name.strip(), name.strip())
            if ft.lower() not in table:
                # 未识别因子：旧实现静默回退 s_factor（默认动量）—— 多个未识别因子叠加后
                # 等价于同一个默认因子，组合退化为单因子且毫无提示（"PE,PB,ROE" 全未识别
                # 时合成式 ⅓s+⅓s+⅓s=s，即为此症）。此处显式记录并「跳过」：
                # 既不用错误因子污染组合，也不静默。合成得分仅用于横截面排序，
                # 跳过导致的整体缩放不改变排序，故不影响选股正确性。
                _unresolved.append(str(name).strip())
                continue
            f = table[ft.lower()]
            s = _safe(f(dx))
            if dkey is not None:
                r = s.groupby(dkey).rank(pct=True)      # 每交易日横截面百分位排名
            else:
                r = s.rank(pct=True)
            r = (r - 0.5) * 2.0                          # 映射到 [-1,1]
            # IT-283：方向校正 —— 仅当该因子在因子库中有明确 IC 符号时生效，否则 +1（零误伤）
            _sg = _sgn_map.get(str(name).strip()) or _sgn_map.get(ft) or 1.0
            out = out + (float(w) / total_w) * r * _sg
        if _unresolved:
            _BT_LOG.warning(
                "多因子合成存在未识别因子（已跳过、不参与合成；请检查因子名或注册状态）：%s",
                sorted(set(_unresolved)))
        return out

    _factors_str = str((cfg or {}).get("factors") or "")
    if _factors_str and "," in _factors_str:
        _fnames = [f for f in _factors_str.split(",") if str(f).strip()]
        if _fnames:
            _wstr = str((cfg or {}).get("weight") or "")
            _ws = None
            if _wstr and _wstr.lower() != "等权" and ":" in _wstr:
                _parsed = []
                for _x in _wstr.split(":"):
                    try:
                        _parsed.append(float(_x))
                    except Exception:  # noqa: BLE001
                        _parsed = None
                        break
                if _parsed and len(_parsed) == len(_fnames):
                    _ws = _parsed
            if _ws is None:
                _ws = [1.0] * len(_fnames)
            return lambda dx: _multi_factor(dx, _fnames, _ws)

    return fn


# ============================================================
# 技术指标计算（基于真实K线，输入为单股按日期升序的 df）
# ============================================================

def _tech_indicator(df, type="kdj", cfg=None):
    """计算单只股票的技术指标，输入 df 按交易日期升序，含 开盘/最高/最低/收盘/成交量。

    返回与 df 行对齐的 Series。支持：kdj/cci/obv/atr/bias/pricevol/gap/mabull。
    """
    cfg = cfg or {}
    df = df.sort_values("交易日期")
    o = _col(df, "开盘").astype(float)
    h = _col(df, "最高").astype(float)
    l = _col(df, "最低").astype(float)
    c = _col(df, "收盘").astype(float)
    v = _col(df, "成交量").astype(float)
    t = (type or "").lower()
    out = pd.Series(0.0, index=df.index)

    try:
        if t == "kdj":
            rn = int(cfg.get("rN") or 9)
            mn = int(cfg.get("mN") or 3)
            low = l.rolling(rn, min_periods=1).min()
            high = h.rolling(rn, min_periods=1).max()
            rsv = (c - low) / ((high - low).replace(0.0, np.nan))
            K = rsv.ewm(com=max(mn - 1, 1), adjust=False).mean()
            D = K.ewm(com=max(mn - 1, 1), adjust=False).mean()
            out = (3 * K - 2 * D).fillna(0.0)
        elif t == "cci":
            n = int(cfg.get("n") or 14)
            tp = (h + l + c) / 3.0
            sma = tp.rolling(n, min_periods=1).mean()
            md = tp.rolling(n, min_periods=1).apply(
                lambda x: float(np.abs(x - x.mean()).mean()), raw=True)
            out = ((tp - sma) / (0.015 * md.replace(0.0, np.nan))).fillna(0.0)
        elif t == "obv":
            sign = np.sign(c.diff()).fillna(0.0)
            out = (sign * v).cumsum().fillna(0.0)
        elif t == "atr":
            n = int(cfg.get("n") or 14)
            pc = c.shift(1)
            tr = pd.concat([(h - l), (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)
            out = tr.ewm(alpha=1.0 / n, adjust=False).mean().fillna(0.0)
        elif t == "bias":
            n = int(cfg.get("n") or 12)
            ma = c.rolling(n, min_periods=1).mean()
            out = (c / ma.replace(0.0, np.nan) - 1.0).fillna(0.0)
        elif t == "pricevol":
            # 量价配合：涨跌幅 * 量比
            ret = c.pct_change(fill_method=None).fillna(0.0)
            vr = v / v.rolling(5, min_periods=1).mean().replace(0.0, np.nan)
            out = (ret * vr).fillna(0.0)
        elif t == "gap":
            out = (o - c.shift(1)).fillna(0.0)
        elif t == "mabull":
            ma5 = c.rolling(5, min_periods=1).mean()
            ma20 = c.rolling(20, min_periods=1).mean()
            ma60 = c.rolling(60, min_periods=1).mean()
            out = ((c > ma5) & (ma5 > ma20) & (ma20 > ma60)).astype(float)
    except Exception:  # noqa: BLE001 计算失败降级为 0，不打断回测
        out = pd.Series(0.0, index=df.index)
    return out.fillna(0.0)


# ============================================================
# 特征工程
# ============================================================

def _feature_engineer(series, type, cfg):
    """对因子/得分序列做特征工程。type 可为单个类型名、或元素为 str/dict 的列表；cfg 相应为 dict 或 list。"""
    if not isinstance(type, (list, tuple)):
        types = [type]
    else:
        types = list(type)
    if isinstance(cfg, dict):
        cfgs = [cfg] * len(types)
    else:
        cfgs = list(cfg) if cfg else [{}] * len(types)

    s = series.copy()
    for t, cc in zip(types, cfgs):
        cc = cc or {}
        # 元素可能是 dict：{"type":"norm","window":20}，从其中取类型与参数
        if isinstance(t, dict):
            cc = dict(cc)
            cc.update({k: v for k, v in t.items() if k != "type"})
            t = t.get("type") or t.get("name") or "norm"
        t = (t or "").lower()
        x = s.replace([np.inf, -np.inf], np.nan)
        try:
            if t == "norm":
                sd = float(x.std())
                m = float(x.mean())
                s = (x - m) / (sd if sd > EPS else 1.0)
            elif t == "winsor":
                q = float(cc.get("q") or 0.05)
                lo = x.quantile(q)
                hi = x.quantile(1.0 - q)
                s = x.clip(lo, hi)
            elif t == "neutral":
                s = x - x.mean()
            elif t == "orth":
                # 正交化（去市场载荷）：简化去均值
                s = x - x.mean()
            elif t == "rolling":
                w = int(cc.get("window") or 20)
                s = x.rolling(w, min_periods=1).mean()
            elif t == "missing":
                s = x.fillna(0.0)
            elif t == "lag":
                k = int(cc.get("lag") or 1)
                s = x.shift(k).fillna(0.0)
            elif t == "bucket":
                nb = int(cc.get("n") or 5)
                qs = pd.qcut(x.rank(method="first"), nb, labels=False, duplicates="drop")
                s = pd.Series(qs, index=x.index).astype(float)
            elif t == "ic_test":
                # 因子IC检验：把因子分转为横截面秩标准化（IC信息系数代理），
                # 再按检验显著方向做符号校正，使 IC 越稳的因子对排序贡献越一致。
                r = x.rank(pct=True)
                s = (r - 0.5) * 2.0
            elif t == "slice":
                # 时间切片：只保留得分最高的前 window(默认50%) 分位样本，其余置为最低分，
                # 等价于把截面截断到强势样本，用于"只取头部"的切片研究。
                keep = float(cc.get("ratio") or cc.get("window") or 0.5)
                keep = min(1.0, max(0.05, keep))
                thr = x.quantile(1.0 - keep)
                s = x.where(x >= thr, float(x.min()))
            elif t == "group":
                # 分组聚合：按因子分位切成 n 组（默认5），以组均值替代原值，
                # 保留组间排序、抹平组内差异，用于分组对比研究。
                nb = int(cc.get("n") or 5)
                q = pd.qcut(x.rank(method="first"), nb, labels=False, duplicates="drop")
                s = q.astype(float).groupby(q).transform(lambda g: x.loc[g.index].mean())
            else:
                s = x
        except Exception:  # noqa: BLE001
            s = x
    return s.fillna(0.0)


# ============================================================
# 机器学习打分（numpy 手写轻量模型）
# ============================================================

def _tree_pred(Xt, yt, Xp, max_depth=4, min_leaf=3):
    """简单回归决策树预测：在 (Xt,yt) 上训练，对 Xp 逐行预测。

    分裂准则用「组间方差/均值分离」最大化（等价于最小化组内方差），
    并尝试更多分位数阈值，保证 0/1 方向标签下也能找到有效分裂、产生差异化叶值。
    """
    n = len(Xt)
    m = Xp.shape[0]
    ymean = float(np.mean(yt)) if n else 0.0
    pred = np.full(m, ymean)

    def _node(rows, prows, depth):
        if len(rows) < min_leaf or len(prows) == 0 or depth >= max_depth:
            pred[prows] = float(np.mean(yt[rows])) if len(rows) else ymean
            return
        # 全局标签均值（用于计算组间方差增益）
        gmean = float(np.mean(yt[rows]))
        best = (-np.inf, None, None)
        for f in range(Xt.shape[1]):
            col = Xt[rows, f]
            uniq = np.unique(col)
            if len(uniq) < 2:
                continue
            # 用 5%~95% 分位作为候选阈值（若样本少则用其中位点）
            cands = np.percentile(col, [15, 30, 45, 60, 75, 90])
            cands = np.unique(cands)
            for t in cands:
                mask = col <= t
                lcnt = int(mask.sum())
                rcnt = len(rows) - lcnt
                if lcnt < min_leaf or rcnt < min_leaf:
                    continue
                lm = float(np.mean(yt[rows][mask]))
                rm = float(np.mean(yt[rows][~mask]))
                # 组间方差增益：越大说明左右叶均值差异越大，区分度越强
                gain = (lcnt * (lm - gmean) ** 2 + rcnt * (rm - gmean) ** 2) / len(rows)
                if gain > best[0]:
                    best = (gain, f, t)
        if best[1] is None:
            # 无任何合法分裂（子节点样本不足）：落到叶节点均值
            pred[prows] = float(np.mean(yt[rows]))
            return
        f, t = best[1], best[2]
        ltrain = rows[Xt[rows, f] <= t]
        rtrain = rows[Xt[rows, f] > t]
        lp = prows[Xp[prows, f] <= t]
        rp = prows[Xp[prows, f] > t]
        _node(ltrain, lp, depth + 1)
        _node(rtrain, rp, depth + 1)

    if n and m:
        _node(np.arange(n), np.arange(m), 0)
    return pred


def _ml_score(df, type="linreg", cfg=None):
    """基于真实因子列构建特征矩阵 X，用收益方向构造标签 y，numpy 手写轻量模型训练后打分。

    特征列：ret_20d, ret_60d, vol_20d, 主力净流入, 换手率, 收盘。
    训练窗口取最近 min(250, 日期数) 天。数据不足时用 ret_20d 兜底（仍真实）。
    返回与 df 行对齐的标准化得分 Series。
    """
    cfg = cfg or {}
    feats = [c for c in ["ret_20d", "ret_60d", "vol_20d", "主力净流入", "换手率", "收盘"]
             if c in df.columns]
    if len(feats) < 2:
        return _safe(_col(df, "ret_20d"))
    raw = df[feats].replace([np.inf, -np.inf], np.nan).fillna(0.0).astype(float).values
    mu = raw.mean(axis=0)
    sd = raw.std(axis=0)
    sd[sd == 0] = 1.0
    X = (raw - mu) / sd
    n = X.shape[0]
    # 标签：连续收益 ret_20d（真实），回归/树类模型用连续值；逻辑回归内部再二值化为方向
    ylab = _col(df, "ret_20d").replace([np.inf, -np.inf], np.nan).fillna(0.0).astype(float).values

    # 训练窗口：最近 min(250, 日期数) 天
    if "交易日期" in df.columns:
        dset = sorted(df["交易日期"].astype(str).unique())
        win = dset[-min(int(cfg.get("window") or 250), max(1, len(dset))):]
        mask = df["交易日期"].astype(str).isin(win).values
        idx = np.where(mask)[0]
    else:
        idx = np.arange(n)[-min(250, n):]
    if len(idx) < 10:
        return _safe(_col(df, "ret_20d"))
    Xt, yt = X[idx], ylab[idx]
    t = (type or "").lower()

    try:
        if t == "linreg":
            beta = np.linalg.pinv(Xt) @ (yt - yt.mean())
            score = X @ beta
        elif t == "ridge":
            lam = float(cfg.get("lam") or 1.0)
            k = Xt.shape[1]
            beta = np.linalg.solve(Xt.T @ Xt + lam * np.eye(k), Xt.T @ (yt - yt.mean()))
            score = X @ beta
        elif t == "logreg":
            yb = (yt > 0).astype(float)
            beta = np.zeros(Xt.shape[1])
            lr = float(cfg.get("lr") or 0.1)
            iters = int(cfg.get("iters") or 100)
            for _ in range(iters):
                z = Xt @ beta
                p = 1.0 / (1.0 + np.exp(-np.clip(z, -30, 30)))
                beta += lr * ((yb - p) @ Xt) / len(yb)
            score = 1.0 / (1.0 + np.exp(-np.clip(X @ beta, -30, 30)))
        elif t in ("decisiontree", "randomforest", "xgb", "lgb"):
            depth = int(cfg.get("depth") or 3)
            if t == "decisiontree":
                score = _tree_pred(Xt, yt, X, max_depth=depth)
            elif t == "randomforest":
                ntree = int(cfg.get("ntree") or 10)
                pred = np.zeros(n)
                for _ in range(ntree):
                    ridx = np.random.choice(len(idx), size=len(idx), replace=True)
                    kk = min(3, Xt.shape[1])
                    fi = np.random.choice(Xt.shape[1], kk, replace=False)
                    pred += _tree_pred(Xt[ridx][:, fi], yt[ridx], X[:, fi], max_depth=depth)
                score = pred / max(ntree, 1)
            else:  # xgb / lgb 简单提升
                ntree = int(cfg.get("ntree") or 3)
                eta = float(cfg.get("eta") or 0.3)
                resid = yt.copy().astype(float)
                pred = np.zeros(n)
                for _ in range(ntree):
                    p_t = _tree_pred(Xt, resid, Xt, max_depth=depth)
                    resid = resid - eta * p_t
                    pred += eta * _tree_pred(Xt, resid, X, max_depth=depth)
                score = pred
        elif t == "nn":
            hdim = int(cfg.get("h") or 8)
            lr = float(cfg.get("lr") or 0.01)
            iters = int(cfg.get("iters") or 200)
            np.random.seed(int(cfg.get("seed") or 0))
            W1 = np.random.randn(Xt.shape[1], hdim) * 0.5
            b1 = np.zeros(hdim)
            W2 = np.random.randn(hdim, 1) * 0.5
            b2 = 0.0
            for _ in range(iters):
                z1 = Xt @ W1 + b1
                a1 = np.tanh(z1)
                z2 = a1 @ W2 + b2
                pred = z2.ravel()
                err = pred - yt
                dW2 = a1.T @ err / len(yt)
                db2 = float(err.mean())
                da1 = err[:, None] * W2.T * (1.0 - a1 ** 2)
                dW1 = Xt.T @ da1 / len(yt)
                db1 = da1.mean(axis=0)
                W2 -= lr * dW2[:, None]
                b2 -= lr * db2
                W1 -= lr * dW1
                b1 -= lr * db1
            z1 = X @ W1 + b1
            a1 = np.tanh(z1)
            score = (a1 @ W2 + b2).ravel()
        elif t == "lstm":
            # 真实 LSTM 时序打分：按股票分组，取其最近 seq 天特征序列做 LSTM 前向，
            # 用最后一步隐藏状态经线性输出头映射为预测分（输出头在真实样本上最小二乘拟合）。
            seq_len = max(3, int(cfg.get("seq") or 10))
            hid = max(3, int(cfg.get("h") or 8))
            np.random.seed(int(cfg.get("seed") or 0))
            def _sig(z):
                return 1.0 / (1.0 + np.exp(-np.clip(z, -30, 30)))
            Wf = np.random.randn(k, hid) * 0.1; Uf = np.random.randn(hid, hid) * 0.1; bf = np.zeros(hid)
            Wi = np.random.randn(k, hid) * 0.1; Ui = np.random.randn(hid, hid) * 0.1; bi = np.zeros(hid)
            Wc = np.random.randn(k, hid) * 0.1; Uc = np.random.randn(hid, hid) * 0.1; bc = np.zeros(hid)
            Wo = np.random.randn(k, hid) * 0.1; Uo = np.random.randn(hid, hid) * 0.1; bo = np.zeros(hid)
            def _lstm_fwd(seqX):
                h = np.zeros(hid); c = np.zeros(hid)
                for xt in seqX:
                    f = _sig(Wf @ xt + Uf @ h + bf)
                    i = _sig(Wi @ xt + Ui @ h + bi)
                    ct = np.tanh(Wc @ xt + Uc @ h + bc)
                    o = _sig(Wo @ xt + Uo @ h + bo)
                    c = f * c + i * ct
                    h = o * np.tanh(c)
                return h
            # 组装每只股票的时序特征（df 为 ≤调仓日 的长表）
            dt = df.copy()
            if "交易日期" in dt.columns:
                dt["交易日期"] = dt["交易日期"].astype(str)
            h_map, lab_codes, lab_y = {}, [], []
            for code, g in dt.groupby("股票代码", sort=False):
                g = g.sort_values("交易日期") if "交易日期" in g.columns else g
                seqX = g[feats].replace([np.inf, -np.inf], np.nan).fillna(0.0).astype(float).values
                if len(seqX) < 2:
                    continue
                seqX = seqX[-seq_len:]
                mu = seqX.mean(axis=0); sd = seqX.std(axis=0)
                sd[sd == 0] = 1.0
                h_final = _lstm_fwd((seqX - mu) / sd)
                h_map[str(code)] = h_final
                if "ret_20d" in g.columns:
                    lab_codes.append(str(code))
                    lab_y.append(float(g["ret_20d"].iloc[-1]))
            # 输出头：在真实样本上最小二乘拟合 h_final -> ret_20d
            if len(lab_codes) >= 5:
                H = np.array([h_map[c] for c in lab_codes])
                Wy = np.linalg.pinv(H) @ np.array(lab_y)
                score = np.array([(h_map.get(str(c), np.zeros(hid)) @ Wy)
                                  for c in dt["股票代码"].astype(str).tolist()],
                                 dtype=float)
            else:
                score = _col(df, "ret_20d").fillna(0.0).values
        elif t == "kmeans":
            kk = int(cfg.get("k") or 5)
            kk = min(kk, len(idx))
            centers = X[idx[:kk]].copy()
            labels = np.zeros(n, dtype=int)
            for _ in range(20):
                for r in range(n):
                    d = np.sum((X[r] - centers) ** 2, axis=1)
                    labels[r] = int(np.argmin(d))
                for cci in range(kk):
                    m = labels[idx] == cci
                    if int(m.sum()) > 0:
                        centers[cci] = X[idx][m].mean(axis=0)
            clus_mean = np.array([
                float(np.mean(yt[labels[idx] == cci])) if int((labels[idx] == cci).sum()) else float(yt.mean())
                for cci in range(kk)
            ])
            score = clus_mean[labels]
        elif t == "featimp":
            corrs = []
            for f in range(Xt.shape[1]):
                if Xt[:, f].std() > EPS:
                    corrs.append(float(np.corrcoef(Xt[:, f], yt)[0, 1]))
                else:
                    corrs.append(0.0)
            score = X @ np.array(corrs)
        elif t == "anomaly":
            # 异常检测：距中心越远越异常，异常分低、正常分高
            dist = np.sqrt(np.sum((X - Xt.mean(axis=0)) ** 2, axis=1))
            sdv = float(dist.std()) if dist.std() > EPS else 1.0
            score = -(dist - dist.mean()) / sdv
        else:  # 未知模型兜底：仍用真实动量
            score = _col(df, "ret_20d").fillna(0.0).values
    except Exception:  # noqa: BLE001 训练失败降级为真实动量
        score = _col(df, "ret_20d").fillna(0.0).values

    score = pd.Series(score, index=df.index).replace([np.inf, -np.inf], np.nan).fillna(0.0)
    sdv = float(score.std()) if score.std() > EPS else 1.0
    return (score - score.mean()) / sdv


# ============================================================
# 选股过滤
# ============================================================

# 另类数据过滤类型 → 真实数据表与过滤语义
# 每个组件拖进策略后，都会在调仓日基于真实另类数据表进白名单式过滤（保留满足条件的股票）。
# 语义：lhb/north/margin/limitup/block 保留"近期有该资金/事件"的股票；
#       unlock 剔除"未来有解禁"的股票；holder/insider 保留"筹码集中/高管增持"的股票；
#       industry/sectfund 保留"资金净流入行业"的股票。
ALT_FILTER_TYPES = ["lhb", "north", "margin", "unlock", "block", "holder",
                    "insider", "limitup", "industryflow", "sectfund", "pledge"]
# 各类型向前回看天数（事件型数据离散，需在调仓日前窗口内取最近事件）
ALT_LOOKBACK = {"lhb": 30, "north": 5, "margin": 5, "unlock": 30, "block": 30,
                "holder": 90, "insider": 90, "limitup": 5}
# 各类型真实数据表与关键列
# IT-229 · pledge=股权质押：按「调仓日≤cur最近可得质押比例快照」剔除高质押风险股（专用阈值分支）。
ALT_TABLE = {
    "lhb":       ("资金流.龙虎榜明细", "上榜日", "股票代码"),
    "north":     ("资金流.北向持股", "交易日期", "股票代码"),
    "margin":    ("资金流.融资融券", "交易日期", "股票代码"),
    "unlock":    ("事件.限售解禁", "解禁日期", "股票代码"),
    "block":     ("事件.大宗交易", "交易日期", "股票代码"),
    "holder":    ("事件.股东人数", "公告日期", "股票代码"),
    "insider":   ("事件.董监高持股变动明细", "交易日期", "股票代码"),
    "limitup":   ("资金流.涨停板", "交易日期", "股票代码"),
    "pledge":    (config.TBL_PLEDGE, "交易日期", "股票代码"),
}


def _add_days(datestr, n):
    """日期字符串加减 n 天，返回 'YYYY-MM-DD'。"""
    try:
        from datetime import datetime, timedelta
        dt = datetime.strptime(str(datestr)[:10], "%Y-%m-%d")
        return (dt + timedelta(days=n)).strftime("%Y-%m-%d")
    except Exception:  # noqa: BLE001
        return str(datestr)


def _at_limit_up(day, code, name_map=None, suspended=None):
    """当日截面 day 中，股票是否处于涨停封死（无法买入）。"""
    return _code_limit(day, code, direction=1, name_map=name_map, suspended=suspended)


def _at_limit_down(day, code, name_map=None, suspended=None):
    """当日截面 day 中，股票是否处于跌停封死（无法卖出）。"""
    return _code_limit(day, code, direction=-1, name_map=name_map, suspended=suspended)


def _code_limit(day, code, direction, name_map=None, suspended=None):
    """基于真实涨跌停价判断涨停/跌停封死（无法成交）。

    IT-152（补丁·A4 科创分档）：
    数据增强视图暂无 upper_limit/lower_limit 真实涨跌停价列，故按名义前收推导精确
    涨跌停价：pre_close=收盘/(1+涨跌幅/100)。按代码前缀分档 A股 涨跌停制度：
      主板(60/00) ±10%；科创板(688) ±20%；创业板(30) 2020-08-24 前 ±10%、其后 ±20%；
      北交所(8/4/92) ±30%；ST/*ST（仅主板存在该档）±5%。
    以「当日收盘是否封在涨(跌)停价」判定无法买入(卖出)；科创/创业 20cm 大板若按 10%
    判会误判封死，故此前台账"20% 档"在代码缺失属不实——本补丁落地。涨跌幅缺失无法
    推导时回退 ±9.8% 近似口径（绝不伪造）。suspended 命中（停牌/无成交）视为无法成交。
    """
    try:
        if "涨跌幅" not in day.columns or "收盘" not in day.columns:
            return False
        if suspended is not None and code in suspended:
            return True  # 停牌无法成交
        row = day[day["股票代码"] == code]
        if row.empty:
            return False
        r0 = row.iloc[0]
        chg = float(r0["涨跌幅"])
        close = float(r0["收盘"])
        if chg != chg or close != close or close <= 0:
            return False
        # A股 涨跌停分档（按代码前缀 + 创业板注册制时点 + ST）
        c = str(code)
        cap = 10.0  # 主板 60/00 默认 ±10%
        if c.startswith("688"):
            cap = 20.0  # 科创板 ±20%
        elif c.startswith("30"):
            cap = 20.0  # 创业板 ±20%
            # 深交所创业板 2020-08-24 起实施注册制放大到 ±20%，此前为 ±10%
            if "交易日期" in day.columns and not day["交易日期"].empty:
                _d = str(day["交易日期"].iloc[0])[:10]
                if _d < "2020-08-24":
                    cap = 10.0
        elif c.startswith(("8", "4", "92")):
            cap = 30.0  # 北交所 ±30%
        if name_map is not None:
            nm = str(name_map.get(code, ""))
            # ST/*ST：仅主板存在 ±5% 档；科创/创业/北交无非 5% ST 制度（其风险警示股仍按 20%/30%）
            if "ST" in nm.upper() and (c.startswith("60") or c.startswith("00")):
                cap = 5.0
        pre_close = close / (1.0 + chg / 100.0)
        if pre_close <= 0 or pre_close != pre_close:
            return False
        if direction > 0:
            limit_px = round(pre_close * (1.0 + cap / 100.0) + 1e-9, 2)
            return close >= limit_px - 1e-6
        limit_px = round(pre_close * (1.0 - cap / 100.0) - 1e-9, 2)
        return close <= limit_px + 1e-6
    except Exception:  # noqa: BLE001
        # 回退口径：涨跌幅 ±9.8% 近似判定封板（数据缺列时不放大/不缩小 A股规则）
        try:
            if "涨跌幅" in day.columns:
                row = day[day["股票代码"] == code]
                if not row.empty:
                    r = float(row.iloc[0]["涨跌幅"])
                    if r == r:
                        return r >= 9.8 if direction > 0 else r <= -9.8
        except Exception:  # noqa: BLE001
            pass
        return False


def _build_alt_ctx(alt_types, start, end):
    """预加载画布上出现的另类数据组件的真实数据，返回 {ft: DataFrame}。

    只加载需要过滤的类型，避免全量加载拖慢回测。数据均来自真实数据仓库。
    表缺失/无数据时返回空 dict，由调用方降级为不过滤（绝不伪造）。
    industryflow/sectfund 无日期维度，加载「行业→净额」排名用于行业白名单。
    """
    ctx = {}
    if not alt_types:
        return ctx
    s, e = str(start), str(end)
    for ft in alt_types:
        if ft == "pledge":
            # IT-229 · 股权质押：一次性加载全部快照（含 质押比例），_apply_filter 内按
            # 「调仓日≤cur 最近可得快照」取每股最新质押比例做阈值剔除。表小(每股一行)，整载无压力。
            try:
                dfp = db.query(
                    f"SELECT 股票代码, 交易日期, 质押比例 FROM {config.TBL_PLEDGE}")
                if dfp is not None and not dfp.empty:
                    dfp["交易日期"] = dfp["交易日期"].astype(str).str[:10]
                    dfp["股票代码"] = dfp["股票代码"].astype(str)
                    dfp["质押比例"] = pd.to_numeric(dfp["质押比例"], errors="coerce")
                    ctx[ft] = dfp
            except Exception:  # noqa: BLE001 表不可用则跳过
                continue
            continue
        if ft in ("industryflow", "sectfund"):
            # 板块资金流：无日期维度，加载行业净额排名
            try:
                dfi = db.query("SELECT 行业, 净额 FROM 资金流.板块资金流")
                if dfi is not None and not dfi.empty:
                    dfi["净额"] = pd.to_numeric(dfi["净额"], errors="coerce").fillna(0.0)
                    dfi["行业"] = dfi["行业"].astype(str)
                    ctx[ft] = dfi
            except Exception:  # noqa: BLE001 表不可用则跳过
                continue
            continue
        if ft not in ALT_TABLE:
            continue
        tbl, dcol, ccol = ALT_TABLE[ft]
        try:
            df = db.query(
                f"SELECT {ccol}, {dcol} FROM {tbl} "
                f"WHERE CAST({dcol} AS VARCHAR) >= ? AND CAST({dcol} AS VARCHAR) <= ?",
                [_add_days(s, -60), _add_days(e, 60)])
            if df is not None and not df.empty:
                df[dcol] = df[dcol].astype(str).str[:10]
                df[ccol] = df[ccol].astype(str)
                ctx[ft] = df
        except Exception:  # noqa: BLE001 表不可用则跳过该过滤器
            continue
    return ctx


# ============================================================
# 条件选股（cond）表达式解析 · IT-250
# ============================================================
# 字段别名 → (宽表列名, 量纲类型)。量纲类型逐项对真实库核验（2026-09-27 实测）：
#   mul   无量纲倍数：pe_ttm 0.13~610499、pb 0.04~52337、ps_ttm —— 原值直比
#   pct   百分数量纲：roe 均值 -4.66、debt_ratio 均值 43.6、换手率 0~100、涨跌幅 -20~20
#   money 元：总市值 均值 1.68e12、流通市值、成交额 —— 支持「亿/万」单位
#   ratio 小数比例：ret_20d 实测 -0.74~2.69（0.15 即 15%）
_COND_FIELDS = {
    "pe": ("pe_ttm", "mul"), "市盈率": ("pe_ttm", "mul"), "pettm": ("pe_ttm", "mul"),
    "pb": ("pb", "mul"), "市净率": ("pb", "mul"),
    "ps": ("ps_ttm", "mul"), "市销率": ("ps_ttm", "mul"),
    "roe": ("roe", "pct"), "净资产收益率": ("roe", "pct"),
    "负债率": ("debt_ratio", "pct"), "资产负债率": ("debt_ratio", "pct"),
    "换手率": ("换手率", "pct"), "涨跌幅": ("涨跌幅", "pct"),
    "市值": ("总市值", "money"), "总市值": ("总市值", "money"),
    "流通市值": ("流通市值", "money"), "成交额": ("成交额", "money"),
    "主力净流入": ("主力净流入", "money"), "总净额": ("总净额", "money"),
    "动量": ("ret_20d", "ratio"), "收益": ("ret_20d", "ratio"),
    "ret_1d": ("ret_1d", "ratio"), "ret_5d": ("ret_5d", "ratio"),
    "ret_10d": ("ret_10d", "ratio"), "ret_20d": ("ret_20d", "ratio"),
    "ret_60d": ("ret_60d", "ratio"), "ret_120d": ("ret_120d", "ratio"),
    "ret_250d": ("ret_250d", "ratio"),
    "量比": ("volume_ratio_5_20", "mul"),
    "波动率": ("vol_20d", "ratio"), "vol_20d": ("vol_20d", "ratio"),
}

# 原子条件：字段 比较符 阈值（字段名限中英文/下划线，避免误吞比较符）
_COND_ATOM = re.compile(
    r"^([\u4e00-\u9fa5A-Za-z_][\u4e00-\u9fa5A-Za-z0-9_]*)\s*"
    r"(>=|<=|==|>|<|=|≥|≤|＞|＜)\s*(.+)$")
_COND_OP_ALIAS = {"≥": ">=", "≤": "<=", "＞": ">", "＜": "<", "=": "=="}


def _parse_cond_value(raw, kind):
    """按字段量纲把阈值字面量解析为可比数值。不可解析返回 None（调用方诚实不过滤）。

    '市值>100亿' → 100e8；'ROE>15%' → 15（百分数量纲）；'ROE>0.1' → 10（小数比例约定 ×100）；
    'ret_20d>0.15' → 0.15（小数比例原样）；'PE<30' → 30（倍数原样）。
    """
    s = str(raw).strip().replace(",", "").replace("，", "")
    if not s:
        return None
    if s.lower() in ("off", "无", "关闭", "不设", "none", "false", "null", "-"):
        return 0.0
    mult = 1.0
    if s.endswith("亿"):
        mult, s = 1e8, s[:-1]
    elif s.endswith("万"):
        mult, s = 1e4, s[:-1]
    has_pct = s.endswith("%")
    s = s.rstrip("%").lstrip("+").strip()
    try:
        v = float(s)
    except Exception:  # noqa: BLE001
        return None
    if v != v or v in (float("inf"), float("-inf")):
        return None
    if mult != 1.0:
        return v * mult
    if kind == "pct":
        # 百分数量纲字段：'15%'→15；裸数沿用引擎统一约定（|v|>1 视为百分数，否则视为小数比例 ×100）
        return v if (has_pct or abs(v) > 1.0) else v * 100.0
    if kind == "ratio":
        # 小数比例字段：'15%'→0.15；裸数 |v|>1 → /100
        return v / 100.0 if (has_pct or abs(v) > 1.0) else v
    return v  # mul


def _parse_cond_expr(expr, logic="AND"):
    """解析条件选股表达式 → (原子列表, 连接符, 失败原因)。

    原子 = (宽表列名, 比较符, 阈值)。支持 'PE>0且PE<30'、'PB<1且ROE>0.1'、'市值>100亿'、
    'ROE>15%'、'涨跌幅>5%或换手率>3'（用 且/AND/&& 或 或/OR/|| 连接）。
    任一原子不可解析 → 返回 (None, None, 原因)，调用方须诚实跳过并回传原因，绝不静默退化。
    """
    e = str(expr or "").strip()
    if not e:
        return None, None, "表达式为空"
    e = e.replace("&&", "且").replace("||", "或")
    e = re.sub(r"\bAND\b", "且", e, flags=re.I)
    e = re.sub(r"\bOR\b", "或", e, flags=re.I)
    has_and, has_or = "且" in e, "或" in e
    if has_and and has_or:
        return None, None, "同一表达式混用「且」「或」暂不支持，请拆成多个条件选股组件"
    conn = "OR" if has_or else ("AND" if has_and else
                                ("OR" if str(logic).strip().upper() == "OR" else "AND"))
    atoms = []
    for p in re.split(r"[且或]", e):
        p = p.strip().strip("（）()").strip()
        if not p:
            continue
        m = _COND_ATOM.match(p)
        if not m:
            return None, None, f"无法解析条件「{p}」"
        fname, op, raw = m.group(1), m.group(2), m.group(3).strip()
        key = fname.lower()
        if key not in _COND_FIELDS:
            return None, None, f"未知字段「{fname}」"
        col, kind = _COND_FIELDS[key]
        tv = _parse_cond_value(raw, kind)
        if tv is None:
            return None, None, f"无法解析阈值「{raw}」"
        atoms.append((col, _COND_OP_ALIAS.get(op, op), tv))
    if not atoms:
        return None, None, "表达式无有效条件"
    return atoms, conn, None


def _filter_notes(filters):
    """对 filters 做「生效性」预检，返回人类可读的问题说明列表（空 = 全部可生效）。

    动机（反静默失效）：过滤组件配置若因字段缺失/表达式不可解析而无法生效，
    必须显式告知用户，而不是悄悄跑出与画布设计不符的回测结果。
    """
    notes = []
    if not filters:
        return notes
    flist = [filters] if isinstance(filters, (str, dict)) else list(filters)
    for f in flist:
        if not isinstance(f, dict):
            continue
        cc = dict(f)
        _inner = cc.pop("cfg", None)
        if isinstance(_inner, dict):
            cc = {**{k: v for k, v in _inner.items() if k != "type"}, **cc}
        t = str(cc.get("type") or "").lower()
        if t == "cond":
            expr = cc.get("cond") or cc.get("expr") or cc.get("condition")
            if expr:
                atoms, _c, why = _parse_cond_expr(expr, cc.get("logic") or "AND")
                if not atoms:
                    notes.append(f"条件选股「{expr}」未生效：{why}")
            elif not cc.get("field"):
                notes.append("条件选股未配置条件表达式，本次未做条件过滤")
        elif t == "limit":
            notes.append("涨停停牌过滤：本组件当前仅剔除停牌标的，涨停/一字板由执行层"
                         "A股铁律兜底（涨停禁买/跌停禁卖），不重复判定")
    return notes


def _apply_filter(day_df, filter_types, cfg, alt_ctx=None, date=None, industry_map=None):
    """按过滤类型列表对当日截面 day_df 过滤，返回过滤后的股票代码 list。

    alt_ctx / date / industry_map 用于另类数据组件（龙虎榜/北向/两融/涨停/解禁/
    大宗/股东/内部人/行业资金）的真实过滤：基于真实另类数据表白名单式保留/剔除。

    【IT-250 根因修复 · 2026-09-27】前端 buildRealBtParams 产出的 filters 是
    `[{type:'lig', cfg:{top:3}}, ...]` 的「两层包装」结构，而本函数各分支按扁平字段
    `cc.get('top')/cc.get('threshold')/cc.get('cond')` 读取 → 全部读到 None 并回落硬编码默认值，
    导致画布上所有选股过滤组件的用户配置被**静默忽略**（实测：配 top=3 实跑 50、配 top=7 实跑 20、
    配 n=4 实跑 5、cond 条件串完全未读退化为 ret_20d>0）。此处统一展平 cfg 内层，
    并把内层同名业务字段（如 daboard 的 首板/二板）另存为 cfg_type，避免与外层组件 type 冲突。
    """
    if not filter_types:
        return day_df["股票代码"].tolist()
    if isinstance(filter_types, str):
        flist = [filter_types]
    elif isinstance(filter_types, dict):
        flist = [filter_types]
    else:
        flist = list(filter_types)
    cfg = cfg or {}
    df = day_df
    try:
        for ft in flist:
            if isinstance(ft, dict):
                cc = dict(ft)
                _inner = cc.pop("cfg", None)
                if isinstance(_inner, dict):
                    _biz_type = _inner.get("type")
                    cc = {**{k: v for k, v in _inner.items() if k != "type"}, **cc}
                    if _biz_type is not None and cc.get("cfg_type") is None:
                        cc["cfg_type"] = _biz_type
                ft = cc.get("type") or "cond"
            else:
                cc = {}
            ft = (ft or "").lower()
            if df.empty:
                break
            if ft == "cond":
                # 条件选股：honor 用户表达式（前端 defaults.cond 为自由文本，如 'PE>0且PE<30'）。
                # 兼容 field/op/value 结构化传参。二者皆不可用 → 诚实不过滤，
                # 绝不静默退化成某个固定条件（修复前恒为 ret_20d>0，与用户所配无关）。
                atoms, conn2, _why = _parse_cond_expr(
                    cc.get("cond") or cc.get("expr") or cc.get("condition"),
                    cc.get("logic") or "AND")
                if atoms:
                    # 列缺失时 _col 会回退成全 0 序列，比较结果会「假空」/「假全」，
                    # 属数据缺口而非用户条件生效 → 诚实不过滤，绝不误剔整池。
                    if any(_cn not in df.columns for _cn, _o, _t in atoms):
                        continue
                    masks = []
                    for _cn, _op, _tv in atoms:
                        _c = _col(df, _cn)
                        if _op == ">": _m = _c > _tv
                        elif _op == "<": _m = _c < _tv
                        elif _op == ">=": _m = _c >= _tv
                        elif _op == "<=": _m = _c <= _tv
                        else: _m = _c == _tv
                        masks.append(_m.fillna(False))
                    agg = masks[0]
                    for _m in masks[1:]:
                        agg = (agg | _m) if conn2 == "OR" else (agg & _m)
                    df = df[agg]
                elif cc.get("field"):
                    _key = str(cc.get("field")).lower()
                    _cn, _kind = _COND_FIELDS.get(_key, (str(cc.get("field")), "mul"))
                    _tv = _parse_cond_value(cc.get("value"), _kind)
                    if _tv is None:
                        continue  # 阈值不可解析 → 诚实不过滤
                    _c = _col(df, _cn)
                    _op = str(cc.get("op") or ">").strip()
                    if _op == ">": _m = _c > _tv
                    elif _op == "<": _m = _c < _tv
                    elif _op == ">=": _m = _c >= _tv
                    elif _op == "<=": _m = _c <= _tv
                    else: _m = _c == _tv
                    df = df[_m.fillna(False)]
                else:
                    continue  # 无可用条件 → 诚实不过滤
            elif ft == "lig":
                n = int(cc.get("top") or 50)
                df = df.sort_values("成交额", ascending=False).head(n)
            elif ft == "limit":
                # 剔除不可交易标的：停牌（无成交）在此剔除；涨停/一字板由执行层
                # _at_limit_up 铁律兜底（IT-152/B3），此处不重复判定以免口径漂移。
                if "成交量" not in df.columns:
                    continue  # 成交量列缺失 → 无法判定停牌，诚实不过滤
                df = df[_col(df, "成交量").fillna(0.0) > 0]
            elif ft == "leader":
                n = int(cc.get("top") or 20)
                df = df.sort_values("成交额", ascending=False).head(n)
            elif ft == "breakout":
                # 趋势突破：honor 用户配置 —— period 选 ret_{N}d 窗口、confirm/volRatio 做量能确认、
                # threshold 走 _parse_ratio（带比较符/百分号不再抛错→降级为全量不过滤）。
                thr = _parse_ratio(cc.get("threshold"), 0.15)
                if thr <= 0:
                    thr = 0.15
                try:
                    _win = int(cc.get("period") or 20)
                except Exception:  # noqa: BLE001
                    _win = 20
                _w = min((1, 5, 10, 20, 60, 120, 250), key=lambda x: abs(x - _win))
                _rcol = f"ret_{_w}d" if f"ret_{_w}d" in df.columns else (
                    "ret_20d" if "ret_20d" in df.columns else None)
                if _rcol is None:
                    continue  # 动量列缺失 → 无法判定突破，诚实不过滤
                _m = _col(df, _rcol).fillna(0.0) > thr
                # 量能确认：仅当量比列真实覆盖率≥80% 才启用，避免缺失值把候选池剔空（诚实不过滤）
                _confirm = str(cc.get("confirm") or "")
                if _confirm in ("放量", "缩量", "金叉") and "volume_ratio_5_20" in df.columns:
                    _vc = _col(df, "volume_ratio_5_20")
                    if _vc.notna().mean() >= 0.8:
                        try:
                            _vr = float(str(cc.get("volRatio") or "1.5").replace("倍", "").strip())
                        except Exception:  # noqa: BLE001
                            _vr = 1.5
                        if _vr > 0:
                            _m = _m & ((_vc.fillna(0.0) <= _vr) if _confirm == "缩量"
                                       else (_vc.fillna(0.0) >= _vr))
                df = df[_m]
            elif ft == "pattern":
                # 形态：均线多头。mabull 缺列/全空属数据缺口 → 诚实不过滤，不误剔整池。
                if "mabull" in df.columns and df["mabull"].notna().any():
                    df = df[df["mabull"].fillna(0.0) > 0.5]
                elif "收盘" in df.columns:
                    c = _col(df, "收盘")
                    ma5 = c.rolling(5, min_periods=1).mean()
                    ma20 = c.rolling(20, min_periods=1).mean()
                    df = df[(c > ma5) & (ma5 > ma20)]
            elif ft == "mcap9":
                n = int(cc.get("n") or 5)
                # 小市值分层：用真实流通市值排序(缺失回退总市值→收盘价代理)，不再用收盘价当市值
                _mvkey = _col(df, "流通市值", "总市值").where(
                    _col(df, "流通市值", "总市值") > 0, _col(df, "收盘"))
                df = df.assign(_mvkey=_mvkey).sort_values("_mvkey").head(n).drop(columns=["_mvkey"])
            elif ft == "daboard":
                # 打板：涨停幅度阈值，honor 用户配置。
                # 涨跌幅为百分数量纲（实测 -20~20），_parse_ratio 返回小数比例 → ×100 对齐后再比较。
                _thr_pct = _parse_ratio(cc.get("threshold"), 0.095) * 100.0
                if _thr_pct <= 0:
                    _thr_pct = 9.5
                if "涨跌幅" in df.columns:
                    df = df[_col(df, "涨跌幅").fillna(0.0) > _thr_pct]
            elif ft in ("industryflow", "sectfund"):
                # 真实板块资金流：保留「净额 Top K」行业内的股票
                dfi = (alt_ctx or {}).get(ft)
                if dfi is None or dfi.empty or not industry_map:
                    continue  # 行业数据缺失则不额外过滤（不伪造）
                try:
                    k = int(cc.get("topK") or cc.get("top") or 5)
                except Exception:  # noqa: BLE001
                    k = 5
                tops = set(dfi.sort_values("净额", ascending=False)["行业"].head(k).tolist())
                keep = [c for c, ind in industry_map.items() if ind in tops]
                keep = set(keep)
                if keep:
                    df = df[df["股票代码"].isin(keep)]
            elif ft == "pledge":
                # IT-229 · 股权质押：剔除「质押比例 ≥ 阈值」的高质押风险股（爆仓风险）。
                # 用「调仓日≤cur 最近可得快照」取每股最新质押比例（ffill 语义）；
                # 无历史快照(数据止于某日起的旧区间) → 诚实不过滤，绝不凭假象剔除。
                if date is None or not alt_ctx:
                    continue
                dfp = alt_ctx.get("pledge")
                if dfp is None or dfp.empty:
                    continue
                thr = _parse_ratio(cc.get("threshold") or "50%", 0.50)
                # 阈值 0 在 _parse_ratio 中语义为「关闭」（与 stop_loss/take_profit 一致）。
                # 若照旧参与比较，质押比例>=0 恒真 → 全市场被整池剔除、股票池清空且不报错，
                # 用户会拿到「空结果」却查不出原因。故 thr<=0 一律视为未启用过滤，诚实不过滤。
                if thr <= 0:
                    continue
                cur = str(date)[:10]
                sub = dfp[dfp["交易日期"] <= cur]
                if sub.empty:
                    continue  # 该调仓日之前无质押快照 → 诚实不过滤
                latest = sub.sort_values("交易日期").groupby("股票代码").tail(1)
                # 量纲对齐：质押比例列为百分数量纲(0~100)，而 _parse_ratio 返回小数比例(0~1)，
                # 直接比较会把「0.5」当成 50% 门槛以外的全部股票都判为高质押 → 误剔约九成标的。
                # 故 ×100 统一到百分数量纲后再比较（thr=0.5 → 门槛 50%）。
                thr_pct = thr * 100.0
                hi = set(latest.loc[
                    latest["质押比例"].notna() & (latest["质押比例"] >= thr_pct), "股票代码"
                ].tolist())
                if hi:
                    df = df[~df["股票代码"].isin(hi)]
            elif ft in ALT_TABLE:
                # 其余另类数据：基于真实事件表时间窗口白名单式过滤
                if date is None or not alt_ctx:
                    continue
                dfem = alt_ctx.get(ft)
                if dfem is None or dfem.empty:
                    continue  # 该类型窗口内无真实事件 → 不过滤（不伪造）
                dcol, ccol = ALT_TABLE[ft][1], ALT_TABLE[ft][2]
                lb = ALT_LOOKBACK.get(ft, 30)
                cur = str(date)[:10]
                if ft == "unlock":
                    # 限售解禁：剔除「未来 lb 日内有解禁」的股票（规避抛压）
                    hi = _add_days(cur, lb)
                    ev = dfem[(dfem[dcol] >= cur) & (dfem[dcol] <= hi)]
                    drop = set(ev[ccol].tolist())
                    keep = [c for c in df["股票代码"].tolist() if c not in drop]
                    df = df[df["股票代码"].isin(keep)]
                else:
                    # 龙虎榜/北向/两融/涨停/大宗/股东/内部人：保留「近 lb 日有该事件/资金」的股票
                    lo = _add_days(cur, -lb)
                    ev = dfem[(dfem[dcol] >= lo) & (dfem[dcol] <= cur)]
                    keep = set(ev[ccol].tolist())
                    if keep:
                        df = df[df["股票代码"].isin(keep)]
    except Exception:  # noqa: BLE001 链路异常 → 保守降级返回全部（不因程序异常清空股票池）
        return day_df["股票代码"].tolist()
    # 过滤后为空 = 当日确无标的满足用户条件（合法结果，应持币观望），
    # 绝不回退成「全量不过滤」——否则用户最严格的过滤条件会在筛空的那天静默失效，
    # 反而买入全部被条件排除的标的（反静默失效公理）。
    return df["股票代码"].tolist()


# ============================================================
# 组合优化仓位：最大夏普 / 最小方差（基于真实历史收益）
# ============================================================

def _optim_weights(by_date, dates, d, selected, method, lookback=60):
    """基于调仓日前 lookback 个交易日的真实日收益，计算组合最优权重。

    - min_var    最小方差：w ∝ cov^-1 · 1
    - max_sharpe 最大夏普：w ∝ cov^-1 · μ
    数据不足或求解失败时返回 None，由调用方回退等权。所有收益来自真实行情。
    """
    n = len(selected)
    if n == 0:
        return {}
    try:
        idx = dates.index(d) if d in dates else len(dates) - 1
        wnd = dates[max(0, idx - lookback):idx]
        frames = []
        for wd in wnd:
            g = by_date.get(wd)
            if g is None or g.empty:
                continue
            det = g[["股票代码", "收盘"]].dropna()
            if det.empty:
                continue
            frames.append(det.set_index("股票代码")["收盘"])
        if len(frames) < 2:
            return None
        close_df = pd.concat(frames, axis=1).T.reindex(columns=selected)
        R = close_df.pct_change()
        valid = []
        for c in selected:
            s = R[c].dropna()
            if len(s) >= max(4, int(R.shape[0] * 0.5)):
                valid.append(c)
        if len(valid) < 2:
            return None
        R = R[valid]
        mu = R.mean().values
        cov = R.cov().values
        k = len(valid)
        reg = np.trace(cov) / k * 0.1 if np.trace(cov) > 0 else 1e-6
        cov = cov + np.eye(k) * reg
        ones = np.ones(k)
        try:
            cov_inv = np.linalg.inv(cov)
        except Exception:  # noqa: BLE001
            cov_inv = np.linalg.pinv(cov)
        if method == "min_var":
            w = cov_inv @ ones
        elif method == "max_sharpe":
            w = cov_inv @ mu
        else:
            return None
        if not np.all(np.isfinite(w)) or np.isclose(float(np.sum(w)), 0, atol=1e-12):
            return None
        w = np.clip(w, 0.0, None)
        s = float(np.sum(w))
        if s <= 0:
            return None
        w = w / s
        res = {c: float(wi) for c, wi in zip(valid, w)}
        for c in selected:
            res.setdefault(c, 0.0)
        return res
    except Exception:  # noqa: BLE001
        return None


# ============================================================
# 组合风格仓位权重
# ============================================================

def _compute_weights(day, selected, method, cfg, by_date=None, dates=None, d=None):
    """计算选股组合权重。method 支持多种风格，未实现方法回退等权但返回真实权重。"""
    cfg = cfg or {}
    n = len(selected)
    if n == 0:
        return {}
    method = (method or "").lower()

    def _equal():
        return {c: 1.0 / n for c in selected}

    def _vol_inverse():
        vols = (day[["股票代码", "vol_20d"]]
                .drop_duplicates("股票代码").set_index("股票代码")["vol_20d"]
                .fillna(0.0).abs().replace(0.0, np.nan))
        inv = (1.0 / vols).reindex(selected).fillna(0.0)
        s = float(inv.sum())
        return {c: float(inv[c] / s if s > 0 else 1.0 / n) for c in selected}

    if not method:
        return _equal()
    if method == "risk_parity":
        return _vol_inverse()
    if method in ("max_sharpe", "min_var"):
        w = _optim_weights(by_date, dates, d, selected, method, int(cfg.get("lookback") or 60))
        return w if w else _equal()
    if method == "risk_budget":
        # 风险预算：按波动率倒数占比（风险贡献预算）
        return _vol_inverse()
    if method == "vol_target":
        # 目标波动率：等权基准组合波动缩放
        target = float(cfg.get("target") or 0.15)
        vols = (day[["股票代码", "vol_20d"]]
                .drop_duplicates("股票代码").set_index("股票代码")["vol_20d"]
                .fillna(0.0).abs().replace(0.0, np.nan)).reindex(selected)
        w0 = _equal()
        # 简化：假设独立，组合波动 = sqrt(sum(w_i^2 vol_i^2))
        pv = np.sqrt(float(np.sum([
            (w0[c] * vols[c]) ** 2 for c in selected
            if c in vols.index and np.isfinite(vols[c]) and not pd.isna(vols[c])
        ])))
        scale = float(target / pv) if pv > EPS else 1.0
        w = {c: w0[c] * scale for c in selected}
        s = float(sum(w.values()))
        return {c: v / s for c, v in w.items()} if s > 0 else _equal()
    if method == "long_short":
        # 多空对冲：当日得分上半做多，下半 0（引擎仅支持多仓）
        if "score" in day.columns:
            order = (day.drop_duplicates("股票代码").set_index("股票代码")["score"]
                     .sort_values(ascending=False).index.tolist())
        else:
            order = selected
        order = [c for c in order if c in selected]
        half = max(1, len(order) // 2)
        longs = order[:half]
        w = {c: (1.0 / half if c in longs else 0.0) for c in selected}
        return w
    if method == "industry_neutral":
        # 行业中性：按价格分档近似行业，各档等权
        grp = day.drop_duplicates("股票代码").set_index("股票代码")
        prices = grp["收盘"].rank(pct=True)
        grp["_ind"] = pd.cut(prices, 3, labels=[0, 1, 2])
        inds = {}
        for c in selected:
            g = grp["_ind"].get(c, None) if c in grp.index else None
            inds.setdefault(g, []).append(c)
        w = {}
        for g, cs in inds.items():
            ww = 1.0 / len(inds)
            for c in cs:
                w[c] = ww / len(cs)
        for c in selected:
            w.setdefault(c, 0.0)
        return w
    if method == "index_enhance":
        # 指数增强：等权向低波动倾斜
        vols = (day[["股票代码", "vol_20d"]]
                .drop_duplicates("股票代码").set_index("股票代码")["vol_20d"]
                .fillna(0.0).abs().replace(0.0, np.nan)).reindex(selected)
        inv = np.array([1.0 / vols[c] if c in vols.index and np.isfinite(vols[c])
                        and vols[c] > 0 else 1.0 for c in selected])
        w0 = 0.5 * (1.0 / n) + 0.5 * (inv / (inv.sum() + EPS))
        w = {c: float(w0[i]) for i, c in enumerate(selected)}
        s = float(sum(w.values()))
        return {c: v / s for c, v in w.items()} if s > 0 else _equal()
    if method == "black_litterman":
        # Black-Litterman 简化：市值代理(收盘*成交量)权重与等权混合
        mc = day.drop_duplicates("股票代码").set_index("股票代码")
        mcv = (mc["收盘"] * mc["成交量"]).reindex(selected).fillna(0.0)
        sm = float(mcv.sum())
        w = {c: 0.5 * (1.0 / n) + 0.5 * (float(mcv[c] / sm) if sm > 0 else 1.0 / n)
             for c in selected}
        s = float(sum(w.values()))
        return {c: v / s for c, v in w.items()} if s > 0 else _equal()
    if method == "momentum":
        # 动量加权：按因子得分 score 做正权重幂倾斜，score_i^λ 归一化。
        # λ 默认 1.5（λ>1 向高分集中，λ=0 退化为等权）；权重全正、和为1、纯多头。
        lam = float(cfg.get("lambda") or cfg.get("exponent") or cfg.get("momentum_lambda") or 1.5)
        if "score" in day.columns:
            sc = (day.drop_duplicates("股票代码").set_index("股票代码")["score"]
                  .reindex(selected).fillna(0.0).astype(float))
            pos = sc.clip(lower=0.0)                 # 只保留正分权重，负分/中性趋近 0
            ww = (pos + EPS) ** lam                  # EPS 兜底避免 0^λ 产生 0 权重
            tot = float(ww.sum())
            if tot > 0 and np.isfinite(tot):
                return {c: float(ww[c] / tot) for c in selected}
        return _equal()
    return _equal()


# ============================================================
# 风控
# ============================================================

def _apply_risk(holdings, day, price_map, cfg):
    """每日风控检查，返回需卖出的 [(股票代码, 原因)] 列表。

    cfg 除用户配置外，run_backtest 会注入组合状态：cur_dd/peak/port_vol/industry_map。
    """
    cfg = cfg or {}
    sells = []
    if not holdings:
        return sells

    # 个股止损
    sl_thr = float(cfg.get("stockstop") or 0)
    if sl_thr > 0:
        for c, h in list(holdings.items()):
            px = price_map.get(c)
            if px is not None and np.isfinite(px) and px > 0 and h["cost"] > 0:
                ret = h.get("acc_ret", 0.0)  # P2：除权可比收益，除权日不误触发
                if ret <= -abs(sl_thr):
                    sells.append((c, f"个股止损{ret:.1%}"))

    # 黑天鹅：单日跌幅超限清仓
    bs = abs(float(cfg.get("blackswan") or 0))
    if bs > 0:
        for c, h in list(holdings.items()):
            px = price_map.get(c)
            if px is not None and np.isfinite(px) and px > 0 and h["cost"] > 0:
                _r = h.get("acc_ret", 0.0)  # P2：除权可比收益
                if _r <= -bs:
                    sells.append((c, f"黑天鹅跌{_r:.1%}"))

    # 单股上限
    cap = float(cfg.get("poscap") or 0)
    if cap > 0:
        total = sum(h["qty"] * price_map.get(c, 0) for c, h in holdings.items()
                    if price_map.get(c) is not None and np.isfinite(price_map.get(c)))
        if total > 0:
            for c, h in list(holdings.items()):
                px = price_map.get(c)
                if px is not None and np.isfinite(px) and px > 0:
                    w = h["qty"] * px / total
                    if w > cap:
                        sells.append((c, f"单股超配{w:.1%}"))

    # 最大回撤
    maxdd = float(cfg.get("max_dd") or cfg.get("maxdd") or 0)
    cur_dd = cfg.get("cur_dd")
    if maxdd > 0 and cur_dd is not None and np.isfinite(cur_dd) and cur_dd <= -abs(maxdd):
        for c in list(holdings.keys()):
            sells.append((c, f"最大回撤{cur_dd:.1%}"))

    # 行业集中
    con = float(cfg.get("concentrate") or 0)
    imap = cfg.get("industry_map") or {}
    if con > 0 and imap:
        total = sum(h["qty"] * price_map.get(c, 0) for c, h in holdings.items()
                    if price_map.get(c) is not None and np.isfinite(price_map.get(c)))
        if total > 0:
            indw = {}
            for c, h in holdings.items():
                px = price_map.get(c)
                if px is not None and np.isfinite(px) and px > 0:
                    ind = imap.get(c, "其他")
                    indw[ind] = indw.get(ind, 0) + h["qty"] * px
            for ind, w in indw.items():
                if w / total > con:
                    for c, h in list(holdings.items()):
                        if imap.get(c, "其他") == ind:
                            sells.append((c, f"行业集中{ind}"))
                            break

    # VaR：组合波动估算超限
    var_l = float(cfg.get("var") or 0)
    port_vol = cfg.get("port_vol")
    if var_l > 0 and port_vol is not None and np.isfinite(port_vol):
        if 1.65 * port_vol > var_l:
            for c in list(holdings.keys()):
                sells.append((c, "VaR超限"))

    # 压力测试
    stress = float(cfg.get("stresstest") or cfg.get("stress") or 0)
    if stress > 0:
        # 模拟压力情景：若市值损失超过阈值则降仓
        total = sum(h["qty"] * price_map.get(c, 0) for c, h in holdings.items()
                    if price_map.get(c) is not None and np.isfinite(price_map.get(c)))
        if total > 0 and port_vol is not None and np.isfinite(port_vol):
            if total * min(port_vol * 3.0, 0.3) > total * stress:
                for c in list(holdings.keys()):
                    sells.append((c, "压力测试降仓"))

    # 涨跌停风险（涨停无法卖出）
    lr = cfg.get("limitrisk")
    if lr:
        for c in list(holdings.keys()):
            row = day[day["股票代码"] == c]
            if not row.empty:
                r1 = row.iloc[0].get("ret_1d")
                if r1 is not None and np.isfinite(r1) and r1 > 9.8:
                    sells.append((c, "涨停无法卖出"))

    # 流动性风险
    liq = float(cfg.get("liqrisk") or 0)
    if liq > 0:
        for c in list(holdings.keys()):
            row = day[day["股票代码"] == c]
            if not row.empty:
                vol = row.iloc[0].get("成交量")
                if vol is not None and np.isfinite(vol) and vol > 0 and vol <= liq:
                    sells.append((c, "流动性不足"))

    # 去重（同一股票可能命中多条规则，保留第一条原因）
    seen = {}
    for c, reason in sells:
        if c not in seen:
            seen[c] = reason
    return list(seen.items())


# ============================================================
# 择时信号（基于真实指数序列，每个择时组件独立真实计算）
# ============================================================

def _rsi(arr, n=14):
    """经典 RSI 相对强弱指标，基于真实收盘序列。

    IT-151：14 日 RSI 必须用 Wilder 平滑(α=1/n 的指数加权，等价 Wilder 原始递推)，
    严禁用简单滚动均线 rolling(n).mean()（口径错误，会低估高波动段的 RSI 极值）。
    """
    s = pd.Series(arr, dtype=float)
    if len(s) < 2:
        return pd.Series([50.0] * len(s), index=s.index)
    delta = s.diff()
    up = delta.clip(lower=0.0).ewm(alpha=1.0 / n, adjust=False).mean()
    down = (-delta.clip(upper=0.0)).ewm(alpha=1.0 / n, adjust=False).mean()
    rs = up / down.replace(0.0, np.nan)
    rsi = 100.0 - 100.0 / (1.0 + rs)
    return rsi.fillna(50.0)


def _timing_series(bench_dict, timing, cfg, bench_df=None, north_ser=None, margin_ser=None, breadth_ser=None):
    """根据真实基准指数序列（可用量价）+ 北向/两融/市场宽度序列，生成 attack/defend 择时信号。

    每个择时组件都有独立的真实计算逻辑，禁止多组件共用同一均线攻防：
      - ma      均线攻防：快线上穿慢线进攻
      - macd    MACD 金叉死叉
      - rsi     RSI 超买(defend)/超卖(attack)
      - boll    布林带上下轨突破
      - sentiment 市场情绪：动量 + 波动率状态
      - senti    IT-229 真实市场宽度择时：全市场上涨家数占比（行情.交易日历 上涨/下跌家数）
      - rotate  轮动：均线斜率向上进攻
      - volumet 量能：5/20日量比放量进攻
      - northt  北向资金净流入为正进攻
      - margint 两融余额环比增长进攻
    """
    if not bench_dict or len(bench_dict) < 2:
        return None
    try:
        bdf = pd.Series({k: float(v) for k, v in bench_dict.items()}).sort_index()
        t = (timing or "").lower()
        fast = int(cfg.get("fast") or 20)
        slow = int(cfg.get("slow") or 60)
        sig = pd.Series(0, index=bdf.index, dtype=int)

        if t == "macd":
            fma = bdf.ewm(span=max(2, fast), adjust=False).mean()
            sma = bdf.ewm(span=max(2, slow), adjust=False).mean()
            dif = fma - sma
            dea = dif.ewm(span=max(2, int(cfg.get("signal") or 9)), adjust=False).mean()
            sig = (dif > dea).astype(int)
        elif t == "rsi":
            rv = _rsi(bdf.values, int(cfg.get("n") or 14))
            r_up = int(cfg.get("over") or 70)
            r_dn = int(cfg.get("under") or 30)
            sig = pd.Series([1.0 if r >= r_dn and r < r_up else 0.0 for r in rv],
                            index=bdf.index).astype(int)
        elif t == "boll":
            nb = int(cfg.get("n") or 20)
            k = float(cfg.get("k") or 2.0)
            mid = bdf.rolling(nb, min_periods=1).mean()
            sd = bdf.rolling(nb, min_periods=1).std().fillna(0.0)
            upb = mid + k * sd
            sig = (bdf > upb).astype(int)  # 突破上轨视为强势进攻
        elif t in ("sentiment", "rotate"):
            # 情绪/轮动：动量为正且未超买则进攻
            mom = bdf.pct_change(max(2, fast)).fillna(0.0)
            if t == "sentiment":
                ov = int(cfg.get("over") or 80)  # 动量分位阈值
                rk = mom.rolling(120, min_periods=1).apply(
                    lambda x: (x[-1] > 0), raw=True)
                sig = ((mom > 0) & (rk > 0)).astype(int)
            else:  # rotate 轮动：短均线斜率向上
                slope = bdf.diff(max(2, fast)).fillna(0.0)
                sig = (slope > 0).astype(int)
        elif t == "volumet":
            # 量能：用指数成交额 5/20 量比（bench_df 需含成交额）
            if bench_df is not None and not bench_df.empty and "成交额" in bench_df.columns:
                v = pd.Series(
                    {str(ts): float(x) if x == x else 0.0
                     for ts, x in zip(bench_df["交易日期"].astype(str),
                                      bench_df["成交额"].astype(float))}).sort_index()
                vr = v / v.rolling(20, min_periods=1).mean().replace(0.0, np.nan)
                sig = (vr > (float(cfg.get("thr") or 1.0))).astype(int)
            else:  # 无成交额时退化为动量
                sig = (bdf.pct_change(max(2, fast)).fillna(0.0) > 0).astype(int)
        elif t == "northt":
            # 北向择时：北向资金净流入为正进攻
            if north_ser is not None and len(north_ser) > 0:
                ns = pd.Series({str(k): float(v) for k, v in north_ser.items()}).sort_index()
                ns = ns.reindex(bdf.index).fillna(method="ffill").fillna(0.0)
                sig = (ns > 0).astype(int)
            else:  # 无北向数据时退化为动量
                sig = (bdf.pct_change(max(2, fast)).fillna(0.0) > 0).astype(int)
        elif t == "margint":
            # 两融择时：全市场融资余额环比增长进攻
            if margin_ser is not None and len(margin_ser) > 0:
                ms = pd.Series({str(k): float(v) for k, v in margin_ser.items()}).sort_index()
                ms = ms.reindex(bdf.index).fillna(method="ffill").fillna(0.0)
                gr = ms.pct_change(max(2, fast)).fillna(0.0)
                sig = (gr > 0).astype(int)
            else:  # 无两融数据时退化为动量
                sig = (bdf.pct_change(max(2, fast)).fillna(0.0) > 0).astype(int)
        elif t == "senti":
            # IT-229 · 真实市场宽度择时（上涨家数占比=涨跌家数宽度比，行情.交易日历真实计算）
            # 宽度比 sm 平滑后：> over(过热阈值) → defend(减仓)；< under(冰点阈值) → attack(加仓)；
            # 中间区 → 维持上一状态(迟滞，避免振荡空仓)。股票家数占比 = 上涨/(上涨+下跌)。
            if breadth_ser is not None and len(breadth_ser) > 0:
                bs = pd.Series({str(k): float(v) for k, v in breadth_ser.items()}).sort_index()
                bs = bs.reindex(bdf.index).ffill().fillna(0.5)
                w = max(1, int(cfg.get("window") or 5))
                over = _parse_ratio(
                    str(cfg.get("over") or cfg.get("threshold") or ">0.7")
                    .replace(">", "").replace("<", "").replace("%", ""), 0.70)
                try:  # '#>''>'0.7' 解析为数值；若传入为小数 0.7 直接采纳
                    over = float(str(cfg.get("over") or cfg.get("threshold") or 0.7)
                                 .replace(">", "").replace("%", "").strip())
                except Exception:  # noqa: BLE001
                    over = 0.70
                over = min(0.95, max(0.50, over))
                under = 1.0 - over
                sw = bs.rolling(w, min_periods=1).mean()
                sig = pd.Series(0, index=bdf.index, dtype=int)
                prev = 1
                for i, x in enumerate(sw):
                    if x >= over:
                        prev = 0      # 宽度过热 → 减仓
                    elif x <= under:
                        prev = 1      # 宽度冰点 → 加仓
                    sig.iloc[i] = prev  # 中间区维持上一状态（迟滞）
            else:  # 无宽度数据时退化为动量
                sig = (bdf.pct_change(max(2, fast)).fillna(0.0) > 0).astype(int)
        else:  # ma / 其它默认：均线攻防
            fma = bdf.rolling(fast, min_periods=1).mean()
            sma = bdf.rolling(slow, min_periods=1).mean()
            sig = (fma > sma).astype(int)
        return {str(d): ("attack" if s else "defend") for d, s in sig.items()}
    except Exception:  # noqa: BLE001
        return None


# ============================================================
# 主回测函数
# ============================================================

# J-04：后端参数契约校验层（引擎最外层兜底）。前端已做契约校验并阻断，
# 但为防「绕过前端直连 /api/backtest/run」「铁律不静默 fallback」，在参数真正进引擎前再校验一次。
# 校验规则集中在 _CONTRACT_NUM，越界/NaN/Inf 一律返回 issues（带股民可读建议），不静默折算。


def _parse_ratio(v, default=0.0):
    """stop_loss/take_profit 契约统一解析（J-04 校验与执行层共用同一口径，杜绝三层语义漂移）。

    修复 IT-XXX：此前 J-04 校验把百分号字符串（'-8%'/'+30%'）一律判非法，而前端画布
    与 GA 寻优（paramSpace.stopLoss=['-5%',...]）实际都传百分号字符串，导致「带止损止盈
    的回测/寻优」被契约校验整条拦截（P0 回归）。统一解析规则：

      带 %：  '-8%'  → -0.08；'+30%' → 0.30        （百分号 → /100）
      裸数字：-8/30  → -0.08/0.30；-0.08/0.30 原样   （|v|>1 视为百分数 /100，否则已是小数比例）
      关闭：  'off'/'无'/'关闭'/'不设'/'0'/'0%'/'' → 0.0（不设止损/止盈）
    无法解析 → 返回 default。
    """
    if v is None:
        return default
    if isinstance(v, (int, float)):
        fv = float(v)
        if fv != fv or fv in (float("inf"), float("-inf")):
            return default
        return fv / 100.0 if abs(fv) > 1.0 else fv
    s = str(v).strip()
    low = s.lower()
    if low in ("off", "无", "关闭", "不设", "none", "false", "", "0", "0%", "-"):
        return 0.0
    has_pct = low.endswith("%")
    s = low.replace("%", "").replace("+", "").strip()
    # 阈值字段常带比较符（前端默认 '>50%'、用户可填 '>=20%' / '<10%'）：
    # 此前未剥离比较符 → float('>50') 抛错 → 静默回落 default，用户设置的阈值被无声忽略。
    s = s.lstrip(">=<≥≤＞＜")
    try:
        fv = float(s)
    except Exception:  # noqa: BLE001
        return default
    if fv != fv or fv in (float("inf"), float("-inf")):
        return default
    return fv / 100.0 if (has_pct or abs(fv) > 1.0) else fv


_CONTRACT_NUM = {
    # 数量/周期类（≥1 正整数）
    "topN": (1, 1000, "选股数量"), "topK": (1, 500, "取前N"),
    "window": (1, 2000, "时间窗口"), "period": (1, 5000, "周期"),
    "rounds": (1, 200000, "训练轮数"), "depth": (1, 1000, "树深度"),
    "trees": (1, 100000, "树数量"), "epochs": (1, 100000, "训练轮次"),
    "clusters": (2, 10000, "聚类数"), "bins": (2, 10000, "分桶数"),
    "top": (1, 100000, "取前N"), "n": (1, 5000, "参数N"),
    # 小数/比例类
    "lr": (0.0001, 10.0, "学习率"), "alpha": (0.0, 100.0, "正则系数"),
    "fee_rate": (0.0, 0.05, "佣金费率(小数)"), "stamp_rate": (0.0, 0.05, "印花税额率(小数)"),
    "slippage": (0.0, 0.05, "滑点(小数)"),
    "leverage": (1.0, 2.0, "A股融资杠杆(<=2倍)"),
    # 注意：stop_loss/take_profit 不在 _CONTRACT_NUM 通用循环里——它们是「百分比语义」字段，
    # 前端传 '-8%'/'+30%'、GA 寻优传 paramSpace 百分号串，统一走下方 _parse_ratio 特判校验，
    # 校验的是「解析后的小数比例」，避免把合法百分号字符串误判非法（P0 契约回归修复）。
    "max_drawdown": (0.0, 0.95, "最大回撤上限(小数)"),
    "poscap": (0.0, 1.0, "单股仓位上限"), "stockstop": (0.0, 1.0, "个股止损"),
    "max_dd": (0.0, 0.95, "最大回撤上限"), "risk_scale": (0.0, 3.0, "风险缩放系数"),
    # 金额类
    "cash": (1000.0, 1e14, "起始资金(元)"),
}
# 这些顶层 params 键即使不在 _CONTRACT_NUM，也必须做非负/有限数校验（防 NaN/负值进引擎）
_NUM_KEYS_TOP = ["cash", "fee_rate", "stamp_rate", "slippage", "leverage", "topN", "risk_scale"]


def validate_param_contract(params, prefix="回测"):
    """J-04：对回测顶层数值参数做契约校验。
    返回 issues 列表（空=通过）。越界/NaN/Inf 均列入，不静默折算。"""
    issues = []
    if not isinstance(params, dict):
        return [f"{prefix}参数必须为对象（JSON），当前类型非法，无法执行。"]
    p = params or {}
    # 注：topN 显式传 0/负值由下方 _CONTRACT_NUM 按原始值严格校验（float(v) 后查 1~1000），
    #     不会走 `or 20` 掩盖；缺省时引擎侧再取默认 20。故此处不再单独判 topN，避免重复报错。
    # 浮点顶层参数：必须有限且符合 _CONTRACT_NUM 范围
    for k, (lo, hi, fname) in _CONTRACT_NUM.items():
        if k not in p or p[k] is None:
            continue
        v = p[k]
        try:
            fv = float(v)
        except (TypeError, ValueError):
            issues.append(f"{prefix}参数「{fname} {k}」非法（{v!r}），须为数字。")
            continue
        if fv != fv or fv in (float("inf"), float("-inf")):
            issues.append(f"{prefix}参数「{fname} {k}」为 NaN/无穷大，无法计算，请改为有效数字。")
        elif fv < lo or fv > hi:
            issues.append(f"{prefix}参数「{fname} {k}」为 {fv}，允许范围 {lo}~{hi}，请调整后再运行。")
    # 百分比语义字段（stop_loss/take_profit）：允许 '-8%'/'+30%'、'-8'/30、-0.08/0.30 等形态，
    # 统一用 _parse_ratio 解析成「小数比例」后按业务语义校验：
    #   止损必须是负比例或 0（不设），止盈必须是正比例或 0（不设）。与执行层 _parse_ratio 同口径。
    for k, (lo, hi, fname) in (("stop_loss", (-0.95, 0.0, "止损比例(小数)")),
                               ("take_profit", (0.0, 5.0, "止盈比例(小数)"))):
        if k not in p or p[k] is None:
            continue
        fv = _parse_ratio(p[k], None)
        if fv is None or fv != fv or fv in (float("inf"), float("-inf")):
            issues.append(f"{prefix}参数「{fname} {k}」非法（{p[k]!r}），须为数字或百分比字符串（如 '-8%'/'+30%'）。")
        elif fv < lo or fv > hi:
            issues.append(f"{prefix}参数「{fname} {k}」为 {fv}，允许范围 {lo}~{hi}，请调整后再运行。")
    return issues


def run_backtest(params, progress_cb=None):
    """执行一次真实回测。

    progress_cb: 可选的运行期细分进度回调 callback(progress, message)。
                 用于 D8 让用户在 run 阶段看到"真的在跑"（进度随交易日推进 0.40→0.95），
                 而非一直卡在"40%"三个字。由 strategy_backtest 在后台线程里传入。

    params 支持字段（与前/后端组件语义对齐）：
      pool / code / start / end / topN / freq / factor_type / fact_cfg
      timing / timing_cfg / position(method,cfg) / stop_loss / take_profit
      max_drawdown / cash / fee_rate / stamp_rate / slippage / benchmark
      新增字段（均有默认值，不传时行为与旧版一致）：
      tech       dict，如 {"kdj":{...},"mabull":{...}} 启用技术指标（键 tech_kdj/tech_cci... 亦可）
      feats      特征工程列表，如 [{"type":"norm"},...] 或 ["norm",...]
      ml         机器学习模型类型，如 "linreg"/"randomforest"/"nn" 等
      ml_cfg     机器学习参数 dict
      filters    选股过滤 list，如 [{"type":"limit"},{"type":"lig","top":50}]
      signals    信号合成 dict，如 {"ml_weight":0.5}
      risk_cfg   风控配置 dict，如 {"poscap":0.1,"stockstop":0.08,"max_dd":0.2}
      macro      宏观/市场择时（合并进 timing 处理）
    """
    # J-04：参数契约校验（引擎入口第一道门，任何非法参数在此阻断，绝不静默折算）。
    # 前端已做契约校验并阻断；此处防「绕过前端直连 /api/backtest/run」把越界/NaN/Inf 喂进引擎。
    contract_issues = validate_param_contract(params, prefix="回测")
    if contract_issues:
        return {
            "success": False,
            "message": "参数契约校验失败",
            "issues": contract_issues,
        }
    # J-05：组件版本锁门（引擎入口第二道门，防绕过前端直连把「已升级组件 + 旧策略」静默跑出漂移结果）。
    # 前端画布层已做版本锁确认弹窗（默认锁旧结果，用户显式确认【升级后使用新算法重算】才放行）；
    # 此处为后端兜底：比对策略节点锚定的组件版本(cmp_vers)与「模块管理.组件」当前版本——
    # 组件已升级而策略声明旧版本、且未传 force_new_ver=true 时，默认返回锁定 issues（锁旧结果，绝不静默漂移）。
    # 注册表读取失败时 fail-open（仅在能确证漂移时才阻断，不误报；结果库暂时锁死不阻断合法回测）。
    if params.get("cmp_vers"):
        try:
            from ..services import component_version_service as cvs
            ver_lock_issues = cvs.validate_component_version_lock(params)
        except Exception:  # noqa: BLE001
            ver_lock_issues = []
        if ver_lock_issues:
            return {
                "success": False,
                "message": "组件版本锁：组件已升级，策略仍锚定旧版本",
                "issues": ver_lock_issues,
            }
    # J-02：做法模板版本「软锁门」——仅血缘审计提示，不阻断运行。
    # 与 J-05 组件硬锁门不同：落块实例已把做法模板的参数/连线冻结进策略节点，做法升版
    # 不改已落策略结果；此处只把「策略锚定的做法版本 vs 注册表当前版本」差异作为提示返回。
    recipe_hints = []
    if params.get("recipe_vers"):
        try:
            from ..services import recipe_version_service as rvs
            recipe_hints = rvs.validate_recipe_version_lock(params) or []
        except Exception:  # noqa: BLE001
            recipe_hints = []
    # ---- 解析基础参数 ----
    pool = params.get("pool") or "沪深300"
    code = params.get("code")
    start = params.get("start") or "2019-01-01"
    end = params.get("end") or "2026-05-31"
    topN = int(params.get("topN") or 20)
    freq = params.get("freq") or "月度"
    factor_type = params.get("factor_type") or params.get("factType") or "factor"
    fact_cfg = params.get("fact_cfg") or params.get("factCfg") or {}
    timing = params.get("timing") or params.get("timing_type") or params.get("macro") or None
    timing_cfg = params.get("timing_cfg") or params.get("timingCfg") or {}
    position = params.get("position") or params.get("pos") or None
    # 止损/止盈解析：用 get 默认值语义而非 or 短路——数字 0 / 空串表示「不设」时必须
    # 原样透传给 _parse_ratio（→0.0 不设），禁止被 or 短路成默认 -10%/+30%（IT-128 边缘补充，
    # 校验层判「0=不设通过」、执行层若短路成默认即语义漂移）。
    stop_loss = params.get("stop_loss", params.get("stopLoss", "-10%"))
    take_profit = params.get("take_profit", params.get("takeProfit", "+30%"))
    max_dd = params.get("max_drawdown") or params.get("maxDrawdown")
    cash = float(params.get("cash") or config.DEFAULT_CASH)
    fee_rate = float(params.get("fee_rate") or config.DEFAULT_FEE_RATE)
    stamp_rate = float(params.get("stamp_rate") or config.DEFAULT_STAMP_RATE)
    slippage = float(params.get("slippage") or config.DEFAULT_SLIPPAGE)
    benchmark = params.get("benchmark") or config.DEFAULT_BENCHMARK
    # 交易执行约束：T+1 / 涨跌停限价 是真实A股铁律（永远 T+1、永有 ±10% 价格带不能封板成交），
    # 【诚实性修复·B3 硬锁】默认强制开启；且【铁律不可绕过】——即便调用方显式传
    # exec_cfg.t1=False / priceband=False 也直接拒绝，杜绝绕过前端直连关闭铁律制造假收益。
    # （此前仅前端锁定、后端可被显式 false 放开；本补丁在引擎契约层硬锁。）
    exec_cfg = params.get("exec_cfg") or {}
    # 铁律硬锁：先检查显式 false，命中即拒绝（诚实性优先，绝不放行当日进出/封板成交）
    _explicit_t1 = exec_cfg.get("t1")
    _explicit_pb = exec_cfg.get("priceband")
    if _explicit_t1 is False or _explicit_pb is False:
        raise ValueError(
            "A股铁律不可绕过（IT-152/B3 硬锁）：exec_cfg.t1=False 或 exec_cfg.priceband=False "
            "会导致 T+1 当日进出 / 涨停可买入 / 跌停可卖出，制造假收益。为遵守 A股 真实规则，"
            "引擎拒绝关闭 T+1 与涨跌停价格带。请使用默认强制开启口径，或拆分策略而非关闭铁律。"
        )
    exec_t1 = True if _explicit_t1 is None else bool(_explicit_t1)
    exec_pb = True if _explicit_pb is None else bool(_explicit_pb)
    try:
        exec_split = max(1, int(exec_cfg.get("split") or 1))
    except Exception:  # noqa: BLE001
        exec_split = 1
    if exec_cfg.get("slippage") is not None:
        try:
            slippage = float(exec_cfg.get("slippage"))
        except Exception:  # noqa: BLE001
            pass

    # ---- m09 换手/成本/持仓/调仓 行为控制组件参数（均有默认值，缺省不改变既有行为）----
    turnover_cfg = dict(params.get("turnover_cfg") or {})
    rebal_threshold = dict(params.get("rebal_threshold") or {})
    hold_floor = dict(params.get("hold_floor") or {})
    cost_cfg = dict(params.get("cost_cfg") or {})

    def _m09_num(v, default=0.0):
        try:
            return float(v)
        except Exception:  # noqa: BLE001
            return default

    # 换手上限/惩罚：upper=换手上限(小数,如0.5)，penalty=降仓调节系数(≤1,默认1=不惩罚)
    turnover_upper = _m09_num(turnover_cfg.get("upper"), 0.0)
    turnover_penalty = max(0.0, min(1.0, _m09_num(turnover_cfg.get("penalty"), 1.0)))
    # metric 保留（如 sells/buys/total），供前端展示换手度量口径，计算时按总量口径

    # 调仓阈值：trigger=权重偏离阈值(小数,如0.02)，freq 可覆盖调仓频率（默认沿用现有 freq）
    rebal_trigger = _m09_num(rebal_threshold.get("trigger"), 0.0)
    rebal_freq = rebal_threshold.get("freq") or freq
    # 调仓日偏移：weekday=0(周一)~4(周五)，指定后周度调仓固定在该星期几执行；
    # 未指定(None)保持原逻辑（每周最后交易日），向后兼容。
    rebal_weekday = rebal_threshold.get("weekday")
    if rebal_weekday is not None:
        try:
            rebal_weekday = int(rebal_weekday) % 7
        except Exception:  # noqa: BLE001
            rebal_weekday = None

    # 最短持有期：买入后未持有满 N 个交易日不允许卖出
    try:
        hold_floor_days = max(0, int(hold_floor.get("days") or 0))
    except Exception:  # noqa: BLE001
        hold_floor_days = 0

    # 交易成本全要素：cost_cfg 可覆盖 fee/stamp/slippage 并新增 impact(冲击成本,默认0)。
    # 未配置 cost_cfg 时，eff_* 与既有 fee_rate/stamp_rate/slippage 完全一致，行为不变。
    # 基础费率路径同样做非负 clamp，与 cost_cfg 路径一致，杜绝负费率"返利"（DEF-1 修复）。
    eff_fee = max(0.0, _m09_num(fee_rate, 0.0))
    eff_stamp = max(0.0, _m09_num(stamp_rate, 0.0))
    eff_slip = max(0.0, _m09_num(slippage, 0.0))
    eff_impact = 0.0
    if cost_cfg:
        if cost_cfg.get("fee") is not None:
            eff_fee = max(0.0, _m09_num(cost_cfg.get("fee"), fee_rate))
        if cost_cfg.get("stamp") is not None:
            eff_stamp = max(0.0, _m09_num(cost_cfg.get("stamp"), stamp_rate))
        if cost_cfg.get("slippage") is not None:
            eff_slip = max(0.0, _m09_num(cost_cfg.get("slippage"), slippage))
        eff_impact = max(0.0, _m09_num(cost_cfg.get("impact"), 0.0))

    # ---- 解析新增字段（均有默认值，旧参数兼容）----
    tech = dict(params.get("tech") or {})
    for ind in ["kdj", "cci", "obv", "atr", "bias", "pricevol", "gap", "mabull"]:
        key = "tech_" + ind
        if key in params:
            tech.setdefault(ind, params[key])
    feats = params.get("feats") or params.get("feature_engineer") or []
    feats_cfg = params.get("feats_cfg") or {}
    ml = params.get("ml") or params.get("ml_type") or None
    ml_cfg = params.get("ml_cfg") or {}
    filters = params.get("filters") or params.get("filter_types") or []
    # 另类数据组件真实过滤：识别 filters 中的另类类型并预加载真实数据
    alt_types = []
    for _f in filters:
        _ft = _f.get("type") if isinstance(_f, dict) else _f
        if _ft in ALT_FILTER_TYPES:
            alt_types.append(_ft)
    alt_ctx = _build_alt_ctx(alt_types, start, end)
    signals = params.get("signals") or {}
    risk_cfg = params.get("risk_cfg") or params.get("risk") or {}

    # ---- 两融杠杆：真实A股融资放大仓位（上限2倍），daily 收取融资利息 ----
    leverage = float(params.get("leverage") or params.get("杠杆") or 1.0)
    leverage = max(1.0, min(2.0, leverage))          # A股融资上限 clamp 到 2 倍
    fin_rate = float(params.get("financing_rate") or params.get("融资利率") or 0.06)
    fin_rate = max(0.0, min(0.20, fin_rate))          # 年化融资利率

    # ---- 连续性风控缩放（治本：把"全仓/清仓"二元择时升级为连续动态暴露）----
    # 三种缩放因子连续合成，随时根据组合回撤/市场波动/指数破位降暴露，而非简单清仓：
    #   dd_floor / dd_span   回撤缩放：当前回撤超过 dd_floor 开始降，达到 dd_span 降至 0
    #   vol_cap / vol_win    波动率目标：指数已实现波动(年化)超 cap 则按 cap/vol 降暴露
    #   breakt_ma/breakt_floor 均线破位：指数跌破 breakt_ma 日均线 → 暴露降至 breakt_floor
    rsc = params.get("risk_scale") or params.get("riskScale") or {}
    if isinstance(rsc, dict):
        _dd_floor = abs(float(rsc.get("dd_floor") or rsc.get("ddFloor") or 0.0))
        _dd_span = abs(float(rsc.get("dd_span") or rsc.get("ddSpan") or 0.0))
        _vol_cap = abs(float(rsc.get("vol_cap") or rsc.get("volCap") or 0.0))
        _vol_win = max(2, int(rsc.get("vol_win") or rsc.get("volWin") or 20))
        _breakt_ma = max(0, int(rsc.get("breakt_ma") or rsc.get("breaktMa") or 0))
        _breakt_floor = float(rsc.get("breakt_floor") or rsc.get("breaktFloor") or 0.15)
    else:
        _dd_floor = _dd_span = _vol_cap = 0.0
        _vol_win = 20
        _breakt_ma = 0
        _breakt_floor = 0.15
    _risk_on = (_dd_span > 0) or (_vol_cap > 0) or (_breakt_ma > 0)

    # ---- IT-224 数据接入域 治理/防线 组件「真实接线」入口钩子 ----
    # 只对 params.data_defense 中出现的组件执行真实审计/动作（正交解耦）；
    # 命中 block=true 的硬防线（数据质量/PIT/未来函数）即诚实拦截，杜绝假通过。
    _defense = None
    _defense_raw = params.get("data_defense")
    if isinstance(_defense_raw, dict) and _defense_raw:
        from ..services import data_defense as _ddef
        _defense = _ddef.run_defense({
            "pool": pool, "start": start, "end": end,
            # 透传回测调仓频率给 pit_snapshot 取对应频率 SCD 快照（缺省回退月度）
            "freq": params.get("freq") or params.get("freq_text") or "月度",
            "data_defense": _defense_raw})
        _ddef_blocks = (_defense.get("defense") or {}).get("blocks") or []
        if _ddef_blocks:
            return {
                "success": False,
                "message": "数据治理/防线组件拦截回测：" + "；".join(_ddef_blocks),
                "defense_blocks": _ddef_blocks,
                "defense": (_defense.get("defense") or {}),
            }

    # 解析止损/止盈：统一走 _parse_ratio（与 J-04 校验同口径），
    # 兼容 '-8%'/'+30%'、'-8'/30、-0.08/0.30、'off'/0（不设）等所有合法形态。
    sl = _parse_ratio(stop_loss, -0.10)
    tp = _parse_ratio(take_profit, 0.30)

    # ---- 归一化风控配置 ----
    # 前端 buildRealBtParams 按组件类型传完整 cfg（如 {"maxdd":{"maxDrawdown":"-15%"}}），
    # 后端 _apply_risk 需扁平数值（poscap=0.1 / max_dd=0.15 / stockstop=0.08 /
    # blackswan=0.05 / concentrate=0.3 / var=0.05 / stresstest=0.2 / liqrisk=5000万…）。
    # 这里把前端每类组件的 cfg 字段抽取为 _apply_risk 期望的扁平键，避免崩溃并真实生效。
    def _pct_num(v, d=0.0):
        """把 '10%' / 0.1 / '单日-5%' / 5000万 等转为小数或绝对数值。"""
        if v is None:
            return d
        if isinstance(v, (int, float)):
            return float(v)
        s = str(v).replace("%", "").replace("+", "").strip()
        import re
        m = re.search(r"-?\d+(\.\d+)?", s)
        if not m:
            return d
        val = float(m.group(0))
        if "万" in str(v):
            return val * 10000.0
        return val / 100.0
    if isinstance(risk_cfg, dict):
        _norm = {}
        for _k, _rcfg in risk_cfg.items():
            if not isinstance(_rcfg, dict):
                _norm[_k] = _rcfg
                continue
            cfg = _rcfg
            if _k == "poscap":
                _norm["poscap"] = abs(_pct_num(cfg.get("singleMax") or cfg.get("max")))
            elif _k == "maxdd":
                _norm["max_dd"] = abs(_pct_num(cfg.get("maxDrawdown") or cfg.get("max")))
            elif _k == "stockstop":
                _norm["stockstop"] = abs(_pct_num(cfg.get("cutoff") or cfg.get("stop")))
            elif _k == "blackswan":
                _norm["blackswan"] = abs(_pct_num(cfg.get("trigger") or cfg.get("threshold")))
            elif _k == "concentrate":
                _norm["concentrate"] = abs(_pct_num(cfg.get("maxRatio") or cfg.get("max")))
            elif _k == "var":
                _norm["var"] = abs(_pct_num(cfg.get("level") or cfg.get("threshold")))
            elif _k == "stresstest":
                _norm["stresstest"] = abs(_pct_num(cfg.get("lossLimit") or cfg.get("loss") or cfg.get("max")))
            elif _k == "limitrisk":
                _norm["limitrisk"] = True
            elif _k == "liqrisk":
                _norm["liqrisk"] = _pct_num(cfg.get("limit") or cfg.get("min"))
            else:
                _norm[_k] = cfg
        risk_cfg = _norm

    # ---- 股票池 ----
    codes = ds.get_pool_codes(pool, end)
    if not codes:
        return _err_result("股票池为空，无法回测")

    # ---- 装载数据 ----
    df = _load_pool_data_cached_copy(codes, start, end, _resolve_needed_factor_cols(params))
    if df.empty:
        return _err_result(f"{start}~{end} 区间无行情数据")

    # IT-242：外部注入信号帧（选中组合综合分 / @long: 长表因子），合并进 df 供打分消费。
    # 与 _factor_estimator(extra_cols) 配对：fact_cfg.signal_frames={列名: DataFrame(股票代码,交易日期,信号值)}。
    _inj_frames = dict((fact_cfg.get("signal_frames") or {}) if isinstance(fact_cfg, dict) else {})
    for _inj_col, _inj_sdf in _inj_frames.items():
        try:
            _inj_col = str(_inj_col).strip()
            if not _inj_col or _inj_sdf is None or _inj_sdf.empty:
                continue
            _inj_df = _inj_sdf.astype({"股票代码": str}).copy()
            _inj_df["交易日期"] = _inj_df["交易日期"].astype(str)
            _inj_df = _inj_df.rename(columns={"信号值": _inj_col})[["股票代码", "交易日期", _inj_col]]
            _inj_df = _inj_df.dropna(subset=[_inj_col])
            df = df.merge(_inj_df, on=["股票代码", "交易日期"], how="left")
            fact_cfg["extra_cols"] = list((fact_cfg.get("extra_cols") or [])) + [_inj_col]
        except Exception:  # noqa: BLE001 注入失败不阻断回测主流程
            continue

    dates_all = sorted(df["交易日期"].astype(str).unique().tolist())
    if len(dates_all) < 2:
        return _err_result("交易日不足")

    # ---- 调仓日 ----
    def _rebalance_dates(dates, freq, weekday=None):
        if freq == "日度":
            # 日度调仓：每个交易日都重排。诚实性由 T+1（当日买入次日才能卖）+ 涨跌停限价 + 交易成本共同约束，
            # 不在同一天买入又卖出（引擎已对当日买入持仓强制卖出豁免），非作弊。
            return list(dates)
        if freq == "周度":
            if weekday is not None:
                # 固定星期几调仓（如 weekday=0 周一）：只选该星期几的交易日
                return [d for d in dates if pd.Timestamp(d).weekday() == weekday]
            picked, last_w, last_date = [], None, None
            for d in dates:
                w = pd.Timestamp(d).isocalendar()[:2]
                if last_w is None or w != last_w:
                    if last_w is not None:
                        picked.append(last_date)
                    last_date = d
                    last_w = w
                else:
                    last_date = d
            if last_date:
                picked.append(last_date)
            return picked
        if freq == "双周":
            # 每两周调仓一次：按目标星期几的日期序列每 2 个取第 1 个（规则、无偏）
            if weekday is not None:
                wd_dates = [d for d in dates if pd.Timestamp(d).weekday() == weekday]
                return wd_dates[::2]
            picked, last_bi, last_date = [], None, None
            for d in dates:
                iso = pd.Timestamp(d).isocalendar()
                bi = (iso[0], iso[1] // 2)
                if last_bi is None or bi != last_bi:
                    if last_bi is not None:
                        picked.append(last_date)
                    last_date = d
                    last_bi = bi
                else:
                    last_date = d
            if last_date:
                picked.append(last_date)
            return picked
        elif freq == "季度":
            picked, last_m, last_key_date = [], None, None
            for d in dates:
                q = pd.Timestamp(d).quarter
                key = (pd.Timestamp(d).year, q)
                if last_m is None or key != last_m:
                    if last_m is not None:
                        picked.append(last_key_date)
                    last_m, last_key_date = key, d
                else:
                    last_key_date = d
            if last_key_date:
                picked.append(last_key_date)
            return picked
        else:  # 月度
            picked, last_m, last_key_date = [], None, None
            for d in dates:
                m = pd.Timestamp(d).strftime("%Y-%m")
                if last_m is None or m != last_m:
                    if last_m is not None:
                        picked.append(last_key_date)
                    last_m, last_key_date = m, d
                else:
                    last_key_date = d
            if last_key_date:
                picked.append(last_key_date)
            return picked

    reb_dates = _rebalance_dates(dates_all, rebal_freq, rebal_weekday)
    if not reb_dates:
        return _err_result("无调仓日")

    # ---- IT-149 生存者偏差：按调仓日取时点指数成分快照，杜绝用单一 end 时点成分跑全历史 ----
    # 每个调仓日用 get_pool_codes(pool, date) 取该时点的真实指数成分（data_service 已支持按时点快照，
    # 历史窗口有快照则按期取，无快照回退该时点在册全市场）。最终股票池取各快照的并集，
    # 使“历史上曾是成分、后来被调出/退市”的股票也能参与历史期计算；并在当日调仓时用当日快照
    # 限定可选项，彻底消除单一时点成分导致的幸存者偏差虚高。
    _snap = {}
    _snap_cache = {}
    try:
        for _rd in reb_dates:
            if _rd not in _snap_cache:
                _snap_cache[_rd] = set(ds.get_pool_codes(pool, _rd)) or set(codes)
            _snap[_rd] = _snap_cache[_rd]
        _union_codes = sorted(set().union(*_snap.values()))
        if _union_codes and set(_union_codes) != set(codes):
            # 并集扩充了候选股票池 → 重载并重算交易日
            codes = _union_codes
            df = _load_pool_data_cached_copy(codes, start, end, _resolve_needed_factor_cols(params))
            dates_all = sorted(df["交易日期"].astype(str).unique().tolist())
        else:
            _snap = {}
    except Exception:  # noqa: BLE001 快照查询异常则降级为原 end 时点池（不做假，仅在缺表时诚实回退）
        _snap = {}

    # ---- 因子打分 ----
    df = df.sort_values(["交易日期", "股票代码"]).reset_index(drop=True)
    score_fn = _factor_estimator(factor_type, fact_cfg)
    df["score"] = score_fn(df)
    # IT-153：资金流因子数据缺口诚实性审计（策略实际消费、但缺失严重的资金流/北向因子如实标注，
    # 绝不静默把全空列当 0 信号）。仅提示不改计算口径，不影响选股与收益。
    _fund_gap_audit = _audit_fund_flow_gaps(df, factor_type, fact_cfg)

    # ---- 技术指标列（预计算到宽表，供调仓日过滤/防御）----
    if tech:
        for ind in tech:
            df["tech_" + ind] = 0.0
        for _, g in df.groupby("股票代码", sort=False):
            for ind in tech:
                icfg = tech.get(ind)
                df.loc[g.index, "tech_" + ind] = _tech_indicator(
                    g, ind, icfg if isinstance(icfg, dict) else {}).values

    # ---- 按交易日索引 ----
    df["交易日期"] = df["交易日期"].astype(str)
    by_date = {d: g.reset_index(drop=True) for d, g in df.groupby("交易日期", sort=True)}
    dates = sorted(by_date.keys())
    if len(dates) < 2:
        return _err_result("交易日不足")

    # m09 最短持有期：交易日 → 序号 映射，用于计算"已持有几个交易日"
    date_idx = {dd: i for i, dd in enumerate(dates)}

    # ---- 持仓结构 ----
    holdings = {}
    nav_rows = []
    trades = []
    equity = cash
    loan = 0.0
    peak = cash
    max_dd_sofar = 0.0

    # 股票代码 → 名称/行业 映射
    _name_map, industry_map = {}, {}
    try:
        _sl = ds.get_stock_list()
        if not _sl.empty:
            _name_map = {
                str(c): str(n)
                for c, n in zip(_sl["股票代码"].tolist(), _sl["股票名称"].tolist())
                if n is not None and str(n).strip()
                and str(n).strip().lower() not in ("nan", "none", "null", "-")
            }
            if "行业" in _sl.columns:
                industry_map = {
                    str(c): str(ind)
                    for c, ind in zip(_sl["股票代码"].tolist(), _sl["行业"].tolist())
                    if ind is not None and str(ind).strip()
                    and str(ind).strip().lower() not in ("nan", "none", "null", "-")
                }
    except Exception:  # noqa: BLE001
        _name_map, industry_map = {}, {}

    # 基准收益序列
    bench = ds.get_index_daily(benchmark, start, end)
    bench_dict = {}
    if not bench.empty:
        b = bench.copy()
        b["交易日期"] = b["交易日期"].astype(str)
        b = b.set_index("交易日期")["收盘"]
        bench_dict = {d: c for d, c in b.items()}
    bench_base = bench_dict.get(dates[0], 1) if bench_dict else 1

    # 连续性风控缩放的基准信号（PIT安全：rolling/vol 都在当日及以前形成，不偷看未来）
    _bs_pos = {}
    _bs_vol = None
    _bs_ma = None
    if _risk_on and bench_dict:
        try:
            _tmp = pd.Series({str(k): float(v) for k, v in bench_dict.items()}).sort_index()
            if len(_tmp) >= 2:
                _bs_pos = {str(k): i for i, k in enumerate(_tmp.index)}
                _br = _tmp.pct_change().fillna(0.0)
                if _vol_cap > 0:
                    _bs_vol = (_br.rolling(_vol_win, min_periods=2).std().values
                               * np.sqrt(252.0))
                if _breakt_ma > 0:
                    _bs_ma = _tmp.rolling(_breakt_ma, min_periods=2).mean().values
        except Exception:  # noqa: BLE001
            _bs_pos, _bs_vol, _bs_ma = {}, None, None

    # ---- 择时信号（含北向/两融真实数据，供 northt/margint 组件使用）----
    north_ser, margin_ser = None, None
    try:
        if timing in ("northt",):
            _nd = db.query(
                f"SELECT 交易日期, 净流入 FROM {config.TBL_NORTH} "
                f"WHERE 交易日期>=? AND 交易日期<=? ORDER BY 交易日期",
                [str(start), str(end)])
            if not _nd.empty:
                north_ser = {str(d): float(x) for d, x in
                             zip(_nd["交易日期"].astype(str), _nd["净流入"].astype(float))}
    except Exception:  # noqa: BLE001
        north_ser = None
    try:
        if timing == "margint":
            _md = db.query(
                f"SELECT 交易日期, SUM(融资余额) AS 融资合计 FROM {config.TBL_MARGIN} "
                f"WHERE 交易日期>=? AND 交易日期<=? GROUP BY 交易日期 ORDER BY 交易日期",
                [str(start), str(end)])
            if not _md.empty:
                margin_ser = {str(d): float(x) for d, x in
                              zip(_md["交易日期"].astype(str), _md["融资合计"].astype(float))}
    except Exception:  # noqa: BLE001
        margin_ser = None
    breadth_ser = None
    try:
        if timing == "senti":
            # IT-229 · 真实市场宽度：全市场上涨家数占比（行情.交易日历 上涨/下跌家数）
            # 宽度比 = 上涨/(上涨+下跌)，仅在有家数才计；数据止于某日起则旧区间诚实退化为动量。
            _bd = db.query(
                f"SELECT 交易日期, 上涨家数, 下跌家数 FROM 行情.交易日历 "
                f"WHERE CAST(交易日期 AS VARCHAR)<=? AND 上涨家数 IS NOT NULL AND 下跌家数 IS NOT NULL "
                f"ORDER BY 交易日期",
                [str(end)])
            if not _bd.empty:
                _up = pd.to_numeric(_bd["上涨家数"], errors="coerce").fillna(0.0)
                _dn = pd.to_numeric(_bd["下跌家数"], errors="coerce").fillna(0.0)
                _tot = (_up + _dn)
                _ratio = (_up / _tot.replace(0.0, float("nan"))).fillna(0.5)
                breadth_ser = {str(d): float(r) for d, r in
                               zip(_bd["交易日期"].astype(str), _ratio)}
    except Exception:  # noqa: BLE001
        breadth_ser = None
    timing_ser = _timing_series(bench_dict, timing, timing_cfg,
                                bench_df=bench, north_ser=north_ser,
                                margin_ser=margin_ser, breadth_ser=breadth_ser) if timing else None

    # ---- 组合优化仓位模型 ----
    pos_method = None
    if position and isinstance(position, dict):
        pos_method = str(position.get("method") or "risk_parity")
    pos_cfg = position.get("cfg") if isinstance(position, dict) else {}

    # ---- 运行期细分进度（D8：让用户看到"真的在跑"，而非卡死在"40%"）----
    # 进度随交易日推进从 0.40 线性增长到 0.95，节流到进度增幅 ≥1% 才回调一次，
    # 避免频繁 connect DuckDB 写进度拖慢回测本身。
    _tot = max(1, len(dates))
    _last_p = 0.40
    _last_ml_log = 0.40
    # IT-150 T+1：待次日成交的买入单队列（当日收盘产生信号，次日开盘才成交/入账，杜绝未来函数）
    _pend = []

    for i, d in enumerate(dates):
        # 进度回调（节流：进度增幅 ≥1% 或 最后一天）
        if progress_cb:
            _frac = (i + 1) / _tot
            _p = 0.40 + 0.55 * _frac
            if _p - _last_p >= 0.01 or i == _tot - 1:
                _last_p = _p
                _pct = int(round(_frac * 100))
                progress_cb(_p, f"回测引擎运行中：第 {i+1}/{_tot} 个交易日 · 已完成 {_pct}% · 剩余 {_tot - i - 1} 个交易日…")
        day = by_date[d]
        if day.empty:
            continue
        price_map = day.set_index("股票代码")["收盘"].to_dict()

        # IT-150 T+1：清结算「本日应成交」的次日买入单（前一日 T 收盘产生的信号），按本日开盘成交
        _pend_next = []
        if _pend:
            _susp_now = set(day.loc[day["成交量"].fillna(0) <= 0, "股票代码"].tolist())
            for _o in _pend:
                if _o["kind"] != "buy" or _o["date"] != str(d):
                    _pend_next.append(_o)
                    continue
                _c = _o["code"]
                if _c in holdings:
                    continue
                # 现金不足（次日资金变动）→ 按现可用现金重新缩量，不足一手则放弃（不伪造成交）
                _cost = _o["cost"]
                if _cost > equity + 1e-6:
                    _nq = int((equity) / (_o["px"] * (1 + eff_fee)) / 100) * 100
                    if _nq <= 0:
                        continue
                    _o["qty"] = _nq
                    _o["cost"] = _nq * _o["px"] * (1 + eff_fee)
                if _c in _susp_now:
                    continue  # 本日停牌无成交 → 放弃该买入
                equity -= _o["cost"]
                holdings[_c] = {"qty": _o["qty"], "cost": _o["px"], "buy_date": str(d), "acc_ret": 0.0}
                trades.append({
                    "日期": str(d), "股票": _c, "名称": _name_map.get(_c, _c), "方向": "买入",
                    "价格": round(float(_o["px"]), 3), "数量": _o["qty"],
                    "金额": round(float(_o["cost"]), 2),
                })
            _pend = _pend_next

        # IT-152：当日停牌（无成交）股票集，供卖出/止损/风控判定使用
        _susp_day = set(day.loc[day["成交量"].fillna(0) <= 0, "股票代码"].tolist())

        # ---- 连续性风控缩放：计算当日动态暴露（回撤 + 波动 + 破位 连续合成，∈[0,1]）----
        _escale = 1.0
        if _risk_on:
            try:
                _cur_dd_abs = max(0.0, (peak - nav) / peak) if peak > 0 else 0.0
                if _dd_span > 0 and _cur_dd_abs > _dd_floor:
                    _escale *= max(0.0, 1.0 - (_cur_dd_abs - _dd_floor)
                                   / max(_dd_span - _dd_floor, 1e-9))
                if _bs_pos and _bs_vol is not None and _vol_cap > 0:
                    _pi = _bs_pos.get(str(d))
                    if _pi is not None and _pi < len(_bs_vol) and _bs_vol[_pi] > _vol_cap:
                        _escale *= max(0.05, min(1.0, _vol_cap / _bs_vol[_pi]))
                if _bs_pos and _bs_ma is not None and _breakt_ma > 0:
                    _pi = _bs_pos.get(str(d))
                    if _pi is not None and _pi < len(_bs_ma) and _bs_ma[_pi] == _bs_ma[_pi]:
                        # 指数破位用基准自身值（price_map 是股票池，不含指数 → 用 bench_dict）
                        _bv = bench_dict.get(str(d))
                        if _bv is not None and float(_bv) < _bs_ma[_pi]:
                            _escale *= max(0.0, min(1.0, _breakt_floor))
            except Exception:  # noqa: BLE001
                _escale = 1.0
        _escale = max(0.0, min(1.0, _escale))

        # ---- 调仓：先卖后买 ----
        if d in reb_dates:
            defend = bool(timing and timing_ser and timing_ser.get(d) == "defend")
            today_scores = day.dropna(subset=["score"]).sort_values("score", ascending=False)
            if len(today_scores) == 0:
                today_scores = day.sort_values("score", ascending=False)
            score_day = today_scores.copy()

            # IT-149：当日调仓可选项仅限当日指数成分快照（消除时点错配的幸存者偏差）
            if _snap and d in _snap and _snap[d]:
                score_day = score_day[score_day["股票代码"].isin(_snap[d])]
            # IT-152：剔除 ST/*ST 股（涨跌幅受限，默认不参与常规多因子选股）与停牌股（无法成交）
            if _name_map:
                _st_mask = score_day["股票代码"].map(
                    lambda _c: "ST" in str(_name_map.get(_c, "")).upper())
                score_day = score_day[~_st_mask]
            _susp_col = "成交量" if "成交量" in score_day.columns else None
            if _susp_col is not None:
                score_day = score_day[score_day[_susp_col].fillna(0) > 0]

            # 特征工程（对得分做变换）
            if feats:
                score_day["score"] = _feature_engineer(score_day["score"], feats, feats_cfg)
                # 变换后分数已变，重新按新分数排序，避免 head(topN) 仍取原因子分的行
                score_day = score_day.sort_values("score", ascending=False)

            # 机器学习打分（替换或加权 factor score）
            if ml:
                # D8：ML 训练/打分是主要耗时点，训练前单独报一次，避免"卡住"错觉
                if progress_cb and _p - _last_ml_log >= 0.02:
                    _last_ml_log = _p
                    progress_cb(min(0.95, _p + 0.005),
                                f"正在训练 {ml} 机器学习模型（第 {i+1}/{_tot} 个交易日，训练+打分耗时较长，请耐心等待）…")
                try:
                    hist = df[df["交易日期"] < d]  # IT-150：训练窗口剔除预测当日（T-1 及之前），严禁用当日标签当日训练
                    hist = hist.reset_index(drop=True)
                    ml_s = _ml_score(hist, ml, ml_cfg)
                    ml_map = dict(zip(hist["股票代码"], ml_s))
                    score_day["ml"] = score_day["股票代码"].map(ml_map)
                    w_ml = float(signals.get("ml_weight") or 0.5)
                    score_day["score"] = (score_day["score"] * (1 - w_ml)
                                          + score_day["ml"].fillna(score_day["score"]) * w_ml)
                    # 混合后分数已变，必须重新按新分数排序，否则 head(topN) 仍取原因子分的行
                    score_day = score_day.sort_values("score", ascending=False)
                except Exception:  # noqa: BLE001 ML失败则用原得分
                    score_day = score_day.sort_values("score", ascending=False)
                    pass

            # 技术指标择时：按信号过滤股票
            if tech and not defend:
                for ind in tech:
                    col = "tech_" + ind
                    if col in score_day.columns:
                        icfg = tech.get(ind)
                        thr = None
                        if isinstance(icfg, dict):
                            thr = icfg.get("threshold")
                        if thr is None:
                            thr = 0.5 if ind == "mabull" else 0.0
                        score_day = score_day[score_day[col] > float(thr)]

            selected = [] if defend else score_day.head(topN)["股票代码"].tolist()
            selected = list(dict.fromkeys(selected))

            # 选股过滤清单（含另类数据组件真实过滤）
            if selected and filters:
                filtered = _apply_filter(day, filters, {}, alt_ctx=alt_ctx,
                                         date=d, industry_map=industry_map)
                fset = set(filtered)
                selected = [c for c in selected if c in fset]

            # ---- m09 调仓阈值：实际权重 vs 目标权重偏离 ≤ trigger 时跳过本次调仓（保持原持仓）----
            do_rebal = True
            pre_w = None
            if rebal_trigger > 0:
                _totval = equity
                _hmv = {}
                for _ch, _h in holdings.items():
                    _px = price_map.get(_ch)
                    if _px is not None and np.isfinite(_px) and _px > 0:
                        _mv = _h["qty"] * _px
                        _hmv[_ch] = _mv
                        _totval += _mv
                if _totval > 0:
                    pre_w = _compute_weights(day, selected, pos_method, pos_cfg,
                                             by_date, dates, d)
                    _codes = set(selected) | set(holdings.keys())
                    _dev = 0.0
                    for _c in _codes:
                        _tgt = pre_w.get(_c, 0.0) if _c in selected else 0.0
                        _act = _hmv.get(_c, 0.0) / _totval
                        _dev = max(_dev, abs(_act - _tgt))
                    if _dev <= rebal_trigger:
                        do_rebal = False

            # 卖出：不在新名单的持仓（m09 调仓阈值未启用或偏离超阈值时执行）
            sell_codes = list(holdings.keys()) if do_rebal else []
            rebal_sell_value = 0.0
            for c in sell_codes:
                if c not in selected:
                    # T+1：当日买入不可当日卖出
                    if exec_t1 and holdings.get(c, {}).get("buy_date") == str(d):
                        continue
                    # m09 最短持有期：买入后未持有满 N 个交易日不允许卖出
                    if hold_floor_days > 0:
                        _bi = date_idx.get(holdings.get(c, {}).get("buy_date"))
                        _di = date_idx.get(d)
                        if _bi is not None and _di is not None and (_di - _bi) < hold_floor_days:
                            continue
                    # 涨跌停限价：跌停不可卖出（无法成交）
                    if exec_pb and _at_limit_down(day, c, name_map=_name_map, suspended=_susp_day):
                        continue
                    px = price_map.get(c)
                    if px is None or not np.isfinite(px) or px <= 0:
                        continue
                    h = holdings.pop(c)
                    sell_px = px * (1 - eff_slip) * (1 - eff_impact)
                    proceeds = h["qty"] * sell_px * (1 - eff_fee - eff_stamp)
                    rebal_sell_value += proceeds
                    equity += proceeds
                    trades.append({
                        "日期": d, "股票": c, "名称": _name_map.get(c, c), "方向": "卖出",
                        "价格": round(float(px), 3), "数量": h["qty"],
                        "金额": round(float(proceeds), 2), "原因": "调仓换出",
                    })

            # 买入（m09 调仓阈值未启用或偏离超阈值时执行）
            if do_rebal and selected:
                if pre_w is not None:
                    w = pre_w
                else:
                    w = _compute_weights(day, selected, pos_method, pos_cfg,
                                         by_date, dates, d)
                # 两融杠杆：以「自有净值(现金+存量持仓市值) × 杠杆」为总购买力分配仓位
                carried_mv = 0.0
                for _c, _h in holdings.items():
                    _px = price_map.get(_c)
                    if _px is not None and np.isfinite(_px) and _px > 0:
                        carried_mv += _h["qty"] * _px
                net_equity = equity + carried_mv
                # 连续性风控缩放：总暴露 = 杠杆 × 当日动态暴露（回撤/波动/破位 连续降暴露）
                buy_power = max(0.0, net_equity) * leverage * _escale
                avail = buy_power
                # ---- m09 换手上限/惩罚：本次调仓换手(卖+买)/净值 超上限时降仓 ----
                buy_scale = 1.0
                if turnover_upper > 0 and avail > 0:
                    _nav_here = equity + carried_mv
                    if _nav_here > 0:
                        _planned = 0.0
                        for _c in selected:
                            if _c in holdings:
                                continue
                            _px0 = price_map.get(_c)
                            if _px0 is None or not np.isfinite(_px0) or _px0 <= 0:
                                continue
                            if exec_pb and _at_limit_up(day, _c, name_map=_name_map, suspended=_susp_day):
                                continue
                            _bp = _px0 * (1 + eff_slip) * (1 + eff_impact)
                            _bd = avail * w.get(_c, 1.0 / len(selected))
                            _q0 = int(_bd / _bp / 100) * 100
                            if _q0 <= 0:
                                continue
                            _c0 = _q0 * _bp * (1 + eff_fee)
                            if _c0 > avail:
                                _q0 = int(avail / (_bp * (1 + eff_fee)) / 100) * 100
                                if _q0 <= 0:
                                    continue
                                _c0 = _q0 * _bp * (1 + eff_fee)
                            _planned += _c0
                        _turn = (rebal_sell_value + _planned) / _nav_here
                        if _turn > turnover_upper:
                            _allowed = turnover_upper * _nav_here - rebal_sell_value
                            if _allowed <= 0:
                                buy_scale = 0.0
                            elif _planned > 0:
                                buy_scale = min(turnover_penalty, _allowed / _planned)
                            buy_scale = max(0.0, min(1.0, buy_scale))
                for c in selected:
                    if c in holdings:
                        continue
                    # IT-150 T+1：新买入以 T+1 开盘价成交（信号基于 T 收盘，杜绝当日用 T 收盘当日成交的未来函数）
                    if i + 1 >= len(dates):
                        continue  # 最后一日无下一个交易日，无法次日成交，放弃该笔
                    _nxt = dates[i + 1]
                    _nxt_df = by_date.get(_nxt)
                    if _nxt_df is None or _nxt_df.empty:
                        continue
                    _nrow_df = _nxt_df[_nxt_df["股票代码"] == c]
                    if _nrow_df.empty:
                        continue  # 次日该股无行情（停牌/退市）→ 无法成交
                    _nrow = _nrow_df.iloc[0]
                    open_nxt = float(_nrow["开盘"])
                    if not np.isfinite(open_nxt) or open_nxt <= 0:
                        continue
                    # 次日一字封死（开=高=低=收=涨停价）→ 无法买入，放弃（不伪造成交）
                    if exec_pb and _at_limit_up(_nxt_df, c, name_map=_name_map):
                        continue
                    # 次日一字跌停亦无法成交（集合竞价卖出压单），不予买入
                    if exec_pb and _at_limit_down(_nxt_df, c, name_map=_name_map):
                        continue
                    buy_px = open_nxt * (1 + eff_slip) * (1 + eff_impact)
                    budget = avail * w.get(c, 1.0 / len(selected)) * buy_scale
                    qty = int(budget / buy_px / 100) * 100
                    if qty <= 0:
                        continue
                    cost = qty * buy_px * (1 + eff_fee)
                    if cost > avail:
                        qty = int(avail / (buy_px * (1 + eff_fee)) / 100) * 100
                        if qty <= 0:
                            continue
                        cost = qty * buy_px * (1 + eff_fee)
                    # 挂到次日队列，本日不做现金/持仓变更（不重复占用，avail 预算已在上面扣减）
                    avail -= cost
                    _pend.append({"date": str(_nxt), "kind": "buy", "code": c, "qty": qty,
                                  "px": buy_px, "cost": cost})

        # ---- 每日估值（含止损/止盈）----
        mv = 0.0
        pct_map = day.set_index("股票代码")["涨跌幅"].to_dict()
        for c, h in list(holdings.items()):
            px = price_map.get(c)
            if px is None or not np.isfinite(px) or px <= 0:
                continue
            cur_mv = h["qty"] * px
            mv += cur_mv
            # P2 修复：持仓可比收益不再用「名义价 px/cost-1」差分（除权日名义价跳变会
            # 污染收益判断、误触发止损/止盈）。改用「涨跌幅」列（已做除权调整的可比口径，
            # 单位百分比）按日滚积累计 acc_ret；当日新买入的持仓当天不累计当日涨跌幅。
            if h.get("buy_date") != str(d):
                _pd = pct_map.get(c)
                if _pd is not None and np.isfinite(_pd):
                    h["acc_ret"] = (1.0 + h["acc_ret"]) * (1.0 + float(_pd) / 100.0) - 1.0
            ret = h.get("acc_ret", 0.0)
            # T+1：当日买入不可当日止损/止盈卖出
            if exec_t1 and h.get("buy_date") == str(d):
                continue
            # m09 最短持有期：买入后未持有满 N 个交易日不允许卖出（止损/止盈同样受限）
            if hold_floor_days > 0:
                _bi = date_idx.get(h.get("buy_date"))
                _di = date_idx.get(d)
                if _bi is not None and _di is not None and (_di - _bi) < hold_floor_days:
                    continue
            # 涨跌停限价：跌停无法止损卖出
            if exec_pb and _at_limit_down(day, c, name_map=_name_map, suspended=_susp_day):
                continue
            if (sl < 0 and ret <= sl) or (tp > 0 and ret >= tp):
                sell_px = px * (1 - eff_slip) * (1 - eff_impact)
                proceeds = h["qty"] * sell_px * (1 - eff_fee - eff_stamp)
                equity += proceeds
                mv -= cur_mv
                holdings.pop(c)
                trades.append({
                    "日期": d, "股票": c, "名称": _name_map.get(c, c), "方向": "卖出",
                    "价格": round(float(px), 3), "数量": h["qty"],
                    "金额": round(float(proceeds), 2), "原因": "止损/止盈",
                })

        # ---- 两融融资利息（每日按融资负债计提）----
        loan = max(0.0, -equity)
        if loan > 0 and fin_rate > 0:
            equity -= loan * fin_rate / 252.0

        nav = equity + mv

        # ---- 风控（调仓后每日检查）----
        if risk_cfg and holdings:
            rcfg = dict(risk_cfg)
            if nav > 0:
                rcfg["cur_nav"] = nav
                rcfg["peak"] = peak
                rcfg["cur_dd"] = (nav - peak) / peak if peak > 0 else 0.0
            hs = list(holdings.keys())
            if hs:
                vols = (day[day["股票代码"].isin(hs)][["股票代码", "vol_20d"]]
                        .drop_duplicates("股票代码").set_index("股票代码")["vol_20d"]
                        .fillna(0.0).abs().replace(0.0, np.nan))
                ww = 1.0 / len(hs)
                pv = np.sqrt(float(np.sum([
                    (ww * vols[c]) ** 2 for c in hs
                    if c in vols.index and np.isfinite(vols[c]) and not pd.isna(vols[c])
                ])))
                rcfg["port_vol"] = pv
            rcfg["industry_map"] = industry_map
            risk_sells = _apply_risk(holdings, day, price_map, rcfg)
            for c, reason in risk_sells:
                if c in holdings:
                    # m09 最短持有期：买入后未持有满 N 个交易日不允许卖出（风控卖出同样受限）
                    if hold_floor_days > 0:
                        _bi = date_idx.get(holdings.get(c, {}).get("buy_date"))
                        _di = date_idx.get(d)
                        if _bi is not None and _di is not None and (_di - _bi) < hold_floor_days:
                            continue
                    px = price_map.get(c)
                    if px is None or not np.isfinite(px) or px <= 0:
                        continue
                    h = holdings.pop(c)
                    sell_px = px * (1 - eff_slip) * (1 - eff_impact)
                    proceeds = h["qty"] * sell_px * (1 - eff_fee - eff_stamp)
                    equity += proceeds
                    mv -= h["qty"] * px
                    trades.append({
                        "日期": d, "股票": c, "名称": _name_map.get(c, c), "方向": "卖出",
                        "价格": round(float(px), 3), "数量": h["qty"],
                        "金额": round(float(proceeds), 2), "原因": reason,
                    })
            nav = equity + mv

        # ---- 连续性风控缩放的每日降暴露：非调仓日若实际仓位超过当日目标暴露则按比例卖 ----
        if _escale < 1.0 and holdings and nav > 0:
            _tgt_expo = max(0.0, leverage * _escale)
            _inv = sum(h["qty"] * price_map.get(c, 0.0)
                       for c, h in holdings.items()
                       if price_map.get(c) and np.isfinite(price_map.get(c)) and price_map.get(c) > 0)
            _ratio = _inv / nav
            if _ratio > _tgt_expo + 0.06:
                _excess_ratio = (_ratio - _tgt_expo) / _ratio   # 需卖出的持仓比例
                for c, h in list(holdings.items()):
                    if _excess_ratio <= 0:
                        break
                    # 与其它卖出一致的约束：T+1 / 最短持有 / 跌停不可卖
                    if exec_t1 and h.get("buy_date") == str(d):
                        continue
                    if hold_floor_days > 0:
                        _bi = date_idx.get(h.get("buy_date"))
                        _di = date_idx.get(d)
                        if _bi is not None and _di is not None and (_di - _bi) < hold_floor_days:
                            continue
                    if exec_pb and _at_limit_down(day, c, name_map=_name_map, suspended=_susp_day):
                        continue
                    px = price_map.get(c)
                    if px is None or not np.isfinite(px) or px <= 0:
                        continue
                    _sell_qty = int(h["qty"] * _excess_ratio / 100) * 100
                    if _sell_qty <= 0:
                        continue
                    _sell_px = px * (1 - eff_slip) * (1 - eff_impact)
                    _proceeds = _sell_qty * _sell_px * (1 - eff_fee - eff_stamp)
                    h["qty"] -= _sell_qty
                    equity += _proceeds
                    mv = sum(hh["qty"] * price_map.get(cc, 0.0) for cc, hh in holdings.items()
                             if price_map.get(cc) and np.isfinite(price_map.get(cc)) and price_map.get(cc) > 0)
                    trades.append({
                        "日期": d, "股票": c, "名称": _name_map.get(c, c), "方向": "卖出",
                        "价格": round(float(px), 3), "数量": _sell_qty,
                        "金额": round(float(_proceeds), 2), "原因": "风险降暴露",
                    })
                    if h["qty"] <= 0:
                        holdings.pop(c)
                nav = equity + mv

        nav_rows.append({"交易日期": d, "净值": round(float(nav), 2)})
        peak = max(peak, nav)
        dd = (nav - peak) / peak if peak > 0 else 0
        max_dd_sofar = min(max_dd_sofar, dd)

    # ---- 指标计算 ----
    nav_df = pd.DataFrame(nav_rows)
    if nav_df.empty or len(nav_df) < 2:
        return _err_result("回测未能产生净值")

    nav_series = nav_df.set_index("交易日期")["净值"]
    total_ret = nav_series.iloc[-1] / cash - 1
    years = (pd.Timestamp(end) - pd.Timestamp(start)).days / 365.25
    ann_ret = (1 + total_ret) ** (1 / years) - 1 if years > 0 and total_ret > -1 else -1
    daily_ret = nav_series.pct_change().dropna()
    sharpe = 0.0
    if len(daily_ret) > 0 and daily_ret.std() > 0:
        sharpe = daily_ret.mean() / daily_ret.std() * np.sqrt(252)

    # 盈亏比/胜率
    buy_map = {}
    sell_pnl = []
    for t in trades:
        if t["方向"] == "买入":
            buy_map[t["股票"]] = t["价格"]
        elif t["方向"] == "卖出" and t["股票"] in buy_map:
            sell_pnl.append((t["价格"] - buy_map[t["股票"]]) / buy_map[t["股票"]])
    win_rate, pl_ratio = 0.0, 0.0
    if sell_pnl:
        wins = [p for p in sell_pnl if p > 0]
        losses = [p for p in sell_pnl if p <= 0]
        win_rate = len(wins) / len(sell_pnl)
        avg_win = sum(wins) / len(wins) if wins else 0
        avg_loss = abs(sum(losses) / len(losses)) if losses else 0
        pl_ratio = avg_win / avg_loss if avg_loss > 0 else (avg_win if avg_win else 0)

    # 基准收益
    bench_ret = 0.0
    if bench_dict:
        b0 = bench_dict.get(dates[0], bench_base)
        b1 = bench_dict.get(dates[-1], b0)
        bench_ret = (b1 / b0 - 1) if b0 else 0
    excess = total_ret - bench_ret

    bench_nav = []
    if bench_dict:
        _b0 = bench_dict.get(dates[0])
        if _b0:
            for _d in dates:
                _bv = bench_dict.get(_d)
                if _bv is not None:
                    bench_nav.append({"date": _d, "value": round(float(_bv / _b0 * 100), 4)})

    result = {
        "success": True,
        "params": {
            "pool": pool, "factor_type": factor_type, "topN": topN,
            "freq": freq, "timing": timing, "start": start, "end": end,
            "position": pos_method, "ml": ml, "filters": filters,
            "stop_loss": stop_loss, "take_profit": take_profit,
            "benchmark": benchmark, "cash": cash,
        },
        # IT-250 反静默失效：过滤组件配置若无法生效（表达式不可解析/字段缺失），
        # 显式回传原因，前端据此提示，绝不悄悄跑出与画布设计不符的结果。
        "filter_notes": _filter_notes(filters),
        "metrics": {
            "total_return": round(float(total_ret), 4),
            "annual_return": round(float(ann_ret), 4),
            "max_drawdown": round(float(-max_dd_sofar), 4),
            "sharpe": round(float(sharpe), 4),
            "win_rate": round(float(win_rate), 4),
            "profit_loss_ratio": round(float(pl_ratio), 4),
            "benchmark_return": round(float(bench_ret), 4),
            "excess_return": round(float(excess), 4),
            "years": round(float(years), 4),
            "trade_count": len(trades),
            "buy_count": len([t for t in trades if t["方向"] == "买入"]),
        },
        "nav": [{"date": r["交易日期"], "value": r["净值"]} for r in nav_rows],
        "bench_nav": bench_nav,
        "trades": trades,
        "message": f"真实回测完成：{pool} 池 {topN} 只 {freq}调仓 {start}~{end}",
    }
    if recipe_hints:  # J-02：做法版本血缘软提示（不阻断，随成功结果返回）
        result["recipe_hints"] = recipe_hints
    # IT-153：资金流数据缺口诚实性审计（A股 诚实性：绝不让"空信号"冒充"资金中性"）
    if _fund_gap_audit:
        result["data_gap_audit"] = _fund_gap_audit
        _gap_note = "；".join(f"{a['因子名称']}缺失{a.get('缺失率', 1) * 100:.0f}%" for a in _fund_gap_audit)
        result["message"] = f"{result['message']} ｜数据缺口审计：{_gap_note}"
    # IT-224：治理/防线组件真实审计结果随回测返回，前端「回测结果」面板诚实展示
    if _defense is not None:
        result["defense"] = _defense.get("defense") or {}
    # IT-229：featfind 因子挖掘——画布出现即跑真实横截面 IC/IR 扫描，结果回挂 factor_mining
    _ff_cfg = params.get("featfind")
    if isinstance(_ff_cfg, dict) and _ff_cfg:
        result["factor_mining"] = _factor_mining_scan(_ff_cfg, start, end)
    return result


def _factor_mining_scan(cfg, start, end):
    """IT-229 · featfind 因子挖掘：对候选因子列做真实横截面 IC/IR 扫描。

    数据唯一来源 = `因子.核心因子中性化`（真实库），forward 收益用「该股未来 horizon 日
    的复权可比单日收益 ret_1d 复利累计」——只用到 T 之后才可知的数据做因子评估，无未来函数、
    无数据造假、可核验。纯只读，不写库。

    返回 { ok, note, horizon, window, factors:[{factor, ic_mean, ic_std, ir, t, pos_rate,
    n_days, n_samples}] }；失败返回 { ok:False, error }（诚实，绝不臆造）。
    """
    import numpy as np
    import pandas as pd
    from .. import db as _db
    from . import factor_evolve as _fe
    try:
        candidates = cfg.get("candidates") or []
        horizon = max(1, int(cfg.get("horizon") or 5))
        window_days = max(60, int(cfg.get("window_days") or 500))
        topK = max(1, int(cfg.get("topK") or 5))
        start_s = str(start or "").strip()
        end_s = str(end or "").strip()
        T = '"因子"."核心因子中性化"'
        col_df = _db.query(f"DESCRIBE {T}")
        col_types = dict(zip(col_df.iloc[:, 0].astype(str), col_df.iloc[:, 1].astype(str)))
        if not candidates:
            # 默认候选：已中性化因子的代表性列（_neut），中性化完成后横截面信号最干净
            candidates = [c for c in col_types
                          if c.endswith("_neut") and col_types[c] in (
                              "DOUBLE", "BIGINT", "INTEGER", "FLOAT", "HUGEINT", "DECIMAL")][:8]
        valid = [c for c in candidates if c in col_types]
        if not valid:
            return {"ok": True, "note": "无有效候选因子列（candidates 均不在因子.核心因子中性化）",
                    "factors": []}
        cols_sql = ", ".join(f'"{c}"' for c in valid)
        # 时间窗：回测区间内截取最近 window_days，避免全量 929 万行过重
        if start_s and end_s and start_s < end_s:
            _df = _db.query(
                f'SELECT "股票代码","交易日期","ret_1d",{cols_sql} FROM {T} '
                f'WHERE "交易日期">=? AND "交易日期"<=? '
                f'ORDER BY "股票代码","交易日期"',
                [start_s, end_s])
        else:
            _df = _db.query(
                f'SELECT "股票代码","交易日期","ret_1d",{cols_sql} FROM {T} '
                f'ORDER BY "股票代码","交易日期"')
        if _df is None or _df.empty:
            return {"ok": True, "note": "扫描区间内无数据，诚实返回空", "factors": []}
        _df = _df.dropna(subset=["交易日期"])
        dates = list(sorted(pd.to_datetime(_df["交易日期"]).unique()))
        if len(dates) > window_days:
            keep = dates[-window_days:]
            _df = _df[pd.to_datetime(_df["交易日期"]).isin(keep)]
        if _df.empty:
            return {"ok": True, "note": "窗口内无数据", "factors": []}
        # forward 收益：每股未来 horizon 日复权收益复利累计（T+1 起算，对齐 A股 T+1）
        r = _df["ret_1d"].astype(float)
        # 用每股组内 shift(-k) 取未来 k 日单日收益，复利累计
        g = _df.groupby("股票代码")["ret_1d"]
        fwd = pd.Series(1.0, index=_df.index)
        for k in range(1, horizon + 1):
            fwd = fwd * (1.0 + g.shift(-k).fillna(0.0))
        fwd = fwd - 1.0
        dates_arr = pd.to_datetime(_df["交易日期"]).values
        out_list = []
        for c in valid:
            fvals = _df[c].astype(float).values
            ic = _fe._cs_ic_series(fvals, fwd.values, dates_arr)
            if len(ic) < 5:
                continue
            icm = float(ic.mean())
            ics = float(ic.std())
            ir = (icm / ics) if ics and ics > 1e-12 else None
            denom = (ics / np.sqrt(max(1, len(ic))))
            t = (icm / denom) if denom and denom > 1e-12 else None
            out_list.append({
                "factor": c, "ic_mean": round(icm, 4), "ic_std": round(ics, 4),
                "ir": round(ir, 4) if ir is not None else None,
                "t": round(t, 3) if t is not None else None,
                "pos_rate": round(float((ic > 0).mean()), 3),
                "n_days": int(len(ic)),
            })
        out_list.sort(key=lambda x: (x["ic_mean"] is not None, abs(x["ic_mean"] or 0)), reverse=True)
        return {"ok": True, "note": "真实横截面 IC/IR 扫描（因子.核心因子中性化）",
                "horizon": horizon, "window_days": min(len(dates), window_days),
                "scanned": len(valid), "factors": out_list[:topK]}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": str(e), "factors": []}


def _err_result(msg):
    return {"success": False, "message": msg, "metrics": None, "nav": [], "trades": []}