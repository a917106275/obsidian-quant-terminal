# -*- coding: utf-8 -*-
"""FC* 因子公式物化管线 · 核心引擎

目标：把「生命周期.因子」里 FC* 因子公式，物化为一列列**真实可计算**的因子序列，
写入「因子.自定义因子」宽表（bt_results.duckdb），并把真实 IC/IR/IC趋势与「已物化」状态
回写「生命周期.因子」，供因子库 & GA 因子池消费。

不沿用现成代码（现成「本地可算 / 不可计算: 无匹配模板」标记与已存在 fc_FC* 列一律不采信），
而是用本项目自己的逻辑逐条：重新判定可物化性 → 重新把字段映射到真实数据列(PIT) → 重新求值
→ 重新校验（逐日横截面 Spearman IC）。

两条像素级铁律：
  - 绝不 fillna(0) 伪造：字段缺失 / 无法计算 → NaN，如实标注。
  - PIT：财务字段一律「公告日期/财报公告日期 <= 交易日期」ASOF 前推，禁止未来函数。
  半白话 / 无法完整解析成确定计算式的因子 → 一律标「需人译」，不生成数字。

计算正确性由本引擎负责；A股交易规则（T+1 / 涨跌停 / 禁卖空 / 价格双轨）属回测与落库环节，
本处为纯横截面信号计算、不产生交易，故不涉及作弊。
"""
from __future__ import annotations

import re
import threading
import traceback
import math
from datetime import datetime, date as _date

import duckdb
import numpy as np
import pandas as pd

from .. import config, db
from . import factor_import

_lock = db.dbc_write_lock
_COL_PREFIX = "fc_"          # 物化结果宽表列前缀
_TABLE = config.TBL_CUSTOM_FACTOR  # 因子.自定义因子

# ============================================================
# 一、字段词表：FC token → 真实数据列（PIT 对齐）
# ============================================================

KLINE_COL = {
    "open": "开盘价", "high": "最高价", "low": "最低价", "close": "收盘价",
    "volume": "成交量", "amount": "成交额", "pct_chg": "涨跌幅", "turnover": "换手率",
}
SHARE_COL = {"total_shares": "总股本", "float_shares": "流通股本"}
# 财务季报（PIT 键：公告日期）
FIN_Q = {
    "eps": "每股收益", "roe": "净资产收益率", "roa": "总资产收益率",
    "gross_margin": "毛利率", "net_margin": "净利率",
}
# 财务时间序列（PIT 键：财报公告日期）
FIN_TS = {
    "total_assets": "资产总计", "total_debt": "负债合计", "inventory": "存货",
    "cash": "货币资金", "current_assets": "流动资产合计", "current_liab": "流动负债合计",
    "operating_profit": "三、营业利润",
    "ocf": "经营活动产生的现金流量净额",
    "capex": "购建固定资产、无形资产和其他长期资产支付的现金",
}

FIELD = {}


def _mk(name, tp, **spec):
    FIELD[name] = {"type": tp, **spec}


# 行情（KLINE_COL: token -> 列名）
for _t, _col in KLINE_COL.items():
    _mk(_t, "kline", kline=_col)
# 行情别名
for _t in ["close_price", "price", "c", "cp"]:
    _mk(_t, "kline", kline="收盘价")
_mk("open_zh", "kline", kline="开盘价")
for _t in ["ret", "return", "returns", "pct_change", "ret_d"]:
    _mk(_t, "kline", kline="涨跌幅")
for _t in ["vol", "volume_d"]:
    _mk(_t, "kline", kline="成交量")
for _t in ["amount_d", "dollar_volume_d"]:
    _mk(_t, "kline", kline="成交额")
for _t in ["turn", "turnover_rate", "turnover_ratio"]:
    _mk(_t, "kline", kline="换手率")
_mk("bias_d", "kline", kline="涨跌幅")

# 股本
for _t, _col in SHARE_COL.items():
    _mk(_t, "shares", shares=_col)
for _t in ["share", "shares", "shares_outstanding"]:
    _mk(_t, "shares", shares="总股本")
for _t in ["shares_float", "tradable_shares", "float_share"]:
    _mk(_t, "shares", shares="流通股本")

# ---- IT-279 新增：股本**历史时间序列**字段（基础信息.个股股本变更SCD，ASOF 变动日期）----
# 背景（数据完整性）：`total_shares` 取自 基础信息.股票列表（**当前静态快照**），面板里 LEFT JOIN
#   广播到全历史 → 任何用它的比值（market_cap / ep / bm / ps 等）在历史日期上混入了**未来股本**，
#   构成前视偏差。此处不改动既有字段（改动会同时影响已物化的数千因子，须独立迭代 + 全量重算），
#   只**新增**两个 ASOF 历史口径字段，供新因子使用；既有静态口径的前视问题登记为挂账待专项修复。
_mk("total_shares_hist", "asof", asof_table="基础信息.个股股本变更SCD",
    asof_col="总股本", asof_key="变动日期")
_mk("float_shares_hist", "asof", asof_table="基础信息.个股股本变更SCD",
    asof_col="已流通股份", asof_key="变动日期")
_mk("growth_in_shares_outstanding_hist", "derived",
    expr="yoy(total_shares_hist,250)", alias="growth_in_shares_outstanding_hist")

# ---- IT-279 同义字段别名（响应全量攻坚「丢 token」盘点；每条均为**同一语义**的真实同义词）----
# 铁律：① 别名必须与目标字段**语义完全相同**（同义字段），绝不把「相近但不同」的字段当别名；
#       ② 全部指向 FIELD 已注册真实列，实查数据源存在；③ 只为消解命名碎片（rd_exp/rd_expense…
#       同一科目的不同拼写），绝不新造数据。
for _alias, _tgt in {
    "rd_exp": "rd_expense",              # 研发费用
    "netprofit_ttm": "net_income_ttm",   # 归母净利润 TTM
    "current_asset": "current_assets",   # 流动资产（单复数碎片）
    "profit_total": "profit",            # 利润总额
    "Turnover_Tot": "turn", "turnover_tot": "turn",   # 换手率（大小写/下划线碎片）
    "Turnover": "turn",
    "dividend_ttm": "dps", "dividend": "dps",         # 每股股利（TTM 口径）
    "tr": "true_range", "TR": "true_range",           # 真实波幅
}.items():
    _mk(_alias, "derived", expr=_tgt, alias=_alias)
# 通达信/技术指标标准定义（全部由已注册真实字段确定性派生，无未来函数）：
#   MACD 体系：DIF = EMA12(close) − EMA26(close)；DEA = EMA9(DIF)；MACD 柱 = 2×(DIF−DEA)
_mk("dif", "derived", expr="ema(close,12)-ema(close,26)", alias="dif")
_mk("macd", "derived", expr="ema(close,12)-ema(close,26)", alias="macd")
_mk("dea", "derived", expr="ema(ema(close,12)-ema(close,26),9)", alias="dea")
_mk("macd_bar", "derived", expr="2*(ema(close,12)-ema(close,26)-ema(ema(close,12)-ema(close,26),9))",
    alias="macd_bar")
# Alpha101 通用基石 adv20 = 20 日平均成交额（WorldQuant Alpha101 标准定义）
_mk("adv20", "derived", expr="mean(amount,20)", alias="adv20")
# 技术指标字段别名（供「sign(rsi-50)*sign(ma5-ma20)」这类共振句式直接引用）：
#   rsi = RSI(close,14)（Wilder 标准周期 14）；rsi6/rsi12 为常见短周期变体。
_mk("rsi", "derived", expr="rsi(close,14)", alias="rsi")
_mk("rsi14", "derived", expr="rsi(close,14)", alias="rsi14")
_mk("rsi6", "derived", expr="rsi(close,6)", alias="rsi6")
_mk("rsi12", "derived", expr="rsi(close,12)", alias="rsi12")

# 派生市值 / vwap（basis：底层基础字段）
for _a in ["market_cap", "total_market_cap", "total_cap", "mc", "mc_i", "total_mcap",
           "market_value"]:
    _mk(_a, "derived", expr="total_shares*close", alias=_a)
for _a in ["float_market_cap", "float_cap", "float_mcap", "fmc"]:
    _mk(_a, "derived", expr="float_shares*close", alias=_a)
_mk("vwap", "derived", expr="amount/volume", alias="vwap")
_mk("vwap_d", "derived", expr="amount/volume", alias="vwap")
# 价格变化序列（WorldQuant Alpha 风格 price_changes_t / price_changes_{t−1}）
_mk("price_changes", "derived", expr="close-delay(close,1)", alias="price_changes")
_mk("price_change", "derived", expr="close-delay(close,1)", alias="price_change")
# 盈利市值比 ep（=1/PE_TTM）与标准化未预期盈余 SUE（FC0109/FC0117 类因子）
_mk("ep", "derived", expr="eps_ttm/close", alias="ep")
_mk("ep_ratio", "derived", expr="eps_ttm/close", alias="ep_ratio")
_mk("sue", "derived", expr="(eps_ttm-delay(eps_ttm,4))/std(eps_ttm,63)", alias="sue")
_mk("sue_standardized", "derived", expr="(eps_ttm-delay(eps_ttm,4))/std(eps_ttm,63)", alias="sue")

# IT-073 估值派生字段：均由已映射底层字段组合，单位自洽、PIT 继承底层口径。
#  - ev   企业价值 = 总市值 + 负债合计 - 货币资金
#  - bm   账面市值比 = 所有者权益 / 总市值（账面/市价；高=价值）
#  - pb   市净率 = 总市值 / 账面权益
#  - ps   市销率 = 总市值 / 营业收入（财务季报营业收入口径；做横截面低/高信号近似）
#  - dollar_volume 成交额（kline 列直接映射）
_mk("ev", "derived", expr="total_market_cap + total_debt - cash", alias="ev")
_mk("enterprise_value", "derived", expr="total_market_cap + total_debt - cash", alias="enterprise_value")
_mk("bm", "derived", expr="book_equity/total_market_cap", alias="bm")
_mk("book_to_market", "derived", expr="book_equity/total_market_cap", alias="book_to_market")
_mk("pb", "derived", expr="total_market_cap/book_equity", alias="pb")
_mk("price_to_book", "derived", expr="total_market_cap/book_equity", alias="price_to_book")
_mk("ps", "derived", expr="total_market_cap/revenue", alias="ps")
_mk("price_to_sales", "derived", expr="total_market_cap/revenue", alias="price_to_sales")
# ============ IT-250 派生字段扩围 v1（单位换算 + 估值 + TTM）============
# 单位铁律：财务时间序列「近一年/营业总收入TTM(万元)」→ 先换算成元（×10000）再参与
# 与市值（元）的比值，杜绝万元/元混用产生的数量级错误。
_mk("net_income_ttm", "derived", expr="kf_net_profit_ttm_wan*10000", alias="net_income_ttm")
_mk("total_revenue_ttm", "derived", expr="kf_revenue_ttm_wan*10000", alias="total_revenue_ttm")
_mk("ocf_ttm", "derived", expr="kf_ocf_ttm_wan*10000", alias="ocf_ttm")
_mk("deduct_ttm", "derived", expr="kf_deduct_ttm_wan*10000", alias="deduct_ttm")
_mk("eps_ttm", "derived", expr="net_income_ttm/total_shares", alias="eps_ttm")
_mk("pe", "derived", expr="total_market_cap/net_income_ttm", alias="pe")
_mk("pe_ttm", "derived", expr="total_market_cap/net_income_ttm", alias="pe_ttm")
_mk("ep", "derived", expr="net_income_ttm/total_market_cap", alias="ep")
# ============ IT-253 v2 词表扩充（响应诊断 TOP token 缺口）============
# rd：r&d 拆词后的研发费用别名（预处理 r&d → rd）
_mk("rd", "derived", expr="rd_expense", alias="rd")
# rt：文献 rt（t 期收益率）→ ret 别名
_mk("rt", "derived", expr="ret", alias="rt")
# st：ST 状态（基础信息.股票每日状态，文本 是/否 → 1/0）
_mk("st", "daily_status", daily_status_table="基础信息.股票每日状态",
    daily_status_col="是否ST", daily_status_key="交易日期")
# 广告费用：A 股无单独「广告费」披露科目，行业标准代理=销售费用（财务时间序列）
_mk("advertising_expense", "fin_ts", fin_items={"销售费用"}, key_col="财报公告日期")
_mk("ad_expense", "fin_ts", fin_items={"销售费用"}, key_col="财报公告日期")
# 主力/大中小单净额（资金流.日频资金流统一视图，L2 口径真列）
_mk("main_net_inflow", "daily", daily_table="资金流.日频资金流统一视图",
    daily_col="主力净流入", daily_key="交易日期")
_mk("main_net_inflow_ratio", "daily", daily_table="资金流.日频资金流统一视图",
    daily_col="主力净流入率", daily_key="交易日期")
_mk("net_big_order", "daily", daily_table="资金流.日频资金流统一视图",
    daily_col="大单净额", daily_key="交易日期")
_mk("net_xbig_order", "daily", daily_table="资金流.日频资金流统一视图",
    daily_col="超大单净额", daily_key="交易日期")
_mk("net_mid_order", "daily", daily_table="资金流.日频资金流统一视图",
    daily_col="中单净额", daily_key="交易日期")
_mk("net_small_order", "daily", daily_table="资金流.日频资金流统一视图",
    daily_col="小单净额", daily_key="交易日期")
_mk("net_inflow_total", "daily", daily_table="资金流.日频资金流统一视图",
    daily_col="总净额", daily_key="交易日期")
# ==================== 主动买卖资金流（任务A：净主动买入字段映射）====================
# 口径：直接引用「资金流.日频资金流统一视图」的 L2 主买/主卖真实列（每档金额，单位=元），
# 均为派生近似口径（非交易所官方「主动买入」字段），故统一标注「派生/近似」——
# 「主买额/主卖额」本就由逐笔买卖方向聚合而来；总额=四档主买/主卖之和，净额=买-卖。
_buy_tier_cols = {
    "xbig_buy": "超大单主买额", "xbig_sell": "超大单主卖额",
    "big_buy": "大单主买额", "big_sell": "大单主卖额",
    "mid_buy": "中单主买额", "mid_sell": "中单主卖额",
    "small_buy": "小单主买额", "small_sell": "小单主卖额",
}
for _t_ab, _c_ab in _buy_tier_cols.items():
    _mk(_t_ab, "daily", daily_table="资金流.日频资金流统一视图", daily_col=_c_ab,
        daily_key="交易日期")
# 主动买入额 = 超大单+大单+中单+小单 主买额之和（派生近似口径）
_mk("active_buy_amount", "derived",
    expr="xbig_buy+big_buy+mid_buy+small_buy", alias="active_buy_amount")
# 主动卖出额 = 四档主卖额之和（派生近似口径）
_mk("active_sell_amount", "derived",
    expr="xbig_sell+big_sell+mid_sell+small_sell", alias="active_sell_amount")
# 净主动买入额 = 四档主买额之和 − 四档主卖额之和（派生近似口径）
_mk("net_active_buy", "derived",
    expr="xbig_buy+big_buy+mid_buy+small_buy-xbig_sell-big_sell-mid_sell-small_sell",
    alias="net_active_buy")
_mk("earnings_yield", "derived", expr="net_income_ttm/total_market_cap", alias="earnings_yield")
_mk("peg", "derived", expr="pe/max(net_profit_growth_rate,0.0001)", alias="peg")
_mk("book_value_of_equity", "derived", expr="book_equity", alias="book_value_of_equity")
_mk("total_liab", "derived", expr="total_debt", alias="total_liab")
_mk("net_debt", "derived", expr="total_debt-cash", alias="net_debt")
_mk("interest_debt", "derived", expr="short_term_debt+long_term_debt+bond_payable", alias="interest_debt")
_mk("gross_profit", "derived", expr="operating_revenue-operating_cost", alias="gross_profit")
_mk("gross_margin_d", "derived", expr="(operating_revenue-operating_cost)/operating_revenue", alias="gross_margin_d")
_mk("ocf_ps_d", "derived", expr="ocf_ttm/total_shares", alias="ocf_ps_d")
_mk("eps_growth", "derived", expr="eps_ttm/delay(eps_ttm,250)-1", alias="eps_growth")
# 成交额别名：trade_shares 语义=成交量（股）；turnover_amount 语义=成交额（元）
_mk("trade_shares", "kline", kline="成交量")
_mk("turnover_amount", "kline", kline="成交额")
_mk("turnover_amount_d", "kline", kline="成交额")
# ============ IT-250 因子全量攻坚：FIELD 别名扩充 v1（真实可映射，杜绝造假）============
# 高频未映射 token（collect_unknown_tokens 403 项中语义唯一且数据源在库的科目）
_mk("mc_i", "derived", expr="total_shares*close", alias="mc_i")                 # mc_i = 个股总市值
_mk("book_value", "derived", expr="book_equity", alias="book_value")            # 账面价值=所有者权益
_mk("common_equity", "derived", expr="book_equity", alias="common_equity")      # 普通股权益=所有者权益
_mk("operating_cash_flow_ttm", "derived", expr="kf_ocf_ttm_wan*10000", alias="operating_cash_flow_ttm")
_mk("ocf_ttm_d", "derived", expr="kf_ocf_ttm_wan*10000", alias="ocf_ttm_d")
_mk("total_assets_ttm", "derived", expr="total_assets", alias="total_assets_ttm")
_mk("interest", "fin_ts", fin_items={"其中:利息费用(利润表-财务费用)"}, key_col="财报公告日期")
_mk("stock_ret", "kline", kline="涨跌幅")
_mk("stock_return", "kline", kline="涨跌幅")
_mk("daily_ret", "kline", kline="涨跌幅")
_mk("daily_return", "kline", kline="涨跌幅")
_mk("d_ret", "kline", kline="涨跌幅")
_mk("next_day_ret", "kline", kline="涨跌幅")
_mk("o2o_ret", "derived", expr="open/delay(open,1)-1", alias="o2o_ret")         # 开盘到开盘收益
_mk("open_to_open", "derived", expr="open/delay(open,1)-1", alias="open_to_open")
_mk("overnight_ret", "derived", expr="open/delay(close,1)-1", alias="overnight_ret")  # 隔夜收益
_mk("intraday_ret", "derived", expr="close/open-1", alias="intraday_ret")       # 日内收益
_mk("range", "derived", expr="(high-low)/delay(close,1)", alias="range")
_mk("true_range", "derived", expr="bmax(bmax(high-low,abs(high-delay(close,1))),abs(low-delay(close,1)))", alias="true_range")
_mk("tr_d", "derived", expr="bmax(bmax(high-low,abs(high-delay(close,1))),abs(low-delay(close,1)))", alias="tr_d")
_mk("max_ret", "kline", kline="涨跌幅")
_mk("min_ret", "kline", kline="涨跌幅")
# 动量/收益率别名（ret 已有；补常见变体）
_mk("momentum_ret", "kline", kline="涨跌幅")
_mk("ret_1d", "kline", kline="涨跌幅")
# 股本增长率 / 资产/负债变化（在翻译层转为 yoy/delay 形态，此处先注册字段本体）
_mk("total_shares_growth", "derived", expr="delay(total_shares,250)", alias="total_shares_growth")
_mk("total_debt_growth", "derived", expr="delay(total_debt,250)", alias="total_debt_growth")
_mk("total_asset_growth_d", "derived", expr="delay(total_assets,250)", alias="total_asset_growth_d")
# 昨收：用 close 的时序 delay 派生（PIT 天然正确，不依赖股票列表静态列更新滞后）
_mk("prev_close", "derived", expr="delay(close,1)", alias="prev_close")
_mk("pre_close", "derived", expr="delay(close,1)", alias="pre_close")
# 行情新增别名（技术指标基础列）
for _t in ["high_price", "highest"]:
    _mk(_t, "kline", kline="最高价")
for _t in ["low_price", "lowest"]:
    _mk(_t, "kline", kline="最低价")
for _t in ["open_price", "open_d"]:
    _mk(_t, "kline", kline="开盘价")
_mk("amplitude", "derived", expr="(high-low)/delay(close,1)", alias="amplitude")
_mk("daily_range", "derived", expr="(high-low)/close", alias="daily_range")
_mk("upper_shadow", "derived", expr="high-bmax(open,close)", alias="upper_shadow")
_mk("lower_shadow", "derived", expr="bmin(open,close)-low", alias="lower_shadow")
# 成交额 / 换手率 别名（dollar_volume 在 WorldQuant 语义 = 成交额）
for _t in ["dollar_volume", "d_vol", "amount_v", "dollar_amount"]:
    _mk(_t, "kline", kline="成交额")

# 财务季报（FIN_Q: token -> 列）
for _t, _col in FIN_Q.items():
    _mk(_t, "fin_q", fin_items={_col}, key_col="公告日期")
for _t in ["revenue", "total_revenue", "sales", "revenue_ttm"]:
    _mk(_t, "fin_q", fin_items={"营业收入"}, key_col="公告日期")
for _t in ["net_profit", "net_income", "netprofit", "profit", "net_profit_ttm"]:
    _mk(_t, "fin_q", fin_items={"净利润"}, key_col="公告日期")
_mk("total_assets_q", "fin_q", fin_items={"总资产"}, key_col="公告日期")
_mk("total_debt_q", "fin_q", fin_items={"总负债"}, key_col="公告日期")
_mk("equity_q", "fin_q", fin_items={"净资产"}, key_col="公告日期")
_mk("net_profit_margin", "fin_q", fin_items={"净利率"}, key_col="公告日期")
# ============ IT-250 因子全量攻坚：财务季报扩围 v1 ============
# 目标：把 7293 个「需人译」因子中依赖季报口径字段的，全部落位真实数据列（PIT 公告日期）。
# 原则：仅映射语义唯一、单位自洽的科目；「同比/环比」类季报指标按原口径使用（即其本身
# 已是同比/环比数，与时间序列表 YY 列口径一致，绝不混用当期值冒充同比）。
for _t in ["revenue_yoy", "revenue_growth", "营收同比"]:
    _mk(_t, "fin_q", fin_items={"营收同比"}, key_col="公告日期")
for _t in ["net_profit_yoy", "netprofit_yoy", "净利同比"]:
    _mk(_t, "fin_q", fin_items={"净利同比"}, key_col="公告日期")
for _t in ["deduct_profit", "deducted_profit", "扣非净利润", "kf_profit"]:
    _mk(_t, "fin_q", fin_items={"扣非净利润"}, key_col="公告日期")
for _t in ["deduct_eps", "扣非每股收益"]:
    _mk(_t, "fin_q", fin_items={"扣非每股收益"}, key_col="公告日期")

# 财务时间序列（确保 fin_items 单元素，PIT 键财报公告日期）
_ts_items = {
    "total_assets": "资产总计", "total_asset": "资产总计", "assets": "资产总计",
    "total_debt": "负债合计", "liabilities": "负债合计", "total_liabilities": "负债合计",
    "debt": "负债合计",
    "equity": "所有者权益（或股东权益）合计", "book_equity": "所有者权益（或股东权益）合计",
    "bvps": "每股净资产", "inventory": "存货", "cash": "货币资金",
    "current_assets": "流动资产合计", "current_liab": "流动负债合计",
    "operating_profit": "三、营业利润", "ebit": "三、营业利润",
    "ocf": "经营活动产生的现金流量净额", "operating_cash_flow": "经营活动产生的现金流量净额",
    "cash_flow": "经营活动产生的现金流量净额", "net_cash_flow": "经营活动产生的现金流量净额",
    "capex": "购建固定资产、无形资产和其他长期资产支付的现金",
    "cogs": "其中：营业成本", "cost_of_goods_sold": "其中：营业成本",
    "sg_a": "销售费用",
    # IT-073 扩围 v1：财务时间序列（PIT 键财报公告日期）可落位科目（元口径，与既有 资产总计 等
    # 同段单位，杜绝元/万元混用）。凡语义无法确定或单位段不一致的一律不映射 → 诚实判需人译。
    "intangible_assets": "无形资产", "intangibles": "无形资产", "goodwill": "商誉",
    "accounts_receivable": "应收账款", "receivables": "应收账款",
    "accounts_payable": "应付账款", "payables": "应付账款",
    "fixed_assets": "固定资产", "fixed_asset": "固定资产",
    "short_term_debt": "短期借款", "st_debt": "短期借款",
    "long_term_debt": "长期借款", "lt_debt": "长期借款", "bond_payable": "应付债券",
    "rd_expense": "研发费用(利润表)", "r_d_expense": "研发费用(利润表)",
    "r_and_d": "研发费用(利润表)", "r_d": "研发费用(利润表)",
    "financial_expense": "财务费用", "fin_expense": "财务费用", "fin_exp": "财务费用",
    "interest_expense": "其中:利息费用(利润表-财务费用)",
    "investment_income": "投资收益",
    "non_operating_income": "营业外收入", "extra_income": "营业外收入",
    "parent_net_profit": "归属于母公司所有者的净利润",
    "net_profit_parent": "归属于母公司所有者的净利润",
    "net_profit_attr": "归属于母公司所有者的净利润",
    "operating_cost": "其中：营业成本",
    "selling_exp": "销售费用", "selling_expense": "销售费用",
    "admin_exp": "管理费用", "administrative_expense": "管理费用",
    "operating_revenue": "营业收入",
    "cash_equivalents": "期末现金及现金等价物余额",
    # ============ IT-250 财务时间序列扩围 v1（语义唯一、单位自洽科目）============
    # 比率/周转类（无量纲，直接可用）
    "current_ratio": "流动比率(非金融类指标)", "quick_ratio": "速动比率(非金融类指标)",
    "cash_ratio": "现金比率(%)(非金融类指标)",
    "interest_coverage": "利息保障倍数(非金融类指标)",
    "receivables_turnover": "应收帐款周转率(非金融类指标)",
    "inventory_turnover": "存货周转率(非金融类指标)",
    "asset_turnover": "总资产周转率(非金融类指标)",
    "fixed_asset_turnover": "固定资产周转率(非金融类指标)",
    "equity_turnover": "股东权益周转率(非金融类指标)",
    "debt_ratio": "资产负债率(%)", "leverage_ratio": "资产负债率(%)",
    # 增长类（同比%，直接可用）
    "revenue_growth_rate": "营业收入增长率(%)",
    "net_profit_growth_rate": "净利润增长率(%)", "np_growth": "净利润增长率(%)",
    "equity_growth_rate": "净资产增长率(%)",
    "total_asset_growth": "总资产增长率(%)", "asset_growth": "总资产增长率(%)",
    "operating_profit_growth": "营业利润增长率(%)",
    "deduct_np_yoy": "扣非净利润同比(%)",
    # 利润率类（%，直接可用）
    "gross_margin_ts": "销售毛利率(%)(非金融类指标)",
    "net_margin_ts": "净利润率(非金融类指标)",
    "operating_margin": "营业利润率(非金融类指标)",
    "roa_ts": "总资产报酬率", "roe_ts": "净资产收益率_1",
    "cost_profit_ratio": "成本费用利润率(%)",
    "admin_expense_ratio": "管理费用率(非金融类指标)",
    "fin_expense_ratio": "财务费用率(非金融类指标)",
    "sell_expense_ratio": "三费比重(非金融类指标)",
    # 每股类（元）
    "ocf_per_share": "每股经营性现金流(元)", "ocf_ps": "每股经营性现金流(元)",
    "cfps": "每股现金流量净额(元)",
    # 估值/收益类
    "ebit_ts": "息税前利润(EBIT)", "ebitda_ts": "息税折旧摊销前利润(EBITDA)",
    "deduct_profit_ts": "扣除非经常性损益后的净利润",
    "roe_weighted": "加权净资产收益率(每股指标)",
    "single_eps": "基本每股收益（单季度）",
    # 股本/股东结构
    "holder_count": "股东人数(户)",
    "free_float_shares": "自由流通股(股)",
    "listed_a_shares": "已上市流通A股",
    # TTM/近一年（单位=万元，派生时换算成元）
    "kf_net_profit_ttm_wan": "近一年归母净利润（万元）",
    "kf_deduct_ttm_wan": "近一年扣非净利润（万元）",
    "kf_revenue_ttm_wan": "营业总收入TTM(万元)",
    "kf_ocf_ttm_wan": "近一年经营活动现金流净额",
    # 单季度
    "single_revenue_wan": "营业总收入(单季度)(万元)",
    # 现金/负债结构
    "interest_bearing_debt_wan": "股东的权益/带息债务(%)",
}
for _k, _v in _ts_items.items():
    FIELD[_k] = {"type": "fin_ts", "fin_items": {_v}, "key_col": "财报公告日期"}
# ebitda_ttm 无独立数据源 → 用营业利润近似，但语义不严谨 → 由上层评估；此处映射，若出现将给出真实近似
FIELD["ebitda_ttm"] = {"type": "fin_ts", "fin_items": {"三、营业利润"}, "key_col": "财报公告日期"}
FIELD["ebitda"] = {"type": "fin_ts", "fin_items": {"三、营业利润"}, "key_col": "财报公告日期"}

# ============ IT-252 因子全量攻坚：新数据源字段扩围 v1（真实落位，PIT 对齐）============
# 四类新数据源（均在 quant.duckdb 实查确认存在）：
#   xdxr 分红派息：基础信息.除权除息，PIT 键=除权日期（分红 元/10股 → /10 为每股元）
#   daily 日频数值：资金流.融资融券，PIT 键=交易日期（ASOF 前推，缺数据如实 NaN）
#   daily_ind 日频标志：涨停视图/每日状态/融资融券成员，精确日匹配（缺=0 属成员语义）
_XDXR_COLS = {"dividend_per_share_annual": "分红", "dividend_per_share": "分红",
              "dps": "分红", "dividend_ps": "分红", "cash_dividend": "分红"}
for _t in _XDXR_COLS:
    _mk(_t, "xdxr", xdxr_table="基础信息.除权除息", xdxr_col=_XDXR_COLS[_t],
        xdxr_key="除权日期", xdxr_scale=0.1)  # 元/10股 → 每股元
_mk("dividend_yield", "derived", expr="dividend_per_share_annual/close", alias="dividend_yield")
_mk("dividend_yield_d", "derived", expr="dividend_per_share_annual/close", alias="dividend_yield_d")

# 融资融券（日频数值，ASOF 前推；余额=元，余量=股）
_MARGIN_COLS = {
    "margin_balance": "融资余额", "margin_balance_d": "融资余额", "rz_balance": "融资余额",
    "margin_total": "融资融券余额", "margin_total_d": "融资融券余额",
    "short_volume": "融券余量", "short_volume_d": "融券余量", "rq_volume": "融券余量",
    "margin_buy_amount": "融资买入额", "margin_repay_amount": "融资偿还额",
    "short_sell_volume": "融券卖出量", "short_repay_volume": "融券偿还量",
    "short_balance": "融券余额",
}
for _t in _MARGIN_COLS:
    _mk(_t, "daily", daily_table="资金流.融资融券", daily_col=_MARGIN_COLS[_t], daily_key="交易日期")
# 融资融券标的成员（在库=1，否则=0）
_mk("is_margin", "daily_ind", daily_ind_table="资金流.融资融券", daily_ind_key="交易日期")
_mk("is_margin_stock", "daily_ind", daily_ind_table="资金流.融资融券", daily_ind_key="交易日期")

# 每日状态（精确日匹配；是否ST/停牌 为文本 是/否 → 映射为 1/0 指示量）
_STATUS_COLS = {
    "is_st": "是否ST", "is_suspend": "是否停牌", "is_delist": "是否退市",
    "is_listed": "是否上市", "st_flag": "是否ST", "suspend_flag": "是否停牌",
    "is_st_stock": "是否ST", "is_suspended": "是否停牌",
}
for _t in _STATUS_COLS:
    _mk(_t, "daily_status", daily_status_table="基础信息.股票每日状态",
        daily_status_col=_STATUS_COLS[_t], daily_status_key="交易日期")

# 涨停视图成员（精确日匹配；当日涨停=1，否则=0）
for _t in ["limit_up", "is_limit_up", "limit_up_flag", "zt", "is_zt"]:
    _mk(_t, "daily_ind", daily_ind_table="行情.涨停股票视图", daily_ind_key="交易日期")

# ============ IT-270 事件/资金流因子族字段扩围（quant.duckdb 实查列名，PIT 对齐）============
# 数据源铁律：全部 real 列直接映射，绝不用别名硬标别的列；daily 精确日匹配（缺=NaN）。
# ① 股权质押（资金流.股权质押，日频；质押比例=占比%，质押股数=股，质押市值=元）
_PLEDGE_COLS = {
    "pledge_ratio": "质押比例", "pledge_shares": "质押股数", "pledge_value": "质押市值",
    "pledge_count": "质押笔数",
}
for _t in _PLEDGE_COLS:
    _mk(_t, "daily", daily_table="资金流.股权质押", daily_col=_PLEDGE_COLS[_t], daily_key="交易日期")

# ② 龙虎榜（资金流.龙虎榜明细，缺机构专项列→仅注册净买/买额/卖额/占比真实列，不硬造「机构买入」）
_LHB_COLS = {
    "lhb_net": "龙虎榜净买额", "lhb_buy": "龙虎榜买入额", "lhb_sell": "龙虎榜卖出额",
    "lhb_amount": "龙虎榜成交额", "lhb_net_ratio": "净买额占总成交比",
    "lhb_amount_ratio": "成交额占总成交比",
}
for _t in _LHB_COLS:
    _mk(_t, "daily", daily_table="资金流.龙虎榜明细", daily_col=_LHB_COLS[_t], daily_key="上榜日")

# ③ 涨停统计（资金流.涨停统计；INTEGER 布尔列→数值字段，连续涨停天数；key=交易日期）
_LIMITUP_COLS = {
    "limit_up_stat": "是否涨停", "limit_down_stat": "是否跌停",
    "limit_up_yizi": "是否一字涨停", "limit_down_yizi": "是否一字跌停",
    "limit_up_streak": "连续涨停天数",
}
for _t in _LIMITUP_COLS:
    _mk(_t, "daily", daily_table="资金流.涨停统计", daily_col=_LIMITUP_COLS[_t], daily_key="交易日期")

# ④ 北向资金净流入（资金流.北向资金，市场级；净流入=净买入额近似，key=交易日期）
_mk("north_net_buy", "daily", daily_table="资金流.北向资金", daily_col="净流入", daily_key="交易日期")
_mk("north_net_buy_d", "daily", daily_table="资金流.北向资金", daily_col="净流入", daily_key="交易日期")
_mk("north_buy", "daily", daily_table="资金流.北向资金", daily_col="买入额", daily_key="交易日期")
_mk("north_sell", "daily", daily_table="资金流.北向资金", daily_col="卖出额", daily_key="交易日期")
_mk("north_flow", "derived", expr="north_net_buy", alias="north_flow")

# ============ IT-252 高频未知 token 派生字段 v1（真实数据列组合，杜绝造假）============
# 资产增速 / 滞后资产 / 股本与债务增长（PIT 天然正确：delay 250 交易日=上年同期）
_mk("annual_change_in_total_assets", "derived", expr="yoy(total_assets,250)", alias="annual_change_in_total_assets")
_mk("lagged_total_assets", "derived", expr="delay(total_assets,250)", alias="lagged_total_assets")
_mk("growth_in_total_debt", "derived", expr="yoy(total_debt,250)", alias="growth_in_total_debt")
_mk("growth_in_shares_outstanding", "derived", expr="yoy(total_shares,250)", alias="growth_in_shares_outstanding")
_mk("lagged_total_debt", "derived", expr="delay(total_debt,250)", alias="lagged_total_debt")
_mk("lagged_book_equity", "derived", expr="delay(book_equity,250)", alias="lagged_book_equity")
_mk("annual_change_in_book_equity", "derived", expr="yoy(book_equity,250)", alias="annual_change_in_book_equity")
_mk("asset_growth_rate", "derived", expr="yoy(total_assets,250)", alias="asset_growth_rate")
# 每股/比率常用派生（eps 口径：net_income_ttm/total_shares）
_mk("eps_annual", "derived", expr="net_income_ttm/total_shares", alias="eps_annual")
_mk("net_profit_per_share", "derived", expr="net_income_ttm/total_shares", alias="net_profit_per_share")
_mk("sales_per_share", "derived", expr="total_revenue_ttm/total_shares", alias="sales_per_share")
_mk("operating_cash_flow_per_share", "derived", expr="ocf_ttm/total_shares", alias="operating_cash_flow_per_share")
_mk("ebitda_margin", "derived", expr="ebitda_ts/total_revenue_ttm", alias="ebitda_margin")
_mk("roe_annual", "derived", expr="net_income_ttm/book_equity", alias="roe_annual")
_mk("roa_annual", "derived", expr="net_income_ttm/total_assets", alias="roa_annual")
# ---- IT-279 概念落位新增派生字段（全部由已注册真实字段派生，无新数据源、无未来函数）----
# 股利支付率 payout_ratio = 每股分红 / 每股收益TTM（SGR 可持续增长率的教科书口径分子）
_mk("payout_ratio", "derived", expr="dps/eps_ttm", alias="payout_ratio")
# 毛利率（投入资本口径别名，供 QMJ 等复合因子直接引用）
_mk("gross_profit_ratio", "derived", expr="gross_profit/total_assets", alias="gross_profit_ratio")
_mk("leverage", "derived", expr="total_assets/book_equity", alias="leverage")
_mk("debt_to_equity", "derived", expr="total_debt/book_equity", alias="debt_to_equity")
# 换手/成交派生
_mk("turnover_rate_d", "kline", kline="换手率")
_mk("volume_ratio", "derived", expr="volume/mean(volume,5)", alias="volume_ratio")  # 量比近似(5日均量)
_mk("amount_ratio", "derived", expr="amount/mean(amount,5)", alias="amount_ratio")
# WorldQuant Alpha 101 常用术语（FC0001-FC0099 高频）
_mk("mc_median", "derived", expr="cs_median(market_cap)", alias="mc_median")
_mk("market_cap_median", "derived", expr="cs_median(market_cap)", alias="market_cap_median")
_mk("revenue_ttm_d", "fin_ts", fin_items={"营业总收入TTM(万元)"}, key_col="财报公告日期")
_mk("net_income_ttm_d", "fin_ts", fin_items={"近一年归母净利润（万元）"}, key_col="财报公告日期")

# ============ IT-252 v2 高频 token 直映字段（真实可映射，编译形态兜底）============
# 均线裸 token（FC08xx 技术面系列：CLOSE>MA20、MA5>MA20 等关系式）：
#   注册到 FIELD 走 derived 展开，编译器 FIELD 分支优先于均线形态分支，语义一致。
for _n in (5, 10, 20, 30, 60, 120, 250):
    for _pfx, _eng in (("ma", "mean"), ("sma", "mean"), ("wma", "mean"),
                       ("ema", "ema"), ("hhv", "ts_max"), ("llv", "ts_min")):
        _mk(f"{_pfx}{_n}", "derived", expr=f"{_eng}(close,{_n})", alias=f"{_pfx}{_n}")
# 横截面统计别名（全市场截面：市值中位数/均值、市场等权收益）
_mk("median_mc", "derived", expr="cs_median(market_cap)", alias="median_mc")
_mk("median_market_cap", "derived", expr="cs_median(market_cap)", alias="median_market_cap")
_mk("avg_market_cap", "derived", expr="cs_mean(market_cap)", alias="avg_market_cap")
_mk("market_ret", "derived", expr="cs_mean(ret)", alias="market_ret")
_mk("market_return", "derived", expr="cs_mean(ret)", alias="market_return")
_mk("market_ret_d", "derived", expr="cs_mean(ret)", alias="market_ret_d")
# price_changes 下标后缀残留兜底（X_t / X_{t-1} 经预处理未清干净的形态）
_mk("price_changes_t", "derived", expr="close-delay(close,1)", alias="price_changes_t")
_mk("price_changes_1", "derived", expr="close-delay(close,1)", alias="price_changes_1")
_mk("price_change_t", "derived", expr="close-delay(close,1)", alias="price_change_t")

# ============ IT-261 基因子映射：反转/波动率（短周期风格基础）============
# 数据源铁律：与既有基线约定保持非矛盾——动量=momentum_ret=行情日收益(涨跌幅)，
#   因此反转(短期收益反向)= -momentum_ret；波动率=20日滚动收益标准差(行业标准近似)。
#   两者均为真实可算派生，经 编译/字段依赖/真实IC/常量守卫 四重把关，绝不造假。
_mk("reversal", "derived", expr="-1*momentum_ret", alias="reversal")
_mk("volatility", "derived", expr="std(ret,20)", alias="volatility")

# ============ IT-253 新数据源字段扩围 v1（quant.duckdb 实查确认存在，PIT 对齐）============
# 数据源铁律：
#   ① 业绩报表/业绩预告/股东人数/限售解禁 按「公告日期/解禁日期」ASOF 前推（PIT 正确，
#      公告前不可知 → 前推期不产生值，杜绝未来函数）。
#   ② 北向持股市值/大宗交易 按「交易日期」精确日匹配（缺=NaN，绝不前推伪造连续值）。
#   ③ 任何含未来语义的列（限售解禁.解禁后20日收益 等）绝不注册——注册即引入未来函数。
#   ④ 业绩预告为多行（多预测指标）→ 注册前按 公告日期 取末行归一，绝不复制行数污染面板。

# 业绩报表（财务.业绩报表，ASOF 公告日期；同比/环比/ROE/毛利率 直接可用原口径）
_REPORT_COLS = {
    "eps_report": "每股收益", "revenue_report": "营业收入",
    "net_profit_report": "净利润", "roe_report": "净资产收益率",
    "gross_margin_report": "销售毛利率", "ocf_report": "每股经营现金流",
    "revenue_yoy_report": "营收同比增长", "revenue_qoq_report": "营收环比增长",
    "net_profit_yoy_report": "净利润同比增长", "net_profit_qoq_report": "净利润环比增长",
}
for _t in _REPORT_COLS:
    _mk(_t, "asof", asof_table="财务.业绩报表", asof_col=_REPORT_COLS[_t], asof_key="公告日期")

# 业绩预告（财务.业绩预告，ASOF 公告日期；数值口径直接可用）
_FORECAST_COLS = {
    "forecast_change_amplitude": "业绩变动幅度", "forecast_value": "预测数值",
    "forecast_prev_value": "上年同期值",
}
for _t in _FORECAST_COLS:
    _mk(_t, "asof", asof_table="财务.业绩预告", asof_col=_FORECAST_COLS[_t], asof_key="公告日期")

# IT-279 业绩预告类型族（财务.业绩预告，ASOF 公告日期；类型→打分是**确定性行内映射**）
#   口径来源：因子库 FC0176「业绩预告类型因子」定义原文
#     「预增=1, 略增=0.6, 扭亏=0.8, 续盈=0.4, 略减=-0.2, 预减=-0.6, 续亏/首亏=-1」
#   库内实际取值还含 增亏/减亏/不确定 三类，按同一单调尺度**如实补齐**并标注为扩展：
#     增亏=-0.8（亏损扩大，差于预减）、减亏=0.2（亏损收窄但未转盈）、不确定=0（无方向信息）
#   铁律：① 只认「预测指标 LIKE '%净利润%'」的行，避免营收预告与净利预告串味；
#        ② 非净利润行输出 NULL（不参与 ASOF 前推），营收预告不会污染该列；
#        ③ 纯行内 CASE 映射，不跨行、不聚合、不排序 → 无未来函数。
_FORECAST_TYPE_SCORE_SQL = (
    'CASE WHEN f."预测指标" LIKE \'%净利润%\' THEN '
    'CASE f."预告类型" '
    "WHEN '预增' THEN 1.0 WHEN '略增' THEN 0.6 WHEN '扭亏' THEN 0.8 WHEN '续盈' THEN 0.4 "
    "WHEN '略减' THEN -0.2 WHEN '预减' THEN -0.6 WHEN '续亏' THEN -1.0 WHEN '首亏' THEN -1.0 "
    "WHEN '增亏' THEN -0.8 WHEN '减亏' THEN 0.2 WHEN '不确定' THEN 0.0 "
    "ELSE NULL END END"
)
_FORECAST_IS_TURNAROUND_SQL = (
    'CASE WHEN f."预测指标" LIKE \'%净利润%\' THEN '
    "(CASE WHEN f.\"预告类型\" = '扭亏' THEN 1.0 ELSE 0.0 END) ELSE NULL END"
)
_mk("forecast_type_score", "asof", asof_table="财务.业绩预告", asof_col="forecast_type_score",
    asof_key="公告日期", asof_expr=_FORECAST_TYPE_SCORE_SQL)
_mk("forecast_is_turnaround", "asof", asof_table="财务.业绩预告", asof_col="forecast_is_turnaround",
    asof_key="公告日期", asof_expr=_FORECAST_IS_TURNAROUND_SQL)

# 股东人数（事件.股东人数，ASOF 公告日期）
_HOLDER_COLS = {
    "holder_count_q": "本次股东户数", "holder_count_prev": "上次股东户数",
    "holder_count_change": "股东户数变化", "holder_count_change_ratio": "股东户数变化比例",
    "holder_avg_mcap": "户均持股市值", "holder_avg_shares": "户均持股数量",
}
for _t in _HOLDER_COLS:
    _mk(_t, "asof", asof_table="事件.股东人数", asof_col=_HOLDER_COLS[_t], asof_key="公告日期")

# 限售解禁（事件.限售解禁，ASOF 解禁日期；绝不注册「解禁后20日收益」等未来列）
_UNLOCK_COLS = {
    "unlock_shares": "解禁股数", "unlock_shares_actual": "实际解禁股数",
    "unlock_mcap_actual": "实际解禁市值", "unlock_ratio_pre": "解禁前占比",
}
for _t in _UNLOCK_COLS:
    _mk(_t, "asof", asof_table="事件.限售解禁", asof_col=_UNLOCK_COLS[_t], asof_key="解禁日期")

# 北向持股市值（资金流.北向持股市值，精确日匹配）
_NORTH_COLS = {
    "north_holding_value": "持股市值", "north_holding_shares": "持股数量",
    "north_holding_ratio": "持股数量",
}
for _t in _NORTH_COLS:
    _mk(_t, "daily", daily_table="资金流.北向持股市值", daily_col=_NORTH_COLS[_t], daily_key="交易日期")
# 北向持股占比（无直接列 → 用 持股数量/流通股本 派生，语义真实）
_mk("north_holding_ratio", "derived", expr="north_holding_shares/float_share", alias="north_holding_ratio")

# 大宗交易（事件.大宗交易，精确日匹配；多笔同日 → 取末笔，绝不复制行数）
_BLOCK_COLS = {
    "block_trade_price": "成交价", "block_trade_volume": "成交量",
    "block_trade_amount": "成交总额", "block_trade_premium": "溢价率",
    "block_trade_discount": "折溢率", "block_trade_ratio_mcap": "成交总额/流通市值",
}
for _t in _BLOCK_COLS:
    _mk(_t, "daily", daily_table="事件.大宗交易", daily_col=_BLOCK_COLS[_t], daily_key="交易日期")

# 会计指标（若财务季报无则用时间序列）——保证能 PIT
for _k2 in ["roa", "gross_margin", "net_margin"]:
    pass

# ==================== IT-271 数据源扩围：宏观/市场宽度/涨停细节/北向个股 ====================
# 铁律：全部映射真实存在的表列（本批已逐列实查 quant.duckdb information_schema 核对，
#       严禁为凑数造列）。宏观与市场宽度是「市场级」序列 → 用 macro 类型按日期 ASOF
#       广播到每只股票：指标在其公布时点前不可知，ASOF（取最近一次已公布读数）保证
#       任一交易日只看得到当时已知的信息，杜绝未来函数。
_MACRO_COLS = {
    # 字段名 → (表, 日期列, 取值列, [过滤列, 过滤值])
    "cpi_yoy":          ("宏观.居民消费价格指数", "交易日期", "CPI同比"),
    "cpi_mom":          ("宏观.居民消费价格指数", "交易日期", "CPI环比"),
    "ppi_yoy":          ("宏观.居民消费价格指数", "交易日期", "PPI同比"),
    "ppi_mom":          ("宏观.居民消费价格指数", "交易日期", "PPI环比"),
    "pmi_mfg":          ("宏观.采购经理指数", "月份", "制造业PMI"),
    "pmi_mfg_yoy":      ("宏观.采购经理指数", "月份", "制造业同比"),
    "pmi_nonmfg":       ("宏观.采购经理指数", "月份", "非制造业PMI"),
    "gdp_yoy":          ("宏观.国内生产总值", "季度", "GDP同比"),
    "gdp_abs":          ("宏观.国内生产总值", "季度", "GDP绝对值"),
    "ind_prod_yoy":     ("宏观.工业增加值", "月份", "同比"),
    "ind_prod_cum_yoy": ("宏观.工业增加值", "月份", "累计同比"),
    "new_loan_mom":     ("宏观.新增贷款", "月份", "当月新增贷款"),
    "new_loan_yoy":     ("宏观.新增贷款", "月份", "同比"),
    "new_loan_cum":     ("宏观.新增贷款", "月份", "累计"),
    "lpr_1y":           ("宏观.LPR利率", "交易日期", "LPR1年"),
    "lpr_5y":           ("宏观.LPR利率", "交易日期", "LPR5年"),
    # 国债收益率同表含三条曲线 → 必须按「曲线名称」过滤，只取国债曲线，绝不混用信用债
    "bond_yield_10y":   ("宏观.国债收益率", "交易日期", "10年", "曲线名称", "中债国债收益率曲线"),
    "bond_yield_1y":    ("宏观.国债收益率", "交易日期", "1年", "曲线名称", "中债国债收益率曲线"),
    "bond_yield_3m":    ("宏观.国债收益率", "交易日期", "3月", "曲线名称", "中债国债收益率曲线"),
    "m1_yoy":           ("宏观.货币供应量", "交易日期", "M1同比"),
    "m2_yoy":           ("宏观.货币供应量", "交易日期", "M2同比"),
    "m1_money":         ("宏观.货币供应量", "交易日期", "M1货币"),
    "m2_money":         ("宏观.货币供应量", "交易日期", "M2货币"),
    "social_financing": ("宏观.社会融资", "交易日期", "社会融资规模增量"),
    "ppi_yoy_gj":       ("宏观.工业生产者价格指数", "月份", "同比"),
    # 市场宽度（行情.市场概览，日频市场级）
    "mkt_limit_up_count":   ("行情.市场概览", "交易日期", "涨停家数"),
    "mkt_max_streak":       ("行情.市场概览", "交易日期", "最大连板数"),
    "mkt_streak_ge2":       ("行情.市场概览", "交易日期", "连板大于等于2"),
    "mkt_limit_up_rate":    ("行情.市场概览", "交易日期", "涨停率"),
    "mkt_total_amount":     ("行情.市场概览", "交易日期", "总成交额"),
    "mkt_money_net_inflow": ("行情.市场概览", "交易日期", "资金净流入"),
}
for _t, _spec in _MACRO_COLS.items():
    _mk(_t, "macro", macro_table=_spec[0], macro_date=_spec[1], macro_col=_spec[2],
        macro_filter=_spec[3] if len(_spec) > 3 else None,
        macro_filter_val=_spec[4] if len(_spec) > 4 else None)

# 涨停板细节（资金流.涨停板，精确日匹配）——封单/开板是打板承接强度核心口径
_LIMIT_DETAIL = {
    "limit_up_open_times": "开板次数", "limit_up_seal_amount": "封单金额",
    "limit_up_seal_volume": "封单量",
}
for _t in _LIMIT_DETAIL:
    _mk(_t, "daily", daily_table="资金流.涨停板", daily_col=_LIMIT_DETAIL[_t], daily_key="交易日期")

# 涨停统计（资金流.涨停统计，精确日匹配）：跌停与连板口径补齐
_mk("limit_down", "daily", daily_table="资金流.涨停统计", daily_col="是否跌停", daily_key="交易日期")
_mk("limit_up_flag", "daily", daily_table="资金流.涨停统计", daily_col="是否涨停", daily_key="交易日期")
_mk("limit_up_streak_d", "daily", daily_table="资金流.涨停统计", daily_col="连续涨停天数", daily_key="交易日期")

# 北向个股明细（资金流.北向个股明细，精确日匹配；个股级持股与当日增减持）
_NORTH_DETAIL = {
    "north_hold_shares": "持股数量", "north_hold_value": "持股市值",
    "north_hold_ratio": "持股占比", "north_add_shares": "当日增持股数",
    "north_add_amount": "当日增持资金", "north_value_change": "当日市值变化",
}
for _t in _NORTH_DETAIL:
    _mk(_t, "daily", daily_table="资金流.北向个股明细", daily_col=_NORTH_DETAIL[_t], daily_key="交易日期")

# 质押笔数（资金流.股权质押）
_mk("pledge_deal_count", "daily", daily_table="资金流.股权质押", daily_col="质押笔数", daily_key="交易日期")
# 限售股质押数（质押结构：限售股质押占比高 → 平仓压力）
_mk("pledge_restricted_shares", "daily", daily_table="资金流.股权质押",
    daily_col="限售股质押数", daily_key="交易日期")

# 申万一级行业（SCD）：由 build_panel 在需要行业内分组时按 生效日期 ASOF 接入为分组键，
#   非数值字段 → 不进 FIELD（避免被当数值列参与算术），仅作 cross_ind 算子的分组依据。
#   （行业分类无未来函数：生效日期当天及以后才使用该归属。）

# ============================================================
# 二、算子引擎（向量化）
# ============================================================

def div0(a, b):
    if isinstance(b, pd.Series):
        b = b.replace(0, np.nan)
    elif isinstance(b, np.ndarray):
        b = np.where(b == 0, np.nan, b)
    with np.errstate(divide="ignore", invalid="ignore"):
        return pd.Series(a) / pd.Series(b)


def _group_apply(panel, s, fn):
    tmp = pd.DataFrame({"g": pd.Series(panel.code).astype(str), "v": s.to_numpy()})
    return tmp.groupby("g")["v"].transform(fn).to_numpy()


def _group_shift(panel, s, n):
    tmp = pd.DataFrame({"g": pd.Series(panel.code).astype(str), "v": s.to_numpy()})
    return tmp.groupby("g")["v"].shift(n).to_numpy()


def _ts(panel, s, win, how, q=None):
    # IT-279 时序分位算子（历史 VaR 因子族）：ts_quantile(X, win, q) = 窗口内 q 分位（线性插值）。
    #   语义诚实性：分位只在**当窗已实现收益**内取，绝不使用窗口外/未来数据。
    if how == "ts_quantile":
        w = int(win) if win else 20
        qq = 0.05 if q is None else float(q)
        if not (0.0 < qq < 1.0):
            raise FormulaError(f"ts_quantile 分为必须在 (0,1)：{qq}")
        return _group_apply(
            panel, s, lambda x: x.rolling(w, min_periods=max(2, w // 2)).quantile(qq))
    # IT-279 下行偏度算子（负偏度溢价因子族）：只对窗口内 **负收益子样本** 计算偏度。
    #   定义（Kumar 下行偏度 / 崩盘风险暴露）：skew_neg = (E[y³]−3E[y]E[y²]+2E[y]³)/(E[y²]−E[y]²)^1.5，
    #   其中 y 仅在 y<0 的样本上取值（正收益不进入矩计算）。
    #   实现为滚动加权矩的解析式（非逐窗 Python apply），与子样本偏度定义等价且可向量化；
    #   样本数不足（<max(3, w//3)）如实输出 NaN，绝不外推。
    # IT-279 RSI 相对强弱指标（Wilder 1975 标准定义，通达信/主流通用口径）：
    #   RS = 平均涨幅 / 平均跌幅（Wilder 平滑＝alpha=1/win 的 EWM），RSI = 100 − 100/(1+RS)。
    #   确定性、只用窗口内已实现价 → 无未来函数；min_periods=win 暖机不足如实 NaN。
    if how == "rsi":
        w = int(win) if win and int(win) > 1 else 14

        def _rsi(x):
            d = x.astype(float).diff()
            up = d.clip(lower=0.0)
            dn = (-d).clip(lower=0.0)
            au = up.ewm(alpha=1.0 / w, adjust=False, min_periods=w).mean()
            ad = dn.ewm(alpha=1.0 / w, adjust=False, min_periods=w).mean()
            rs = au / ad.replace(0.0, np.nan)
            return 100.0 - 100.0 / (1.0 + rs)
        return _group_apply(panel, s, _rsi)
    if how == "ts_dskew":
        w = int(win) if win and int(win) > 2 else 60
        mp = max(3, w // 3)

        def _dskew(x):
            y = x.astype(float)
            neg = y < 0
            yy = y.where(neg, 0.0)
            n = neg.astype(float).rolling(w, min_periods=1).sum()
            s1 = yy.rolling(w, min_periods=1).sum()
            s2 = (yy * yy).rolling(w, min_periods=1).sum()
            s3 = (yy * yy * yy).rolling(w, min_periods=1).sum()
            m1 = s1 / n
            m2 = s2 / n
            m3 = s3 / n
            var = m2 - m1 * m1
            sk = (m3 - 3.0 * m1 * m2 + 2.0 * m1 ** 3) / var.pow(1.5)
            return sk.where(n >= mp)
        return _group_apply(panel, s, _dskew)
    if win is None or int(win) <= 1:
        if how == "delay":
            return _group_shift(panel, s, 1)
        # IT-260：ret(X,1)/mom(X,1)/yoy(X,1) 一阶相对变化 = 当期/前一期 − 1，
        # 原捷径对 win=1 直接返回恒等序列会造成 ret(close,1) 语义错误（FC2666 类）。
        if how in ("mom", "ret", "yoy"):
            return _group_apply(panel, s, lambda x: x / x.shift(1) - 1)
        return s.to_numpy()
    win = int(win)
    fn = {
        "mean": lambda x: x.rolling(win, min_periods=1).mean(),
        "std": lambda x: x.rolling(win, min_periods=1).std(),
        "max": lambda x: x.rolling(win, min_periods=1).max(),
        "min": lambda x: x.rolling(win, min_periods=1).min(),
        "sum": lambda x: x.rolling(win, min_periods=1).sum(),
        "median": lambda x: x.rolling(win, min_periods=1).median(),
        "delay": lambda x: x.shift(win),
        "delta": lambda x: x - x.shift(win),
        "ts_max": lambda x: x.rolling(win, min_periods=1).max(),
        "ts_min": lambda x: x.rolling(win, min_periods=1).min(),
        "var": lambda x: x.rolling(win, min_periods=2).var(),
        "skew": lambda x: x.rolling(win, min_periods=max(3, win // 2)).skew(),
        "kurt": lambda x: x.rolling(win, min_periods=max(4, win // 2)).kurt(),
        # IT-250 时序算子扩围：同比/动量/条件计数/极值位置
        "yoy": lambda x: x / x.shift(win) - 1,
        "mom": lambda x: x / x.shift(win) - 1,
        "count": lambda x: x.rolling(win, min_periods=1).sum(),
        "ts_argmax": lambda x: x.rolling(win, min_periods=2).apply(
            lambda w: float(np.nanargmax(w)) if np.isfinite(w).any() else np.nan, raw=True),
        "ts_argmin": lambda x: x.rolling(win, min_periods=2).apply(
            lambda w: float(np.nanargmin(w)) if np.isfinite(w).any() else np.nan, raw=True),
    }.get(how)
    if how == "ts_rank":
        # raw=False：w 为 Series 才能 .rank(pct=True)（raw=True 传 numpy 数组会 AttributeError）。
        # 取窗口内最新值的百分位排名，nan 参与时 rank 保留为 NaN，语义正确。
        fn = lambda x: x.rolling(win, min_periods=max(2, win // 2)).apply(
            lambda w: w.rank(pct=True).iloc[-1] if len(w) else np.nan, raw=False)
    if how == "ema":
        def _ema(x):
            return x.ewm(span=win, adjust=False, min_periods=1).mean()
        return _group_apply(panel, s, _ema)
    if how == "decay_linear":
        # WorldQuant decay_linear(X,d)：权重线性衰减 d,d-1,...,1 归一化的滚动加权均值
        _ew = np.arange(win, dtype=float) + 1.0  # [1..win] 权重，越近越大需反序
        weights = _ew[::-1].copy()               # [win..1]，距当前越近权重越大
        weights = weights / weights.sum()

        def _dl(x):
            return x.rolling(win, min_periods=1).apply(
                lambda w: float(np.nansum(w * weights[-len(w):]) / max(np.nansum(weights[-len(w):]), 1e-12))
                if len(w) else np.nan, raw=True)
        return _group_apply(panel, s, _dl)
    if fn is None:
        raise FormulaError(f"未知时序算子 {how}")
    return _group_apply(panel, s, fn)


def _cross(panel, s, how):
    g = pd.DataFrame({"d": panel.date, "v": s.to_numpy()})
    if how == "rank":
        return g.groupby("d")["v"].transform(lambda x: x.rank(pct=True, method="average")).to_numpy()
    if how == "zscore":
        def _z(x):
            x = x.astype(float)
            m = float(x.mean())
            sd = float(x.std())
            if not sd or sd != sd:
                return x * np.nan
            return (x - m) / sd
        return g.groupby("d")["v"].transform(_z).to_numpy()
    # IT-250 横截面统计扩围
    if how == "cs_mean":
        return g.groupby("d")["v"].transform(lambda x: x.mean()).to_numpy()
    if how == "cs_median":
        return g.groupby("d")["v"].transform(lambda x: x.median()).to_numpy()
    if how == "cs_std":
        return g.groupby("d")["v"].transform(lambda x: x.std()).to_numpy()
    if how == "sum":
        return g.groupby("d")["v"].transform(lambda x: x.sum(min_count=1)).to_numpy()
    if how == "cs_normalize":
        def _nz(x):
            x = x.astype(float)
            m = float(x.mean())
            sd = float(x.std())
            if not sd or sd != sd:
                return x * np.nan
            return (x - m) / sd
        return g.groupby("d")["v"].transform(_nz).to_numpy()
    if how == "winsorize":
        def _wz(x):
            x = x.astype(float)
            q1 = float(x.quantile(0.01))
            q99 = float(x.quantile(0.99))
            return x.clip(q1, q99)
        return g.groupby("d")["v"].transform(_wz).to_numpy()
    raise FormulaError(f"未知横截面算子 {how}")


def _cross_by_ind(panel, s, how):
    """行业内横截面算子：在「同一交易日 × 同一申万一级行业」内做 rank/zscore/demean。

    语义（行业中性化族因子 FC1842 等）：把因子值在行业内比较，剥离行业整体水平差异，
    得到「行业内相对位置」。铁律：
      ① 分组键为申万一级行业名（SCD ASOF 接入，生效日期当天起生效，无未来函数）；
      ② 行业归属缺失（未分类/未上市期）的样本 → 输出 NaN，绝不并入任何行业桶（不造假）；
      ③ 分组内有效样本 < 3 → 该组输出 NaN（统计量无意义，拒绝编造）。
    """
    ind = panel.cols.get("__ind_name")
    if ind is None:
        raise FormulaError("行业内算子缺少行业分类数据（未接入申万行业）")
    g = pd.DataFrame({"d": pd.Series(panel.date).to_numpy(),
                      "i": pd.Series(ind).astype(str).to_numpy(),
                      "v": s.to_numpy()})
    g["v"] = pd.to_numeric(g["v"], errors="coerce")
    # 行业缺失（NaN/空串/'nan'/'None'）标记为独立无效组 → 结果置 NaN
    bad = g["i"].isna() | g["i"].isin(["", "nan", "None", "NaN"])
    g.loc[bad, "i"] = "__NA__"

    def _apply(df):
        if df.name == "__NA__":
            return df * np.nan
        if df.notna().sum() < 3:
            return df * np.nan
        if how == "rank":
            return df.rank(pct=True, method="average")
        if how == "zscore":
            m = float(df.mean()); sd = float(df.std())
            if not sd or sd != sd:
                return df * np.nan
            return (df - m) / sd
        if how == "demean":
            return df - float(df.mean())
        if how == "sum":
            return df.sum(min_count=1)
        if how == "median":
            return df.median()
        if how == "mean":
            return df.mean()
        raise FormulaError(f"未知行业内算子 {how}")

    return g.groupby(["d", "i"])["v"].transform(_apply).to_numpy()


def _corr(panel, a, b, win):
    tmp = pd.DataFrame({"g": pd.Series(panel.code).astype(str),
                        "a": a.to_numpy(), "b": b.to_numpy()})
    if win and int(win) > 2:
        win = int(win)
        fn = lambda df: df["a"].rolling(win, min_periods=3).corr(df["b"])
    else:
        fn = lambda df: df["a"].rolling(min_periods=3).corr(df["b"])
    return tmp.groupby("g").apply(fn).to_numpy()


def _cov(panel, a, b, win):
    """滚动协方差（双序列组内滚动）。win<=2 或未给 → 全样本(最小3)协方差。"""
    tmp = pd.DataFrame({"g": pd.Series(panel.code).astype(str),
                        "a": a.to_numpy(), "b": b.to_numpy()})
    if win and int(win) > 2:
        win = int(win)
        fn = lambda df: df["a"].rolling(win, min_periods=3).cov(df["b"])
    else:
        fn = lambda df: df["a"].rolling(min_periods=3).cov(df["b"])
    return tmp.groupby("g").apply(fn).to_numpy()


def _dslope(panel, y, x, win):
    """IT-279 下行贝塔（Ang-Chen-Xing 2006）：仅用 **市场下跌（X<0）** 样本估计的 OLS 斜率。

    定义：β⁻ = Cov(Y, X | X<0) / Var(X | X<0)。
    实现：子样本一阶/二阶矩用「滚动加权和」解析表达（与逐窗子样本回归数学等价），
         避免逐窗 Python 循环；有效子样本数 < max(3, win/3) 时如实输出 NaN，绝不外推。
    数据诚实性：窗口只用当日及之前（rolling 右对齐），无未来函数。
    """
    w = int(win) if win and int(win) > 2 else 250
    tmp = pd.DataFrame({"g": pd.Series(panel.code).astype(str),
                        "y": pd.Series(y).to_numpy(float),
                        "x": pd.Series(x).to_numpy(float)})
    mp = max(3, w // 3)

    def _f(df):
        xs0 = df["x"]
        ys0 = df["y"]
        mask = (xs0 < 0) & ys0.notna() & xs0.notna()
        m = mask.astype(float)
        xs = xs0.where(mask, 0.0)
        ys = ys0.where(mask, 0.0)
        n = m.rolling(w, min_periods=1).sum()
        sx = xs.rolling(w, min_periods=1).sum()
        sy = ys.rolling(w, min_periods=1).sum()
        sxx = (xs * xs).rolling(w, min_periods=1).sum()
        sxy = (xs * ys).rolling(w, min_periods=1).sum()
        num = sxy - sx * sy / n
        den = sxx - sx * sx / n
        return (num / den).where(n >= mp)

    res = tmp.groupby("g").apply(_f)
    if isinstance(res.index, pd.MultiIndex):
        res.index = res.index.droplevel(0)
    return res.reindex(tmp.index).to_numpy()


def _regress(panel, a, b, win, which):
    """滚动窗口一元线性回归：Y(operands[0]) 对 X(operands[1])。
    which: slope(斜率) / alpha(截距) / resid(最新点残差) / r2(拟合优度)。
    每只股票独立滚动窗口（win 默认 60），窗口内 ≥3 个有限点才输出，无未来函数。
    """
    win = int(win) if win and int(win) > 2 else 60
    # ---- IT-279 快路径（slope/r2）：向量化等价实现 ----
    #   动机：慢路径是「每股×每日」双层 Python 循环，单因子物化需数分钟（IT-279 新增的
    #   宏观贝塔族概念会大量使用 reg_slope，慢路径不可承受）。数学等价性证明：
    #     ① OLS 含截距斜率 slope = Cov(Y,X)/Var(X)（与慢路径 sxy/sxx 完全一致）；
    #     ② 含截距回归的 R² = Corr(Y,X)²（1−SSres/SStot 的等价形式）。
    #   窗口与最小样本数严格沿用慢路径（min_periods=3），NaN 由 pandas 成对处理 → 无未来函数。
    #   铁律：alpha/resid 语义含「最新有限点」细节，仍走原慢路径，绝不改动其行为。
    if which in ("slope", "r2"):
        tmp = pd.DataFrame({"g": pd.Series(panel.code).astype(str).to_numpy(),
                            "a": pd.Series(a).to_numpy(float),
                            "b": pd.Series(b).to_numpy(float)})
        if which == "slope":
            def _f(df):
                vb = df["b"].rolling(win, min_periods=3).var()
                return df["a"].rolling(win, min_periods=3).cov(df["b"]) / vb.replace(0.0, np.nan)
        else:
            def _f(df):
                return df["a"].rolling(win, min_periods=3).corr(df["b"]) ** 2
        res = tmp.groupby("g").apply(_f)
        if isinstance(res.index, pd.MultiIndex):
            res.index = res.index.droplevel(0)
        return res.reindex(tmp.index).to_numpy()
    a = pd.Series(a).to_numpy(float)
    b = pd.Series(b).to_numpy(float)
    codes = pd.Series(panel.code).astype(str).to_numpy()
    out = np.full(len(panel.date), np.nan)
    idx_map = {}
    for i, c in enumerate(codes):
        idx_map.setdefault(c, []).append(i)
    for c, idxs in idx_map.items():
        xs = b[idxs]
        ys = a[idxs]
        n = len(idxs)
        for j in range(n):
            j0 = max(0, j - win + 1)
            xw = xs[j0:j + 1]
            yw = ys[j0:j + 1]
            m = np.isfinite(xw) & np.isfinite(yw)
            if int(m.sum()) < 3:
                continue
            xv = xw[m]
            yv = yw[m]
            xm = float(xv.mean())
            ym = float(yv.mean())
            sxx = float(((xv - xm) ** 2).sum())
            if sxx < 1e-12:
                continue
            sxy = float(((xv - xm) * (yv - ym)).sum())
            slope = sxy / sxx
            alpha = ym - slope * xm
            if which == "slope":
                out[idxs[j]] = slope
            elif which == "alpha":
                out[idxs[j]] = alpha
            elif which == "r2":
                ss_res = float(((yv - (alpha + slope * xv)) ** 2).sum())
                ss_tot = float(((yv - ym) ** 2).sum())
                out[idxs[j]] = 1.0 - ss_res / ss_tot if ss_tot > 1e-12 else np.nan
            else:  # resid：最新有限点残差
                k = int(np.flatnonzero(m)[-1])
                out[idxs[j]] = yv[k] - (alpha + slope * xv[k])
    return out


# ============================================================
# 三、公式提取：从半白话 FC 定义抽出可自动求值算式
# ============================================================

def _ternary_to_where(s: str) -> str:
    """把 `cond ? a : b` 三元表达式转成函数形 `where(cond, a, b)`（编译器支持）。
    用括号深度扫描定位顶层 `?` 与配对的顶层 `:`，cond/a/b 各自递归（支持嵌套三元）。
    找不到配对 `:` 时原样返回（放弃，交由后续关卡拒绝，绝不造假）。
    """
    i = 0
    while i < len(s):
        if s[i] != "?":
            i += 1
            continue
        depth = 0
        qi = 1  # 当前 '?' 之后待配对的 '?'
        colon = -1
        for k in range(i + 1, len(s)):
            ch = s[k]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif ch == "?" and depth == 0:
                qi += 1
            elif ch == ":" and depth == 0:
                qi -= 1
                if qi == 0:
                    colon = k
                    break
        if colon == -1:
            return s
        # cond 起点：'?' 前最近的平衡括号组起点，否则前一个顶层分隔符之后（含串首）
        start = i
        if s[i - 1] == ")":
            b = 0
            for k in range(i - 1, -1, -1):
                if s[k] == ")":
                    b += 1
                elif s[k] == "(":
                    b -= 1
                    if b == 0:
                        start = k
                        break
        else:
            b = 0
            for k in range(i - 1, -1, -1):
                ch = s[k]
                if ch == ")":
                    b += 1
                elif ch == "(":
                    b -= 1
                elif b == 0 and ch in ",;+*-/^":
                    start = k + 1
                    break
            if b == 0 and all(s[j] not in ",;+*-/^" for j in range(s[:i].rfind(",") + 1, i)):
                start = 0
        cond = s[start:i].strip()
        a = s[i + 1:colon].strip()
        # b 的终点：配对的 ':' 之后到下一个顶层分隔符 / 括号闭合（depth 从 0 起）
        dep = 0
        end = len(s)
        for k in range(colon + 1, len(s)):
            ch = s[k]
            if ch == "(":
                dep += 1
            elif ch == ")":
                dep -= 1
                if dep < 0:
                    end = k
                    break
            elif ch == "," and dep == 0:
                end = k
                break
            elif ch == ";" and dep == 0:
                end = k
                break
        b = s[colon + 1:end].strip()
        cond = _ternary_to_where(cond)
        a = _ternary_to_where(a)
        b = _ternary_to_where(b)
        repl = f"where({cond},{a},{b})"
        s = s[:start] + repl + s[end:]
        i = start + len(repl)
    return s


def _preprocess_formula(s: str) -> str:
    """公式预处理：数学符号/下标/绝对值/区间累计/连接词 → 标准可解析 ASCII 形态。

    必须在 _strip_cjk 之前调用（依赖中文括号/下标形态未剥离时才能命中）。
    处理完仍保留中文（交给 translate_prose 翻译），只是把结构性符号标准化。
    """
    if not s:
        return s
    f = str(s)
    for a, b in [("×", "*"), ("÷", "/"), ("−", "-"), ("－", "-"), ("＝", "="),
                 ("＜", "<"), ("＞", ">"), ("≤", "<="), ("≥", ">="), ("≠", "!="),
                 ("（", "("), ("）", ")"), ("【", "("), ("】", ")"), ("［", "("), ("］", ")"),
                 ("∑", "sum("), ("Σ", "sum("), ("√", "sqrt("),
                 ("，", ","), ("、", ","), ("；", ";"), ("：", ";"),
                 ("π", "3.14159"),
                 # 中点/乘法点（CNE/Barra 公式 `3·流通市值` 的乘法）：U+00B7·, U+22C5⋅
                 # 必须在括号中文剥离( _strip_cjk )之前标准化，否则被剥成空格粘连 tokens
                 ("·", "*"), ("⋅", "*")]:
        f = f.replace(a, b)
    # 百分号剥离（百分比注释，非字段；% 在公式里常是"百分比"说明）
    f = re.sub(r"%", " ", f)
    # 连接词 → 段分隔符（让 extract 的多候选切分可靠）
    for w in ["或者说", "或者", "或则", "也可", "也可以", "另可", "或者取", "或取",
              "以及", "另外", "此外", "也可用", "即", "也就是", "其中",
              "并且", "而且", "同时", "随后", "然后", "其中"]:
        f = f.replace(w, ";")
    # 且/与/和 → 段分隔符（条件连接，如 "一字板 且 涨停" → 两段独立信号）
    # 铁律：不替换「并」——"并购/合并"等词含并，无差别替换会拆词破坏语义。
    f = f.replace("且", ";").replace("或", ";").replace("和", ";")
    # sg&a（销售管理费用）词形：& 不在 tokenizer 里，先整词归一为 sg_a（FIELD 已映射）
    f = re.sub(r"sg\s*&\s*a", "sg_a", f, flags=re.IGNORECASE)
    f = re.sub(r"SG\s*&\s*A", "sg_a", f)
    # r&d（研发）词形：r&d_expense → rd_expense（FIELD 已映射研发费用）；r&d → rd（FIELD 派生）
    f = re.sub(r"r\s*&\s*d(?=\s*_?\s*expense|expense)", "rd", f, flags=re.IGNORECASE)
    f = re.sub(r"r\s*&\s*d", "rd", f, flags=re.IGNORECASE)
    # 其余 & → 段分隔符（"X&Y" 白话连接）
    f = f.replace("&", ";")
    # 绝对值 |X| → abs(X)。v2：括号平衡扫描，支持内嵌带公式括号的 |(A-B)/abs(B)|（CON_*_CHG60
    # 族 FC7179/7200 等），绝不像 v1 只认无括号内嵌而漏掉带括号复合式。
    def _absify(s: str) -> str:
        out, i, L = [], 0, len(s)
        while i < L:
            if s[i] == "|":
                depth, j = 0, i + 1
                while j < L:
                    if s[j] == "(":
                        depth += 1
                    elif s[j] == ")":
                        depth -= 1
                    elif s[j] == "|" and depth == 0:
                        break
                    j += 1
                if j < L and j > i + 1 and depth == 0:
                    # 配对成立：|内| → abs(内)，仅当内层已无裸竖线（避免半拉子括号错配）
                    inner = s[i + 1:j]
                    if "|" not in inner:
                        out.append("abs(" + inner + ")")
                        i = j + 1
                        continue
            out.append(s[i])
            i += 1
        return "".join(out)
    for _ in range(3):
        nxt = _absify(f)
        if nxt == f:
            break
        f = nxt
    # 下标区间累计：ret[t−2]至ret[t−12] → sum(delay(ret,2),11)
    def _rep_span(m):
        X, a, b = m.group(1), int(m.group(2)), int(m.group(3))
        if b > a:
            return f"sum(delay({X},{a}),{b - a + 1})"
        return f"delay({X},{a})"
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*\[\s*t\s*[-−]\s*(\d{1,3})\s*\]\s*"
        r"(?:至|到|—|～|~|\.\.)\s*\1\s*\[\s*t\s*[-−]\s*(\d{1,3})\s*\]",
        _rep_span, f)
    # 单点下标：X[t−N] → delay(X,N)；X[t] → X
    f = re.sub(r"([a-zA-Z_]\w*)\s*\[\s*t\s*[-−]\s*(\d{1,3})\s*\]",
               lambda m: f"delay({m.group(1)},{m.group(2)})", f)
    f = re.sub(r"([a-zA-Z_]\w*)\s*\[\s*t\s*\]", r"\1", f)
    # 字段后缀下标：仅认「花括号下标」与「下划线+t+数字」两种明确形态。
    # 铁律：绝不能用 \{?\s*t\s*\}? 这种花括号可选的形态——正则回溯会把
    # market_cap→marke_cap、total_assets→total_asses、net_profit_ttm→net_profit_tm、
    # ret→re 等字段名尾部的字母 t 吞掉，导致字段脱词全部判「需人译」。
    #   X_{t−N} / X{t−N} → delay(X,N)（非贪婪捕获 + 显式 _?，防尾巴下划线吞入字段名）
    f = re.sub(r"([a-zA-Z_]\w*?)(?:_)?\{\s*t\s*[-−]\s*(\d{1,3})\s*\}",
               r"delay(\1,\2)", f)
    #   X_{t} / X{t} → X（无数字下标=当期本体）
    f = re.sub(r"([a-zA-Z_]\w*?)(?:_)?\{\s*t\s*\}", r"\1", f)
    #   X_t−N（下划线直连+数字，后须数字边界，防撞字段名如 net_profit_ttm）
    f = re.sub(r"([a-zA-Z_]\w*)_t\s*[-−]\s*(\d{1,3})\b", r"delay(\1,\2)", f)
    #   X_t（无数字，句尾/标点边界）→ X 本体（_t 后是词字符的字段名不受影响）
    f = re.sub(r"([a-zA-Z_]\w*)_t\b", r"\1", f)
    # 求和下标窗口：sum(_{t−a→t−b} 月/周/年收益) → sum(delay(ret,min(a,b)×k),(|a−b|+1)×k)
    #   t-a..t-b 区间共 (|a-b|+1) 期；前导 min(a,b)×k 期延迟，杜绝未来函数。
    #   铁律：'sum(' 后必须紧跟 '_' 下划线形态（∑ 求和下标），绝不误伤真函数 sum(x,n)。
    #   v2 修复：a<b 时（t−2→t−6，跳过最近2月再往前累计）不再是「倒置拒绝」——
    #   这是标准「跳过最近N期」区间累计，起点延迟 min(a,b) 期、窗口 (|a-b|+1) 期。
    #   v1 bug：a>=b 分支写 (b-a)*k+1 为负窗口，sum(delay(ret,42),-83) 编译失败 → 全判需人译。
    def _rep_sumwin(m):
        a, b = int(m.group(1)), int(m.group(2))
        unit, act = m.group(3) or "", m.group(4) or "收益"
        k = _WIN_UNIT.get(unit, 1)
        if act in ("收益", "涨幅", "收益率", "动量", "累计", "累计收益"):
            start, span = min(a, b), abs(a - b) + 1
            return f"sum(delay(ret,{start * k}),{span * k})"
        return m.group(0)
    f = re.sub(
        r"sum\(\s*_\{?\s*t\s*[-−]\s*(\d{1,3})\s*(?:[→至到\-~～]\s*t\s*[-−]\s*(\d{1,3}))?\s*\}?"
        r"\s*(月|周|年|日)?\s*(收益|涨幅|收益率|动量|累计|累计收益)?",
        _rep_sumwin, f)
    # 求和下标定界形态（IT-278 因子全量攻坚）：「Σ_{t=1}^{5} X」→ sum(X, 5)。
    #   ∑/Σ 已在上方替换为 sum(，但 `_{t=1}^{5}` 定界下标无字段前缀，上方规则不命中
    #   → 残留「=1}^{5}」污染（FC0597「RV_5 = Σ_{t=1}^{5} r_t^2」曾得 sum(=1}^{5} r^2)）。
    #   铁律：仅认「sum( 后紧跟 _{t=1}^{N}」定界形态（首尾定界齐全），内容须非空。
    def _rep_sigsum(m):
        N, X = m.group(1), m.group(2).strip()
        if not X or N is None:
            return m.group(0)
        return f"sum({X},{N})"
    f = re.sub(
        r"sum\(\s*_\{?\s*t\s*=\s*1\s*\}?\s*\^\{?\s*(\d{1,3})\s*\}?\s*([^()]*?)\)",
        _rep_sigsum, f)
    # 逆正态 CDF 变换（IT-278）：Φ⁻¹ / Φ−1 / Φ-1( → cs_zscore(。
    #   语义：Φ⁻¹((rank(X)-0.5)/N) 是「秩→正态分位」的逆正态变换（inverse-normal），
    #   行业标准近似 = 横截面 Z 分数（rank 的 zscore）；cs_zscore 直接对 X 做等价变换，
    #   诚实近似口径，绝不造假。编译/字段依赖/IC 三关仍兜底。
    f = f.replace("Φ⁻¹(", "cs_zscore(").replace("Φ−1(", "cs_zscore(").replace("Φ-1(", "cs_zscore(")
    # 裸 r 收益别名（IT-278）：FC05xx 用 r/r_t 表「日收益」（如「std(r_t)×√252」），
    #   _t 下标已被上方规则剥成裸 r，r 非 FIELD → 未知 token。仅在全文无 ret 时把
    #   独立 token r 替换为 ret（r 是 A 股因子语境唯一高频的收益单字母别名）。
    #   铁律：独立 token（前后非词字符），不碰 r 作为字段名前缀（rd_expense/ratio 等）。
    if "ret" not in f and re.search(r"(?<![A-Za-z0-9_])r(?![A-Za-z0-9_])", f):
        f = re.sub(r"(?<![A-Za-z0-9_])r(?![A-Za-z0-9_])", "ret", f)
    # 花括号中文注释：{最近1个月原始收益(负向取反转)} → 剥离。
    # 铁律：仅剥「花括号内含非 ASCII（中文）注释」——纯 ASCII 花括号（集合/下标残留）保留；
    #       下标形态 {t−N}/{t} 已在上方规则消化，此处只清残余中文注释。
    #   注意：圆括号中文说明（(或中位数)）不在预处理剥离——会误伤「ln(近20日均成交额)」这类
    #   中文参数真算式（T17 翻译层需先看到括号内容）；圆括号剥离放到 extract 阶段（翻译后）。
    f = re.sub(r"\{[^{}]*[^\x00-\x7f][^{}]*\}", " ", f)
    # 残留孤立下标标记（t−2、t-12 无字段前缀）→ 剥离
    f = re.sub(r"[-−]\s*t\s*[-−]?\s*\d{1,3}", "", f)
    # 圆括号形态孤立下标：(t−2) / （t-2）→ 剥离（不得是字段前缀 ret(t-2) 之类——
    # 括号内独立 t 下标即时间标记，不是字段）
    f = re.sub(r"[\(\u4e28（]\s*t\s*[-−]\s*\d{1,3}\s*[\)）]", "", f)
    f = re.sub(r"(?<![A-Za-z_])\bt\s*[-−]\s*\d{1,3}\b", "", f)
    # 求和下标残留：sum(_{t−2→t−6}) → sum(（已处理）；兜底剥空
    f = re.sub(r"sum\(\s*_\{?[^)]*?\}?", "sum(", f)
    # 孤立 t / 下划线碎片（中文"第t期/当时_t"残留）→ 剥离（词边界保护字段名）
    f = re.sub(r"(?<![A-Za-z0-9_])t(?![A-Za-z0-9_])", " ", f)
    f = re.sub(r"(?<![A-Za-z0-9_])_+(?![A-Za-z0-9_])", " ", f)
    # 三元 `cond ? a : b` → where(cond, a, b)（编译器无 `?:` 语法，规模化因子族 FC3790 类形态）
    f = _ternary_to_where(f)
    return f


def _strip_cjk(s):
    if not s:
        return ""
    s = str(s)
    for a, b in [("×", "*"), ("÷", "/"), ("−", "-"), ("－", "-"), ("＝", "="),
                 ("＜", "<"), ("＞", ">"), ("，", " "), ("、", " "), ("；", " "),
                 ("：", " "), ("（", "("), ("）", ")"),
                 ("·", "*"), ("⋅", "*")]:
        s = s.replace(a, b)
    return re.sub(r"[^\x00-\x7f]", " ", s)


_TOKEN_RE = re.compile(r"\d+(?:\.\d+)?[eE][+-]?\d+|[a-zA-Z_][a-zA-Z0-9_]*|\d+\.?\d*")
_MA_PATTERN = re.compile(r"(?:ma|sma|wma|hhv|llv|ema)(\d+)")

_NUM_RE = re.compile(r"\d+(?:\.\d+)?[eE][+-]?\d+|\d+\.?\d*")


def _token_score(tok):
    """单个 token 已知度：0=未知, 1=数字, 2=已知字段/算子/均线形态。"""
    low = tok.lower()
    if _NUM_RE.fullmatch(low):
        return 1
    if low in FIELD or low in _FN or _MA_PATTERN.fullmatch(low):
        return 2
    return 0


def _score_span(span):
    """兼容旧签名：整段打分（任一无 token 已知 → -1）。"""
    tokens = _TOKEN_RE.findall(span)
    if not tokens:
        return -1, 0
    score = 0
    for t in tokens:
        s = _token_score(t)
        if s == 0:
            return -1, 0
        score += s
    return score, len(tokens)


def _best_segments(span):
    """span 内找「不含未知 token 的最长已知连续段」，返回 [(得分, 段文本)] 降序。
    运算符/括号不计入 token，故段文本保留原样（含运算符与括号），保证编译原真性。
    """
    toks = list(_TOKEN_RE.finditer(span))
    n = len(toks)
    out = []
    for i in range(n):
        score = 0
        j = i
        while j < n:
            s = _token_score(toks[j].group())
            if s == 0:
                break
            score += s
            j += 1
        if score > 0:
            out.append((score, span[toks[i].start(): toks[j - 1].end()]))
    if not out:
        return []
    out.sort(key=lambda x: -x[0])
    seen = set()
    res = []
    for score, seg in out:
        if seg not in seen:
            seen.add(seg)
            res.append((score, seg))
    return res


def _repair_parens(s: str) -> str:
    """括号平衡修复：多余右括号截断、缺右括号补齐、空括号对删除。

    只做不改变语义的安全修复：
      - 遍历中 bal 为负（出现孤立右括号）→ 在该处截断（后半段本身不完整）。
      - 结尾仍有未配平的左括号 → 补齐右括号（编译器友好；语义由求值+常量守卫把关）。
      - '( )' 空括号对 → 删除（如中文说明残留的 '()'）。
    """
    if not s:
        return s
    bal = 0
    cut = len(s)
    for i, ch in enumerate(s):
        if ch == "(":
            bal += 1
        elif ch == ")":
            if bal > 0:
                bal -= 1
            else:
                cut = i
                break
    out = s[:cut]
    out = re.sub(r"\(\s*\)", "", out)
    bal = out.count("(") - out.count(")")
    if bal > 0:
        out = out + ")" * bal
    return out


def _strip_trailing_ops(s: str) -> str:
    """剥离段尾无操作数的裸运算符/空参逗号（中文说明被 _strip_cjk 剥空后残留）：
      'close/' 'X*' 'a+b-' 'f(x,)' → 'close' 'X' 'a+b' 'f(x)'。
    不影响真二元运算（操作数已在段内）；'-' 作为负号前缀在段首不受影响（只清尾部）。
    """
    if not s:
        return s
    v = re.sub(r"[\s,+\-*/^=<>!~]+$", "", s)
    # 段尾「百分位区间」说明残渣：`rank(X)), 0~1` / `rank(X),返回百分位0~1` 等
    #   （"返回百分位0~1" 是说明语，非算式；~ 区间在编译层无语义 → 剥除，绝不误伤真运算）
    v = re.sub(r"[,，]?\s*(?:返回|输出|结果|取值|百分位)*\s*\d+\s*[-~]\s*\d+\s*$", "", v)
    return v


def _segment_variants(seg: str) -> list[str]:
    """段变体：整段 + 已知 token 最长连续子段（含周围运算符/括号）。

    修复 v1 按 token 边界硬切导致断括号片段（'ln(mc_i' / 'cash) / ebitda_ttm'）：
      - 整段 token 全已知 → 直接整段（保留完整括号与运算符）。
      - 含未知 token → 生成已知 token 连续子区间变体，并把区间左右扩展到
        最近的括号边界（保证子段括号自洽），交给 _repair_parens 兜底。
    """
    out = [seg]
    toks = list(_TOKEN_RE.finditer(seg))
    n = len(toks)
    if n == 0:
        return out
    if all(_token_score(t.group()) > 0 for t in toks):
        return out
    runs = []
    i = 0
    while i < n:
        score = 0
        j = i
        while j < n and _token_score(toks[j].group()) > 0:
            score += _token_score(toks[j].group())
            j += 1
        if j > i:
            runs.append((score, i, j))
        i = max(j, i + 1)
    runs.sort(key=lambda r: -r[0])
    seen = set(out)
    for score, i0, i1 in runs:
        start, end = toks[i0].start(), toks[i1 - 1].end()
        # 左扩展：吞掉紧邻的 '(' 保持函数形态完整
        s = start
        while s > 0 and seg[s - 1] in "([":
            s -= 1
        # 右扩展：吞掉后续右括号直到配平；运算符/其他字符即停
        e = end
        bal = 0
        k = end
        while k < len(seg):
            ch = seg[k]
            if ch == "(":
                bal += 1
            elif ch == ")":
                if bal > 0:
                    bal -= 1
                else:
                    e = k + 1
                    break
            elif bal == 0:
                break
            e = k + 1
            k += 1
        v = seg[s:e].strip()
        if v and v not in seen:
            seen.add(v)
            out.append(v)
    return out


def extract_equation(formula: str) -> str:
    """抽出可自动求值的英文算式（第一个候选）。找不到 → 抛 FormulaError。"""
    cands = extract_equation_candidates(formula)
    if not cands:
        raise FormulaError("公式为空/无完整可用英文算式")
    return cands[0]


def extract_equation_candidates(formula: str) -> list[str]:
    """多候选提取 v2：段级提取 + 括号平衡修复。

    修复 v1 三大缺陷：
      - '=' 只认「行首 变量名 = 」赋值形态才切右侧；注释里的 '高B/M=价值' 不再误切。
      - span 内部按 token 贪心找最长已知连续段，未知 token 不再污染整段。
      - '；/或/即' 已在预处理转为段分隔符，多候选天然可分。
    新增 v2：
      - 按 ; 切主段后逐段提取，保留每段完整括号与运算符（不再按 token 边界硬切
        产生 'ln(mc_i' 这类断括号片段）。
      - 每候选经 _repair_parens 括号平衡修复（多余右括号截断、缺右括号补齐）。
    """
    f = str(formula or "")
    f = _preprocess_formula(f)
    # 圆括号中文说明剥离（翻译后）：(或中位数) 等纯说明括号 → 删括号；
    #   (revenue−cogs−sg_a增减变动调整) 算式+中文混排 → 中文空格化、算式保留。
    # 铁律：v1 按「括号内含中文就整删」误伤算式括号（FC0023 整段算式被剥）→ 改为两步：
    #   ①括号内非 ASCII 中文先空格化；②若仍含字段/数字/运算符（[A-Za-z0-9+-*/^<>=!]）→ 保留算式括号，
    #     否则（纯说明）→ 删括号。`;` `,` `:` 等纯标点不算算式内容，说明括号正常删除。
    def _strip_paren_cn(m):
        inner = re.sub(r"[^\x00-\x7f]", " ", m.group(1))
        # v2：判据从「含运算符字符」收紧为「含字母/数字」——(营运资产−营运负债) 剥中文后
        # 残留 "( - )"（只有运算符无操作数）→ 删括号；(revenue - cogs - sg_a ) 含字段 → 保留。
        if re.search(r"[A-Za-z0-9]", inner):
            return "(" + inner + ")"
        return " "
    f = re.sub(r"\(([^()]*)\)", _strip_paren_cn, f)
    # 括号内「或/…」分支说明残渣：(;/日均成交量) → 剥（预处理把「或/」→「;/」后残留）
    f = re.sub(r"\(\s*[;或]\s*/\s*[^()]*\)", " ", f)
    # 等号后紧跟中文的说明段：「暴露=该分位得分」「=价值组暴露」→ 等号到段尾剥除
    #   （真赋值「变量 = 英文算式」等号后是 ASCII，不受影响）
    f = re.sub(r"=\s*(?=[一-鿿])[^,;]*", " ", f)
    f = _strip_cjk(f)
    # 中文说明被剥空后的残留修复：
    #  - func( ) → func（函数括号内参数被中文剥空：median_mc(全市场) → median_mc( )；
    #    func 在 FIELD 则降为裸字段，保留原语义）
    #  - rank(X, ) 尾逗号空参 → rank(X)（"横截面"等说明词被剥空）
    f = re.sub(r"([a-zA-Z_]\w*)\s*\(\s*\)",
               lambda m: m.group(1) if m.group(1).lower() in FIELD else m.group(0), f)
    f = re.sub(r",\s*\)", ")", f)
    f = re.sub(r"\s+", " ", f)
    # '=' 赋值切分：仅当左侧是「非字段」的变量名（AMOUNT_5 = mean(...)）才切右侧。
    # 铁律：左侧若是已映射字段（CLOSE=HHV(CLOSE,60)）→ 保留整体编译为 cmp 条件信号，
    #       绝不能切掉左侧——否则语义从「是否创60日新高」变成「60日最高价」数值，造假。
    m = re.match(r"^\s*([A-Za-z_]\w*)\s*(?:=|:=)\s*", f)
    if m and m.group(1).lower() not in FIELD:
        f = f[m.end():]
    cands = []
    for seg in f.split(";"):
        seg = seg.strip().rstrip(",;")
        if not seg:
            continue
        for v in _segment_variants(seg):
            v = _repair_parens(v).strip()
            # 修复任务B：括号已闭合后，若仍残留逗号+单个字段token说明后缀，
            #   （FC0041: -(sum(delay(ret,1260),505), reversal），其中 reversal 是尾注残渣
            #   → 剥除逗号后的整个残渣段，只保留括号闭合的主表达式。
            # 安全判据：逗号后只有单个纯token（a-zA-Z_）且该段未以右括号结尾
            #   （以 ) 结尾的是合法函数多参，不触发），因此不会误剥合法表达式。
            if ',' in v and not v.endswith(')'):
                parts = v.rsplit(',', 1)
                suffix = parts[-1].strip()
                if suffix and re.fullmatch(r'[a-zA-Z_]\w*', suffix):
                    # 逗号后仅一个字段token → 判定为尾注残渣，只保留逗号前主表达式
                    v = parts[0].strip()
            v = _strip_trailing_ops(v)
            # 段尾窗口标注残渣：完整表达式后跟「,20日均值」这类二次窗口说明
            #   （mean(ln(mean(dollar_volume,20)),20),滚动20日均值 → 尾部 ",20" 残渣）。
            # 铁律：仅当「)」紧邻尾部 ",N"（外层函数已闭合），才判为残余标注；否则保留。
            v = re.sub(r"\),\s*\d+(?:\.\d+)?(?:\s*日均值|\s*日均|\s*窗口|\s*滚动|\s*日)?\s*$", ")", v)
            # 字段自环：ep(ep) → ep（词典替换后「ep(盈利市值比)」剥中文残留的参数自环）
            v = re.sub(r"([a-zA-Z_]\w*)\(\1\)", r"\1", v)
            if v and v not in cands:
                cands.append(v)
    return cands


# ============================================================
# 四、受限安全编译器（递归下降 → 有序计算计划）
# ============================================================

class FormulaError(Exception):
    pass


# 算子表：名 → (模态, 引擎操作)
# 模态: fieldref 字段引用; u 全局一元; ts 时序(可带窗); cross 横截面; corr 相关(两列+窗)
_FN = {
    "ln": ("u", "ln"), "log": ("u", "log"), "sqrt": ("u", "sqrt"),
    "exp": ("u", "exp"), "abs": ("u", "abs"), "sign": ("u", "sign"),
    "stddev": ("ts", "std"), "inv_norm": ("u", "inv_norm"), "logit": ("u", "logit"),
    "mean": ("ts", "mean"), "avg": ("ts", "mean"), "ma": ("ts", "mean"),
    "sma": ("ts", "mean"), "std": ("ts", "std"), "sum": ("ts", "sum"),
    "max": ("ts", "max"), "min": ("ts", "min"), "median": ("ts", "median"),
    "delay": ("ts", "delay"), "ref": ("ts", "delay"), "lag": ("ts", "delay"),
    "delta": ("ts", "delta"),
    "ts_max": ("ts", "ts_max"), "ts_min": ("ts", "ts_min"),
    "ts_rank": ("ts", "ts_rank"), "wma": ("ts", "mean"), "hhv": ("ts", "max"),
    "ts_quantile": ("ts", "ts_quantile"), "quantile": ("ts", "ts_quantile"),
    "ts_dskew": ("ts", "ts_dskew"), "dskew": ("ts", "ts_dskew"),
    "rsi": ("ts", "rsi"),
    "llv": ("ts", "min"),
    "rank": ("cross", "rank"), "zscore": ("cross", "zscore"),
    "cs_rank": ("cross", "rank"), "cs_zscore": ("cross", "zscore"),
    "corr": ("corr", "corr"), "correlation": ("corr", "corr"),
    # IT-279 下行贝塔（仅用市场下跌样本的回归斜率，Ang-Chen-Xing 2006）
    "dslope": ("corr", "dslope"), "downside_beta": ("corr", "dslope"),
    # IT-073 算子扩围 v1：均为确定性向量化、无量纲语义的时序/截面算子
    "ema": ("ts", "ema"), "ewma": ("ts", "ema"), "decay_linear": ("ts", "decay_linear"),
    "var": ("ts", "var"), "variance": ("ts", "var"),
    "skew": ("ts", "skew"), "skewness": ("ts", "skew"),
    "kurt": ("ts", "kurt"), "kurtosis": ("ts", "kurt"),
    "cov": ("corr", "cov"), "covariance": ("corr", "cov"),
    "pow": ("u", "pow"), "power": ("u", "pow"),
    # ============ IT-250 因子全量攻坚：算子库扩围 v2 ============
    # 时序/同比/动量类
    "yoy": ("ts", "yoy"), "ts_yoy": ("ts", "yoy"),
    "mom": ("ts", "mom"), "momentum": ("ts", "mom"),
    # IT-260：ret(X,N) = X 的 N 日相对收益 = X/delay(X,N)−1（与 mom 同引擎）。
    # 既有 FIELD 字段名 ret 仍作行情日收益字段使用；此处注册为算子，仅当 ret 后紧跟 '('
    # 才命中函数调用（_atom 先判函数再判字段），ret 裸用不受影响 → 两类语义共存无冲突。
    "ret": ("ts", "mom"),
    "count": ("ts", "count"), "ts_count": ("ts", "count"),
    "ts_argmax": ("ts", "ts_argmax"), "ts_argmin": ("ts", "ts_argmin"),
    "ts_sum": ("ts", "sum"),
    "ts_std": ("ts", "std"), "ts_mean": ("ts", "mean"),
    "ts_median": ("ts", "median"), "ts_corr": ("corr", "corr"),
    # 回归类（双序列+窗，模态 reg）
    "reg_slope": ("reg", "slope"), "ts_regression": ("reg", "slope"),
    "reg_alpha": ("reg", "alpha"), "reg_intercept": ("reg", "alpha"),
    "reg_resid": ("reg", "resid"), "ts_resid": ("reg", "resid"),
    "reg_r2": ("reg", "r2"), "ts_corr2": ("corr", "corr"),
    # 二元逐元素（bmax/bmin/where 走 _call 特判）
    "bmax": ("b2", "bmax"), "bmin": ("b2", "bmin"),
    "where": ("where", "where"), "ifelse": ("where", "where"),
    "if_else": ("where", "where"),
    # 横截面统计（扩围）
    "cs_mean": ("cross", "cs_mean"), "cs_median": ("cross", "cs_median"),
    "cs_std": ("cross", "cs_std"), "cs_normalize": ("cross", "cs_normalize"),
    "winsorize": ("cross", "winsorize"), "cs_winsorize": ("cross", "winsorize"),
    "cs_scale": ("cross", "cs_normalize"),
    # ============ IT-271 行业内横截面算子（分组键 = 申万一级行业，SCD PIT 对齐）============
    # 语义：在「同一交易日 × 同一行业」内做相对比较，剥离行业整体水平（行业中性化）。
    # rank=行业内百分位；zscore=行业内标准化；demean=行业内去均值（纯中性化残差）。
    "ind_rank": ("cross_ind", "rank"), "cs_ind_rank": ("cross_ind", "rank"),
    "ind_zscore": ("cross_ind", "zscore"), "cs_ind_zscore": ("cross_ind", "zscore"),
    "ind_median": ("cross_ind", "median"), "ind_mean": ("cross_ind", "mean"),
    "ind_neutral": ("cross_ind", "demean"), "ind_demean": ("cross_ind", "demean"),
    "industry_neutral": ("cross_ind", "demean"),
    # 市值加权聚合（IT-271）：「A 按市值加权」= Σ(A×W)/Σ(W)，W 默认市值。
    #   cs_wmean = 全市场加权均值；ind_wmean = 行业内加权均值（行业中性化加权口径）。
    "cs_wmean": ("wmean_cs", "sum"), "wmean": ("wmean_cs", "sum"),
    "ind_wmean": ("wmean_ind", "sum"), "ind_weighted_mean": ("wmean_ind", "sum"),
}


class Op:
    __slots__ = ("out", "kind", "operands", "win", "name", "q")
    def __init__(self, out, kind, operands=(), win=None, name=None, q=None):
        self.out = out
        self.kind = kind      # field|const|u|ts|cross|corr|b
        self.operands = operands  # 计算列名 或 数值字面量
        self.win = win
        self.name = name
        self.q = q            # IT-279：ts_quantile 的分为参数（其余算子为 None）


class ExprCompiler:
    """递归下降：把算式编译成 Op 序列。返回 (ops, 顶层ref)。
    ref: ('col', 列名) 或 ('num', 数值)"""

    def __init__(self):
        self.ops = []
        self.n = [0]

    def _new(self):
        self.n[0] += 1
        return f"__c{self.n[0]}"

    def compile(self, tokens):
        self.toks = tokens
        self.p = 0
        ref = self._expr()
        if self.p != len(tokens):
            raise FormulaError(f"多余 token: {tokens[self.p]}")
        return self.ops, ref

    def _peek(self):
        return self.toks[self.p].group() if self.p < len(self.toks) else None

    def _peek2(self):
        # 两个连续 token 拼成复合运算符（>= <= == != 由单字符 token 拼接）
        if self.p + 1 < len(self.toks):
            return self.toks[self.p].group() + self.toks[self.p + 1].group()
        return None

    def _expr(self):
        return self._or()

    def _or(self):
        left = self._and()
        while self._peek() in ("or", "OR"):
            self._advance()
            right = self._and()
            out = self._new()
            self.ops.append(Op(out, "logic", operands=[left[1], right[1]], name="or"))
            left = ("col", out)
        return left

    def _and(self):
        left = self._not()
        while self._peek() in ("and", "AND"):
            self._advance()
            right = self._not()
            out = self._new()
            self.ops.append(Op(out, "logic", operands=[left[1], right[1]], name="and"))
            left = ("col", out)
        return left

    def _not(self):
        if self._peek() in ("not", "NOT"):
            self._advance()
            inner = self._not()
            out = self._new()
            self.ops.append(Op(out, "u", operands=[inner[1]], name="logic_not"))
            return ("col", out)
        return self._cmp()

    def _cmp(self):
        left = self._arith(0)
        op = self._peek()
        if op in ("=", "<", ">", "!"):
            two = self._peek2()
            if two in (">=", "<=", "==", "!="):
                self._advance(); self._advance()
                op = two
            elif op in (">", "<", "="):
                # 单 `=` 作相等比较（CLOSE=HHV(CLOSE,60) 信号语义），evaluate cmp 已支持
                self._advance()
            else:
                raise FormulaError(f"意外 token: {op}")
            right = self._arith(0)
            out = self._new()
            self.ops.append(Op(out, "cmp", operands=[left[1], right[1]], name=op))
            return ("col", out)
        return left

    def _arith(self, min_prec):
        left = self._unary()
        prec = {"+": 2, "-": 2, "*": 3, "/": 3, "^": 4}.get(self._peek(), 0)
        # 谨慎："" in "+-*/^" 为 True（空串是任意串的子串），故必须用 and self._peek() 短路
        # None/结束，否则 token 耗尽后 while 仍进入、_advance 越界。prec 与 peek 必须一致。
        while prec >= min_prec and self._peek() and self._peek() in "+-*/^":
            op = self._advance()
            right = self._arith(prec + 1 if op == "^" else prec)
            left = self._binop(op, left, right)
            prec = {"+": 2, "-": 2, "*": 3, "/": 3, "^": 4}.get(self._peek(), 0)
        return left

    def _unary(self):
        t = self._peek()
        if t == "-":
            self._advance()
            inner = self._unary()
            if inner[0] == "num":
                return ("num", -inner[1])
            out = self._new()
            self.ops.append(Op(out, "u", operands=[inner[1]], name="neg"))
            return ("col", out)
        if t == "+":
            self._advance()
            return self._unary()
        return self._atom()

    def _atom(self):
        t = self._peek()
        if t is None:
            raise FormulaError("意外结束")
        if t == "(":
            self._advance()
            ref = self._expr()
            if self._advance() != ")":
                raise FormulaError("缺少右括号")
            return ref
        tok = self._advance()
        low = tok.lower()
        if _is_number(tok):
            return ("num", float(tok))
        # 函数优先：仅当 token 是已注册算子 或 通达信均线形态 才走函数分支；
        #   FIELD 字段名（turn/roe_ts/ep/momentum_ret 等）若后随注解括号 `(...)`
        #   （如「换手率(本月/过去一年)→turn(21/过去250)」），括号是白话注解非函数参数，
        #   必须按字段解析并跳过后随括号，否则误把字段当未知算子报错。
        #   注释性括号跳过的平衡扫描：从当前 '(' 起推进到配对 ')'，整组作注解吞掉。
        if self._peek() == "(" and (low in _FN or re.fullmatch(r"(?:ma|sma|wma|hhv|llv|ema)(\d+)", low)):
            # 函数
            self._advance()  # '('
            args = []
            while self._peek() != ")" and self._peek() is not None:
                args.append(self._expr())
                if self._peek() == ",":
                    self._advance()
            if self._advance() != ")":
                raise FormulaError("缺少右括号")
            return self._call(low, args)
        if low in FIELD:
            # 字段后随注解括号（非函数调用）：跳过一个平衡括号组
            if self._peek() == "(":
                depth = 0
                while self.p < len(self.toks):
                    g = self.toks[self.p].group()
                    self.p += 1
                    if g == "(":
                        depth += 1
                    elif g == ")":
                        depth -= 1
                        if depth == 0:
                            break
            out = self._new()
            self.ops.append(Op(out, "field", name=low))
            return ("col", out)
        # 通达信/白话均线形态：ma20/sma60/wma10/hhv60/llv60 → 对 close 的窗口算子
        _m = re.fullmatch(r"(?:ma|sma|wma|hhv|llv|ema)(\d+)", low)
        if _m:
            c_out = self._new()
            self.ops.append(Op(c_out, "field", name="close"))
            n = float(_m.group(1))
            g0 = _m.group(0)
            # 前缀判断必须按完整前缀（旧 [:3] 切片对 ma5 取到 'ma5' 会 KeyError）
            if g0.startswith("sma"): _pfx = "sma"
            elif g0.startswith("wma"): _pfx = "wma"
            elif g0.startswith("ema"): _pfx = "ema"
            elif g0.startswith("hhv"): _pfx = "hhv"
            elif g0.startswith("llv"): _pfx = "llv"
            else: _pfx = "ma"
            eng = {"ma": "mean", "sma": "mean", "wma": "mean", "hhv": "ts_max",
                   "llv": "ts_min", "ema": "ema"}[_pfx]
            out = self._new()
            self.ops.append(Op(out, "ts", operands=[c_out], win=n, name=eng))
            return ("col", out)
        raise FormulaError(f"未知字段/函数: {tok}")

    def _call(self, low, args):
        if low not in _FN:
            # MA5(X) / SMA20(X) / HHV60(X) 等均线函数调用形态 → 窗口时序算子
            _m = re.fullmatch(r"(?:ma|sma|wma|hhv|llv|ema)(\d+)", low)
            if _m:
                if not args or args[0][0] != "col":
                    raise FormulaError(f"{low} 需作用于字段")
                g0 = _m.group(0)
                if g0.startswith("sma"): _pfx = "sma"
                elif g0.startswith("wma"): _pfx = "wma"
                elif g0.startswith("ema"): _pfx = "ema"
                elif g0.startswith("hhv"): _pfx = "hhv"
                elif g0.startswith("llv"): _pfx = "llv"
                else: _pfx = "ma"
                eng = {"ma": "mean", "sma": "mean", "wma": "mean", "hhv": "ts_max",
                       "llv": "ts_min", "ema": "ema"}[_pfx]
                out = self._new()
                self.ops.append(Op(out, "ts", operands=[args[0][1]],
                                   win=float(_m.group(1)), name=eng))
                return ("col", out)
            raise FormulaError(f"未知算子: {low}")
        mode, eng = _FN[low]
        # fieldref 语义：把括号内当主体（如 market_cap(...)）
        if mode in ("u", "ts", "cross"):
            if not args:
                raise FormulaError(f"{low} 缺少参数")
            if mode == "u":
                if len(args) > 1:
                    if low == "pow" and args[1][0] == "num":
                        # pow(X, n) ：幂指数为数值字面量，与 ^ 二元运算等价
                        out = self._new()
                        self.ops.append(Op(out, "u", operands=[args[0][1], args[1][1]], name="pow"))
                        return ("col", out)
                    raise FormulaError(f"{low} 只接受 1 参")
                # u 模态数字常量折叠（sqrt(252)/ln(2)/abs(-1) 等）：
                # v1 拒绝数字参数 → "sqrt(252)" 整段报「需作用于字段」→ 全判需人译。
                if args[0][0] == "num":
                    return ("num", _fold_math(low, args[0][1]))
                if args[0][0] != "col":
                    raise FormulaError(f"{low} 需作用于字段")
                out = self._new()
                self.ops.append(Op(out, "u", operands=[args[0][1]], name=eng))
                return ("col", out)
            if args[0][0] != "col":
                raise FormulaError(f"{low} 需作用于字段")
            if mode == "cross":
                if len(args) > 1:
                    raise FormulaError(f"{low} 横截面不需窗口")
                out = self._new()
                self.ops.append(Op(out, "cross", operands=[args[0][1]], name=eng))
                return ("col", out)
            # ts：第二参可窗口
            # 兼容 max(a,b)/min(a,b) 二元逐元素形态（第二参为列 → 非窗口）
            if len(args) >= 2 and low in ("max", "min") and args[1][0] == "col":
                out = self._new()
                self.ops.append(Op(out, "b", operands=[args[0][1], args[1][1]],
                                   name="bmax" if low == "max" else "bmin"))
                return ("col", out)
            win = None
            if len(args) > 1:
                if args[1][0] != "num":
                    raise FormulaError(f"{low} 窗口必须为数字")
                win = args[1][1]
            # IT-279 ts_quantile(X, win, q)：第三参为分位 q（0<q<1 的数值字面量），
            #   仅本算子接受第三参，其余 ts 算子多给参数一律拒绝（防静默丢参）。
            qv = None
            if eng == "ts_quantile":
                if len(args) > 2:
                    if args[2][0] != "num":
                        raise FormulaError(f"{low} 分位必须为数字")
                    qv = args[2][1]
                    if not (0.0 < qv < 1.0):
                        raise FormulaError(f"{low} 分位必须在 (0,1)")
                if win is None:
                    raise FormulaError(f"{low} 必须给窗口")
            elif len(args) > 2:
                raise FormulaError(f"{low} 只接受 2 参")
            out = self._new()
            self.ops.append(Op(out, "ts", operands=[args[0][1]], win=win, name=eng, q=qv))
            return ("col", out)
        if mode == "cross_ind":
            # 行业内横截面：单参数（无窗口），分组键由面板的申万行业列提供
            if len(args) != 1 or args[0][0] != "col":
                raise FormulaError(f"{low} 需作用于字段")
            out = self._new()
            self.ops.append(Op(out, "cross_ind", operands=[args[0][1]], name=eng))
            return ("col", out)
        if mode in ("wmean_cs", "wmean_ind"):
            # 加权均值 Σ(X×W)/Σ(W)：W 为权重列（默认市值）。分组键按模式取全市场或行业。
            if len(args) != 2 or args[0][0] != "col" or args[1][0] != "col":
                raise FormulaError(f"{low} 需两个字段")
            tgt = "cross" if mode == "wmean_cs" else "cross_ind"
            t1 = self._new()
            self.ops.append(Op(t1, "b", operands=[args[0][1], args[1][1]], name="mul"))
            t2 = self._new()
            self.ops.append(Op(t2, tgt, operands=[t1], name="sum"))
            t3 = self._new()
            self.ops.append(Op(t3, tgt, operands=[args[1][1]], name="sum"))
            out = self._new()
            self.ops.append(Op(out, "b", operands=[t2, t3], name="div"))
            return ("col", out)
        if mode == "corr":
            if len(args) < 2 or args[0][0] != "col" or args[1][0] != "col":
                raise FormulaError(f"{low} 需两个字段")
            win = None
            if len(args) > 2:
                if args[2][0] != "num":
                    raise FormulaError(f"{low} 窗必须为数字")
                win = args[2][1]
            out = self._new()
            self.ops.append(Op(out, "corr", operands=[args[0][1], args[1][1]], win=win, name=eng))
            return ("col", out)
        if mode == "reg":
            # reg_slope(Y, X, N) / reg_resid(Y, X, N)：Y 对 X 的 N 日滚动回归
            if len(args) < 2 or args[0][0] != "col" or args[1][0] != "col":
                raise FormulaError(f"{low} 需两个字段")
            win = None
            if len(args) > 2:
                if args[2][0] != "num":
                    raise FormulaError(f"{low} 窗必须为数字")
                win = args[2][1]
            out = self._new()
            self.ops.append(Op(out, "reg", operands=[args[0][1], args[1][1]], win=win, name=eng))
            return ("col", out)
        if mode == "b2":
            # bmax/bmin(a,b)：逐元素二元（支持常量折叠）
            if len(args) < 2:
                raise FormulaError(f"{low} 需两个参数")
            if args[0][0] == "num" and args[1][0] == "num":
                return ("num", max(args[0][1], args[1][1]) if low == "bmax" else min(args[0][1], args[1][1]))
            out = self._new()
            self.ops.append(Op(out, "b", operands=[args[0][1], args[1][1]],
                               name="bmax" if low == "bmax" else "bmin"))
            return ("col", out)
        if mode == "where":
            # where(cond, a, b)：条件选择，cond 为布尔/数值列（非零且非 NaN → a）
            if len(args) < 3:
                raise FormulaError(f"{low} 需三个参数")
            out = self._new()
            self.ops.append(Op(out, "where", operands=[args[0][1], args[1][1], args[2][1]]))
            return ("col", out)
        raise FormulaError(f"未支持算子 {low}")

    def _binop(self, op, a, b):
        # 常量折叠
        if a[0] == "num" and b[0] == "num":
            v = _numop(op, a, b)
            return ("num", v)
        out = self._new()
        operands = []
        for ref in (a, b):
            operands.append(ref[1])  # col name 或 数值字面量
        self.ops.append(Op(out, "b", operands=operands,
                           name={"+": "add", "-": "sub", "*": "mul", "/": "div", "^": "pow"}[op]))
        return ("col", out)

    def _advance(self):
        # 防御：括号/算子不平衡时不再越界抛 IndexError（会逃过编译期 try/except 整批崩溃），
        # 而是抛 FormulaError，由上层判为「需人译」。
        if self.p >= len(self.toks):
            raise FormulaError("算式不平衡（缺少算子/右括号）")
        t = self.toks[self.p].group()
        self.p += 1
        return t


_TOKEN_EXPR_RE = re.compile(r"\d+(?:\.\d+)?[eE][+-]?\d+|[a-zA-Z_][a-zA-Z0-9_]*|\d+\.?\d*|[()+\-*/^<>=!]")
# 大小写归一化：MAX/STD/Close/Turnover_Tot 等大小写变体 → 小写（仅当小写形式
# 命中 _FN 算子或 FIELD 字段才归一，防止把未知缩写硬转小写后误判）。
_CASE_NORM_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")


def _is_number(t):
    return bool(_NUM_RE.fullmatch(t))


def _numop(op, a, b):
    # IT-279 修复：_binop 传入的是**引用元组** ('num', v)，旧实现直接做 `a - b`（元组减法）
    #   → TypeError 被 except 吞成 NaN → 任何「两个数值字面量参与的同级运算」全部折叠为 NaN
    #   （实测 `3-2`、`1/3`、`2*sqrt(2)` 均得 NaN），导致含常量折叠的算式（如
    #   `X/(3-2*sqrt(2))`、`pow(X,1/3)`）整列 NaN：判「全自动」却物化必空。
    #   修复：先解包引用元组，再按数值运算；除法除零仍旧如实返回 NaN（不自造值）。
    if isinstance(a, tuple):
        a = a[1]
    if isinstance(b, tuple):
        b = b[1]
    try:
        if op == "+": return a + b
        if op == "-": return a - b
        if op == "*": return a * b
        if op == "/": return a / b if b != 0 else float("nan")
        if op == "^": return a ** b
    except Exception:
        return float("nan")
    return float("nan")


def _fold_math(low: str, v: float) -> float:
    """u 模态一元函数对数字参数的常量折叠（编译期求值，非物化期）。
    仅在参数是数值字面量时触发——不产生任何未来函数或伪造数据。"""
    try:
        if low in ("ln", "log"):
            return float(math.log(v)) if v > 0 else float("nan")
        if low == "sqrt":
            return math.sqrt(v) if v >= 0 else float("nan")
        if low == "exp":
            return float(math.exp(v)) if -700 < v < 700 else float("nan")
        if low == "abs":
            return abs(v)
        if low == "sign":
            return (v > 0) - (v < 0)
        if low in ("pow", "power"):
            return v
    except Exception:
        return float("nan")
    return float("nan")


def compile_expr(expr: str):
    """把算式编译成 (ops, 顶层ref)。遇未知 token/算子抛 FormulaError。

    ①先做大小写归一化（MAX→max、Turnover_Tot→turnover_tot 等，仅当小写命中
     _FN/FIELD）；②剥除括号内纯运算符/虚拟变量数字残渣（`(=1)`、`( / )`）；
    ③剥除孤立单字母占位符（N/r/A/V/S/E/P 等英文文献数学占位，非字段非算子时
    按上下文剥离，防止「未知字段」误杀整因子）。
    """
    # 括号残渣：`(=1)` `(=1,=2)` 虚拟变量数字标注、`( / )` `( * )` 纯算子壳 → 剥成空格。
    # v3 铁律：绝不剥「纯数字括号组」——`sqrt(252)`/`mean(X, 252)`/`delay(ret,5)` 的
    #   真实函数实参一旦被剥，函数名变成孤立 token → 整因子误判「未知字段」（FC0083 回归根因）。
    #   判定：括号组内必须出现 `=` 前缀数字（虚拟变量标注形态）才算残渣。
    expr = re.sub(
        r"\(\s*(?=[^)]*=)[=\-]?\s*\d+(?:\.\d+)?\s*(?:,\s*[=\-]?\s*\d+(?:\.\d+)?\s*)*\)",
        " ", expr)
    expr = re.sub(r"\(\s*[+\-*/^<>=!]+\s*\)", " ", expr)
    # P0 修复（IT-279-B）：**绝不静默丢弃前导运算符**。
    #   原实现把「括号开头的孤立算子 (/X) (*X) (+X)」与「表达式开头的 /X *X +X」直接剥除，
    #   本意是清掉白话残渣，但实测造成**静默数据丢失型幻影**：
    #     FC0199「目标价与股价比(TPP)」定义 `TPP = 目标价 / 当前股价`，分子「目标价」属未接入的
    #     分析师数据被中文剥离 → 残留 `/ close` → 被本规则剥成 `close` → 判「全自动」→
    #     **物化出来是收盘价**（不是目标价/股价比）！FC7874/FC7929 同源。
    #   新语义：出现前导运算符即视为**算式残缺**，抛错让候选作废（随后可试其它候选或壳名合成）。
    #   铁律：`-`/`−` 是合法一元负号（取负/反转语义），不在此列。
    if re.search(r"\(\s*[/*+]", expr) or re.match(r"^\s*[/*+]", expr):
        raise FormulaError("算式含孤立前导运算符（缺操作数）——拒绝静默丢弃运算符")
    expr = _CASE_NORM_RE.sub(
        lambda m: (m.group(0).lower()
                   if m.group(0).lower() in _FN or m.group(0).lower() in FIELD
                   else m.group(0)), expr)
    # 孤立占位符剥离（v2 真正实现注释承诺的 ③）：英文文献数学占位 token
    # （N/K/T/A/V/P/S/w/Factor/weight 等），非字段非算子且前后非词字符 → 剥除。
    # 铁律：
    #  ① 词边界保护——CON_NP_CHG60 里的 N、market_cap 里的 A 是子串，不匹配。
    #  ② 绝不剥 _HARD_CONCEPTS 语义词（beta/alpha/industry/sector…）——它们是
    #     上层语义概念，剥了会静默改变因子定义（假物化）。
    #  ③ 绝不剥 r/R——r 在文献中常为日收益（ln(1+r) 形态），由翻译层映射 ret。
    #  ④ N 剥除后 delay(X,N)/mean(X,N) 退化为单参（delay→shift1、mean→原值），
    #     属保守近似（无未来函数），真实 IC/常量守卫把关。
    expr = re.sub(
        r"(?<![A-Za-z0-9_])(?:n|nn|k|kk|t|tt|a|v|p|s|w|factor|weight|ind|x|i|j|g|z)"
        r"(?![A-Za-z0-9_])", " ", expr, flags=re.IGNORECASE)
    expr = re.sub(r"\s+", " ", expr).strip()
    tokens = list(_TOKEN_EXPR_RE.finditer(expr))
    if not tokens:
        raise FormulaError("空算式")
    return ExprCompiler().compile(tokens)


# ============================================================
# 五、面板构建 + 求值
# ============================================================

_quant_conn = None
_quant_lock = threading.Lock()


def _get_quant():
    global _quant_conn
    with _quant_lock:
        if _quant_conn is None:
            _quant_conn = duckdb.connect(config.DB_PATH, read_only=True)
        return _quant_conn


def _norm_code(ts_code):
    s = str(ts_code)
    if "." in s:
        s = s.split(".")[0]
    return s.zfill(6)


class Panel:
    def __init__(self, df: pd.DataFrame):
        self.df = df
        self.code = df["股票代码"].to_numpy()
        self.date = df["交易日期"].to_numpy()
        self.cols = {c: df[c] for c in df.columns}
        self._scratch = {}

    def put_scratch(self, name, s):
        self._scratch[name] = s
        return s


def _fields_needed(ops):
    need = set()
    for o in ops:
        if o.kind == "field":
            need.add(o.name)
    return need


def _ops_have_source(ops) -> bool:
    """编译计划是否最终依赖真实数据源字段（行情/股本/财务）。

    覆盖两种引用：直接 field Op，以及派生字段（market_cap/vwap 等，其 expr
    会展开出底层 field Op）。纯常量算式（退化为常数）无任何 field 依赖 → False，
    上层据此拒绝物化，避免生成噪音假列。
    """
    def _walk(oplan):
        for o in oplan:
            if o.kind == "field":
                sp = FIELD.get(o.name)
                if sp and sp.get("type") == "derived":
                    try:
                        sub_ops, _ = compile_expr(sp["expr"])
                    except Exception:  # noqa: BLE001
                        return False
                    if _walk(sub_ops):
                        return True
                elif sp and sp.get("type") != "derived":
                    return True
            elif o.kind in ("ts", "cross", "corr", "b", "u"):
                for opd in o.operands:
                    if isinstance(opd, str) and opd.startswith("__c"):
                        continue  # 中间列，非直接字段引用；只深入 field
        return False
    return _walk(ops)


def _derived_need(spec, _seen=None):
    """派生字段 expr 递归展开后的「叶子字段」（非 derived 的真实数据源字段）。

    IT-271 修复（重大既存缺陷）：旧实现只扫一层，把「派生自派生」的中间层直接丢弃——
    `pe_ttm = total_market_cap/net_income_ttm` 两个操作数都是 derived → 返回空集 →
    `kf_net_profit_ttm_wan` 从未进入面板加载 → pe_ttm/pb/bm/ep/earnings_yield/peg 等
    一整族字段在物化时静默全为 NaN（判全自动却无真值）。
    现改为递归下钻到叶子，并加 visited 守卫防环。
    """
    out = set()
    seen = set(_seen or ())
    for d in re.findall(r"[a-zA-Z_][a-zA-Z0-9_]*", spec.get("expr", "")):
        if d in seen:
            continue
        dspec = FIELD.get(d)
        if not dspec:
            continue
        if dspec.get("type") == "derived":
            seen.add(d)
            out |= _derived_need(dspec, seen)
        else:
            out.add(d)
    return out


def build_panel(ops, date_range=None, stocks=None, limit_days=None):
    """从 quant.duckdb 构建真实数据面板（PIT 对齐）。返回 Panel。"""
    need = _fields_needed(ops)
    # 行业内分组算子需要行业分类列（仅在算式用到时接入，避免无谓的 ASOF JOIN 开销）
    need_ind = any(o.kind == "cross_ind" for o in ops)
    # 收集数据需求
    kcols = set(); scols = set(); fin_q = {}; fin_ts = {}
    xdxr = {}; daily = {}; daily_ind = {}; daily_status = {}
    asof = {}; macro = {}
    qc = _get_quant()

    def collect(f):
        spec = FIELD.get(f)
        if spec is None:
            raise FormulaError(f"字段未映射: {f}")
        tp = spec["type"]
        if tp == "kline":
            kcols.add(spec["kline"])
        elif tp == "shares":
            scols.add(spec["shares"])
        elif tp == "fin_q":
            fin_q.update({it: spec["key_col"] for it in spec["fin_items"]})
        elif tp == "fin_ts":
            fin_ts.update({it: spec["key_col"] for it in spec["fin_items"]})
        elif tp == "xdxr":
            xdxr[spec["xdxr_col"]] = (spec["xdxr_table"], spec["xdxr_key"], spec.get("xdxr_scale", 1.0))
        elif tp == "daily":
            daily[spec["daily_col"]] = (spec["daily_table"], spec["daily_key"])
        elif tp == "daily_ind":
            daily_ind[spec["daily_ind_table"]] = spec["daily_ind_key"]
        elif tp == "daily_status":
            daily_status[spec["daily_status_col"]] = (spec["daily_status_table"], spec["daily_status_key"])
        elif tp == "asof":
            asof[spec["asof_col"]] = (spec["asof_table"], spec["asof_key"], spec.get("asof_expr"))
        elif tp == "macro":
            macro[spec["macro_col"]] = (spec["macro_table"], spec["macro_date"],
                                        spec.get("macro_filter"), spec.get("macro_filter_val"))
        elif tp == "derived":
            for sub in _derived_need(spec):
                collect(sub)

    for f in need:
        collect(f)
    # 派生（市值/vwap）需要 close、成交量等基础列
    for f in need:
        spec = FIELD[f]
        if spec.get("type") == "derived":
            for d in _derived_need(spec):
                collect(d)

    # 恒一 保证闭合：IC 用"次日收益(sh = 次日收盘/今收 - 1)"算横截面相关，
    # 必须无条件加载"收盘价"，否则 FC0034=-ret / FC2747=volume 等纯行情因子
    # 面板无收盘价 → IC 永远算不出。绝不因公式未引用 close 而漏加载。
    kcols.add("收盘价")

    kcols = sorted(kcols); scols = sorted(scols)
    if not kcols:
        kcols = ["收盘价"]

    sql = f"""
        SELECT {', '.join(['k.股票代码', 'k.交易日期'] + [f'k."{c}"' for c in kcols] +
                          ['s."总股本"', 's."流通股本"'])}
        FROM 行情.日K线综合视图 AS k
        LEFT JOIN 基础信息.股票列表 AS s USING (股票代码)
    """
    where = []
    if date_range and date_range[0]:
        where.append(f"k.交易日期 >= DATE '{date_range[0]}'")
    if date_range and date_range[1]:
        where.append(f"k.交易日期 <= DATE '{date_range[1]}'")
    if stocks:
        codes = ",".join(f"'{_norm_code(x)}'" for x in stocks)
        where.append(f"k.股票代码 IN ({codes})")
    if limit_days:
        # n 个交易日下界 = 最新 n 个去重交易日里的 MIN（第 n 新），而非 MAX（会只剩最新 1 天）
        where.append(
            f"k.交易日期 >= (SELECT MIN(交易日期) FROM "
            f"(SELECT DISTINCT 交易日期 FROM 行情.日K线综合视图 ORDER BY 交易日期 DESC LIMIT {int(limit_days)}) t)"
        )
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY k.股票代码, k.交易日期"
    df = qc.execute(sql).df()

    # 财务 PIT 前推
    for item, key in fin_q.items():
        df = _asof_fin(df, qc, "财务.财务季报", item, key)
    for item, key in fin_ts.items():
        df = _asof_fin(df, qc, "财务.财务时间序列", item, key)
    # ============ IT-253 数据源真接线：daily/xdxr/daily_ind/daily_status ============
    # 此前仅注册 FIELD 而面板从不 JOIN → evaluate 抛「未知字段类型」→ 两融/涨停/ST/分红
    # 类因子「判全自动但物化必炸」。此处统一接入：
    #   daily        日频数值（融资融券等）：按表精确日匹配（缺=NaN，绝不前推伪造连续值）
    #   xdxr         除权除息：ASOF 前推（最近一次已知分红/送转，PIT 正确）
    #   daily_ind    成员标志（涨停/两融标的）：精确日匹配，缺=0（成员语义）
    #   daily_status 每日状态（ST/停牌）：精确日匹配，是→1 否→0，缺=0
    df = _join_daily(df, qc, daily, exact=True)
    df = _join_daily(df, qc, xdxr, exact=False)
    df = _join_indicator(df, qc, daily_ind)
    df = _join_status(df, qc, daily_status)
    # ============ IT-271 新数据源接线 ============
    # asof 事件源（业绩报表/业绩预告/股东人数/限售解禁）：按公告日/解禁日 ASOF 前推，
    #   公告前不可知 → 前推期无值，PIT 正确。
    for _col, _spec in asof.items():
        df = _asof_fin(df, qc, _spec[0], _col, _spec[1],
                       expr=(_spec[2] if len(_spec) > 2 else None))
    # 宏观/市场宽度：市场级序列按日期 ASOF 广播到个股（发布前不可知，无未来函数）
    df = _join_macro(df, qc, macro)
    # 行业内分组键（申万一级，SCD ASOF）
    if need_ind:
        df = _join_industry(df, qc)
    return Panel(df)


def _join_macro(df, qc, macro_map):
    """市场级序列广播接入：macro_map = {列名: (表, 日期列, 过滤列, 过滤值)}。

    宏观指标（CPI/GDP/LPR/PMI…）与市场宽度（涨停家数/连板高度…）是「全市场同一值」，
    按日期 ASOF 广播到每只股票：交易日 t 取「日期 ≤ t 的最近一次读数」，
    即只用当时已公布的信息 → 无未来函数。缺读数期保持 NaN（绝不插值伪造）。
    """
    if not macro_map or len(df) == 0:
        return df
    lhs = df.copy()
    lhs["__m_d"] = pd.to_datetime(lhs["交易日期"]).dt.strftime("%Y-%m-%d")
    for col, (tbl, dcol, filt, fval) in macro_map.items():
        dst = f"__macro_{col}"
        if dst in lhs.columns:
            continue
        where = [f'f."{dcol}" IS NOT NULL', f'f."{col}" IS NOT NULL']
        if filt:
            where.append(f'f."{filt}" = \'{fval}\'')
        try:
            src = qc.execute(
                f'SELECT f."{dcol}" AS kd, f."{col}" AS v FROM {tbl} AS f '
                f'WHERE {" AND ".join(where)}'
            ).fetchdf()
        except Exception:  # noqa: BLE001
            lhs[dst] = np.nan
            continue
        if len(src) == 0:
            lhs[dst] = np.nan
            continue
        src["__m_d"] = pd.to_datetime(src["kd"]).dt.strftime("%Y-%m-%d")
        src = src.dropna(subset=["__m_d"])
        # 同日多读数（宏观表可能按指标多条）→ 取最后一个，绝不放大行数
        src = src.drop(columns=["kd"]).groupby("__m_d", as_index=False)["v"].last()
        src = src.sort_values("__m_d").reset_index(drop=True)
        l2 = lhs.sort_values("__m_d").reset_index(drop=True)
        qc.register("__mac_l", l2)
        qc.register("__mac_r", src)
        try:
            j = qc.execute(
                f"""
                SELECT t.*, r."v" AS "{dst}"
                FROM __mac_l AS t
                ASOF LEFT JOIN __mac_r AS r
                  ON t."__m_d" >= r."__m_d"
                """
            ).df()
        finally:
            try:
                qc.unregister("__mac_l"); qc.unregister("__mac_r")
            except Exception:  # noqa: BLE001
                pass
        j = j.sort_values(["股票代码", "交易日期"]).reset_index(drop=True)
        j[dst] = pd.to_numeric(j[dst], errors="coerce")
        lhs = j
    return lhs


def _join_industry(df, qc):
    """申万一级行业分组键接入（SCD，按生效日期 ASOF 前推）。

    产出列 __ind_name（行业名，字符串）。铁律：只用「生效日期 ≤ 交易日」的最近一条归属，
    杜绝用未来才生效的行业调整回填历史（生存者/未来函数）。
    """
    if len(df) == 0 or "__ind_name" in df.columns:
        return df
    try:
        src = qc.execute(
            """
            SELECT 股票代码, 生效日期, 申万名称
            FROM 行业.申万行业分类
            WHERE 级别 = 1 AND 生效日期 IS NOT NULL AND 申万名称 IS NOT NULL
            """
        ).fetchdf()
    except Exception:  # noqa: BLE001
        df["__ind_name"] = None
        return df
    if len(src) == 0:
        df["__ind_name"] = None
        return df
    src = src.rename(columns={"股票代码": "股票代码", "生效日期": "__ind_d", "申万名称": "v"})
    src["__ind_d"] = pd.to_datetime(src["__ind_d"]).dt.strftime("%Y-%m-%d")
    src = src.dropna(subset=["__ind_d"]).sort_values(["股票代码", "__ind_d"])
    lhs = df.copy()
    lhs["__ind_d"] = pd.to_datetime(lhs["交易日期"]).dt.strftime("%Y-%m-%d")
    lhs = lhs.sort_values(["股票代码", "__ind_d"]).reset_index(drop=True)
    qc.register("__ind_l", lhs)
    qc.register("__ind_r", src.rename(columns={"v": "ind_v"}))
    try:
        j = qc.execute(
            """
            SELECT t.*, r."ind_v" AS "__ind_name"
            FROM __ind_l AS t
            ASOF LEFT JOIN __ind_r AS r
              ON t."股票代码" = r."股票代码" AND t."__ind_d" >= r."__ind_d"
            """
        ).df()
    finally:
        try:
            qc.unregister("__ind_l"); qc.unregister("__ind_r")
        except Exception:  # noqa: BLE001
            pass
    j = j.drop(columns=["__ind_d"])
    j = j.sort_values(["股票代码", "交易日期"]).reset_index(drop=True)
    return j


def _join_daily(df, qc, spec_map, exact=True):
    """日频数值表接入：spec_map = {列名: (表, 键列, [scale])}。
    exact=True → 精确日匹配（融资融券等日频完整源，缺=NaN，绝不 ASOF 前推伪造连续值）；
    exact=False → ASOF 前推（除权除息等事件源，取最近一次已知值，PIT 正确）。
    """
    if not spec_map or len(df) == 0:
        return df
    # 按表分组，一次 JOIN 拉该表所有列
    by_tbl = {}
    for col, (tbl, key, *rest) in spec_map.items():
        by_tbl.setdefault((tbl, key), {})[col] = rest[0] if rest else 1.0
    for (tbl, key), cols in by_tbl.items():
        select = ", ".join(f'f."{c}" AS "__d_{c}"' for c in cols)
        src_sql = f"""
            SELECT f."股票代码" AS fc, f."{key}" AS kd, {select}
            FROM {tbl} AS f
            WHERE f."{key}" IS NOT NULL
        """
        try:
            src = qc.execute(src_sql).fetchdf()
        except Exception:  # noqa: BLE001
            continue
        if len(src) == 0:
            for c in cols:
                df[f"__d_{c}"] = np.nan
            continue
        src = src.rename(columns={"fc": "股票代码", "kd": "__mat_d"})
        src["__mat_d"] = pd.to_datetime(src["__mat_d"]).dt.strftime("%Y-%m-%d")
        src = src.dropna(subset=["__mat_d"])
        if len(src) == 0:
            for c in cols:
                df[f"__d_{c}"] = np.nan
            continue
        lhs = df.copy()
        lhs["__mat_d"] = pd.to_datetime(lhs["交易日期"]).dt.strftime("%Y-%m-%d")
        lhs = lhs.sort_values(["股票代码", "__mat_d"]).reset_index(drop=True)
        src = src.sort_values(["股票代码", "__mat_d"]).reset_index(drop=True)
        qc.register("__mat_lhs", lhs)
        qc.register("__mat_rhs", src)
        try:
            if exact:
                joined = qc.execute(
                    """
                    SELECT t.*, r.* EXCLUDE (股票代码, __mat_d)
                    FROM __mat_lhs AS t
                    LEFT JOIN __mat_rhs AS r
                      ON t."股票代码" = r."股票代码" AND t."__mat_d" = r."__mat_d"
                    """
                ).df()
            else:
                joined = qc.execute(
                    """
                    SELECT t.*, r.* EXCLUDE (股票代码, __mat_d)
                    FROM __mat_lhs AS t
                    ASOF LEFT JOIN __mat_rhs AS r
                      ON t."股票代码" = r."股票代码" AND t."__mat_d" >= r."__mat_d"
                    """
                ).df()
        finally:
            try:
                qc.unregister("__mat_lhs"); qc.unregister("__mat_rhs")
            except Exception:  # noqa: BLE001
                pass
        joined = joined.sort_values(["股票代码", "交易日期"]).reset_index(drop=True)
        for c, scale in cols.items():
            col = f"__d_{c}"
            if col in joined.columns:
                joined[col] = pd.to_numeric(joined[col], errors="coerce") * scale
        df = joined
    return df


def _join_indicator(df, qc, ind_map):
    """成员标志表接入：ind_map = {表: 键列}。精确日匹配，缺=0（成员语义，非缺失）。"""
    if not ind_map or len(df) == 0:
        return df
    for tbl, key in ind_map.items():
        src_sql = f"""
            SELECT DISTINCT f."股票代码" AS fc, f."{key}" AS kd
            FROM {tbl} AS f
            WHERE f."{key}" IS NOT NULL
        """
        try:
            src = qc.execute(src_sql).fetchdf()
        except Exception:  # noqa: BLE001
            continue
        if len(src) == 0:
            continue
        src = src.rename(columns={"fc": "股票代码", "kd": "__mat_d"})
        src["__mat_d"] = pd.to_datetime(src["__mat_d"]).dt.strftime("%Y-%m-%d")
        ind_col = "__mat_ind_" + re.sub(r"\W+", "_", str(tbl))
        src[ind_col] = 1.0
        lhs = df.copy()
        lhs["__mat_d"] = pd.to_datetime(lhs["交易日期"]).dt.strftime("%Y-%m-%d")
        qc.register("__mat_lhs", lhs)
        qc.register("__mat_rhs", src)
        try:
            joined = qc.execute(
                f"""
                SELECT t.*, r."{ind_col}"
                FROM __mat_lhs AS t
                LEFT JOIN __mat_rhs AS r
                  ON t."股票代码" = r."股票代码" AND t."__mat_d" = r."__mat_d"
                """
            ).df()
        finally:
            try:
                qc.unregister("__mat_lhs"); qc.unregister("__mat_rhs")
            except Exception:  # noqa: BLE001
                pass
        joined[ind_col] = joined[ind_col].fillna(0.0)
        joined = joined.sort_values(["股票代码", "交易日期"]).reset_index(drop=True)
        df = joined
    return df


def _join_status(df, qc, status_map):
    """每日状态表接入：status_map = {列: (表, 键列)}。精确日匹配，是→1 否→0，缺=0。"""
    if not status_map or len(df) == 0:
        return df
    by_tbl = {}
    for col, (tbl, key) in status_map.items():
        by_tbl.setdefault((tbl, key), []).append(col)
    for (tbl, key), cols in by_tbl.items():
        select = ", ".join(f'f."{c}" AS "__s_{c}"' for c in cols)
        src_sql = f"""
            SELECT f."股票代码" AS fc, f."{key}" AS kd, {select}
            FROM {tbl} AS f
            WHERE f."{key}" IS NOT NULL
        """
        try:
            src = qc.execute(src_sql).fetchdf()
        except Exception:  # noqa: BLE001
            continue
        if len(src) == 0:
            for c in cols:
                df[f"__s_{c}"] = 0.0
            continue
        src = src.rename(columns={"fc": "股票代码", "kd": "__mat_d"})
        src["__mat_d"] = pd.to_datetime(src["__mat_d"]).dt.strftime("%Y-%m-%d")
        for c in cols:
            col = f"__s_{c}"
            src[col] = src[col].map(lambda v: 1.0 if str(v).strip() in ("是", "1", "True", "true") else 0.0)
        lhs = df.copy()
        lhs["__mat_d"] = pd.to_datetime(lhs["交易日期"]).dt.strftime("%Y-%m-%d")
        qc.register("__mat_lhs", lhs)
        qc.register("__mat_rhs", src)
        try:
            joined = qc.execute(
                """
                SELECT t.*, r.* EXCLUDE (股票代码, __mat_d)
                FROM __mat_lhs AS t
                LEFT JOIN __mat_rhs AS r
                  ON t."股票代码" = r."股票代码" AND t."__mat_d" = r."__mat_d"
                """
            ).df()
        finally:
            try:
                qc.unregister("__mat_lhs"); qc.unregister("__mat_rhs")
            except Exception:  # noqa: BLE001
                pass
        joined = joined.sort_values(["股票代码", "交易日期"]).reset_index(drop=True)
        df = joined
    return df


def _to_date_str(v):
    """把财务公告键统一成 'YYYY-MM-DD' 字符串。
    - datetime/date → 直接格式化
    - float/int YYMMDD（180420.0 = 2018-04-20）/ YYYYMMDD（20180420.0）→ 解析
    返回 None 表示无法识别（该行在 PIT 时被丢弃，绝不转乱）。
    """
    if v is None:
        return None
    if isinstance(v, (datetime, _date, pd.Timestamp)):
        return v.strftime("%Y-%m-%d")
    # IT-271 增补：VARCHAR 日期串（'2025-04-19' / '2025/4/19' / '20250419' / '250419'）
    #   业务表中「公告日期/上榜日」多为字符串列。旧实现直接走 int(float(v)) → ValueError
    #   → 返回 None 被丢弃，导致业绩报表/股东人数类 ASOF 源整体失效（静默全 NaN）。
    if isinstance(v, str):
        s = v.strip()
        if not s:
            return None
        m = re.match(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})", s)
        if m:
            y, mo, dd = int(m.group(1)), int(m.group(2)), int(m.group(3))
            if 1 <= mo <= 12 and 1 <= dd <= 31:
                return f"{y:04d}-{mo:02d}-{dd:02d}"
            return None
        if re.fullmatch(r"\d{8}", s):
            return f"{s[0:4]}-{s[4:6]}-{s[6:8]}"
        if re.fullmatch(r"\d{6}", s):
            yy, mo, dd = int(s[0:2]), int(s[2:4]), int(s[4:6])
            if 1 <= mo <= 12 and 1 <= dd <= 31:
                y = yy + 2000 if yy < 50 else yy + 1900
                return f"{y:04d}-{mo:02d}-{dd:02d}"
            return None
        return None
    try:
        s = str(int(float(v)))
    except (TypeError, ValueError):
        return None
    if len(s) == 6:
        try:
            yy, mm, dd = int(s[0:2]), int(s[2:4]), int(s[4:6])
            if not (1 <= mm <= 12 and 1 <= dd <= 31):
                return None
            y = yy + 2000 if yy < 50 else yy + 1900
            return f"{y:04d}-{mm:02d}-{dd:02d}"
        except Exception:  # noqa: BLE001
            return None
    if len(s) == 8:
        try:
            return f"{s[0:4]}-{s[4:6]}-{s[6:8]}"
        except Exception:  # noqa: BLE001
            return None
    return None


def _asof_fin(df, qc, table, item_col, key_col, expr=None):
    """事件源 ASOF 前推到个股日频面板。

    expr（IT-279 新增，可选）：当 asof 列不是源表原列、而需**确定性派生**时给出 SQL 表达式，
      例如业绩预告类型打分 `CASE WHEN f."预告类型"='预增' THEN 1.0 ... END`。表达式只做
      行内确定性映射（不引用其它行/不聚合/不排序），因此不引入任何未来函数。
      铁律：expr 的取值为 NULL 时该预告视为无值（不参与 ASOF 前推），与数值口径一致。
    """
    dst = f"__fin_{item_col}"
    if dst in df.columns:
        return df
    if len(df) == 0:
        return df
    if expr:
        val_sql = f"({expr})"
    else:
        val_sql = f'f."{item_col}"'
    fin_sql = f"""
        SELECT f."股票代码" AS fc, f."{key_col}" AS kd, {val_sql} AS v
        FROM {table} AS f
        WHERE {val_sql} IS NOT NULL AND f."{key_col}" IS NOT NULL
    """
    fin = qc.execute(fin_sql).fetchdf()
    if len(fin) == 0:
        df[dst] = np.nan
        return df
    fin = fin.rename(columns={"fc": "股票代码", "kd": f"T_{key_col}", "v": dst})
    # 财务公告键归一化为真实日期（时间序列的财报公告日期是 YYMMDD 浮点，季报是 DATE）
    fin[f"T_{key_col}"] = fin[f"T_{key_col}"].map(_to_date_str)
    fin = fin[fin[f"T_{key_col}"].notna()]
    if len(fin) == 0:
        df[dst] = np.nan
        return df
    lhs = df.copy()
    lhs[f"T_{key_col}"] = pd.to_datetime(lhs["交易日期"]).dt.strftime("%Y-%m-%d")
    # ASOF 需两表都按 股票代码 排序（日期为同一格式的 'YYYY-MM-DD' 字符串，可正确比较）
    lhs = lhs.sort_values(["股票代码", f"T_{key_col}"]).reset_index(drop=True)
    rhs = fin.sort_values(["股票代码", f"T_{key_col}"]).reset_index(drop=True)
    qc.register("__mat_lhs", lhs)
    qc.register("__mat_rhs", rhs)
    try:
        joined = qc.execute(
            f"""
            SELECT t.*, f."{dst}"
            FROM __mat_lhs AS t
            ASOF LEFT JOIN __mat_rhs AS f
              ON t."股票代码" = f."股票代码" AND t."T_{key_col}" >= f."T_{key_col}"
            """
        ).df()
    finally:
        try:
            qc.unregister("__mat_lhs"); qc.unregister("__mat_rhs")
        except Exception:  # noqa: BLE001
            pass
    joined = joined.drop(columns=[f"T_{key_col}"])
    joined = joined.sort_values(["股票代码", "交易日期"]).reset_index(drop=True)
    return joined


def _resolve_operand(ref, panel, outmap):
    """把操作数解析为 np 数组：数值字面量 → 常数列；列名 → 已算列。"""
    if isinstance(ref, (int, float)):
        return np.full(len(panel.date), float(ref))
    if isinstance(ref, str):
        if ref in outmap:
            return outmap[ref]
        # 允许数值字符串字面量
        if ref.replace(".", "", 1).isdigit() or ref.lstrip("-").replace(".", "", 1).isdigit():
            return np.full(len(panel.date), float(ref))
        raise FormulaError(f"引用未计算列: {ref}")
    raise FormulaError(f"非法操作数: {ref!r}")


def evaluate(ops, top_ref, panel: Panel):
    """按计划在面板上求值，返回最终 np 数组（NaN=无值）。"""
    outmap = {}
    for o in ops:
        if o.kind == "field":
            spec = FIELD[o.name]
            tp = spec["type"]
            if tp == "kline":
                outmap[o.out] = panel.cols[spec["kline"]].to_numpy(float)
            elif tp == "shares":
                outmap[o.out] = panel.cols.get(spec["shares"], np.full(len(panel.date), np.nan))
            elif tp in ("fin_q", "fin_ts"):
                item = next(iter(spec["fin_items"]))
                key = f"__fin_{item}"
                outmap[o.out] = panel.cols.get(key, np.full(len(panel.date), np.nan))
            elif tp == "xdxr":
                col = f"__d_{spec['xdxr_col']}"
                outmap[o.out] = panel.cols.get(col, np.full(len(panel.date), np.nan))
            elif tp == "daily":
                col = f"__d_{spec['daily_col']}"
                outmap[o.out] = panel.cols.get(col, np.full(len(panel.date), np.nan))
            elif tp == "daily_ind":
                ind_col = "__mat_ind_" + re.sub(r"\W+", "_", str(spec.get("daily_ind_table", "")))
                outmap[o.out] = panel.cols.get(ind_col, np.zeros(len(panel.date)))
            elif tp == "daily_status":
                col = f"__s_{spec['daily_status_col']}"
                outmap[o.out] = panel.cols.get(col, np.zeros(len(panel.date)))
            elif tp == "asof":
                # 事件源 ASOF 列（业绩报表/预告/股东人数/限售解禁），由 _asof_fin 接入
                col = f"__fin_{spec['asof_col']}"
                outmap[o.out] = panel.cols.get(col, np.full(len(panel.date), np.nan))
            elif tp == "macro":
                # 市场级广播列（宏观/市场宽度），由 _join_macro 接入
                col = f"__macro_{spec['macro_col']}"
                outmap[o.out] = panel.cols.get(col, np.full(len(panel.date), np.nan))
            elif tp == "derived":
                # 派生：直接对 expr（形如 total_shares*close）求值。
                # expr 的字段引用在 compile_expr 里生成 'field' Op，会再次落入本 evaluate
                # 的 field 分支，靠面板基础列解析；故此处直接递归 evaluate。
                sub_ops, sub_ref = compile_expr(spec["expr"])
                outmap[o.out] = evaluate(sub_ops, sub_ref, panel)
            else:
                raise FormulaError(f"未知字段类型 {tp}")
            outmap[o.out] = pd.to_numeric(pd.Series(outmap[o.out]), errors="coerce").to_numpy(float)
            continue
        if o.kind == "u":
            a = _resolve_operand(o.operands[0], panel, outmap)
            nm = o.name
            with np.errstate(divide="ignore", invalid="ignore"):
                if nm == "ln": v = np.log(a)
                elif nm == "log": v = np.log10(a)
                elif nm == "exp": v = np.exp(a)
                elif nm == "sqrt": v = np.sqrt(a)
                elif nm == "abs": v = np.abs(a)
                elif nm == "sign": v = np.sign(a)
                elif nm == "neg": v = -a
                elif nm == "logic_not": v = np.where(np.isnan(a), np.nan, (a == 0).astype(float))
                elif nm == "pow": v = np.power(a, _resolve_operand(o.operands[1], panel, outmap))
                elif nm == "logit":  # ln(p/(1-p))，p∈(0,1)
                    p = np.clip(a, 1e-9, 1 - 1e-9)
                    v = np.log(p / (1 - p))
                elif nm == "inv_norm":  # 反高斯(正态)变换：probit 近似 Φ⁻¹(p)≈4.91(p^0.14−(1−p)^0.14)
                    p = np.clip(a, 1e-9, 1 - 1e-9)
                    v = 4.91 * (np.power(p, 0.14) - np.power(1 - p, 0.14))
                else: raise FormulaError(f"未知一元算子 {nm}")
            outmap[o.out] = v
            continue
        if o.kind == "ts":
            s = pd.Series(_resolve_operand(o.operands[0], panel, outmap))
            panel.put_scratch("__ser", s)
            outmap[o.out] = _ts(panel, s, o.win, o.name, q=o.q)
            continue
        if o.kind == "cross":
            s = pd.Series(_resolve_operand(o.operands[0], panel, outmap))
            outmap[o.out] = _cross(panel, s, o.name)
            continue
        if o.kind == "cross_ind":
            s = pd.Series(_resolve_operand(o.operands[0], panel, outmap))
            outmap[o.out] = _cross_by_ind(panel, s, o.name)
            continue
        if o.kind == "corr":
            a = pd.Series(_resolve_operand(o.operands[0], panel, outmap))
            b = pd.Series(_resolve_operand(o.operands[1], panel, outmap))
            if o.name == "cov":
                outmap[o.out] = _cov(panel, a, b, o.win)
            elif o.name == "dslope":
                outmap[o.out] = _dslope(panel, a, b, o.win)
            else:
                outmap[o.out] = _corr(panel, a, b, o.win)
            continue
        if o.kind == "reg":
            # 滚动一元回归（Y=operands[0] 对 X=operands[1]）：
            #   name ∈ slope(斜率/贝塔) | alpha(截距) | resid(残差) | r2(拟合优度)。
            #   IT-271 补：此前该 kind 在求值层缺失 → reg_slope/reg_resid 类因子
            #   「判全自动却物化必炸」（引用未计算列）。此处按 _regress 语义接线。
            a = pd.Series(_resolve_operand(o.operands[0], panel, outmap))
            b = pd.Series(_resolve_operand(o.operands[1], panel, outmap))
            outmap[o.out] = _regress(panel, a, b, o.win, o.name)
            continue
        if o.kind == "b":
            a = _resolve_operand(o.operands[0], panel, outmap)
            b = _resolve_operand(o.operands[1], panel, outmap)
            name = o.name
            with np.errstate(divide="ignore", invalid="ignore"):
                if name == "add": v = a + b
                elif name == "sub": v = a - b
                elif name == "mul": v = a * b
                elif name == "div": v = div0(a, b).to_numpy()
                elif name == "pow": v = np.power(a, b)
                # IT-279 修复：逐元素 max/min（bmax/bmin）此前**只在编译层生成、求值层缺失**
                #   → 任何用到「max(A,B)/min(A,B)」二元形态的因子（如 Corwin-Schultz 两日
                #   最高/最低价）在物化期抛 UnboundLocalError（判全自动却物化必炸）。
                #   语义：逐元素取大/取小，任一为 NaN 则结果 NaN（缺失不参与比较）。
                elif name == "bmax": v = np.where(np.isnan(a) | np.isnan(b), np.nan, np.maximum(a, b))
                elif name == "bmin": v = np.where(np.isnan(a) | np.isnan(b), np.nan, np.minimum(a, b))
                else: raise FormulaError(f"未知二元算子 {name}")
            outmap[o.out] = v
            continue
        if o.kind == "cmp":
            # 逐元素比较 → 布尔列（True=1 / False=0），NaN 参与比较保持 NaN
            a = _resolve_operand(o.operands[0], panel, outmap)
            b = _resolve_operand(o.operands[1], panel, outmap)
            op = o.name
            nan_a, nan_b = np.isnan(a), np.isnan(b)
            with np.errstate(invalid="ignore"):
                if op in ("=", "=="): v = (a == b).astype(float)
                elif op == "!=": v = (a != b).astype(float)
                elif op == ">": v = (a > b).astype(float)
                elif op == "<": v = (a < b).astype(float)
                elif op == ">=": v = (a >= b).astype(float)
                elif op == "<=": v = (a <= b).astype(float)
                else: raise FormulaError(f"未知比较算子 {op}")
            v = np.where(nan_a | nan_b, np.nan, v)
            outmap[o.out] = v
            continue
        if o.kind == "logic":
            # 布尔组合：NaN 视为 False（条件不满足）——AND/OR 信号组合语义，
            # 与 where 的"cond NaN→NaN"不同：技术面条件在窗口未满期即视为不满足。
            a = np.where(np.isnan(_resolve_operand(o.operands[0], panel, outmap)), 0.0,
                         _resolve_operand(o.operands[0], panel, outmap))
            b = np.where(np.isnan(_resolve_operand(o.operands[1], panel, outmap)), 0.0,
                         _resolve_operand(o.operands[1], panel, outmap))
            with np.errstate(invalid="ignore"):
                if o.name == "and": v = ((a != 0) & (b != 0)).astype(float)
                elif o.name == "or": v = ((a != 0) | (b != 0)).astype(float)
                else: raise FormulaError(f"未知逻辑算子 {o.name}")
            outmap[o.out] = v
            continue
        if o.kind == "where":
            # where(cond, a, b)：cond 非零且非 NaN → a，否则 b
            cond = _resolve_operand(o.operands[0], panel, outmap)
            a = _resolve_operand(o.operands[1], panel, outmap)
            b = _resolve_operand(o.operands[2], panel, outmap)
            with np.errstate(invalid="ignore"):
                v = np.where(np.isnan(cond), np.nan,
                             np.where(cond != 0, a, b))
            outmap[o.out] = v
            continue
        raise FormulaError(f"未知 Op kind: {o.kind}")
    if top_ref[0] == "num":
        return np.full(len(panel.date), top_ref[1])
    v = np.asarray(outmap[top_ref[1]], dtype=float)
    # 数值边角净污（IT-073）：corr/div/pow 在局部恒定窗口或 0 除时会产生 ±inf/NaN。
    # 这些不是真实因子值而是算法产物；若保留 inf，个别异常 cell 会污染整列 min/max，
    # 使「常量列守卫」对真实因子（如 corr(close,volume,20)=量价相关）误伤整列拒绝。
    # 统一把非有限值净化为 NaN（视为缺失），让守卫只拦真正的退化常量列。
    v[~np.isfinite(v)] = np.nan
    return v


# ============================================================
# 六、IC 计算（复用 factor_import 口径：逐日横截面 Spearman vs 次日收益）
# ============================================================

def compute_factor_ic(val, panel, factor_colname):
    if "收盘价" not in panel.cols:
        return {"mean": None, "ir": None, "trend": None}
    df = pd.DataFrame({
        "ts_code_norm": pd.Series(panel.code).astype(str),
        "date": pd.to_datetime(pd.Series(panel.date)),
        "close": panel.cols["收盘价"].to_numpy(float),
        factor_colname: val,
    })
    res = factor_import.compute_ic(df, [factor_colname])
    return res.get(factor_colname, {"mean": None, "ir": None, "trend": None})


# ============================================================
# 七、可物化性判定（独立逻辑，绝不采信现成"本地可算"标记）
# ============================================================

# 白话"判词"：出现即说明定义里夹带无法机械翻译的规则 → 判「需人译」。
# IT-250 v3 已把可翻译词（回归/残差/排名/排序/滚动/累计/同比/环比/月度/季度/年均/
# 三年/五年/两年/暴露/标准化/加权/分位/滑动）移出本表——翻译层负责消化，残余才拦。
_PROSE_HINTS = [
    "分组", "赋分", "打分", "组合", "配对", "中性", "多空", "对冲", "贝塔", "敏感",
    "择时", "胜率", "回撤", "夏普", "分档", "阈", "门", "分层", "秩", "哑变量",
    "事件", "公告后", "涨停后", "龙虎榜", "解禁", "封单", "连板", "破发", "上市首日",
    "行业", "板块", "行业内", "申万", "概念板块", "指数", "超额", "情绪",
    "换手率落", "概率", "显著", "统计", "占比", "次数", "频率", "比例",
    # 无数据源概念（预测/模型类）
    "预测", "一致预期", "分析师", "garch", "arch",
    "ARCH", "GARCH", "CAPM", "ff3", "ff5", "carhart", "sic", "naics", "gics",
]
# IT-271 判词表清理：cpi/gdp/mlf 已接入真实宏观数据源（宏观.居民消费价格指数/国内生产总值/…），
# 不再是「无数据源概念」。若不移除，翻译后的字段名 cpi_yoy/gdp_yoy 会命中子串判词被误杀
# （原文「CPI同比」→ cpi_yoy，判词 "cpi" 命中 "cpi_yoy" → 误判需人译）。
_PROSE_HINTS = [h for h in _PROSE_HINTS if h not in ("cpi", "gdp", "mlf")]
# capm/capmad 假阳性修复：白话判词「capm」「CAPM」因下划线属词字符，作为子串会命中
# 合法的截面市值中性化算子族名 "动量_capmad"(Cross-Sectional Market Adjustment)，
# 把 FC2120-2232 族 21+ 个真实可算因子误判「候选含白话判词(capm)」而拒算。故从判词表
# 移除 capm/CAPM：真正的 CAPM 模型因子仍是白话，会经编译/字段映射/IC 关诚实判「需人译」，
# 绝不因移除判词而虚假放行。
_PROSE_HINTS = [h for h in _PROSE_HINTS if h not in ("capm", "CAPM")]

# 明显需要统计/流通数据但难以落位的概念字段 → 直接判不可自动物化
# （ewma/winsorize 已在算子库 _FN 注册为可执行算子，不能在此拦截——否则编译通过也被误杀）
_HARD_CONCEPTS = {
    "beta", "alpha", "sigma", "mutual_information", "sharpe", "drawdown",
    "industry", "sector", "neutralize", "fit", "basket",
}

# 白话词 → ts/cross 算子（语义无歧义才允许翻译；仍须经编译+字段映射+真实IC三重关）
_ACTORN_CN = {
    "均值": "mean", "平均": "mean", "中位数": "median", "中值": "median",
    "标准差": "std", "标准偏差": "std", "波幅": "std", "方差": "var",
    "偏度": "skew", "峰度": "kurt",
    "最大值": "max", "最高值": "max", "hhv": "max",
    "最小值": "min", "最低值": "min", "llv": "min",
    "求和": "sum", "总和": "sum", "累计": "sum",
}

# 中文窗口单位 → 交易日换算（行业标准近似：月≈21、季≈63、年≈250、周≈5、半年≈126）
_WIN_UNIT = {"日": 1, "天": 1, "周": 5, "月": 21, "季度": 63, "季": 63,
             "年": 250, "半年": 126, "期": 21}

# ============ IT-250 v4 中文金融术语词典（全量攻坚核心：中文名词 → 真实英文字段）============
# 铁律：
#  ① 只收录「无窗口语义、纯名词性」的科目——收益/涨幅/均值/累计/同比等窗口语义词由 T 规则
#     消化，进词典会破坏句型翻译（如"过去20日收益率"含"收益率"，替换后 T3 失配）。
#  ② 值可以是表达式（如融资净买入=买入-偿还），但括号必须闭合，且内部 token 全部在 FIELD。
#  ③ 最长优先匹配 + 中文边界保护：(?<![一-鿿])词(?![一-鿿])——"净利润"不会命中"净利润率"、
#     "现金"不会命中"现金流量"。
#  ④ 所有英文字段/表达式必须已在 FIELD 注册（实查数据源存在），绝不为凑数造字段。
_TERM_CN = {
    # ---- 行情名词（无窗口语义，全部真实映射日K线列）----
    # 铁律：成交额/成交金额/最高价/最低价 不进词典——「近20日均成交额」「过去52周最高价」
    #       等窗口形态由 T17/_win_convert 消化，进词典会破坏窗口换算（FC0059 曾因此报 ln 1 参）。
    "当日成交量": "volume", "成交量": "volume",
    "换手率": "turn",
    "收盘价": "close", "最新价": "close", "开盘价": "open",
    # ---- 规模化因子族（FC3xxx/4xxx）「当日X」前缀复合词条 ----
    # 铁律：仅补「当日」前缀形（当日收盘价/最高价/最低价/成交额…），可安全映射当日日K列；
    #       绝不补裸「最高价/最低价/成交额」——那是给「近20日均成交额/过去52周最高价」
    #       窗口形态留白（由 T17/_win_convert 消化），裸词入库会破坏窗口换算（FC0059 教训）。
    "当日收盘价": "close", "当日收盘": "close", "当日最新价": "close",
    "当日开盘价": "open", "当日最高价": "high", "当日最低价": "low",
    "当日成交额": "amount", "当日成交量额": "amount", "当日换手率": "turn",
    "当日总市值": "market_cap", "当日流通市值": "float_market_cap",
    # ---- 市值/估值（派生字段已注册）----
    "总市值": "market_cap", "流通市值": "float_market_cap",
    "市盈率": "pe_ttm", "市净率": "pb", "市销率": "ps", "股息率": "dividend_yield",
    "每股收益": "eps_ttm", "每股净资产": "bvps",
    # ---- 财务名词（财务时间序列 586 列，PIT 键=财报公告日期）----
    "货币资金": "cash", "现金及现金等价物": "cash_equivalents",
    "带息负债": "interest_debt", "有息负债": "interest_debt",
    "资产总计": "total_assets", "资产总额": "total_assets", "总资产": "total_assets",
    "负债合计": "total_debt", "总负债": "total_debt",
    "所有者权益": "book_equity", "股东权益": "book_equity", "净资产": "book_equity",
    "营业总收入": "total_revenue_ttm", "营业收入": "total_revenue_ttm", "营收": "total_revenue_ttm",
    "归母净利润": "net_income_ttm", "净利润": "net_income_ttm",
    "经营活动现金流": "ocf_ttm", "经营现金流": "ocf_ttm",
    "研发费用": "rd_expense",
    "毛利率": "gross_margin_ts", "净利率": "net_margin_ts",
    "资产负债率": "debt_ratio",
    "商誉": "goodwill", "无形资产": "intangible_assets",
    "应收账款": "accounts_receivable", "存货": "inventory", "固定资产": "fixed_assets",
    # 营运资产/营运负债 = 流动资产/流动负债（行业标准口径，FC0074 类因子）
    "营运资产": "current_assets", "营运负债": "current_liab",
    # ---- 融资融券（资金流.融资融券，日频 ASOF）----
    "融资买入额": "margin_buy_amount", "融资偿还额": "margin_repay_amount",
    "融资净买入": "(margin_buy_amount-margin_repay_amount)",
    "融资余额": "margin_balance", "融券余额": "short_balance",
    "融券余量": "short_volume", "融资融券余额": "margin_total",
    # ---- 分红派息（除权除息，元/10股→每股元）----
    "每股分红": "dps", "每股股利": "dps",
    "每股现金分红": "dps", "现金分红": "dps", "年度每股现金分红": "dps",
    "每股现金股利": "dps", "现金股利": "dps",
    # ---- 价格别名（收盘口径）----
    "当前股价": "close", "股票价格": "close", "股价": "close", "现价": "close",
    # ---- 股本/股本结构（股本表）----
    "总股本": "total_shares", "流通股本": "float_share", "流通股数": "float_share",
    # ---- 盈利预测/未预期盈余类（盈利预测表 + SUE 派生）----
    "未预期盈余": "sue", "累计未预期盈余": "sue", "标准化未预期盈余": "sue",
    "每股收益ttm": "eps_ttm", "每股收益t": "eps_ttm",
    # ---- IT-253 v2 词典扩围（响应 TOP token 缺口）----
    "盈利市值比": "ep", "盈利价格比": "ep",
    "净利润率": "net_margin_ts", "销售额": "total_revenue_ttm",
    "主力净流入": "main_net_inflow", "主力资金净流入": "main_net_inflow",
    "主力净流入率": "main_net_inflow_ratio", "大单净额": "net_big_order",
    "超大单净额": "net_xbig_order", "中单净额": "net_mid_order",
    "小单净额": "net_small_order",
    # ---- 主动买卖资金流（任务A）：映射到 主买/主卖 真实列及派生净额（派生/近似口径）----
    # 仅映射「金额」口径——绝不把「主动买入量」(成交量)拿额度字段冒充（字段语义唯一公理）。
    # 词条用长词优先保护，避免「主动买入金额」先被「主动买入」短词截断。
    "净主动买入额": "net_active_buy", "净主动买入": "net_active_buy",
    "主动买入金额": "active_buy_amount", "主动卖出金额": "active_sell_amount",
    "主买大单金额": "big_buy", "主卖大单金额": "big_sell",
    "净回购率": "(dps*total_shares)/total_market_cap",
    "研发支出": "rd_expense", "研发费用率": "rd_expense/total_revenue_ttm",
    # ---- IT-253 v3 词典扩围（响应 collect_paren_cn 高频中文参数残留）----
    # 全部映射到 FIELD 已注册字段，实查数据源存在，绝不为凑数造字段。
    "应收": "accounts_receivable", "应收款项": "accounts_receivable",
    "北向持股占比": "north_holding_ratio", "北向持股比例": "north_holding_ratio",
    "北向资金持股": "north_holding_shares", "北向持股": "north_holding_shares",
    "大单净流入": "net_big_order", "超大单净流入": "net_xbig_order",
    "中单净流入": "net_mid_order", "小单净流入": "net_small_order",
    "换手": "turn", "振幅": "amplitude",
    "开盘价": "open", "收盘": "close", "最新收盘": "close",
    "销售费用": "selling_exp", "管理费用": "admin_exp",
    "财务费用": "fin_exp", "营业成本": "cogs",
    "营业利润": "operating_profit", "税前利润": "profit",
    "每股经营现金流": "ocf_ps", "经营现金流": "ocf_ttm",
    "研发费用": "rd_expense", "研发投入": "rd_expense",
    "负债率": "debt_ratio", "资产负债率": "debt_ratio",
    "流动比率": "current_ratio", "速动比率": "quick_ratio",
    "市销率": "ps", "股息": "dps",
    "净利润增速": "net_profit_growth_rate", "营收增速": "revenue_growth_rate",
    "业绩增速": "net_profit_growth_rate", "利润增速": "net_profit_growth_rate",
    "每股净资产": "bvps",
    # ---- IT-253 v4 词典扩围（TTM 尾缀复合词条，消除「净利润TTM→net_income_ttmTTM」残渣）----
    # 铁律：这些词条必须长于裸名词（长度排序自动保证最长优先），把「名词+TTM」整体映射，
    #       避免裸名词先命中后 TTM 残渣粘连成未知字段（FC0532/FC0533/FC0537 类根因）。
    "归母净利润TTM": "net_income_ttm", "净利润TTM": "net_income_ttm",
    "净利润ttm": "net_income_ttm", "归母净利润ttm": "net_income_ttm",
    "营业总收入TTM": "total_revenue_ttm", "营业收入TTM": "total_revenue_ttm",
    "营收TTM": "total_revenue_ttm", "营收ttm": "total_revenue_ttm",
    "销售额TTM": "total_revenue_ttm", "每股收益TTM": "eps_ttm",
    "经营现金流TTM": "ocf_ttm", "每股经营现金流TTM": "ocf_ps",
    # ---- IT-259 基础因子别名（大盘/动量/ROE/换手等 base 概念 → 真实落位字段）----
    # 铁律：全部映射 FIELD 已注册真实列（momentum_ret/roe_ts/turn…），实查数据源存在；
    #       仅补「原始X」前缀形与 base 裸名词，绝不造字段。「原始」是"raw"语义前缀，
    #       与规整化(rank/capmad)对照，落位同一原始字段真实可信。
    "原始动量": "momentum_ret", "价格动量": "momentum_ret", "动量": "momentum_ret",
    # IT-261 基因子映射（与上方 IT-261 derived 字段配套）：反转/波动率 落位真实派生字段，
    # 短周期风格基础。中文边界保护保证只命中独立词(「反转信号」中被"信"字隔断不命中原词不重叠)。
    "原始反转": "reversal", "反转": "reversal",
    "原始波动率": "volatility", "波动率": "volatility",
    "原始ROE": "roe_ts", "净资产收益率": "roe_ts", "ROE": "roe_ts",
    "原始换手率": "turn", "原始换手": "turn",
    # IT-262 rankz/rankrel 学术秩家族基名映射（FC2164-2232 等）：
    #   `rank(原始PE)`/`rank(原始资金流)`/`原始PB` 等短语基名 → 真实已注册字段；
    #   T26f/T26g 后续把 inv_norm((rank(X)-0.5)/N) → inv_norm(rank(X))、
    #   rank(X)-全市场rank均值 → rank(X)-cs_mean(rank(X))。
    #   铁律：仅认「原始X」复合基名，绝不裸 map 通用词（PE/资金流 会误炸窗口/加权语境）。
    "原始PE": "pe_ttm", "原始PB": "pb", "原始PS": "ps",
    "原始市盈率": "pe_ttm", "原始市净率": "pb", "原始市销率": "ps",
    "原始资金流": "main_net_inflow",
    "对数市值": "ln(market_cap)", "市值对数": "ln(market_cap)",
    "对数流通市值": "ln(float_market_cap)", "流通市值对数": "ln(float_market_cap)",
    "盈利收益率": "ep", "盈利回报率": "ep",
    "账面市值比": "book_to_market", "账面市值": "book_to_market",
    "每股经营现金流": "ocf_ps", "自由现金流": "ocf",
    # ---- IT-270 事件/资金流因子族术语映射（映射到上方 IT-270 真实字段）----
    # ① 股权质押：质押比例/质押率 → pledge_ratio；质押股数/市值 → 真实列。
    "股权质押比例": "pledge_ratio", "质押比例": "pledge_ratio", "质押率": "pledge_ratio",
    "质押股数": "pledge_shares", "质押市值": "pledge_value", "质押股票市值": "pledge_value",
    "市价": "close", "融资额": "margin_total",
    # ② 龙虎榜：净买额/买额/卖额/成交额 → 龙虎榜真实列（无机构列绝不硬造）。
    "龙虎榜净买额": "lhb_net", "龙虎榜净买": "lhb_net",
    "龙虎榜买入总额": "lhb_buy", "龙虎榜卖出总额": "lhb_sell",
    "龙虎榜买入额": "lhb_buy", "龙虎榜卖出额": "lhb_sell", "龙虎榜成交额": "lhb_amount",
    # ③ 涨停统计：一字涨停/连续涨停 → INTEGER 数值字段。
    "一字涨停": "limit_up_yizi", "一字跌停": "limit_down_yizi",
    "连续涨停交易日数": "limit_up_streak", "连续涨停日数": "limit_up_streak",
    "连续涨停": "limit_up_streak",
    # ④ 北向净买入（资金流.北向资金，市场级净流入近似）。
    "北向资金净买入额": "north_net_buy", "北向资金当日净买入": "north_net_buy",
    "北向资金净买入": "north_net_buy", "北向净买入额": "north_net_buy",
    "北向净买入": "north_net_buy",
    # ---- IT-271 词典扩围（响应残渣盘点 TOP 词；每条均已逐列实查 quant.duckdb 核对）----
    # 铁律：只收录「唯一语义」名词；歧义词（如「涨停」既是标志又是家数）绝不裸收。
    # ① 市值（纯名词，日K×股本派生；窗口语境同样成立，如「近20日市值均值」）
    "市值": "market_cap",
    # ② 涨停板细节（资金流.涨停板，精确日匹配）
    "开板次数": "limit_up_open_times", "封单金额": "limit_up_seal_amount",
    "封单资金": "limit_up_seal_amount", "封单量": "limit_up_seal_volume",
    # ③ 涨停统计（资金流.涨停统计）
    "连续涨停天数": "limit_up_streak_d", "连板高度": "limit_up_streak_d",
    "跌停": "limit_down", "涨停标志": "limit_up_flag",
    # ④ 北向个股（资金流.北向个股明细，个股级）
    "北向持股占比": "north_hold_ratio", "北向持股数量": "north_hold_shares",
    "北向持股市值": "north_hold_value",
    "北向增持资金": "north_add_amount", "北向增持股数": "north_add_shares",
    "北向持股市值变化": "north_value_change",
    # ⑤ 质押结构（资金流.股权质押）
    "质押笔数": "pledge_deal_count", "限售股质押数": "pledge_restricted_shares",
    # ⑥ 业绩报表/预告（asof 公告日 PIT）
    "业绩变动幅度": "forecast_change_amplitude", "预告幅度": "forecast_change_amplitude",
    "预测数值": "forecast_value", "上年同期值": "forecast_prev_value",
    "营收同比增长": "revenue_yoy_report", "营收环比增长": "revenue_qoq_report",
    "净利润同比增长": "net_profit_yoy_report", "净利润环比增长": "net_profit_qoq_report",
    "销售毛利率": "gross_margin_report", "报告期每股收益": "eps_report",
    "报告期净利润": "net_profit_report", "报告期营业收入": "revenue_report",
    # ⑦ 股东人数（事件.股东人数，asof 公告日）
    "股东户数变化比例": "holder_count_change_ratio", "股东户数变化": "holder_count_change",
    "股东户数": "holder_count_q", "户均持股市值": "holder_avg_mcap",
    "户均持股数量": "holder_avg_shares", "人均持股": "holder_avg_shares",
    "户均持股": "holder_avg_shares",
    # ⑧ 限售解禁（事件.限售解禁，asof 解禁日）
    "解禁前占比": "unlock_ratio_pre", "解禁比例": "unlock_ratio_pre",
    "解禁股数": "unlock_shares", "实际解禁股数": "unlock_shares_actual",
    "实际解禁市值": "unlock_mcap_actual",
    # ⑨ 宏观（宏观.*，市场级 ASOF 广播）
    "CPI同比": "cpi_yoy", "CPI环比": "cpi_mom", "CPI": "cpi_yoy",
    "PPI同比": "ppi_yoy", "PPI环比": "ppi_mom", "PPI": "ppi_yoy",
    "GDP同比": "gdp_yoy", "GDP增速": "gdp_yoy", "GDP": "gdp_yoy",
    "工业增加值同比": "ind_prod_yoy", "工业增加值增速": "ind_prod_yoy",
    "工业增加值": "ind_prod_yoy",
    "当月新增贷款": "new_loan_mom", "新增贷款": "new_loan_mom",
    "新增贷款同比": "new_loan_yoy", "新增贷款累计": "new_loan_cum",
    "LPR1年": "lpr_1y", "LPR5年": "lpr_5y", "LPR": "lpr_1y", "政策利率": "lpr_1y",
    "十年期国债收益率": "bond_yield_10y", "10年期国债收益率": "bond_yield_10y",
    "一年期国债收益率": "bond_yield_1y", "3月期国债收益率": "bond_yield_3m",
    "国债收益率": "bond_yield_10y",
    "制造业PMI": "pmi_mfg", "非制造业PMI": "pmi_nonmfg", "PMI": "pmi_mfg",
    "M1同比": "m1_yoy", "M2同比": "m2_yoy",
    "M1货币": "m1_money", "M2货币": "m2_money",
    "社会融资规模": "social_financing", "社融": "social_financing",
    # ⑩ 市场宽度（行情.市场概览，日频市场级）
    "涨停家数": "mkt_limit_up_count", "最大连板数": "mkt_max_streak",
    "最大连板高度": "mkt_max_streak", "连板家数": "mkt_streak_ge2",
    "涨停率": "mkt_limit_up_rate", "市场总成交额": "mkt_total_amount",
    "市场资金净流入": "mkt_money_net_inflow",
}
# 英文缩写术语（非中文边界保护，用 ASCII 词边界）
_TERM_EN = {
    "EBITDA": "ebitda", "EBIT": "ebit_ts", "SUE": "sue",
}

# 编译一次：按长度降序（最长优先），中文边界保护
_TERM_CN_PAT = re.compile(
    "|".join(re.escape(w) for w in sorted(_TERM_CN, key=len, reverse=True)))
_TERM_EN_PAT = re.compile(
    "|".join(r"(?<![A-Za-z0-9_])" + re.escape(w) + r"(?![A-Za-z0-9_])"
             for w in sorted(_TERM_EN, key=len, reverse=True)))


# ============ IT-277 整句短语 → 算式映射（因子全量攻坚·套壳因子解锁核心）============
# 背景：Alpha101 风格套壳因子（FC45xx-62xx 等）把同一中文概念短语反复包装进
#   mean/std/delta/log/sqrt/sign/rank/zscore/pow/delta 等算子，中文短语在
#   extract_equation_candidates 被剥空 → 函数首参丢失 → 「XX 需作用于字段」。
# 解法：把高频概念短语整体替换为「真实字段构造的行业标准口径英文算式」，
#   替换产物再走既有编译/字段映射/退化三关，任一不过仍诚实判「需人译」。
# 铁律：
#  ① pattern 按长度降序（长短语先命中），中文边界守卫，绝不命中子串；
#  ② 替换产物必须全英文、括号闭合、字段全部 FIELD 已注册（实查数据源存在）；
#  ③ 语义为「诚实近似」：用真实字段的行业标准口径（如特质波动=月度回归残差标准差、
#     Amihud 流动性载荷=换手率回归），绝不造假、绝不造字段；近似口径写注释留痕；
#  ④ 若短语对应「事件/公告/分析师预测」等无字段可落位的语义 → 不收录，如实挂账需人译。
_PHRASE_PATTERNS: list[tuple[str, str]] = [
    # ---- 特质波动/偏度/峰度族（月度收益对市场回归残差的分布形态；reg_resid(ret,market_ret,21)
    #      月度回归残差，63 日=3 个月滚动窗口估计）----
    (r"月度收益对市场回归残差的偏度\s*\(即特质偏度\)",
     "skew(reg_resid(ret, market_ret, 21), 63)"),
    (r"月度收益对市场回归残差的偏度", "skew(reg_resid(ret, market_ret, 21), 63)"),
    (r"月度收益对市场回归残差的四阶峰度", "kurt(reg_resid(ret, market_ret, 21), 63)"),
    (r"月度日收益对市场回归残差的标准差", "std(reg_resid(ret, market_ret, 21), 63)"),
    (r"月度收益对市场回归残差的标准差", "std(reg_resid(ret, market_ret, 21), 63)"),
    # ---- 市场贝塔族（250 日=1 年回归斜率；market_ret 为全市场等权日收益派生字段）----
    (r"股票对市场超额收益的回归贝塔", "reg_slope(ret, market_ret, 250)"),
    (r"个股对市场超额收益的回归贝塔", "reg_slope(ret, market_ret, 250)"),
    (r"对CAPM/市场回归的月度残差累加\s*\(12月\)", "sum(reg_resid(ret, market_ret, 21), 252)"),
    (r"对CAPM/市场回归的月度残差累加", "sum(reg_resid(ret, market_ret, 21), 252)"),
    # ---- 零收益交易日占比（当月 21 日内 |ret|<1e-9 的计数占比；count=滚动求和算子）----
    (r"当月内\s*收益绝对为0的交易日占比", "count(where(abs(ret)<1e-9, 1.0, 0.0), 21)/21"),
    (r"当月/期内\s*收益绝对为0的交易日占比", "count(where(abs(ret)<1e-9, 1.0, 0.0), 21)/21"),
    (r"当月内\s*收益为0的交易日占比", "count(where(abs(ret)<1e-9, 1.0, 0.0), 21)/21"),
    (r"收益绝对为0的交易日占比", "count(where(abs(ret)<1e-9, 1.0, 0.0), 21)/21"),
    # ---- 周频动量/剔除窗口累计（5 周=25 日，剔除最近 2 周=10 日 → 10~24 日前收益累计）----
    (r"过去5周剔除最近2周的周收益累计", "sum(delay(ret, 10), 15)"),
    (r"过去5周剔除最近2周的收益累计", "sum(delay(ret, 10), 15)"),
    # ---- 负侧偏度（仅负收益子样本偏度；0 填充保持长度，63 日滚动）----
    (r"负侧偏度\s*\(仅取负收益的偏度\)", "skew(where(ret<0, -abs(ret), 0.0), 63)"),
    (r"负侧偏度", "skew(where(ret<0, -abs(ret), 0.0), 63)"),
    # ---- 上行/下行波动差（下行多则值大：下行半方差-上行半方差，63 日）----
    (r"上行波动与下行波动的差值", "std(where(ret<0, ret, 0.0), 63)-std(where(ret>0, ret, 0.0), 63)"),
    # ---- 净动量（12 月动量剔除最近 1 月重叠：21~251 日累计）----
    (r"去掉当期与上一期重叠后的净动量", "sum(delay(ret, 21), 231)"),
    # ---- 流动性载荷族（市场流动性代理=全市场平均换手率；250 日回归）----
    (r"个股流动性变化与市场聚合流动性变化的回归贝塔",
     "reg_slope(delta(turn, 1), delta(cs_mean(turn), 1), 250)"),
    (r"个股流动性对市场流动性同步的回归贝塔", "reg_slope(turn, cs_mean(turn), 250)"),
    (r"个股对市场流动性因子组合\s*\(高敏感多头-低敏感空头\)\s*的回归载荷",
     "reg_slope(ret, cs_mean(turn), 250)"),
    (r"个股对市场流动性因子组合的回归载荷", "reg_slope(ret, cs_mean(turn), 250)"),
    # ---- 正负收益期累计之差（12 月=252 日；正收益期累计-负收益期累计）----
    (r"将过去12月按收益正负划分A\(正\)/B\(负\)期累计之差",
     "sum(where(ret>0, ret, 0.0), 252)-sum(where(ret<0, ret, 0.0), 252)"),
    (r"将过去12月按收益正负划分的正负期累计之差",
     "sum(where(ret>0, ret, 0.0), 252)-sum(where(ret<0, ret, 0.0), 252)"),
    # ---- 已实现波动率反向排序（12 季度=756 日已实现波动率，排名取负=低波动高分）----
    (r"近12个季度已实现波动率的反向排序", "cs_rank(-std(ret, 756))"),
    # ---- 12 月动量超额（个股 12 月动量 - 市场同期动量）----
    (r"12个月动量\s*市场同期动量超额", "mom(ret, 252)-mom(market_ret, 252)"),
    (r"个月动量\s*市场同期动量超额", "mom(ret, 252)-mom(market_ret, 252)"),
    # ---- 资产增速低-高分组负向得分（低投资暴露：资产增速排名取负）----
    (r"按资产增速分组的负向排序得分", "cs_rank(-mom(total_assets, 252))"),
]


def _translate_terms(f: str) -> str:
    """中文金融术语 → 英文字段/表达式（在 _strip_cjk 之前执行，中文形态尚在）。"""
    # IT-271 词边界安全替换（最小扰动版）：中文词直译为 ASCII 字段时，仅当替换结果
    #   与「紧邻的 ASCII 标识符字符」相接时才补空格——否则会拼出 'roe_tsmarket_cap'、
    #   'net_profit_growth_ratemarket_cap' 这类垃圾 token（整式编译失败）。
    #   铁律：① 只在真会粘连（相邻字符是 [A-Za-z0-9_]）时插空格，其余位置保持原样——
    #        避免全局加空格扰动候选切分空间（曾致 91 例假退位）；
    #        ② 粘连切开后交由后续 T 规则/候选切分处理，绝不默认为乘法（不造语义）；
    #        ③ 中文-中文相邻（跌停收盘）不插空格：其产物本就是不可机械计算的语义，
    #           保持粘连可让整式诚实判「需人译」，不误伤其它子式。
    def _safe_sub(pat, mapping):
        def _rep(m):
            rep = mapping[m.group(0)]
            s, e = m.start(), m.end()
            left = f[s - 1] if s > 0 else ""
            right = f[e] if e < len(f) else ""
            if rep[:1].isalnum() and left and re.match(r"[A-Za-z0-9_]", left):
                rep = " " + rep
            if rep[-1:].isalnum() and right and re.match(r"[A-Za-z0-9_]", right):
                rep = rep + " "
            return rep
        return pat.sub(_rep, f)

    f = _safe_sub(_TERM_EN_PAT, _TERM_EN)
    # 中文边界保护：前后都不得是汉字（"净利润率"里的"净利润"不替换）
    return _safe_sub(_TERM_CN_PAT, _TERM_CN)


def _win_convert(f: str, n_hits: int) -> tuple[str, int]:
    """把「过去/近/最近 N 月/周/年/季度」等窗口换算成交易日（N×标准系数）。

    语义铁律：换算系数是行业通用近似（月≈21、年≈250、周≈5），属合理近似不算造假；
    被换算的窗口上下文必须是纯窗口（收益/涨幅/均值/最高价/累计/变动等时序量纲）。
    """
    # 「跳过最近N月/年/周/日」是窗口区间起点的排除说明，不是可翻译窗口 → 剥离为空白
    # （否则「跳过最近1月」会被 _rep_ret 误翻成 sum(ret,21)，污染前段算式）
    f = re.sub(r"跳过\s*最近?\s*\d{0,3}\s*(?:年|月|周|季度|季|日|个交易日)", " ", f)
    # 区间累计窗口：「过去36-60月累计(收益)」→ sum(delay(ret,60×k),(60-36)×k+1)
    #   （t-b 期 → t-a 期共 (b-a)×k+1 期；前导 60×k 期延迟，杜绝未来函数）
    def _rep_range(m):
        nonlocal n_hits
        a, b, unit, act = int(m.group(1)), int(m.group(2)), m.group(3), (m.group(4) or "收益")
        k = _WIN_UNIT.get(unit)
        if not k:
            return m.group(0)
        n_hits += 1
        if act in ("收益", "涨幅", "收益率", "跌幅", "动量", "累计", "累计收益", "累计涨幅"):
            return f"sum(delay(ret,{b * k}),{(b - a) * k + 1})"
        return m.group(0)
    f = re.sub(
        r"(?:过去|近|最近|前|历史)\s*(\d{1,3})\s*[-–~～至到]\s*(\d{1,3})\s*(年|月|周|季度|季|半年)\s*"
        r"(?:的)?\s*(累计|累计收益|累计涨幅|收益|涨幅|收益率|动量)?",
        _rep_range, f)
    # 「过去N年/月/周收益」→ sum(ret, N×系数) 的句首形态（无字段前缀）。
    # 铁律：act 必须显式命中收益/涨幅等——「过去52周最高价」等后接中文的不得默认「收益」，
    #       否则把最高价/最低价/均值误翻成收益序列（语义错误/造假）。
    # v2：act 为空（如「近4年」独立作窗口、后接逗号/结尾）→ 一律不转换，留给后续
    #     _strip_cjk 剥离（"std(营收)/mean(营收),近4年" → std(营收)/mean(营收)）。
    #     v1 bug：nxt 是 ASCII（逗号/数字）也转换 → "近4年" 误转 sum(ret,1000) 污染算式。
    def _rep_ret(m):
        nonlocal n_hits
        N, unit = int(m.group(1)), m.group(2)
        k = _WIN_UNIT.get(unit)
        if not k:
            return m.group(0)
        act = m.group(3) or ""
        if act:
            if act not in ("收益", "涨幅", "收益率", "跌幅", "动量"):
                return m.group(0)
        else:
            return m.group(0)
        n_hits += 1
        return f"sum(ret,{N * k})"
    f = re.sub(
        r"(?:过去|近|最近|前|历史)\s*(\d{1,3}(?:\.\d+)?)\s*(年|月|周|季度|季|半年)\s*"
        r"(收益|涨幅|收益率|跌幅|动量|回报)?",
        _rep_ret, f)
    # 通用：<N><单位><时序词>（字段前置或后置）→ 换算为交易日窗口
    def _rep_win(m):
        nonlocal n_hits
        N, unit = float(m.group(1)), m.group(2)
        k = _WIN_UNIT.get(unit)
        if not k:
            return m.group(0)
        n_hits += 1
        return str(int(round(N * k)))
    # 「N月均线/均值/最高/最低/累计/变动/收益/涨幅」等 → N×系数
    f = re.sub(r"(\d{1,3}(?:\.\d+)?)\s*(年|月|周|季度|季|半年)(日均|日最高|日最低|日累计|日收益|日涨幅|日均值|日标准差|日收益|日动量|均线|均值|最高价|最低价|变动|变化|回报|涨幅|收益率|收益|动量|累计|累计收益)",
               _rep_win, f)
    # 「当月/本月/期内/本季度/年度」无数字窗口 → 标准窗口
    # 铁律：「月度日收益率」= 月内日收益序列（非 21 日均值），不得被「月度」→21 破坏——
    # 加 (?!日收益) 负前瞻，让「月度日收益率」保持原文交给 T15e 规则处理。
    f = re.sub(r"(?:当月|本月|期内|当月内|月内|月度(?!日收益)|当期)", "21", f)
    f = re.sub(r"(?:本季度|季度内|季内|季度)", "63", f)
    f = re.sub(r"(?:年度|本年|一年)", "250", f)
    f = re.sub(r"(?:本周|周内)", "5", f)
    return f, n_hits


# ============================================================
# 七·四、基式索引（IT-279 套壳因子族机械合成）
# ============================================================
# 语义：把「已判全自动」的无壳基因子按公式原文建索引（原文 → 已物化算式），
#      供壳成员（X·Rank / X·Log / X·滚动20日均值 …）做整体替换后机械合成。
# 铁律：
#   ① 只索引「名称不含 '·'」的基因子——壳成员不得成为键，杜绝链式替换污染；
#   ② 键长度 ≥8 且不含 '·'、不含换行；同键多值取**最短算式**（确定性、可复现）；
#   ③ 构建期置 _BASE_MAP_BUILDING=True，translate_prose 走空索引 → 零递归；
#   ④ 构建失败（库不可达/无权限）→ 返回空索引，退化为原行为，绝不抛异常打断判定。
_BASE_EQ_MAP = None
_BASE_MAP_BUILDING = False
_BASE_MAP_READY = False


def _base_eq_keys_sorted(bmap):
    return sorted(bmap, key=len, reverse=True)


def _base_eq_map() -> dict:
    """惰性构建基式索引；失败返回空字典（安全退化）。"""
    global _BASE_EQ_MAP, _BASE_MAP_BUILDING, _BASE_MAP_READY
    if _BASE_MAP_BUILDING:
        return {}
    if _BASE_MAP_READY:
        return _BASE_EQ_MAP or {}
    _BASE_MAP_BUILDING = True
    try:
        import duckdb as _dk
        con = _dk.connect(config.BT_DB_PATH, read_only=True)
        try:
            rows = con.execute(
                'SELECT 名称, "公式/定义" FROM 生命周期.因子 '
                'WHERE "公式/定义" IS NOT NULL AND "公式/定义" != \'\'').fetchall()
        finally:
            con.close()
        bmap = {}
        for name, formula in rows:
            nm = str(name or "")
            fx = str(formula or "").strip()
            if "·" in nm or "•" in nm:
                continue
            if len(fx) < 8 or "·" in fx or "\n" in fx:
                continue
            try:
                lv, _rs, eq = classify_compute("__base_idx__", fx, None)
            except Exception:  # noqa: BLE001
                continue
            if lv != "全自动" or not eq:
                continue
            # 恒等映射（原文即算式，如 std(ret,20) → std(ret,20)）是纯空转 → 不入索引，
            # 减少每因子 1560 次无意义正则，纯性能优化、不影响语义。
            if fx == eq:
                continue
            if len(fx) > 240:
                continue
            old = bmap.get(fx)
            if old is None or len(eq) < len(old):
                bmap[fx] = eq
        _BASE_EQ_MAP = bmap
    except Exception:  # noqa: BLE001
        _BASE_EQ_MAP = {}
    finally:
        _BASE_MAP_BUILDING = False
        _BASE_MAP_READY = True
    return _BASE_EQ_MAP or {}


# ------------------------------------------------------------
# 七·四·二、概念公式登记表（IT-279 全量攻坚核心）
# ------------------------------------------------------------
# 语义：库内大量学术因子的「基因子」公式是**纯白话概念短语**（如「12-2个月动量 − 市场
#      同期动量(超额)」），无法直接编译；而其壳成员（·Rank / ·Log / ·滚动20日均值 …）
#      与该基因子共享同一短语。把「概念短语 → 已落位英文算式」登记为词典后：
#        ① 基因子本身直接可算；
#        ② 全部壳成员经「短语整体替换 + 既有算子翻译」机械合成 → 一族 20 个一起解锁。
#
# 【登记口径铁律】（绝不作假）
#   ① 每条登记必须给出**学术/行业标准定义**的算法，而不是「凑一个能编译的式子」；
#      定义里用到的每个字段都必须真实存在于 FIELD（已在数据源实查）。
#   ② 键（概念短语原文）**从数据库按基因子 ID 读取**，绝不手抄——杜绝抄错一字导致
#      张冠李戴（把 A 概念的定义贴到 B 概念上）。
#   ③ 无法诚实落位的概念一律**不登记**（如一致预期/目标价/评级类：库内 财务.盈利预测
#      是无日期的当前快照，接入历史面板＝未来函数；GARCH/并购/组合优化类：无对应算子
#      与数据）→ 这些因子诚实判「需人译」，绝不近似冒充。
#   ④ 登记后仍须过编译 / 字段映射 / 退化 / 覆盖完整性四关，任一不过仍回退「需人译」。
#   ⑤ 近似口径（如以总波动率近似特质波动率、以 QMJ 三分项近似 Asness 全口径）必须在
#      注释里写明「近似」二字，供前端与文档如实标注数据性质。
_CONCEPT_BY_BASE_ID = {
    # ---- 动量族 ----
    # 超额动量 = 12-2 个月个股累计收益 − 同期市场累计收益（残差动量，Blitz 2011 口径）
    "FC0150": "sum(ret,229)-sum(market_ret,229)",
    # ---- 投资/股本族 ----
    # 股本扩张异常 = 除权除息调整后的股本同比增长（Pontiff-Woodgate NSE 的股权侧分量）
    #   口径修正（IT-279 验收发现）：原映射 growth_in_shares_outstanding 基于**静态当前股本**
    #   （基础信息.股票列表 单一快照，实测每股历史唯一值=1 → 同比恒为 0，是无效常量列），
    #   故改用 ASOF 历史股本序列 total_shares_hist（基础信息.个股股本变更SCD，PIT 对齐）。
    "FC0137": "yoy(total_shares_hist,250)",
    # ---- A股适配 / 风格暴露族 ----
    # LSY 换手率 PMO 暴露：异常换手率 = 当月换手 / 过去一年日均换手，取其横截面排序暴露
    "FC0110": "cs_rank(turn/mean(turn,250))",
    # CH-3 价值暴露(EP 三分组)：E/P 越高越偏价值 → 以 E/P 横截面排序作为分组暴露
    "FC0109": "cs_rank(ep)",
    # HXZ q 因子 ROE 暴露：以 ROE 横截面排序作为高 ROE 分组暴露
    "FC0114": "cs_rank(roe_ts)",
    # MAX-动量合成：MAX(月度最大日收益) 与 12 个月动量的横截面标准化差值（高 MAX 低动量）
    "FC0120": "cs_zscore(max(ret,21))-cs_zscore(sum(ret,250))",
    # ---- 偏度/彩票族 ----
    # 彩票指数 LIDX（近似）：低价 + 高波动（近似特质波动）+ 高偏度 三项横截面排序等权合成
    "FC0068": "(cs_rank(-close)+cs_rank(volatility)+cs_rank(skew(ret,21)))/3",
    # 彩票收益概率 JACKPOT：近 20 个交易日中「极端正收益（日收益 > 10%）」出现次数占比
    "FC0069": "mean(ret>0.1,20)",
    # 总偏度：月度（21 交易日）日收益率的偏度（三阶中心矩 / 标准差立方）
    "FC0066": "skew(ret,21)",
    # ---- 质量族 ----
    # QMJ（近似）：盈利性(z GP/A + z ROE) + 成长性(z 资产增速) + 安全性(z −杠杆 + z −波动)
    "FC0079": ("cs_zscore(gross_profit/total_assets)+cs_zscore(roe_ts)"
               "+cs_zscore(asset_growth_rate)+cs_zscore(-debt_ratio)+cs_zscore(-volatility)"),
    # ---- 另类/融资族 ----
    # DHS FIN 暴露：外部融资强度 = 有息负债同比增速 + 股本同比增速
    "FC0094": "growth_in_total_debt+growth_in_shares_outstanding",
    # ---- 宏观族 ----
    # 期限结构贝塔：个股日收益对「期限价差日变动」的滚动回归斜率（250 交易日）
    "FC0099": "reg_slope(ret,delta(bond_yield_10y,1)-delta(bond_yield_1y,1),250)",
    # ---- 流动性族 ----
    # Corwin-Schultz (2012) 买卖价差估计：
    #   β = E[(ln(H/L))²] 两日；γ = (ln(H2日/L2日))²；α = (√(2β)−√β)/(3−2√2) − √(γ/(3−2√2))；
    #   S = 2(e^α−1)/(1+e^α) ≡ 2 − 4/(1+e^α)（代数等价式，只算一次 α，省一半算力）。
    #   两日高低价用 max(high,delay(high,1)) / min(low,delay(low,1)) 实现（逐元素 bmax/bmin）。
    #   口径说明：α 为负时 S 为负——这是原式在「高低价差无法分解出正价差」时的原始取值，
    #   此处**如实保留**（不额外截断为 0，不自造建模选择），前端按「越大＝买卖价差越宽＝流动性越差」解读。
    "FC0056": ("2-4/(1+exp(((sqrt(2*mean(pow(ln(high/low),2),2))-sqrt(mean(pow(ln(high/low),2),2)))"
               "/(3-2*sqrt(2))-sqrt(pow(ln(max(high,delay(high,1))/min(low,delay(low,1))),2)"
               "/(3-2*sqrt(2))))))"),
    # 期限流动性差动：流动性 = Amihud 非流动性 |ret|/成交额，取其月频（21 日）均值的一阶差分
    "FC0134": "mean(abs(ret)/amount,21)-delay(mean(abs(ret)/amount,21),21)",
    # ---- 低波族 ----
    # 历史 VaR(5%) 取负：近 60 交易日日收益的 5% 分位取负（风险值越大越危险）
    "FC0088": "-ts_quantile(ret,60,0.05)",
    # ---- 业绩预告族 ----
    # 预告净利润同比变动中值：(预告净利中值 − 上年同期值) / |上年同期值|
    "FC0177": "(forecast_value-forecast_prev_value)/abs(forecast_prev_value)",
    # 业绩预告类型打分：预告类型 → 分数（预增1 / 略增0.6 / 扭亏0.8 / 续盈0.4 / 略减−0.2 /
    #   预减−0.6 / 续亏·首亏−1，并按同尺度补齐 增亏−0.8 / 减亏0.2 / 不确定0）
    "FC0176": "forecast_type_score",
    # 扭亏为盈预告事件：预告类型为「扭亏」取 1，否则 0
    "FC0181": "forecast_is_turnaround",
    # ============ IT-279 第二批（收益/质量/宏观/动量相对强度族）============
    # 盈余动量 SUE：标准预期外盈余（项目内 sue 派生字段 = (EPS_ttm − 4期前 EPS_ttm)/std(EPS_ttm,63)）
    "FC0038": "sue",
    # PEG 成长性价比：项目内 peg 派生字段 = PE / max(净利润增速, 1e-4)
    "FC0124": "peg",
    # 可持续增长率 SGR = ROE × (1 − 股利支付率)，股利支付率 = 每股分红/每股收益TTM
    "FC0123": "roe_ts*(1-payout_ratio)",
    # CH-3 市值暴露：全市场市值横截面排序得分（「剔除最小30%」是策略层样本过滤，不在暴露值内）
    "FC0108": "cs_rank(market_cap)",
    # 行业相对强度：个股 12 个月动量排序 − 所属行业平均动量的排序（行业动量＝行业内动量均值）
    "FC0131": "cs_rank(sum(ret,229))-cs_rank(ind_mean(sum(ret,229)))",
    # 产出缺口敏感度（近似）：产出缺口＝工业增加值同比对其 250 日均值的偏离；β＝个股收益对该
    # 缺口日变动的 250 日滚动回归斜率（缺口为市场级宏观序列，无未来函数）
    "FC0104": "reg_slope(ret,delta(ind_prod_yoy-mean(ind_prod_yoy,250),1),250)",
    # 下行偏度：窗口内仅取负收益子样本的三阶标准化矩（ts_dskew 引擎算子，60 交易日）
    "FC0071": "ts_dskew(ret,60)",
    # 下侧贝塔（Ang-Chen-Xing 2006）：仅用市场下跌（market_ret<0）样本估计的 250 日回归斜率
    "FC0086": "dslope(ret,market_ret,250)",
    # ============ IT-279 第三批（同义别名/技术指标基础设施落地后解锁的单因子概念）============
    # 短期/长期波动率比 = 20 日收益波动 / 120 日收益波动（项目内 vol_ratio 语义）
    "FC2486": "std(ret,20)/std(ret,120)",
    # 北向相对超配比例 —— **不登记（诚实拒绝）**：结论已由数据实查否决，留证如下。
    #   IR-279 曾试登记 `(north_holding_ratio/ind_mean(north_holding_ratio))-1`，实跑否决：
    #   ① 北向个股持股源 `资金流.北向持股市值` 仅 81,310 行 / 1,723 交易日 ≈ **47 只/日**，
    #      并非全市场覆盖；② 数据止于 **2024-08-16**（沪深港通停止披露每日个股持股）。
    #   实测 1,500 日窗覆盖仅 0.6%（有值区间 2020-07-03~2024-08-16）→ 无法支撑横截面因子，
    #   强行物化只会得到噪声 IC。故诚实判「需人译」，绝不拿稀疏样本冒充全市场暴露。
    # 52 周高点距离 = 当前收盘 / 过去 52 周（250 交易日）最高收盘
    "FC0694": "close/max(close,250)",
    # 月均换手率（20 日）= 近 20 日换手率均值
    "FC0832": "sum(turn,20)/20",
    # 股息增长率 1Y = 每股股利 / 一年前每股股利 − 1（dps 为除权除息 ASOF 口径）
    "FC0876": "dps/delay(dps,250)-1",
    # 近 5 日龙虎榜累计净买额 = 近 5 个交易日龙虎榜净买额之和
    "FC1058": "sum(lhb_net,5)",
}

_CONCEPT_MAP = None


def _concept_map() -> dict:
    """惰性构建概念词典：{概念短语原文 → 英文算式}。键从库内按基因子 ID 读取。"""
    global _CONCEPT_MAP
    if _CONCEPT_MAP is not None:
        return _CONCEPT_MAP
    m = {}
    try:
        import duckdb as _dk
        con = _dk.connect(config.BT_DB_PATH, read_only=True)
        try:
            ph = ",".join("?" for _ in _CONCEPT_BY_BASE_ID)
            rows = con.execute(
                f'SELECT 因子ID, "公式/定义" FROM 生命周期.因子 WHERE 因子ID IN ({ph})',
                list(_CONCEPT_BY_BASE_ID)).fetchall()
        finally:
            con.close()
        for fid, fx in rows:
            fx = str(fx or "").strip()
            if fx and fid in _CONCEPT_BY_BASE_ID and len(fx) >= 6:
                m[fx] = _CONCEPT_BY_BASE_ID[fid]
    except Exception:  # noqa: BLE001
        m = {}
    _CONCEPT_MAP = m
    return m


def translate_prose(formula: str) -> tuple[str, int]:
    """把「语义绝对无歧义」的中文半白话句型翻译成英文算子算式。

    只处理不会产生歧义的固定句型；否则原样返回（仍判「需人译」）。
    返回值 (formula, 命中规则数)。命中规则数>0 表示发生了翻译，供上层记录：
    翻译来源='白话翻译'，留痕可追溯；编译/字段映射/IC任一不过 → 回退「需人译」。
    """
    f = str(formula or "")
    if not f.strip():
        return f, 0
    n = 0
    # T-00 【概念词典】IT-279：把「已登记的核心概念短语」整体替换为英文算式（最关键的一步）。
    #   必须最先执行：概念短语内既含窗口词（12-2个月）、又含括号注解（(超额)/(拆分调整)），
    #   若晚于窗口换算/注解剥离，短语会被打散 → 再也匹配不上（如「12-2个月」先被换算成数字）。
    #   替换只针对完整短语（中文边界保护 + 最长优先）；替换产物仍过四关，绝不豁免。
    _cmap = _concept_map()
    if _cmap:
        for _ck in _base_eq_keys_sorted(_cmap):
            if _ck in f:
                f = f.replace(_ck, _cmap[_ck])
                n += 1
    # T-01b 【窗口化收益参数归一】IT-279：`std(20日收益)` / `mean(120日收益)` 这类
    #   「聚合函数(数字+日+收益)」形态——窗口写在括号内、被聚合对象是收益本身。
    #   旧规则只覆盖「过去N日收益率」的前缀句式，此形态残留 `(20日收益)` → 聚合函数空参
    #   →「std 需作用于字段」。此处归一为 `std(ret,N)`（语义等价、窗口显式）。
    #   铁律：① 仅认「聚合函数(数字+日+收益/收益率/回报/涨跌幅)」完整形态；
    #         ② 已含窗口参数（`std(ret,20)`）的不命中；③ 「20日收益」以外的中文不碰。
    def _rep_winret(m):
        nonlocal n
        n += 1
        return f"{m.group(1)}(ret,{m.group(2)})"
    f = re.sub(
        r"(?<![A-Za-z0-9_])(std|stddev|mean|avg|sum|max|min|median|skew|kurt|var|"
        r"delta|count|ema|decay_linear|ts_rank)\s*\(\s*(\d{1,3})\s*(?:个)?\s*"
        r"(?:交易日|日|天)\s*(?:的)?\s*(?:收益率|收益|回报率|回报|涨跌幅|涨幅)\s*\)",
        _rep_winret, f)
    # T-02 【横截面聚合归一】IT-279 履约修复：`<X> - 均值(<X>全市场),减全市场均值` 形态。
    #   「·横截面相对」壳的定义写法是「X 减去全市场均值」，旧规则只把「均值」按时间序列算子
    #   （mean）消化，括号里的 `全市场` 被 CJK 剥离后留下 `X-(X)` —— **自相消、恒等于 0**！
    #   全量盘点命中 133 个（其中 ~120 个来自横截面相对壳）。此处按**括号配平扫描**把
    #   「均值(<表达式>+市场说明词)」整体翻成 cs_mean(<表达式>)（中位数→cs_median），
    #   语义即横截面均值，与「相对全市场」定义一致。
    #   铁律：① 仅当括号内**以市场说明词结尾**（全市场/横截面/市场/行业/样本）才改写——
    #         无该说明词的「均值(X)」可能是时序语义，绝不擅改；
    #         ② 括号必须配平且内层须含真实标识符，否则原样保留（诚实留给后续判定拒绝）；
    #         ③ 改写结果仍过全部关卡。
    _aggn = [0]

    def _rep_cs_agg(s):
        out, i = [], 0
        while i < len(s):
            m = re.search(r"(均值|平均数|平均值|中位数|中值)\s*[（(]", s[i:])
            if not m:
                out.append(s[i:])
                break
            m_start = i + m.start()
            m_end = i + m.end()
            out.append(s[i:m_start])
            j, depth = m_end, 1
            while j < len(s) and depth:
                if s[j] in "（(":
                    depth += 1
                elif s[j] in "）)":
                    depth -= 1
                j += 1
            if depth:  # 括号不配平 → 原样保留
                out.append(s[m_start:])
                break
            inner = s[m_end:j - 1]
            if re.search(r"(?:全市场|横截面|整个市场|样本内|样本|市场|行业|板块)\s*$", inner):
                core = re.sub(r"(?:全市场|横截面|整个市场|样本内|样本|市场|行业|板块)\s*$", "", inner)
                core = core.strip().strip(";；,， ")
                if core and re.search(r"[A-Za-z0-9]", core):
                    fn = "cs_median" if m.group(1) in ("中位数", "中值") else "cs_mean"
                    out.append(f"{fn}({core})")
                    _aggn[0] += 1
                    i = j
                    continue
            out.append(s[m_start:j])
            i = j
        return "".join(out)

    f = _rep_cs_agg(f)
    if _aggn[0]:
        n += _aggn[0]
    # T-01 【基式替换】IT-279 全量攻坚：套壳因子族机械合成
    #   现象：因子库大量「核心概念·算子壳」家族（如「X·Rank」「X·Log」「X·滚动20日均值」），
    #   壳成员的公式文本内嵌了**同一核心概念的原文**；只要核心式（基因子公式）已能物化，
    #   壳成员就是「基式 + 已知算子」的组合，可机械合成——这是定义关系，不是近似、不是造假。
    #   做法：把库内「已判全自动」的因子按其**公式原文**建索引（原文 → 已物化算式），
    #   在翻译最开始做最长优先的整体替换。替换后仍须过编译/字段映射/退化/覆盖完整性四关。
    #   铁律：
    #     ① 键必须长度≥8 且不含 '·'（壳分隔符），避免误匹配短词；
    #     ② 中文边界保护，只匹配完整短语，绝不匹配半个词；
    #     ③ 构建索引时**带 _BASE_MAP_BUILDING 守卫**——建索引期间 translate_prose 走空索引，
    #        杜绝自引用递归；索引口径与运行口径完全一致；
    #     ④ 只索引「无壳的基因子」（名称不含 '·'），壳成员不得反向成为键（防链式污染）。
    _bmap = _base_eq_map()
    if _bmap:
        for _k in _base_eq_keys_sorted(_bmap):
            if _k in f:
                _rx = re.compile(r"(?<![\u4e00-\u9fffA-Za-z0-9_])"
                                 + re.escape(_k) + r"(?![\u4e00-\u9fffA-Za-z0-9_])")
                if _rx.search(f):
                    f = _rx.sub(lambda m, _v=_bmap[_k]: _v, f)
                    n += 1
    # T00 赋值前缀剥离：'CON_EP_CHG60 = (…)' / 'vol5 = std(…)' / '因子 = …' / 'Factor = …'
    #    → 剥掉 LHS 变量名与等号，保留算式主体。修复「未知字段/函数: =」与部分「缺少右括号」
    #    （LHS 变量名干扰括号匹配）两大失败族。
    #    铁律（防误剥，v2 增补）：
    #      ① LHS 须是纯标识符（中文/英文/数字/下划线，不含括号与运算符）；
    #      ② 剥后剩余非空；
    #      ③ 运算符为 == 时是比较（limit_up == 1）→ 不剥（(?!=) 负向断言）；
    #      ④ LHS 小写命中 FIELD 时是字段比较（CLOSE=HHV(CLOSE,60) 信号语义）→ 不剥；
    #      ⑤ LHS 以 _rank/_indrank/_t 结尾时由 T0-0/下标规则/行业内排名规则拥有 → 不剥。
    #    v3 增补（IT-278 因子全量攻坚）：
    #      a) LHS 字符集加入希腊字母（σ/Δ/β/α…）——FC0583「σ = std(r_t)×√252」、
    #         FC1189「Δ管理费率 = …」等 LHS 是希腊字母开头，旧字符集不匹配 → 等号残留。
    #      b) LHS 允许含单个斜杠的复合变量（FC1151「ΔNWC/总资产 = …」定义式）。
    m = re.match(r"^\s*([A-Za-z一-鿿_σβραλγητδφπμωΔΣ][A-Za-z0-9一-鿿_σβραλγητδφπμωΔΣ]*(?:/[A-Za-z一-鿿_][A-Za-z0-9一-鿿_]*)?)\s*(?:=(?!=)|:=|：=)\s*", f)
    if m:
        lhs = m.group(1)
        if (lhs.lower() not in FIELD
                and not lhs.endswith(("_rank", "_indrank", "_t"))
                and len(f[m.end():].strip()) > 0):
            f = f[m.end():]
            n += 1
    # T00a 尾部「窗口+白话注解」预剥离（必须早于 _translate_terms/_win_convert）：
    #   「月度平均，d为当月每个交易日」「近N月平均」等是"怎么算"的说明语，不是算式成分。
    #   若晚于窗口换算，'月度'/'当月' 会被 _win_convert 翻成 '21'，残留 '21平均,d为21每个交易日'
    #   污染算式 → 整式编译失败；而这类因子（如 FC0049 mean(|ret_d|/dollar_volume_d) 月度平均）
    #   本有真实字段、多数本可全自动。铁律：①②仅剥「句尾 $ 锚定 + 左边界为空白/闭括号/句首」
    #   的注解——「X的N日均值」这类「的」连接的真运算绝不剥（CJK 词边界自守）；
    #   ③「d/l/t 为当月…」类取值说明尾注独立剥离，不再依赖窗口。
    # 形态B：孤立「d/l/t 为当月每个交易日」取值说明尾注。须先于形态A——先剥掉最尾的
    #   「，d为当月每个交易日」，再把剩下的「…月度平均」交给形态A。两段逆序会互相阻挡。
    f = re.sub(
        r"[，,;；]?\s*(?:d|t|l|每日|当期)\s*(?:为|表示|指)\s*(?:当月|本期|该期|当期)?\s*"
        r"(?:每个)?\s*[^，,;；()（）\n]{0,16}\s*$",
        "", f)
    # 形态A：句尾「[N](月度/季度/年度/周/期内)平均|均值|累计|区间|极差」(窗口词可无数字)。
    #   左界守卫 (?<![一-鿿A-Za-z0-9_])：保护「X的20日均值」这类「的」连接的真运算不动。
    f = re.sub(
        r"(?<![一-鿿A-Za-z0-9_])[，,;；]?\s*(?:近|过去|前|历史)?\s*(?:[0-9]{1,3}|[一二三四五六七八九十两半]+)?\s*(?:个)?\s*"
        r"(?:交易日|日|天|月|季度|季|周|年|期)?(?:度|内)?\s*"
        r"(?:平均|均值|累计|累计收益|区间|极差|取平均)\s*$",
        "", f)
    # 形态C：「…(月末/季末/年末)」括号内报告期说明 → 剥(只剥中文报告期词)。
    f = re.sub(r"[（(](?:当|本|上|该|每|下)?(?:月|季|年|周)(?:末|初|内|度)?[）)]", "", f)
    # 形态D（IT-278 因子全量攻坚）：纯窗口尾注剥离。
    #   「sqrt(252, 近252日)」/「std(X,20),近20日」的「近N日/月/年」是"窗口口径"说明语，
    #   形态A 要求结尾是「平均/均值/累计」等动作词不命中 → 被 _win_convert 当参数转换
    #   污染整式（FC0583 曾得 sqrt(252, 252) 双参）。两形态：
    #   D1 参数内「(数字, 近N日…)」→ 剥第二参（守卫：第一参必须是数字——「√252, 近252日」
    #      的数字+说明；「std(ret,近20日)」第一参是字段是真实窗口 → 不剥，留给 _win_convert）。
    #   D2 句尾「, 近N日/月/年…」独立尾注 → 剥（$ 锚定，左界逗号/空白）。
    #   铁律：单位限于 _WIN_UNIT 词表（日/天/周/月/季/年），绝不剥带真动作词的窗口。
    f = re.sub(
        r"(\d{1,3})\s*,\s*(?:近|过去|前|历史)\s*\d{1,3}\s*(?:个)?\s*"
        r"(?:交易日|日|天|月|季度|季|周|年|期)(?:度|内)?\s*([),])",
        r"\1\2", f)
    f = re.sub(
        r",\s*(?:近|过去|前|历史)\s*\d{1,3}\s*(?:个)?\s*"
        r"(?:交易日|日|天|月|季度|季|周|年|期)(?:度|内)?\s*$",
        "", f)
    f = _preprocess_formula(f)
    # T00b 整句短语 → 算式映射（IT-277，必须先于 _translate_terms/_win_convert：
    #   短语含「月度/过去5周」等窗口词与注解括号，先整体换成英文算式后，
    #   后续窗口换算/术语替换不再触碰产物，杜绝「月度→21」污染与中文参数剥空）。
    #   铁律：pattern 已带中文边界语义（完整短语整词匹配），按列表序（长→短）命中；
    #        替换产物再走既有编译/字段映射/退化三关，任一不过仍诚实判「需人译」。
    for _pat, _rep in _PHRASE_PATTERNS:
        _rx = re.compile(_pat)
        if not _rx.search(f):
            continue
        _cnt = len(_rx.findall(f))
        f = _rx.sub(_rep, f)
        n += _cnt
    # T00c 纯中文注解括号剥离（IT-277 常量退化攻坚）：剥掉括号内无 [A-Za-z] 的
    #   「(或前5日平均)」「(月末)」等纯中文/数字/标点注解组——它们不是算式成分，
    #   残留会遮挡字段依赖检测（FC0063 曾因此被判常量退化）。反复迭代到不动点。
    #   铁律：① 括号内含任一 [A-Za-z] 即视为算式括号（可含中文参数），绝不剥；
    #        ② 剥后可能残留「X 的 Y 均值」等中文说明 → 交给 _translate_terms/T 规则。
    _prev = None
    while _prev != f:
        _prev = f
        f = re.sub(r"(?<![A-Za-z0-9_])\((?!\s*[^()]*[A-Za-z])[^()]*\)", " ", f)
    # T0-0 横截面归一化秩家族翻译（FC21xx: 因子_rank = 当日全市场横截面排名/(N-1), 0~1 → cs_rank(因子)）
    # 该形态中「当日全市场横截面排名」是对主语因子做截面秩并归一化到0~1，分母 (N-1)=总股数-1。
    # 翻译为 cs_rank(<基数>)。基数列名与 LHS 变量前缀一致（动量_rank→动量，_translate_terms 后续映射）。
    # 铁律：仅认 <基数>_rank = 当日全市场横截面排名/(N-1) 完整形态，避免误伤其它含"排名""秩"句式。
    def _rep_rank_assign(m):
        nonlocal n
        n += 1
        return f"cs_rank({m.group(1)})"
    f = re.sub(
        r"(?<![A-Za-z一-鿿0-9_])([A-Za-z一-鿿0-9_]+)_rank\s*(?:=|：)\s*"
        r"当日\s*全市场\s*横截面\s*(?:排名|秩(?:位)?)\s*/\s*\(?\s*[Nn]\s*-\s*1\s*\)?"
        r"\s*(?:[,，]\s*0\s*[-~]\s*1)?",
        _rep_rank_assign, f)
    # T0b2 算子说明尾注预剥离（先于 _translate_terms 与 T25/T26：说明语若被词典/算子规则
    #    抢先翻译会污染整式——'std(X,20),滚动20日波动' 的 '20日波动' 会被 T25 翻成
    #    std(ret,20) 导致 '滚动std(ret,20)' 编译失败；此类尾注是算子展开生成时附带的
    #    算子名说明，不是独立运算）。铁律：仅剥「完整调用后、段尾 $ 锚定」的纯说明语，
    #    绝不动段中真运算。
    f = re.sub(r",\s*滚动\d{1,3}\s*日(?:波动|标准差|标准偏差|波幅|方差|均值|平均)\s*$", "", f)
    f = re.sub(r",\s*(?:短长|长短)(?:期)?均值(?:比)?(?:\([^()]*\))?\s*$", "", f)
    f = re.sub(r",\s*(?:对数变换|取对数|平方根压缩|开平方|平方根|平方|立方)\s*$", "", f)
    f = re.sub(r",\s*(?:取负|反转|反向|负向化|取相反数|变号)\s*$", "", f)
    f = re.sub(r",\s*(?:归一化|标准化|去均值|中心化)(?:到[^,;]*)?\s*$", "", f)
    # 报告期标注剥离：'book_equity(期末)' → 'book_equity'（财务科目后的报告期说明括号，
    #    FIELD 科目名本身不带报告期；括号内为报告期说明词才剥，真函数参数不受影响）
    f = re.sub(r"([a-zA-Z_]\w*)\((期末|期初|当期|上期|本期|单季|季度|年度|日均|年化|TTM)\)", r"\1", f)
    # 可选增强说明剥离（算子展开生成时附带的「可再加X放大」型白话注记，不是算式成分）：
    #   ',可再加市值放大' / '(可再乘换手调整)' / ',可再叠加行业中性化' → 剥除。
    #   铁律：必须以「可再」模态词开头（表示"可选地还可以…"的口径说明）；
    #        无模态词一律不剥，防误伤真运算。剥离后可能留下空括号 → 由括号修复收敛。
    f = re.sub(r"[,，;；]?\s*[（(]?\s*可再\s*[^,，;；()（）]{0,24}?"
               r"(?:放大|调整|修正|缩放|增强|优化|处理|中性化|标准化|归一化|变换)\s*[）)]?", " ", f)
    # T0 中文金融术语词典：名词科目 → 英文字段/表达式（必须先于 T 规则，
    #    让 T 规则与编译都看到英文字段形态；"当日成交额" 等被翻译后不再被剥成裸 /）
    f = _translate_terms(f)
    # T0e 行业内横截面翻译（IT-271）：把「行业内排名/标准化/中性化(X)」译为分组算子。
    #   语义：同一交易日 × 同一申万一级行业内的相对比较 → 剥离行业整体水平。
    #   铁律：① 必须是「完整括号调用」形态才翻译（绝不把裸「行业」当字段猜测语义）；
    #        ② «行业内» 与 «全市场» 严格区分：前者分组键=行业，后者=全市场截面；
    #        ③ 分组内样本<3 / 行业未知 → 算子层输出 NaN，绝不并入他组凑数。
    _IND_PATS = [
        (re.compile(r"(?:行业内|行业)\s*(?:排名|分位|秩|排序)\s*[（(]\s*([^()]*?)\s*[）)]"), "ind_rank"),
        (re.compile(r"(?:行业内|行业)\s*(?:标准化|标准分数|Z分数|z分数|归一化)\s*[（(]\s*([^()]*?)\s*[）)]"), "ind_zscore"),
        (re.compile(r"(?:行业中性化|行业内中性化|行业内去均值|行业中位数调整|行业去均值|剔除行业均值|剔除行业影响|剥离行业)\s*[（(]\s*([^()]*?)\s*[）)]"), "ind_neutral"),
        (re.compile(r"(?:全市场|全样本|横截面|截面)\s*(?:排名|分位|秩|排序)\s*[（(]\s*([^()]*?)\s*[）)]"), "cs_rank"),
        (re.compile(r"(?:全市场|全样本|横截面|截面)\s*(?:标准化|标准分数|Z分数|z分数)\s*[（(]\s*([^()]*?)\s*[）)]"), "cs_zscore"),
    ]
    for _rx, _fn in _IND_PATS:
        def _rep_ind(m, _f=_fn):
            nonlocal n
            n += 1
            return f"{_f}({m.group(1)})"
        f = _rx.sub(_rep_ind, f)
    # T0e2 市值加权聚合（IT-271）：「行业内个股X市值加权」→ ind_wmean(X,market_cap)；
    #   「X按市值加权 / X市值加权」→ cs_wmean(X,market_cap)。
    #   铁律：① 权重词必须是 市值/流通市值/自由流通市值（均有真实列，实查核对）；
    #        ② 「加权」是显式聚合词——绝不把普通相邻词默认当加权（防造语义，宁可判需人译）；
    #        ③ 行业内规则先行匹配，避免被全市场规则抢走（顺序不可调）。
    def _rep_wmean_ind(m):
        nonlocal n
        n += 1
        return f"ind_wmean({m.group(1)},{m.group(2)})"

    def _rep_wmean_cs(m):
        nonlocal n
        n += 1
        return f"cs_wmean({m.group(1)},{m.group(2)})"

    f = re.sub(r"行业内\s*(?:个股|股票|成分股|标的|公司)?\s*([A-Za-z_]\w*)\s*"
               r"(market_cap|float_market_cap|市值|流通市值)\s*加权", _rep_wmean_ind, f)
    f = re.sub(r"([A-Za-z_]\w*)\s*(?:按)?\s*(market_cap|float_market_cap|市值|流通市值)\s*加权",
               _rep_wmean_cs, f)
    f = re.sub(r"(market_cap|float_market_cap|市值|流通市值)\s*加权\s*([A-Za-z_]\w*)",
               lambda m: f"cs_wmean({m.group(2)},{m.group(1)})", f)
    # T0e3 回归族（IT-271）：「A 对 B 回归的残差」→ reg_resid(A,B)；
    #   「A 对 B 回归的贝塔/斜率/敏感系数/暴露/载荷」→ reg_slope(A,B)。
    #   铁律：① 必须显式出现「A对B…回归」主谓结构才翻译（防把「回归」当独立字段猜测）；
    #        ② 不显式给窗口 → 交给引擎默认 60 交易日窗口，绝不随手编造数字窗口；
    #        ③ 残差与斜率语义不同（残差=剥离 B 后的特异部分；斜率=对 B 的敏感度），
    #           严格按句式关键词分流，绝不混用。
    def _rep_reg(m, _kind):
        nonlocal n
        n += 1
        return f"{_kind}({m.group(1)},{m.group(2)})"

    f = re.sub(r"([A-Za-z_]\w*)\s*对\s*([A-Za-z_]\w*)\s*(?:因子|指数|收益率|收益|序列|组合)?\s*"
               r"(?:做|进行)?\s*回归\s*(?:后)?\s*(?:的)?\s*残差",
               lambda m: _rep_reg(m, "reg_resid"), f)
    f = re.sub(r"([A-Za-z_]\w*)\s*对\s*([A-Za-z_]\w*)\s*(?:因子|指数|收益率|收益|序列|组合)?\s*"
               r"(?:做|进行)?\s*回归\s*(?:的)?\s*(?:贝塔|beta|敏感系数|敏感度|暴露|载荷|斜率|回归系数)",
               lambda m: _rep_reg(m, "reg_slope"), f)
    # T0e4 占比/份额除法（IT-271）：「A占B比 / A占B比例 / A占B的比」→ A/B（A 在 B 中的占比）。
    #   铁律：① 必须出现「占…比」显式句式（占=分母归属），语义唯一；
    #        ② 占 与 分母 之间的中文夹层（「封单金额占涨停日成交额比」的「涨停日」）
    #           允许存在，但不得超过 8 字且不含标点/括号（防跨句误配）；
    #        ③ 分母为 0 → 引擎 div0 保值 NaN，绝不编造。
    f = re.sub(r"([A-Za-z_]\w*)\s*占\s*[^,;()（）\s]{0,8}\s*([A-Za-z_]\w*)\s*"
               r"(?:的)?\s*(?:比|比例|占比|比重)",
               lambda m: f"({m.group(1)}/{m.group(2)})", f)
    # T0e5 前缀均线（IT-271）：「MA60X / EMA20X / HHV60X」→ 对字段 X 的 N 窗口算子。
    #   修复「MA60北向持股占比」类写法：编译器把裸 ma60 视为「对 close 的 60 日均线」，
    #   后面再跟字段 → 多余 token。此处先把「前缀均线+字段」整体折叠成 mean(X,60) 形态。
    #   铁律：必须紧跟一个标识符字段才折叠（裸 MA20 语义仍交给编译器按 close 处理，不误伤）。
    _MA_FN = {"ma": "mean", "sma": "mean", "wma": "mean", "ema": "ema",
              "hhv": "ts_max", "llv": "ts_min"}
    f = re.sub(r"(?<![A-Za-z0-9_])(ma|sma|wma|ema|hhv|llv)(\d{1,3})\s*([A-Za-z_]\w*)",
               lambda m: f"{_MA_FN[m.group(1).lower()]}({m.group(3)},{m.group(2)})",
               f, flags=re.IGNORECASE)
    # T0e6 回溯窗口（IT-271）：「N日前X / N个月前的X / X在N周前」→ delay(X, N×k)。
    #   修复「60日前一致预期EP」「3个月前净利润」类写法：中文窗口词被 _win_convert 换成
    #   裸数字后残留成「60 X」→ 多余 token。此处把「N+单位+前」整体折叠为 delay，
    #   语义严格等价（前 = 距今 N 期，绝无未来函数）。
    #   铁律：① 必须显式出现「前/之前/以前」；② 单位必须在 _WIN_UNIT 内；
    #        ③ 目标必须是已注册字段（否则保持原样，交后续诚实判需人译）。
    def _rep_lag(m):
        nonlocal n
        X, N, unit = m.group(3), float(m.group(1)), m.group(2)
        k = _WIN_UNIT.get(unit)
        if X not in FIELD or not k:
            return m.group(0)
        n += 1
        return f"delay({X},{int(round(N * k))})"

    f = re.sub(r"(\d{1,3}(?:\.\d+)?)\s*(?:个)?\s*(日|周|月|年|季度|季)\s*(?:前|之前|以前)\s*"
               r"(?:的)?\s*([A-Za-z_]\w*)", _rep_lag, f)
    # 后置语序：「X在N周前 / X N月前」→ delay(X, N×k)（字段在前、窗口在后）
    def _rep_lag2(m):
        nonlocal n
        X, N, unit = m.group(1), float(m.group(2)), m.group(3)
        k = _WIN_UNIT.get(unit)
        if X not in FIELD or not k:
            return m.group(0)
        n += 1
        return f"delay({X},{int(round(N * k))})"

    f = re.sub(r"([A-Za-z_]\w*)\s*(?:在)?\s*(\d{1,3}(?:\.\d+)?)\s*(?:个)?\s*"
               r"(日|周|月|年|季度|季)\s*(?:前|之前|以前)", _rep_lag2, f)
    # T0a 无条件「过去N日日<量能/换手/振幅类指标>」滚动窗口 → mean(<字段>,N)。
    #   修复「mean(过去5日日换手率)」→「mean(5)」类的窗口+字段被剥成裸数字问题：
    #   过去/近/最近 N 日 后跟可均值量纲字段（turn/成交量/成交额/振幅/量比/波动率），
    #   N(个)日 与 指标之间可有「日/的/内」等连接，整句折叠为 mean(field,N)。
    #   铁律：仅无条件滚动均值量纲——不含事件/触发条件（涨停后/公告后N日换手率 要保留
    #   给事件因子语义，不误翻）；target 限白名单均值量纲字段，绝不碰 ret/收益类。
    def _rep_t0a(m):
        nonlocal n
        N, unit, field = m.group(1), m.group(2), m.group(3)
        k = _WIN_UNIT.get(unit, 1)
        n += 1
        return f"mean({field},{int(float(N)) * k})"
    # 词边界守卫：窗口引导词前不得是 CJK/词字符——防止「接近20日turn」里「近」被误吞
    f = re.sub(
        r"(?<![一-鿿A-Za-z0-9_])(?:过去|近|最近)\s*(\d{1,3}(?:\.\d+)?)\s*(?:个)?"
        r"(交易日|日|天)(?:内|的)?(?:\s*日)?\s*"
        r"(turn|turnover_rate|turnover_rate_d|volume|volume_d|dollar_volume|dollar_volume_d|"
        r"amount|amount_d|amplitude|volume_ratio|net_active_buy|active_buy_amount|active_sell_amount)\b",
        _rep_t0a, f)
    # T0a2 折叠嵌套同窗口 mean：mean(mean(X,N)) → mean(X,N)（T0a 折叠后遗留的双层均值壳）
    f = re.sub(
        r"\bmean\(\s*mean\s*\(\s*([a-zA-Z_]\w*)\s*,\s*(\d{1,4})\s*\)\s*\)",
        r"mean(\1,\2)", f)
    # T0b 反高斯(正态)变换：Φ⁻¹ / Φ^-1 / 反高斯 / inverse-normal → inv_norm 算子
    #    （probit 近似；作用于 0~1 概率输入，如 rank 归一化后的分位）
    f = re.sub(
        r"Φ⁻¹|Φ\s*\^?\s*-\s*1|反高斯(?:变换)?|inverse\s*[- ]?\s*(?:normal|gaussian)|rank\s*->\s*inverse\s*[- ]?\s*normal",
        "inv_norm", f, flags=re.IGNORECASE)
    # T1 时序 zscore：(X - 滚动N日均值)/滚动N日标准差 → (X - mean(X,N))/std(X,N)
    for m in list(re.finditer(
            r"\(\s*([a-zA-Z_]\w*)\s*-\s*滚动\s*(\d{1,3}\.\d*|\d{1,3})\s*日均值\s*\)\s*" +
            r"/\s*滚动\s*\2\s*日标准差", f)):
        X, N = m.group(1), m.group(2)
        sub = f"(({X} - mean({X},{N}))/std({X},{N}))"
        f = f[:m.start()] + sub + f[m.end():]
        n += 1
    # 兜底 T1b：允许字段前后有中文说明（滚动20日均值节点）→ 仅 close 场景精确命中 "滚动N日均值节点"
    f = re.sub(r"滚动\s*(\d{1,3}\.\d*|\d{1,3})\s*日均值节点",
               lambda m: f"mean(close,{m.group(1)})", f)
    # T2 单算子时序：X的滚动N日均值 / 滚动N日均值(X) / 滚动N日标准差(X) 等
    def _rep2(m):
        nonlocal n
        N, act, X = m.group(1), m.group(2), m.group(3)
        eng = _ACTORN_CN.get(act)
        if not eng or not (X and X in FIELD):
            return m.group(0)
        n += 1
        return f"{eng}({X},{N})"
    f = re.sub(
        r"滚动?\s*(?:滑动)?\s*(\d{1,3}\.\d*|\d{1,3})\s*日(?:的)?(均值|平均|中位数|中值|标准差|标准偏差|波幅|方差|偏度|峰度|最大值|最高值|最小值|最低值|求和|总和|累计)\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)?\)? ?",
        _rep2, f)
    # T2b：字段在前 "X的滚动N日均值" / "X的N日均值"
    def _rep2b(m):
        nonlocal n
        X, N, act = m.group(1), m.group(2), m.group(3)
        eng = _ACTORN_CN.get(act)
        if not eng or not (X in FIELD):
            return m.group(0)
        n += 1
        return f"{eng}({X},{N})"
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*(?:的|之)?\s*滚动?\s*(\d{1,3}\.\d*|\d{1,3})\s*日(均值|平均|中位数|中值|标准差|标准偏差|波幅|方差|偏度|峰度|最大值|最高值|最小值|最低值|求和|总和|累计)",
        _rep2b, f)
    # T3 无条件窗口累计收益/涨幅 → sum(ret,N×系数)。
    # 仅认「句首过去/近/recent/最近」引导的无条件「过去N日累计收益」，避免误伤
    # 「涨停后/龙虎榜后/公告后N日收益」这类事件条件因子（缺触发条件，物化即语义错误/造假）。
    # 铁律：`(?:累计)?` 必须是完整组可选——`累计?` 会让"累"变成必选，无"累计"字样
    # 时整条规则失效（"过去20日收益" 曾因此漏翻 → 判常量退化）。
    # v2 修复：①加「最近」引导；②「原始」为可选中缀（"最近1个月原始收益"）；
    #   ③周/月单位按 _WIN_UNIT 乘交易日系数（"过去1月收益"=sum(ret,21)，v1 直用 1 语义错误）。
    def _rep_t3(m):
        nonlocal n
        N, unit = int(m.group(1)), m.group(2)
        k = _WIN_UNIT.get(unit, 1)
        n += 1
        return f"sum(ret,{N * k})"
    f = re.sub(
        r"(?<![,;])(?:过去|近|recent|最近)\s*(\d{1,3})\s*(?:个)?\s*(交易日|日|周|月)\s*(?:累计)?(?:原始)?(?:收益|涨幅|收益率|跌幅)(?:率)?",
        _rep_t3, f)
    # T4 历史分位：过去N日(自身)分位/百分位 → ts_rank(字段,N)（字段须前置或紧跟）
    def _rep4(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if not (X and X in FIELD):
            return m.group(0)
        n += 1
        return f"ts_rank({X},{N})"
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*(?:在过去)?\s*过去?\s*(\d{1,3})\s*(?:个)?(?:交易日|日)\s*(?:最低|最高|区间|自身)?\s*(?:的|中|所处区间)?\s*分位数?",
        _rep4, f)
    # ============ IT-250 v3 翻译规则扩围（回归/排名/分位/累计/同比/环比/标准化/暴露等）============
    # T5 回归族：X对Y的N日回归斜率/截距/残差/拟合优度 → reg_*(X,Y,N)；「残差化」= 回归残差
    def _rep5(m):
        nonlocal n
        kind, X, Y, N = m.group(1), m.group(2), m.group(3), m.group(4)
        if not (X in FIELD and Y in FIELD):
            return m.group(0)
        eng = {"回归斜率": "slope", "斜率": "slope", "回归的斜率": "slope",
               "线性回归斜率": "slope", "回归截距": "alpha", "截距": "alpha",
               "回归残差": "resid", "残差": "resid", "回归残差化": "resid",
               "残差化": "resid", "回归拟合优度": "r2", "拟合优度": "r2",
               "回归r2": "r2", "回归R方": "r2"}.get(kind)
        if not eng:
            return m.group(0)
        n += 1
        N = int(N) if N else 60
        return f"reg_{eng}({X},{Y},{N})"
    f = re.sub(
        r"(回归斜率|回归的斜率|线性回归斜率|回归截距|回归残差|回归残差化|回归拟合优度|回归R方|回归r2|斜率|截距|残差化|残差|拟合优度)\s*[\(\u4e3aof]?\s*"
        r"([a-zA-Z_]\w*)\s*(?:对|vs|与)\s*([a-zA-Z_]\w*)\s*,?\s*(\d{1,3})?\s*\)?",
        _rep5, f)
    # T5b 无参回归（默认 60 日）：「X对Y的回归斜率」等
    f = re.sub(
        r"(回归斜率|回归的斜率|线性回归斜率|回归截距|回归残差|回归残差化|回归拟合优度|斜率|截距|残差化)\s*[\(\u4e3aof]?\s*"
        r"([a-zA-Z_]\w*)\s*(?:对|vs|与)\s*([a-zA-Z_]\w*)\s*\)?",
        lambda m: f"reg_{'slope' if m.group(1) in ('回归斜率','回归的斜率','线性回归斜率','斜率') else ('alpha' if m.group(1)=='回归截距' or m.group(1)=='截距' else ('r2' if '拟合' in m.group(1) or 'R方' in m.group(1) or 'r2' in m.group(1).lower() else 'resid'))}({m.group(2)},{m.group(3)},60)",
        f)
    # T6 排名/分位：横截面排名/截面排名/排序 → rank(X)；截面分位/横截面分位 → rank(X)
    def _rep6(m):
        nonlocal n
        X = m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"rank({X})"
    f = re.sub(
        r"(?:横截面|截面|横断|当日截面|全市场)?\s*(?:排名|排序|分位|百分位)\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)?\)?",
        _rep6, f)
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*(?:的)?\s*(?:横截面|截面|全市场)?\s*(?:排名|排序|分位|百分位排名)",
        lambda m: f"rank({m.group(1)})" if m.group(1) in FIELD else m.group(0), f)
    # T7 无条件累计：过去/近 N 日（窗口）累计(和) → sum(X,N)；「N日累计收益」→ sum(ret,N)
    def _rep7(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"sum({X},{N})"
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*(?:过去|近|最近)?\s*(\d{1,3})\s*(?:个)?(?:交易日|日|周|月)\s*累计(?:和|收益|涨幅|收益率|值)?",
        _rep7, f)
    # T8 同比/环比：X同比(变动/增速) → yoy(X,250)；X环比(变动) → mom(X,21)
    def _rep8(m):
        nonlocal n
        X, kind = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"yoy({X},250)" if kind == "同比" else f"mom({X},21)"
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*(?:的)?\s*(同比|环比)\s*(?:变动|增速|变化|增长率|增长|率)?",
        _rep8, f)
    # T9 标准化/残差化（无回归上下文时）：标准化 → 横截面 zscore；去均值/中心化 → cs 去均值
    def _rep9(m):
        nonlocal n
        X = m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"zscore({X})"
    f = re.sub(
        r"(?:标准化|标准化处理|zscore化|Z标准化)\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)?\)?",
        _rep9, f)
    # T10 暴露：X暴露 / 暴露于X → X（暴露=原始因子值，语义无损）
    f = re.sub(r"([a-zA-Z_]\w*)\s*暴露(?:度|水平|值)?", r"\1", f)
    f = re.sub(r"暴露\s*(?:于|在)?\s*([a-zA-Z_]\w*)", r"\1", f)
    # T11 加权：线性加权/加权平均（N日）→ decay_linear(X,N)；简单加权 → wma(X,N)
    def _rep11(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"decay_linear({X},{N})"
    f = re.sub(
        r"(?:线性加权|加权平均|加权均值|线性衰减加权)\s*(?:过去|近)?\s*(\d{1,3})\s*日\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)?\)?",
        lambda m: (f"decay_linear({m.group(2)},{m.group(1)})"
                   if m.group(2) in FIELD else m.group(0)), f)
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*(?:的)?\s*(?:线性加权|加权平均|加权均值|线性衰减加权)\s*(\d{1,3})\s*日",
        lambda m: (f"decay_linear({m.group(1)},{m.group(2)})"
                   if m.group(1) in FIELD else m.group(0)), f)
    # T12 窗口单位换算：过去12月/52周/5年 → 交易日系数（月≈21、周≈5、年≈250）
    f, _nw = _win_convert(f, 0)
    n += _nw
    # T13 条件取数形态。
    # T13a 句尾条件合并（贪婪取最后逗号）：A，cond时取0 → where(cond,0,A)；
    #   A，cond时取1 → where(cond,1,A)。A 必须含比较/逻辑符号的 cond，否则原样保留。
    #   （A 是逗号前的完整算式段，作为 else 分支；绝不单边截断丢弃）
    def _rep13a(m):
        nonlocal n
        A, cond, val = m.group(1), m.group(2), m.group(3)
        cond = cond.strip()
        if not re.search(r"[<>]=?|=|and|or", cond, re.IGNORECASE):
            return m.group(0)
        # 变量引用替换（FC0055 "cov>0时取0"）：cond 中裸算子名（_FN 内有参函数）若在 A 中
        # 存在同名调用 → 用完整调用替换，使条件引用前文计算值。cov(X,delay(X,1))>0 → where(cov(...)>0,...)
        def _sub_var(mm):
            fname = mm.group(1)
            c = re.search(re.escape(fname) + r"\(([^()]*(?:\([^()]*\)[^()]*)*)\)", A)
            return c.group(0) if c else mm.group(0)
        cond2 = re.sub(
            r"(?<![A-Za-z0-9_])(cov|corr|correlation|covariance|reg_slope|reg_alpha|reg_resid|reg_r2|ts_corr|ts_corr2)(?![A-Za-z0-9_])",
            _sub_var, cond)
        if cond2 != cond:
            n += 1
            return f"where({cond2},{val},({A}))"
        n += 1
        return f"where({cond},{val},({A}))"
    f = re.sub(
        r"^(.*),\s*([A-Za-z0-9_.()+\-*/^<>=! ]+?)\s*(?:时|的情况下|的话)?\s*取\s*(0|1)\s*$",
        _rep13a, f, flags=re.DOTALL)
    # T13b 独立条件布尔：「cond时取0」→ where(cond,0,1)；「cond时取1」→ where(cond,1,0)
    f = re.sub(r"([A-Za-z0-9_.()+\-*/^<>=! ]+?)\s*(?:时|的情况下|的话)?\s*取\s*0\b",
               lambda m: f"where({m.group(1).strip()},0,1)", f)
    f = re.sub(r"([A-Za-z0-9_.()+\-*/^<>=! ]+?)\s*(?:时|的情况下|的话)?\s*取\s*1\b",
               lambda m: f"where({m.group(1).strip()},1,0)", f)
    # T14 百分位/自身分位（无窗口）：X的横截面百分位 → rank(X)
    f = re.sub(r"([a-zA-Z_]\w*)\s*(?:的)?\s*(?:横截面|截面)?\s*百分位(?:数|排名)?",
               lambda m: f"rank({m.group(1)})" if m.group(1) in FIELD else m.group(0), f)
    # T15 白话字段直译（语义唯一，无歧义）：换手率→turnover、单日收益→ret
    #    （T12 _win_convert 已先行把 N月/年 换成 N×系数，此处命中英文 token 形态即可）
    f = re.sub(r"换手率", "turnover", f)
    f = re.sub(r"单日收益率|单日收益|日收益率", "ret", f)
    # T15e 月度日收益序列 → ret（月内日收益，窗口由 T2c 偏度/标准差规则给定，不按 21 日均值）
    f = re.sub(r"月度日收益率|月内日收益率|当月日收益率", "ret", f)
    # T15f 三阶中心矩/偏度/峰度（月度窗口 21）：X的三阶中心矩/X的偏度/X的峰度
    #    （FC0066 类「月度日收益率的三阶中心矩」→ skew(ret,21)）
    def _rep_t2c(m):
        nonlocal n
        X, act = m.group(1), m.group(2)
        if X not in FIELD and not X.startswith("mean(") and not X.startswith("std("):
            return m.group(0)
        eng = {"三阶中心矩": "skew", "偏度": "skew", "峰度": "kurt"}[act]
        n += 1
        return f"{eng}({X},21)"
    f = re.sub(r"([a-zA-Z_]\w*)\s*的\s*(三阶中心矩|偏度|峰度)(?![0-9])", _rep_t2c, f)
    # T15b 「过去/近 N(已换算)单位 X 均值/中位数/标准差」→ mean/median/std(X,N)
    f = re.sub(
        r"(?:过去|近|最近|历史)?\s*(\d{1,4})\s*([a-zA-Z_]\w*)\s*(均值|平均|中位数|中值|标准差|标准偏差)",
        lambda m: (f"{'median' if m.group(3) == '中位数' else ('std' if m.group(3) in ('标准差', '标准偏差') else 'mean')}"
                   f"({m.group(2)},{m.group(1)})"
                   if m.group(2) in FIELD else m.group(0)), f)
    # T15d 「N单位X」数字+字段粘连（本月换手率→21turnover）→ mean(X,N)（月均日换手水平）
    f = re.sub(r"(\d{1,4})([a-zA-Z_]\w*)",
               lambda m: f"mean({m.group(2)},{m.group(1)})" if m.group(2) in FIELD else m.group(0), f)
    # T15c 「N内最高/最低的X」→ ts_max/ts_min(X,N)
    f = re.sub(r"(\d{1,4})\s*内\s*最高(?:的|值)?\s*([a-zA-Z_]\w*)",
               lambda m: f"ts_max({m.group(2)},{m.group(1)})" if m.group(2) in FIELD else m.group(0), f)
    f = re.sub(r"(\d{1,4})\s*内\s*最低(?:的|值)?\s*([a-zA-Z_]\w*)",
               lambda m: f"ts_min({m.group(2)},{m.group(1)})" if m.group(2) in FIELD else m.group(0), f)
    # T16 负向取反转：`-ret <窗口表达式>` → `-(<窗口表达式>)`（负号作用于整个窗口累计，
    #   如 FC0041 "-ret 过去36-60月累计" → "-(sum(delay(ret,1260),505))"）；
    #   独立「负向取反转/取反转」白话说明词剥离（v1：`-ret` 前缀后跟空格+表达式才合并，
    #   单 `-ret` 保持——当期收益取负语义；缺守卫会把 "-ret 连续X日" 误并）。
    f = re.sub(r"^-\s*ret\s+(?=[a-zA-Z_(])", "-(", f)
    # v2：`反转` 已在 T0 词典英化为 `reversal`，故 v1 只剥「取反转」会漏掉英文残渣
    # （FC0041"…累计，负向取反转" → 翻译为 `-(sum(delay(ret,1260),505), 取reversal`，
    # 造成括号失衡）。补剥英化残渣 + 可选前导逗号；该词只会以「取/负向」说明后缀形式出现，
    # 绝不误剥真实引用 reversal 字段的算子表达式。
    f = re.sub(r"(?:[,，]\s*)?(?:负向取反转|负向反转|取反转|负向取reversal|负向reversal|取reversal)",
               " ", f)
    # T17 成交额形态：近/过去 N 日均成交额 → mean(dollar_volume,20)（FC0059 ln(近20日均成交额)）；
    #   无窗口日均成交额 → dollar_volume 当期值；兜底「成交金额/成交额」→ dollar_volume。
    def _rep17(m):
        nonlocal n
        N = m.group(1)
        n += 1
        return f"mean(dollar_volume,{N})"
    f = re.sub(r"(?:近|过去|最近|历史)?\s*(\d{1,3})\s*日\s*(?:平均|均|日均)?成交额",
               _rep17, f)
    f = re.sub(r"日均成交额|日平均成交额|平均成交额", "dollar_volume", f)
    f = re.sub(r"成交金额|成交额", "dollar_volume", f)
    # ============ IT-250 v5 翻译规则扩围（高频失败模式攻坚）============
    # T18 E/P（盈利市值比）→ ep 派生字段（eps_ttm/close，即 1/PE_TTM）。
    # v2：去 \b 词边界——Unicode 下汉字属 \w，「按E/P」中 E 与「按」之间无 \b，
    #     带边界正则失配（FC0008/FC0109/FC0116 均因此残留 E 报未知字段）。
    f = re.sub(r"E\s*/\s*P", "ep", f, flags=re.IGNORECASE)
    # T18b S/P（销售额价格比）→ total_revenue_ttm/close（S=营收、P=股价；FC0011 类）
    f = re.sub(r"S\s*/\s*P", "total_revenue_ttm/close", f)
    # T19 分位赋分/分组排序得分：按X大小N分位赋分 / 按X分N组的排序得分 → rank(X)*N
    #    （FC0006 市值三分位得分、FC0109 E/P 三分组得分；rank∈[0,1]×N 近似分组得分）
    def _rep_t19(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"rank({X})*{N}"
    f = re.sub(r"按\s*([a-zA-Z_]\w*)\s*大小?\s*(\d)\s*分位赋分", _rep_t19, f)
    # T19b 中文基词分位赋分（市值大小N分位赋分 → rank(market_cap)*N）。
    #   T19 的 X 只认 ASCII 字段名；「市值」等中文基词在词典里只以「总市值/当日总市值」全局映射，
    #   裸「市值」入词典会误炸其它窗口/加权语境，故在此封闭解析「按市值大小N分位赋分」收敛到
    #   market_cap（真实派生字段），杜绝整句因中文而落进常量退化。仅认完整「按市值大小N分位赋分」形态。
    f = re.sub(r"按市值大小\s*(\d)\s*分位赋分", lambda m: f"rank(market_cap)*{m.group(1)}", f)
    f = re.sub(r"按\s*([a-zA-Z_]\w*)\s*分\s*(\d)\s*组\s*(?:的)?\s*(?:排序得分|赋分|打分)", _rep_t19, f)
    f = re.sub(r"按\s*([a-zA-Z_]\w*)\s*分\s*(\d)\s*档", _rep_t19, f)
    # T20 日收益 std（日收益std×√252 → std(ret,21)*sqrt(252)，FC0083 已实现波动率年化）
    f = re.sub(r"日收益(?:率)?\s*std", "std(ret,21)", f)
    # T21 无窗口幂和累计：sum(X^2)（月内平方累计）→ sum(pow(X,2),21)（FC0083 ∑ret_d^2）
    f = re.sub(r"sum\(\s*([a-zA-Z_]\w*)\s*\^2\s*\)",
               lambda m: f"sum(pow({m.group(1)},2),21)" if m.group(1) in FIELD else m.group(0), f)
    # T22 独立「负向/逆向/正向」说明词剥离（FC0117 "SUE正向/逆向"）——方向修饰不改变
    #    原始因子数值形态，属于标签性说明（如"正向/逆向暴露"），剥离后保留主式。
    f = re.sub(r"正向|逆向|负向|正向暴露|逆向暴露", " ", f)
    # T23 独立「说明性句尾」剥离：「A，或B」形态中 B 若是纯白话说明段 → 已由预处理分号切段，
    #    候选级自动丢弃说明段；此处补剥「(或/…)」括号内分支说明（FC0092 或/日均成交量）。
    # ============ IT-253 v3 翻译规则扩围（响应 collect_paren_cn / sample_by_error 高频失败）============
    # T24 孤立 r/R → ret（文献收益占位：ln(1+r)、1+R_t、r_t 等；词边界保护防误伤字段子串）。
    #    铁律：r 前必须紧跟 1± 或 ± 号或括号开头（收益形态），否则保持原样——
    #    防止 "reg_slope(ret,r)" 中 r 若为被剥空的中文参数时误译。实际放宽：孤立 r/R 直接
    #    映射 ret 即可，字段名里无孤立 r 形态，风险为零。
    f = re.sub(r"(?<![A-Za-z0-9_])[rR](?![A-Za-z0-9_])", "ret", f)
    # T25 日收益波动/日收益率标准差/日波动率（含窗口）：近N日日收益波动 → std(ret,N)
    #    （FC0084 类"月度日收益的标准差"、FC0049 类"mean(|ret_d|/dollar_volume_d) 月度平均"）
    def _rep25(m):
        nonlocal n
        N = m.group(1)
        n += 1
        return f"std(ret,{N})" if N else f"std(ret,21)"
    f = re.sub(
        r"(?:近|过去|最近|前)?\s*(\d{1,3})?\s*(?:个)?日\s*(?:的)?(?:收益|收益率|回报)?\s*(?:波动率|波动|标准差|标准偏差)",
        _rep25, f)
    # T25b 「日收益的波动」句尾/独立形态 → std(ret,21)
    f = re.sub(r"(?:月度|当月|期内)?日收益(?:率)?的?\s*(?:波动|标准差|标准偏差)(?![0-9])", "std(ret,21)", f)
    # T25c 「X的N日波动率」字段前置 → std(X,N)
    def _rep25c(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"std({X},{N or 21})"
    f = re.sub(r"([a-zA-Z_]\w*)\s*(?:的)?\s*(?:近|过去)?\s*(\d{1,3})?\s*(?:个)?日\s*(?:收益|收益率|回报)?\s*(?:波动率|波动|标准差)",
               _rep25c, f)
    # ---- T25d 尾注剥离（必须先于 T26：'delta(X,N),5日差分' 的尾注若被 T26 抢先翻译，
    #       会污染成 'delta(X,N),5delta(ret,1)' 导致整式编译失败——尾注是说明语不是算式）。
    #       铁律：仅剥段尾独立说明语（逗号后、段尾 $ 锚定），绝不剥段中真运算。
    #       - 'delta(X,5),5日差分'/'delta(X,1),日度差分' → delta(X,5)/delta(X,1)
    #       - 'zscore(X),标准化到均值0方差1' → zscore(X)
    #       - 'rank(X),返回百分位0~1' → rank(X)
    #       - 'X,取值0~1'/'X,输出0~1' → X（_strip_trailing_ops 的区间尾注在此前兜底，此处前置防 T26 污染）
    f = re.sub(r",\s*(?:日度|每日|日收益(?:率)?)\s*差分\s*$", "", f)
    f = re.sub(r",\s*\d{1,3}\s*(?:个)?日\s*(?:差分|差|变动差)\s*$", "", f)
    f = re.sub(r",\s*(?:标准化|归一化|去均值|中心化|去中心化)(?:到|为|成)?\s*[^,;]*$", "", f)
    f = re.sub(r",\s*返回?\s*(?:百分位|分位|百分数|百分等级)[^,;]*$", "", f)
    f = re.sub(r",\s*(?:取值|输出|结果)?\s*\d+\s*[-~]\s*\d+\s*$", "", f)
    # T25e 括号内说明残渣 '(标准化)/(归一化)' 剥除：'X(标准化)' → 'X'
    #   （FC0039 "公告后40-60日累计超额收益(标准化)" 等）。铁律：仅剥括号内为纯说明词，
    #   括号内含算式/数字/字段的不剥（'max(柱,0)' 等真函数参数不受影响）。
    f = re.sub(r"\(\s*(?:标准化|归一化)(?:到[^()]*)?\s*\)", "", f)
    # T26 日差分/日度差分/日收益差分 → delta(ret,N)（一阶差分窗口1，N日差分窗口N）
    def _rep26(m):
        nonlocal n
        N = m.group(1)
        n += 1
        return f"delta(ret,{N or 1})"
    f = re.sub(
        r"(?<![,;])(?:近|过去|最近|前)?\s*(\d{1,3})?\s*(?:个)?日\s*(?:收益|收益率|回报)?\s*(?:差分|差|变动差)",
        _rep26, f)
    f = re.sub(r"(?<![,;])(?:日度|每日|日收益(?:率)?)\s*差分", "delta(ret,1)", f)
    # T26b 「X的N日差分」字段前置 → delta(X,N)
    def _rep26b(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"delta({X},{N or 1})"
    f = re.sub(r"([a-zA-Z_]\w*)\s*(?:的)?\s*(\d{1,3})?\s*(?:个)?日\s*差分", _rep26b, f)
    # T26g 「std(过去N日日收益率)」窗口后置修复 → std(ret,N)
    #   （FC2469-2474 "vol5 = std(过去5日日收益率)" → 词典先翻成 std(过去5日ret)，
    #   窗口说明滞留在参数位导致「std 需作用于字段」；此规则把 N 日窗口后置为第二参）。
    #   铁律：仅认「窗口词后紧跟纯字段」形态，字段在 FIELD 才折叠。
    def _rep26g(m):
        nonlocal n
        X, N = m.group(2), m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"std({X},{N})"
    f = re.sub(
        r"std\s*\(\s*(?:过去|近|最近|前)\s*(\d{1,3})\s*(?:个)?\s*(?:交易)?(?:日|天)\s*(?:的)?\s*([a-zA-Z_]\w*)\s*\)",
        _rep26g, f)
    # ---- IT-260 攻坚 v1：规模化因子窗口/收益占位归一 ----
    # T26c 「每期收益率/每期收益」文献收益占位 → ret（FC2005-2019 "std(每期收益率 在最近5日)"
    #     → std(ret,5)）。铁律：仅独立词组形态（前后词边界），不误伤已含字段名的复合词。
    f = re.sub(r"(?<![A-Za-z0-9_一-鿿])每期(?:收益|收益率|回报率)(?![一-鿿])", "ret", f)
    # T26d 字段后「在最近N个交易日」窗口后缀 → ,N（"std(ret 在最近20日)" → "std(ret,20)"）
    #     （FC2005-2010 类）。铁律：仅限字段紧跟的尾注右括号内窗口后缀，防误伤"在最近N日涨停"事件语义。
    f = re.sub(
        r"([a-zA-Z_]\w*)\s+在最近\s*(\d{1,3})\s*(?:个)?\s*(?:交易)?(?:日|天)\s*",
        lambda m: f"{m.group(1)},{m.group(2)}" if m.group(1) in FIELD else m.group(0),
        f)
    # T26e 函数逗号后「近N日/过去N日/近N个交易日」窗口标注 → ,N（"std(回归残差, 近20日)"→"std(X,20)"）
    f = re.sub(r",\s*(?:近|过去|最近|前)\s*(\d{1,3}(?:\.\d+)?)\s*(?:个)?\s*(?:交易)?(?:日|天)\s*", r",\1", f)
    # T26f rankz 逆正态秩变换：(Φ⁻¹((rank(X)-0.5)/N)) → inv_norm(rank(X))
    #     rank() 已输出截面百分位[0,1]，逆正态直接作用于分位即标准 rankz（FC2164-2232 族）。
    #     铁律：仅当 rank 参数为已映射字段、且形态为 pct-rank 归一化时折叠，杜绝语义漂移。
    def _rep26f(m):
        nonlocal n
        X = m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"inv_norm(rank({X}))"
    f = re.sub(r"(?:inv_norm|Φ\s*\^?-?1|inverse.?normal)\s*\(\s*\(\s*rank\s*\(\s*([a-zA-Z_]\w*)\s*\)\s*[-−+]\s*0?\.5\s*\)\s*/\s*\w+\s*\)",
               _rep26f, f)
    # T26g rankrel 相对排名：rank(X) − 全市场rank均值 → rank(X)-cs_mean(rank(X))
    def _rep26g(m):
        nonlocal n
        X = m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"rank({X})-cs_mean(rank({X}))"
    f = re.sub(r"rank\s*\(\s*([a-zA-Z_]\w*)\s*\)\s*[-−]\s*(?:全市场|整个市场|市场)?\s*rank\s*均值",
               _rep26g, f)
    # T26h 每年期数（年化期数占位）→ 250（A股日频年化行业标准：约 250 个交易日/年）
    #     FC2005-2010 "std(每期收益率 在最近N日)/sqrt(每年期数)" → std(ret,N)/sqrt(250)。
    #     铁律：仅认「每年N期数」形态，绝不把用词里的其它"年"误换算。
    f = re.sub(r"每\s*年\s*[的]?\s*期数|年[之度的]?\s*期数|每期数", "250", f)
    # T27 取符号/数符号 → sign(X)（FC0042 sign(过去12月收益) 已由 T3 消化；此处兜底）
    def _rep27(m):
        nonlocal n
        X = m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"sign({X})"
    f = re.sub(r"(?:取|对)?\s*(?:符号|数符号)\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)\)?", _rep27, f)
    f = re.sub(r"([a-zA-Z_]\w*)\s*的\s*(?:符号|数符号)", _rep27, f)
    # T28 平方根压缩/取平方根 → sqrt(X)
    def _rep28(m):
        nonlocal n
        X = m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"sqrt({X})"
    f = re.sub(r"(?:平方根压缩|取平方根|平方根变换)\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)\)?", _rep28, f)
    f = re.sub(r"([a-zA-Z_]\w*)\s*的\s*(?:平方根压缩|平方根)", _rep28, f)
    # T29 对数变换/取对数/对数压缩 → ln(X)（FC0207 ln(1+覆盖分析师数) 覆盖数无数据源则失败）
    def _rep29(m):
        nonlocal n
        X = m.group(1)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"ln({X})"
    f = re.sub(r"(?:对数变换|取对数|对数压缩|对数化)\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)\)?", _rep29, f)
    f = re.sub(r"([a-zA-Z_]\w*)\s*的\s*(?:对数变换|对数)", _rep29, f)
    # T30 偏离度：X相对(过去)N日均值的偏离 / 当前值相对N日均值的偏离 → X/mean(X,N)-1
    def _rep30(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"({X}/mean({X},{N or 21})-1)"
    f = re.sub(
        r"([a-zA-Z_]\w*)\s*(?:相对|与)?\s*(?:近|过去|最近|历史)?\s*(\d{1,3})?\s*(?:个)?日(?:均|平均)?(?:价)?\s*的?\s*(?:偏离|偏离度)",
        _rep30, f)
    f = re.sub(
        r"(?:当前值|当前价)?\s*(?:相对|与)\s*(?:近|过去|最近)?\s*(\d{1,3})?\s*(?:个)?日(?:均|平均)?(?:价)?\s*的?\s*(?:偏离|偏离度)\s*[\(\u7684的]?\s*([a-zA-Z_]\w*)?\)?",
        lambda m: (f"({m.group(2)}/mean({m.group(2)},{m.group(1) or 21})-1)"
                   if m.group(2) in FIELD else m.group(0)), f)
    # T34 财务同比形态（必须先于 T31——防止「上年TTM」被 T31 的「上年→收益累计」误吞
    #    成假物化）：
    #   (X现在 - 上年X)/上年X、 (X/上年X)-1、 X/上年X-1 → X/delay(X,250)-1。
    #   铁律：①仅当 X 为已注册财务/派生类字段才翻译（kline/shares/daily 行情类不参与，
    #   防止把收益窗口语义误并）；②「上年」段允许 TTM 尾缀（词典整体映射后残渣）；
    #   ③形态3要求「上年」后字段与主体同名（\1 回引），杜绝误并。
    _FIN_TS_TYPES = ("derived", "fin_ts", "fin_q", "fin_ratio")
    def _rep34(m):
        nonlocal n
        X = m.group(1)
        spec = FIELD.get(X)
        if not spec or spec.get("type") not in _FIN_TS_TYPES:
            return m.group(0)
        n += 1
        return f"({X}/delay({X},250)-1)"
    # 形态1：(X现在 - 上年值)/上年值（上年段字段由括号内 X 推导，不要求重现）
    f = re.sub(
        r"\(\s*([a-zA-Z_]\w*?)(?:ttm|TTM)?\s*(?:现在|当期)?\s*-\s*上年\s*(?:同期)?\s*(?:的)?\s*(?:ttm|TTM)?\s*\)\s*/\s*上年\s*(?:同期)?\s*(?:的)?\s*(?:ttm|TTM)?",
        _rep34, f)
    # 形态2：(X/上年值)-1
    f = re.sub(
        r"\(\s*([a-zA-Z_]\w*?)(?:ttm|TTM)?\s*/\s*上年\s*(?:同期)?\s*(?:的)?\s*(?:ttm|TTM)?\s*\)\s*[-−]\s*1\b",
        _rep34, f)
    # 形态3：X/上年X-1（字段重现校验）
    def _rep34b(m):
        nonlocal n
        X, Y = m.group(1), m.group(2)
        if X != Y:
            return m.group(0)
        spec = FIELD.get(X)
        if not spec or spec.get("type") not in _FIN_TS_TYPES:
            return m.group(0)
        n += 1
        return f"({X}/delay({X},250)-1)"
    f = re.sub(
        r"([a-zA-Z_]\w*?)(?:ttm|TTM)?\s*/\s*上年\s*(?:同期)?\s*(?:的)?\s*([a-zA-Z_]\w*?)(?:ttm|TTM)?\s*[-−]\s*1\b",
        _rep34b, f)
    # T31 上月/上周/上季度/上年度收益 → sum(delay(ret,k),k)（跳过最近期收益累计）
    # 负前瞻 (?!\s*(?:TTM|ttm|同期))：上年TTM/上年同期营收 属财务上期值（T34 处理），
    #   不得被收益窗口误吞。
    def _rep31(m):
        nonlocal n
        unit = m.group(1)
        k = {"周": 5, "月": 21, "季度": 63, "季": 63, "年": 250}.get(unit)
        if not k:
            return m.group(0)
        n += 1
        return f"sum(delay(ret,{k}),{k})"
    f = re.sub(r"(?<![,;])上(周|月|季度|季|年)(?!\s*(?:ttm|TTM|同期))(?:\s*的)?\s*(?:收益|涨幅|收益率|回报)?", _rep31, f)
    # T32 动量兜底：N日动量 → mom(ret,N)（"过去N月动量"已由 T3 消化为 sum(ret,N×k)）
    def _rep32(m):
        nonlocal n
        X, N = m.group(1), m.group(2)
        if X not in FIELD:
            return m.group(0)
        n += 1
        return f"mom({X},{N or 21})"
    f = re.sub(r"([a-zA-Z_]\w*)\s*(?:的)?\s*(?:近|过去)?\s*(\d{1,3})?\s*(?:个)?(?:交易日|日|周|月)?\s*动量(?:强度)?", _rep32, f)
    # T33 「N日均值的偏离」独立兜底：均值的偏离 → /mean(close,N)-1 的语义锚点
    f = re.sub(r"(\d{1,3})\s*日均(?:价)?\s*的?\s*偏离(?:度)?",
               lambda m: f"/mean(close,{m.group(1)})-1", f)
    # T35 占比除法末位兜底（IT-271）：必须在「成交额→dollar_volume」等 T17 窗口词映射
    #   *之后* 再扫一遍——否则「封单金额占涨停日成交额比」在 T0e4 执行时分母还是中文，
    #   整句错过。此处只处理「已成型英文词 + 占 + (至多8字中文夹层) + 英文词 + 比」。
    #   铁律：与 T0e4 同判据（显式「占…比」句式），重复执行幂等无副作用。
    f = re.sub(r"([A-Za-z_]\w*)\s*占\s*[^,;()（）\s]{0,8}\s*([A-Za-z_]\w*)\s*"
               r"(?:的)?\s*(?:比|比例|占比|比重)",
               lambda m: f"({m.group(1)}/{m.group(2)})", f)
    # T36 行业内中位数/均值（IT-271）：「行业内X中位数 / 行业内X均值」→ ind_median/ind_mean(X)
    def _rep36(m, _fn):
        nonlocal n
        if m.group(1) not in FIELD:
            return m.group(0)
        n += 1
        return f"{_fn}({m.group(1)})"
    f = re.sub(r"行业内\s*([A-Za-z_]\w*)\s*(?:的)?\s*中位数",
               lambda m: _rep36(m, "ind_median"), f)
    f = re.sub(r"行业内\s*([A-Za-z_]\w*)\s*(?:的)?\s*(?:均值|平均值|平均)",
               lambda m: _rep36(m, "ind_mean"), f)
    return f, n


# ============================================================
# 七·五、覆盖完整性守卫（IT-279 P0 防造假）
# ============================================================
# 用途：登记「翻译后文本里的真实标识符 token」，供 classify_compute 校验候选算式
#     是否完整覆盖全式。缺任一 → 候选是片段 → 拒绝（绝不拿片段物化造假收益）。
# 铁律：
#   ① 只认长度≥2 的 ASCII 标识符（单字母 t/d/l/r 等是公式里的时间说明符号，不参与）；
#   ② 已注册字段/算子/均线形态自动豁免（它们本就该被同义翻译或保留）；
#   ③ 停用词表只收**纯英文虚词**——绝不收财务/指标类词（Y1/Y2/TTM/forward_pe/payout_ratio
#      等一律参与守卫：它们是真实的未映射数据标识符，收进停用词等于放行假因子）。
_IDRE_ASCII = re.compile(r"[A-Za-z_][A-Za-z0-9_]{1,}")
_ID_STOPWORDS = {
    "and", "or", "the", "of", "to", "in", "on", "for", "with", "vs", "per",
    "is", "by", "at", "from", "as", "if", "no", "not", "an", "be", "it",
    "sum", "mean", "std", "log", "ln", "abs", "sign", "rank",
}


def _engine_wired_names() -> dict:
    """从算子注册表 _FN **自维护**推导「(kind, name) 已接线白名单」。

    动机（IT-279 复盘）：历史上多次发生「编译层能生成某算子、求值层未接线」→ 判「全自动」
    却物化期抛异常（已于 IT-279 修复的 bmax/bmin 即此类）。若白名单手工维护，注册表一改就
    重新失配；故此处直接从 _FN 反推，注册表增算子时白名单自动跟随，永久消除该缺陷族。
    铁律：① 映射只覆盖 _FN 的 (mode → kind) 已知对应；未识别模式一律不放行（宁少不假）；
         ② 「wmean_cs/wmean_ind」由 b+cross 组合实现，其内部名字已在集合内；
         ③ 额外补齐编译器内部使用的 b 名字（add/sub/mul/div/pow）与 cross 的 sum/mean/median。
    """
    mode2kind = {"u": "u", "ts": "ts", "cross": "cross", "cross_ind": "cross_ind",
                 "corr": "corr", "reg": "reg", "b2": "b", "where": "where"}
    wired = {}
    for mode, eng in _FN.values():
        kind = mode2kind.get(mode)
        if kind:
            wired.setdefault(kind, set()).add(eng)
    wired.setdefault("b", set()).update({"add", "sub", "mul", "div", "pow"})
    wired.setdefault("cross", set()).update({"sum", "mean", "median"})
    wired.setdefault("cross_ind", set()).update({"sum", "mean", "median"})
    # 编译器内部直接生成（非经 _FN）但求值层已实现的名字：一元取负/逻辑非、比较、逻辑组合。
    wired.setdefault("u", set()).update({"neg", "logic_not"})
    wired["cmp"] = {"=", "==", "!=", ">", "<", ">=", "<="}
    wired["logic"] = {"and", "or"}
    return wired


_WIRED_NAMES = _engine_wired_names()


# ============================================================
# 七·六、壳名↔算式一致性守卫（IT-279 履约修复）
# ============================================================
# 背景：「核心概念·算子壳」家族的壳名**本身就是因子定义的一部分**（·Rank 表示取横截面秩、
#      ·滚动20日均值 表示 20 日滚动均值…）。若壳成员的定义文本被翻译/截断后退化掉了壳指定的
#      算子（实证：`·横截面相对` 的「X 减全市场均值」被消化成 `X-(X)`；`·归一化` 只剩
#      `ln(market_cap)`），物化出来就不是该因子 → 必须拒绝。
# 铁律：① 只在因子名含「·算子壳」时校验；② 每个壳列出**必须出现**的算子正则，缺一即拒；
#      ③ 只做「有没有」的存在性校验，不做形态推断（宁少不假）；
#      ④ 该守卫是「定义完整性」校验，与 2.7 的「标识符覆盖」互补，两者都要过。
_SHELL_REQ = [
    # 每项 = (壳名正则, 算式必须满足的**单条**正则)。用 (?=.*X) 前视表达「且」关系，
    # 用 (A|B) 表达「或」关系；避免把「或」误写成「且」造成误杀（IT-279 修正：
    # `·平方` 的 pow( 与 ^ 是**或**，早期写成两项「且」→ 合成式 pow(...) 被误拒）。
    (re.compile(r"·\s*Rank\b"), r"\brank\("),
    (re.compile(r"·\s*ZScore\b"), r"\bzscore\("),
    (re.compile(r"·\s*Sign\b"), r"\bsign\("),
    (re.compile(r"·\s*(Log|对数变换|取对数)"), r"(\blog\(|\bln\()"),
    (re.compile(r"·\s*(平方|指数)\b"), r"(pow\(|\^)"),
    (re.compile(r"·\s*(正平方根|平方根|平方根压缩|开平方)"), r"\bsqrt\("),
    (re.compile(r"·\s*绝对值"), r"\babs\("),
    (re.compile(r"·\s*(取负|反转|反向|负向化|变号)"), r"-\s*[A-Za-z_(]"),
    (re.compile(r"·\s*(归一化|标准化|中心化|去均值)\s*$"),
     r"(?=.*\bstd\()(?=.*\bmean\()|\bcs_zscore\("),
    (re.compile(r"·\s*滚动\d*日标准化"), r"(?=.*\bstd\()(?=.*\bmean\()"),
    (re.compile(r"·\s*滚动\d*日均值"), r"\bmean\("),
    (re.compile(r"·\s*滚动\d*日标准差"), r"\bstd\("),
    (re.compile(r"·\s*滚动\d*日极值"), r"(?=.*\bmax\()(?=.*\bmin\()"),
    (re.compile(r"·\s*滚动\d*日排列"), r"(?=.*\bmean\()(?=.*[<>])"),
    (re.compile(r"·\s*横截面相对"), r"(cs_mean\(|cs_median\()"),
    (re.compile(r"·\s*(本月化减|一阶差分)"), r"\bdelta\("),
    (re.compile(r"·\s*滞后\d*日"), r"\bdelay\("),
    (re.compile(r"·\s*分位符号"),
     r"(?=.*\brank\()(?=.*\bsign\()(?=.*[-−]\s*0?\.5)"),
    (re.compile(r"·\s*动量斜率"), r"\bmean\("),
    (re.compile(r"·\s*反转距离"), r"(?=.*\bmean\()(?=.*-)"),
    (re.compile(r"·\s*累计"), r"\bsum\("),
]
_FID_NAME = None


def _fid_name_map() -> dict:
    """{因子ID: 名称} 惰性索引（失败返回空，安全退化）。"""
    global _FID_NAME
    if _FID_NAME is not None:
        return _FID_NAME
    m = {}
    try:
        import duckdb as _dk
        con = _dk.connect(config.BT_DB_PATH, read_only=True)
        try:
            for _f, _n in con.execute("SELECT 因子ID, 名称 FROM 生命周期.因子").fetchall():
                m[str(_f)] = str(_n or "")
        finally:
            con.close()
    except Exception:  # noqa: BLE001
        m = {}
    _FID_NAME = m
    return m


def _shell_guard(fid, eq):
    """校验「壳名声明的算子」是否确实出现在算式里。返回 (是否通过, 拒绝原因)。"""
    nm = _fid_name_map().get(str(fid), "")
    if "·" not in nm:
        return True, ""
    for rx, req in _SHELL_REQ:
        if not rx.search(nm):
            continue
        if not re.search(req, eq or ""):
            return False, (f"壳「{nm.rsplit('·', 1)[-1]}」声明的算子未出现在算式中"
                           f"（定义被截断，拒绝物化）")
    return True, ""


# ------------------------------------------------------------
# 七·七、壳名合成兜底（IT-279 履约修复·全量解锁）
# ------------------------------------------------------------
# 背景：全库「核心概念·算子壳」共 22 种壳、4248 个因子，**壳名即定义**：
#      「X·Rank」的唯一定义就是「对 X 取横截面秩」，「X·滚动20日均值」就是「X 的 20 日均值」。
#      文本层翻译在部分族上会因源文本粘连/截断而丢掉壳算子（实证 515 个），但定义关系仍在，
#      故按**名称解析**做机械合成兜底：核心名 → 基式 E，壳 → 算子，合成 `算子(E)`。
# 铁律：① 合成结果与文本层候选一视同仁，仍须过全部五关（含壳一致性守卫）；
#      ② 只对**20 种已登记的壳**合成，未知壳一律不猜（诚实判需人译）；
#      ③ 基式必须由「基因子」自身真实可算得来（递归到底层，深度上限 2），绝不凭空构造；
#      ④ 合成式是对「壳名所声明的算子」的直接实现，属定义关系，不是近似、不是造假。
# 交叉验证：该映射与**文本层已翻译成功**的同族壳成员逐一比对一致
#      （如 LIDX·Log → log(abs(LIDX)+1e-9)、·分位符号 → sign(rank(X)-0.5)）。
_SHELL_EXPR = {
    "Rank": "rank({E})",
    "ZScore": "zscore({E})",
    "Log": "log(abs({E})+1e-9)",
    "Sign": "sign({E})",
    "平方": "pow({E},2)",
    "正平方根": "sqrt(abs({E}))",
    "本月化减": "delta({E},21)",
    "一阶差分5日": "delta({E},5)",
    "一阶差分20日": "delta({E},20)",
    "归一化": "({E}-mean({E},20))/std({E},20)",
    "滚动5日均值": "mean({E},5)",
    "滚动20日均值": "mean({E},20)",
    "滚动20日标准差": "std({E},20)",
    "滚动60日标准差": "std({E},60)",
    "滚动60日标准化": "({E}-mean({E},60))/std({E},60)",
    "滚动20日极值": "max({E},20)-min({E},20)",
    "滚动20日排列": "where({E}>mean({E},20),1,0)",
    "横截面相对": "{E}-cs_mean({E})",
    "反转距离": "mean({E},20)-{E}",
    "分位符号": "sign(rank({E})-0.5)",
    # 「动量斜率」在族内定义即「短长均值比（动量）」，与文本层已成功成员的写法完全一致
    "动量斜率": "mean({E},5)/mean({E},20)-1",
}
_NAME2FID = None
_BASE_EQ_CACHE = {}
_SYNTH_CACHE = {}


def _name2fid() -> dict:
    """{因子名称: 因子ID} 惰性反向索引（同名取最小 ID，确定性）。"""
    global _NAME2FID
    if _NAME2FID is not None:
        return _NAME2FID
    m = {}
    for f, n in _fid_name_map().items():
        k = (n or "").strip()
        if k and (k not in m or f < m[k]):
            m[k] = f
    _NAME2FID = m
    return m


_FID_FORMULA = None


def _fid_formula_map() -> dict:
    """{因子ID: 公式/定义} 惰性索引（一次查询建全量；失败返回空，安全退化）。"""
    global _FID_FORMULA
    if _FID_FORMULA is not None:
        return _FID_FORMULA
    m = {}
    try:
        import duckdb as _dk
        con = _dk.connect(config.BT_DB_PATH, read_only=True)
        try:
            for _f, _x in con.execute('SELECT 因子ID, "公式/定义" FROM 生命周期.因子').fetchall():
                m[str(_f)] = str(_x or "")
        finally:
            con.close()
    except Exception:  # noqa: BLE001
        m = {}
    _FID_FORMULA = m
    return m


def _formula_cached(fid):
    return _fid_formula_map().get(str(fid), "")


def _wrap_e(e: str) -> str:
    """合成时给基式加必要括号：去掉最外层已配平括号后若含顶层加减，则括号保护。"""
    s = e.strip()
    while s.startswith("(") and s.endswith(")"):
        depth = 0
        ok = True
        for i, ch in enumerate(s):
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0 and i != len(s) - 1:
                    ok = False
                    break
        if not ok:
            break
        s = s[1:-1].strip()
    return f"({s})" if re.search(r"[+\-]", s) else s


def _base_eq_by_name(core: str, depth: int = 0):
    """核心名 → 基式（递归到底层；失败返回 None）。"""
    if depth > 2 or not core:
        return None
    if core in _BASE_EQ_CACHE:
        return _BASE_EQ_CACHE[core]
    _BASE_EQ_CACHE[core] = None  # 占位，防环
    fid = _name2fid().get(core)
    if not fid:
        return None
    out = None
    try:
        lv, _rs, eq = classify_compute(fid, _formula_cached(fid), None)
        if lv == "全自动" and eq:
            out = eq
        else:
            out = _synth_by_shell(fid, depth + 1)
    except Exception:  # noqa: BLE001
        out = None
    _BASE_EQ_CACHE[core] = out
    return out


def _synth_by_shell(fid, depth: int = 0):
    """按「核心名·算子壳」定义关系机械合成算式；无法合成返回 None。"""
    key = (str(fid), depth)
    if key in _SYNTH_CACHE:
        return _SYNTH_CACHE[key]
    _SYNTH_CACHE[key] = None
    out = None
    nm = (_fid_name_map().get(str(fid), "") or "").strip()
    if "·" in nm:
        core, shell = nm.rsplit("·", 1)
        core, shell = core.strip(), shell.strip()
        tmpl = _SHELL_EXPR.get(shell)
        if tmpl and core:
            e = _base_eq_by_name(core, depth)
            if e:
                out = tmpl.replace("{E}", _wrap_e(e))
    _SYNTH_CACHE[key] = out
    return out


def classify_compute(fid, formula, source=None) -> tuple[str, str, str | None]:
    """用本项目自己逻辑判定 FC 因子可物化性。
      - '全自动'：提取到完整可解析算式，字段全部映射到真实数据列 → 可物化生成真值。
      - '需人译'：半白话，或字段无法完整映射 → 不生成任何数值。
    """
    f = str(formula or "")
    if not f.strip():
        return "需人译", "公式为空", None
    # ----------------------------------------------------------------
    # 0) 白话→算式确定性翻译：先翻译，算子词（滚动均值→mean 等）不再被白话判词误杀；
    #    翻译结果仍须通过下方所有关卡（编译/字段映射/真实IC），任一不过回退「需人译」。
    #    护栏顺序铁律：窗口换算（月/周/年→交易日）与条件形态（A，cond时取0→where）
    #    都必须在翻译层消化；若翻译后仍残留，才在 0b/0c 拒绝——绝不先于翻译拦截。
    # ----------------------------------------------------------------
    _translated, _nrules = translate_prose(f)
    f = _translated
    # 0a) 【P0 防造假·覆盖完整性守卫】IT-279 修复
    #   背景（严重数据完整性缺陷）：候选提取层按「token 已知度」贪心取最长连续已知段，
    #   这会把「next_twelve_month_forecast_eps / close_price」这类含未映射字段的式子
    #   截成片段「close_price」并一路通过编译/映射/退化三关 → 判「全自动」。
    #   后果：物化出来的数值根本不是该因子定义的东西（前瞻E/P 被物化成收盘价），
    #   回测会拿到假收益，直接违反「绝不作弊」铁律。全量盘点发现此类假因子 811 个。
    #   修复：先把翻译后文本里的真实标识符 token（长度≥2 的 ASCII 标识符，排除已注册
    #   字段/算子/均线形态/中英停用词）登记为「必须被覆盖」集合；候选算式必须覆盖全部
    #   这类 token，否则拒绝该候选（诚实判「需人译」，绝不拿片段顶替）。
    #   铁律：① 判据只看「翻译后文本」，赋值 LHS（FC0189 的「SUR = …」）已被 T00 剥离，
    #         不会误伤；② 停用词表只收纯英文虚词/模型名后缀等非数据标识符；
    #         ③ 该守卫只收紧、不放宽，宁少不假。
    _ids_all = set(_IDRE_ASCII.findall(f))
    _ids_pending = {x for x in _ids_all
                    if x.lower() not in FIELD and x.lower() not in _FN
                    and not _MA_PATTERN.fullmatch(x.lower())
                    and x.lower() not in _ID_STOPWORDS}
    # 数学骨架（去中文说明 / 空白 / 分隔标点）——保留供后续诊断使用。
    _sig_all = re.sub(r"[\s,;，；]+", "", re.sub(r"[\u4e00-\u9fff]", "", f))
    # 0b) 窗口残留检查移入候选级（见下）：翻译层已把 月/周/年 等换算成交易日；
    #     全文本检查会误杀「主式可算、说明段残留N月/周」（如 FC0035 的"，即距52周高点距离"）——
    #     说明段不影响候选，只有候选本身残留数字+年/周/月才拒绝（防止伪换算）。
    # 2) 提取可解析算式（多候选）
    try:
        cands = extract_equation_candidates(f)
    except FormulaError as e:
        return "需人译", f"无完整可用英文算式（{e}）", None
    if not cands:
        # 文本层无候选时，仍尝试「壳名合成」兜底（其自身即完整算式）
        _syn0 = _synth_by_shell(fid)
        if not _syn0:
            return "需人译", "无完整可用英文算式", None
        cands = [_syn0]
    else:
        # 七·七 壳名合成兜底：作为**末端候选**追加（文本层候选优先），一视同仁过五关。
        _syn = _synth_by_shell(fid)
        if _syn and _syn not in cands:
            cands.append(_syn)
    # 2.5) 编译驱动多候选选择：按候选顺序（主式优先）逐个试编译+映射+退化关，
    #      取第一个全过的。修复"候选段含残渣导致整因子被误判"的核心缺陷——
    #      提取层按 token 得分排候选，但最高分候选未必编译得过；多候选遍历
    #      让"主式有残渣、子式可算"的因子降级物化可算子式（真实数值，非造假）。
    #      v2(g3)：白话判词检查从「全文级」降级到「候选级」——说明段含判词、
    #      主式可算的因子恢复可物化（判词只出现在非候选说明里，不影响主式计算；
    #      候选自身含判词的仍拒绝，防止未翻译语义被误当字段）。
    last = None
    for eq in cands:
        # 2.5) 候选级白话判词/窗口残留检查：候选本身仍残留白话或数字+年/周/月
        #     → 未翻译语义（如「N月行业动量」行业中性化、「预测一致预期」）→ 拒本候选。
        hit = next((h for h in _PROSE_HINTS if h in eq), None)
        if hit:
            last = f"候选含白话判词（{hit}）"
            continue
        if re.search(r"\d+\s*(?:年|周|月)", eq):
            last = "窗口含[年/周/月]非交易日单位，无法可靠换算，拒绝翻译"
            continue
        # 2.7) 覆盖完整性守卫（IT-279 P0）：候选必须覆盖翻译后文本里的全部未映射标识符。
        #   缺任一 → 该候选是「片段」，物化出来不是因子定义的东西 → 拒绝（防造假）。
        if _ids_pending:
            _miss = sorted(x for x in _ids_pending
                           if not re.search(r"(?<![A-Za-z0-9_])" + re.escape(x)
                                            + r"(?![A-Za-z0-9_])", eq))
            if _miss:
                last = ("算式丢弃未映射标识符 " + "/".join(_miss[:3])
                        + "（候选为片段，不覆盖全式，拒绝片段物化）")
                continue
        # 2.8) 【壳名↔算式一致性守卫】IT-279 履约修复（见 _shell_guard）。
        #   注：早期版本曾用「候选须覆盖数学骨架 ≥85%」这一全局阈值，实测**过度收紧**
        #   （因子定义里常并列多个等价写法如「book_value/market_cap,; ln(BM)」，候选合法地
        #   只取其一 → 覆盖率天然 45%）→ 误杀 608 个。已废弃，改为逐壳的算子一致性校验。
        _shell_ok, _shell_why = _shell_guard(fid, eq)
        if not _shell_ok:
            last = _shell_why
            continue
        # 3) 编译算式：token 在词表/算子库内且结构可解析
        try:
            ops, top_ref = compile_expr(eq)
        except FormulaError as e:
            last = f"算式无法编译（{e}）"
            continue
        # 4) 硬性不可算概念字段
        bad = [o for o in ops if o.kind == "field" and o.name.lower() in _HARD_CONCEPTS]
        if bad:
            last = f"含不可落位概念字段 {bad[0].name}"
            continue
        # 4.5) 物化闭环守卫（IT-271 新增，防「判全自动却物化必炸」）：
        #   历史上 reg 算子、asof/macro 字段类型都曾「判定层放行、取数/求值层漏接线」，
        #   导致因子被判全自动却在物化期抛异常或静默全 NaN。此处显式校验：
        #   ① 所有算子 kind 都在求值层已实现；② 所有字段（含派生链展开到叶子）的类型
        #   都在 build_panel/evaluate 支持集内。任一不满足 → 拒绝放行（诚实判需人译）。
        _KNOWN_KINDS = {"field", "u", "ts", "cross", "cross_ind", "corr", "reg", "b",
                        "cmp", "logic", "where"}
        bad_kind = next((o.kind for o in ops if o.kind not in _KNOWN_KINDS), None)
        if bad_kind:
            last = f"算子类型未接线: {bad_kind}"
            continue
        # 4.6) (kind, name) 级接线守卫（IT-279）：kind 在集内不等于「这个名字」在求值层实现。
        #   例：bmax/bmin 曾是 kind='b' 但求值层没有分支 → 物化期 UnboundLocalError。
        #   白名单由 _FN 反推（_WIRED_NAMES），注册表增算子自动跟随，永久消除该缺陷族。
        bad_nm = next((f"{o.kind}:{o.name}" for o in ops
                       if o.name is not None and o.kind in _WIRED_NAMES
                       and o.name not in _WIRED_NAMES[o.kind]), None)
        if bad_nm:
            last = f"算子名字未接线: {bad_nm}"
            continue
        _KNOWN_FTYPES = {"kline", "shares", "fin_q", "fin_ts", "xdxr", "daily",
                         "daily_ind", "daily_status", "asof", "macro", "derived"}
        _leaf = set()
        _stack = list(_fields_needed(ops))
        while _stack:
            _n2 = _stack.pop()
            if _n2 in _leaf:
                continue
            _leaf.add(_n2)
            _sp = FIELD.get(_n2, {})
            if _sp.get("type") == "derived":
                _stack.extend(_derived_need(_sp))
        bad_tp = next(((n, FIELD[n].get("type")) for n in _leaf
                       if FIELD.get(n, {}).get("type") not in _KNOWN_FTYPES), None)
        if bad_tp:
            last = f"字段类型未接线: {bad_tp[0]}({bad_tp[1]})"
            continue
        # 5) 字段必须全部映射到真实数据源
        try:
            need = _fields_needed(ops)
            for n in need:
                FIELD[n]  # 触发 KeyError 表示未映射
        except KeyError:
            last = f"字段未映射到数据源: {n}"
            continue
        # 5.5) 必须有字段依赖：纯常量算式（如 FC0063 → "(5)"）物化出来是噪音假列，
        #      违反「绝不作弊」铁律。检查编译计划是否依赖任一真实数据源字段。
        if not _ops_have_source(ops):
            last = "算式无明显字段依赖（退化为常量，拒绝物化）"
            continue
        # 5.6) 【同构自消守卫】IT-279 履约修复：算式形如 `X−X` / `X−(X)` / `X/X` → 数学上恒为
        #   0 或 1（无任何选股信息），但**有字段依赖**，能骗过 5.5 退化关。
        #   实证背景：`·横截面相对` 壳的定义「X 减全市场均值」曾被消化成 `X-(X)`，全量盘点
        #   命中 133 个（判定「全自动」却必然物化出常量列）。此处做文本级同构检查，确定性、可复现。
        _nz = re.sub(r"\s+", "", eq or "")
        for _pat in (r"(.+)[-−]\1", r"(.+)[-−]\(\1\)", r"(.+)/\1"):
            if _nz and re.fullmatch(_pat, _nz):
                last = "算式同构自消（X−X / X−(X) / X/X，恒为常量，拒绝物化）"
                break
        else:
            _pat = None
        if _pat is not None:
            continue
        return "全自动", "OK", eq
    return "需人译", last or "无可用候选", None


# ============================================================
# 八、物化单个因子（求值 → IC → 落库）
# ============================================================

def _ensure_wide_cols(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS 因子")


def _meta_insert(con, fid, name, category, frac, eq, ic, ir, trend, source):
    """把物化元数据（含真实 IC）回写 生命周期.因子。"""
    con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
    con.execute(
        """
        ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS "物化列" VARCHAR
        """
    )
    icv = ic  # 绝不伪造：IC 算不出来 → 真值 NULL，不兜底 0.0
    import json as _json
    con.execute(
        """
        INSERT INTO 生命周期.因子
          (因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源,
           更新时间, 创建时间, 验证状态, 本地可算, 计算说明, 物化列)
        VALUES (?, ?, ?, '已物化', ?, ?, ?, '{}', ?, now(), now(), '已物化',
                '物化可算', ?, ?)
        ON CONFLICT (因子ID) DO UPDATE SET
          名称=excluded.名称, 类别=excluded.类别, 阶段='已物化',
          IC值=excluded.IC值, IR值=excluded.IR值, IC趋势JSON=excluded.IC趋势JSON,
          验证状态='已物化', 本地可算='物化可算', 计算说明=excluded.计算说明,
          物化列=excluded.物化列, 更新时间=now()
        """,
        [fid, name, category, icv, ir,
         _json.dumps(trend, ensure_ascii=False) if trend else None,
         str(source or ""), f"物化计算式: {eq}", _COL_PREFIX + str(fid)],
    )


def materialize_one(fid, meta, scope=None, limit_days=None):
    """物化单个 FC 因子。meta: dict(名称, 公式/定义, 类别, 来源)。

    返回 (状态, 详情dict)。
    状态: ok(已物化) | need_manual(需人译) | error(计算异常)。
    """
    formula = meta.get("公式/定义") or ""
    level, reason, eq = classify_compute(fid, formula, meta.get("来源"))
    if level != "全自动":
        return "need_manual", {"fid": fid, "reason": reason}

    # 编译
    ops, top_ref = compile_expr(eq)
    date_range = None
    if scope and scope.get("start"):
        date_range = (scope.get("start"), scope.get("end"))
    stocks = scope.get("stocks") if scope else None
    panel = build_panel(ops, date_range=date_range, stocks=stocks, limit_days=limit_days)
    if len(panel.df) == 0:
        return "error", {"fid": fid, "reason": "无可用真实数据（面板为空）"}

    val = evaluate(ops, top_ref, panel)
    # 校验：不能全 NaN（无任何数值 → 判数据不可用，如实标注，不落库）
    nan_mask = np.isnan(val)
    n_val = int((~nan_mask).sum())
    coverage = float(n_val) / max(len(val), 1) if len(val) else 0.0
    if n_val == 0:
        return "error", {"fid": fid, "reason": "计算全为 NaN，无真实值，未落库", "coverage": 0.0}
    # 常量列守卫：非空值近似恒为单一常量（如 FC1525=mean(gross_margin)/std(gross_margin) 退化为 1，
    #   FC3101=operating_profit/ebit 同源相除恒为 1）→ 无任何选股信息，物化出来是噪音假列。
    #   绝不落库、不冒充有效因子（同 _ops_have_source 拦截纯常量算式的本意，但这里覆盖"有字段
    #   依赖却因算子无窗/同源退化"的隐藏常量）。
    nz = val[~nan_mask]
    if len(nz) > 0:
        _vmin, _vmax = float(np.nanmin(nz)), float(np.nanmax(nz))
        _range = _vmax - _vmin
        if not np.isfinite(_range) or _range < 1e-12 * max(1.0, abs(_vmax)):
            return "need_manual", {
                "fid": fid, "reason": "求值退化为常量列（值域≈[%.6g,%.6g]），无选股信息，不物化" % (_vmin, _vmax),
                "coverage": round(coverage, 4),
            }

    colname = _COL_PREFIX + str(fid)
    ic = compute_factor_ic(val, panel, colname)
    icv = ic.get("mean")
    reason_ic = ""
    if icv is None:
        reason_ic = "IC不可算（缺收盘价/样本不足）"
    elif abs(icv) > 0.5:
        # 不采信异常高的 IC——很可能是 PIT/未来函数 泄漏，拒绝静默；但仍落库并如实标注
        reason_ic = f"IC={icv:.3f} 偏大，需人工复核是否 PIT/未来函数泄漏"

    # 落库
    out = pd.DataFrame({
        "股票代码": pd.Series(panel.code).astype(str),
        "交易日期": pd.to_datetime(pd.Series(panel.date)).dt.date,
        "__v": val,
    })
    out = out[(~nan_mask)]
    with _lock:
        con = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            _ensure_wide_cols(con)
            con.execute(f'ALTER TABLE {_TABLE} ADD COLUMN IF NOT EXISTS "{colname}" DOUBLE')
            con.register("_mat_out", out)
            con.execute(
                f"""
                UPDATE {_TABLE} AS w
                SET "{colname}" = t.__v
                FROM _mat_out AS t
                WHERE w."股票代码"=t."股票代码" AND w."交易日期"=t."交易日期"
                """
            )
            con.execute(
                f"""
                INSERT INTO {_TABLE} ("股票代码", "交易日期", "{colname}")
                SELECT t."股票代码", t."交易日期", t.__v FROM _mat_out AS t
                WHERE NOT EXISTS (SELECT 1 FROM {_TABLE} w
                                  WHERE w."股票代码"=t."股票代码" AND w."交易日期"=t."交易日期")
                """
            )
            con.unregister("_mat_out")
            # 更新上一次已物化的旧列值（force 场景下覆盖旧 fc 列）
            _meta_insert(con, fid, meta.get("名称") or fid,
                         meta.get("类别") or "FC算子", 1.0, eq, icv,
                         ic.get("ir"), ic.get("trend"), meta.get("来源"))
        finally:
            con.close()

    return "ok", {
        "fid": fid, "col": colname, "eq": eq, "coverage": round(coverage, 4),
        "n_values": int(n_val), "ic": icv, "ir": ic.get("ir"),
        "trend": ic.get("trend"), "ic_warn": reason_ic,
    }


# ============================================================
# 九、任务编排：批量物化（进度 + checkpoint）
# ============================================================

_IDLE = "idle"; _RUNNING = "running"; _DONE = "done"; _ERROR = "error"
_TASKS = {}
_task_lock = threading.Lock()


def _new_task(kind):
    tid = datetime.now().strftime("%Y%m%d%H%M%S%f")
    t = {
        "id": tid, "kind": kind, "status": _IDLE, "stage": "", "progress": 0.0,
        "total": 0, "done": 0, "ok": 0, "manual": 0, "error": 0, "detail": [],
        "message": "待启动", "started_at": None, "finished_at": None,
    }
    with _task_lock:
        _TASKS[tid] = t
    return t


def _get_task(tid):
    with _task_lock:
        return _TASKS.get(tid)


def _update_task(tid, **kw):
    with _task_lock:
        t = _TASKS.get(tid)
        if t:
            t.update(kw)


def start_materialization(filters=None, scope=None, limit_days=None, force=False,
                          task_kind="materialize"):
    """后台启动批量物化：返回 (task_id)。"""
    t = _new_task(task_kind)
    th = threading.Thread(
        target=_run_materialize,
        args=(t["id"], filters, scope, limit_days, force),
        daemon=True,
    )
    th.start()
    return t["id"]


def materialize_all_sync(filters=None, scope=None, limit_days=None, force=False,
                         max_stocks_verify=30):
    """同步版（供测试/小样本验证）。filters: dict 可含 factor_limit/max_factors/ids。"""
    import duckdb as _dd
    from . import db as _db
    with _db.dbc_write_lock:  # IT-247-E 统一结果库 read_only=False 配置 + 写锁串行
        con = _dd.connect(config.BT_DB_PATH, read_only=False)
        try:
            rows = con.execute(
                """
                SELECT 因子ID, 名称, "公式/定义", 类别, 来源
                FROM 生命周期.因子
                WHERE "因子ID" LIKE 'FC%'
                ORDER BY "因子ID"
                """).fetchall()
        finally:
            con.close()
    ids = [r[0] for r in rows]
    if filters and filters.get("ids"):
        ids = [i for i in ids if i in set(filters["ids"])]
    if filters and filters.get("max_factors"):
        ids = ids[: filters["max_factors"]]

    results = {"ok": [], "manual": 0, "errors": [], "skipped": 0}
    for i, fid in enumerate(ids):
        meta = {"名称": next(r[1] for r in rows if r[0] == fid),
                "公式/定义": next(r[2] for r in rows if r[0] == fid),
                "类别": next(r[3] for r in rows if r[0] == fid),
                "来源": next(r[4] for r in rows if r[0] == fid)}
        try:
            status, detail = materialize_one(fid, meta, scope=scope, limit_days=limit_days)
        except Exception as e:  # noqa: BLE001 —— 单个因子异常不中断整批
            status, detail = "error", {"fid": fid, "reason": f"异常: {e}"}
        if status == "ok":
            results["ok"].append(detail)
        elif status == "need_manual":
            results["manual"] += 1
        else:
            results["errors"].append(detail)
    results["total_candidate"] = len(ids)
    return results


def _run_materialize(tid, filters, scope, limit_days, force):
    _update_task(tid, status=_RUNNING, started_at=datetime.now().isoformat(),
                 message="启动",
                 total=0, done=0, ok=0, manual=0, error=0)
    import duckdb as _dd
    from . import db as _db
    try:
        with _db.dbc_write_lock:  # IT-247-E 统一结果库 read_only=False 配置 + 写锁串行
            con = _dd.connect(config.BT_DB_PATH, read_only=False)
            try:
                rows = con.execute(
                    """
                    SELECT 因子ID, 名称, "公式/定义", 类别, 来源
                    FROM 生命周期.因子
                    WHERE "因子ID" LIKE 'FC%'
                    ORDER BY "因子ID"
                    """).fetchall()
            finally:
                con.close()
        ids = [r[0] for r in rows]
        if filters:
            if filters.get("ids"):
                canvas = set(filters["ids"])
                ids = [i for i in ids if i in canvas]
            if filters.get("max_factors"):
                ids = ids[: filters["max_factors"]]
        _update_task(tid, total=len(ids), message=f"共 {len(ids)} 个候选 FC 因子")
        for i, fid in enumerate(ids):
            meta = {"名称": next(r[1] for r in rows if r[0] == fid),
                    "公式/定义": next(r[2] for r in rows if r[0] == fid),
                    "类别": next(r[3] for r in rows if r[0] == fid),
                    "来源": next(r[4] for r in rows if r[0] == fid)}
            try:
                status, detail = materialize_one(fid, meta, scope=scope,
                                                 limit_days=limit_days)
                if status == "ok":
                    _update_task(tid, ok=(_get_task(tid)["ok"] + 1))
                elif status == "need_manual":
                    _update_task(tid, manual=(_get_task(tid)["manual"] + 1))
                else:
                    _update_task(tid, error=(_get_task(tid)["error"] + 1))
                    detail["status"] = "error"
            except Exception as e:
                _update_task(tid, error=(_get_task(tid)["error"] + 1))
                detail = {"fid": fid, "reason": f"异常: {e}", "status": "error"}
            _update_task(tid, done=i + 1,
                         progress=round((i + 1) / max(len(ids), 1), 4),
                         stage=f"{i + 1}/{len(ids)}",
                         message=f"处理 {fid}...")
        _update_task(tid, status=_DONE, stage="completed",
                     progress=1.0, finished_at=datetime.now().isoformat(),
                     message="物化完成")
    except Exception as e:
        _update_task(tid, status=_ERROR, message=str(e),
                     finished_at=datetime.now().isoformat(),
                     stage=f"异常: {e}")


# ============================================================
# 十、只读查询 ================================================

def list_materialized():
    """列出已物化到宽表的 fc_* 列。"""
    from ..db import dbc_write_lock  # 修正 IT-247-E 引入的导入路径笔误：db 模块在 app/db.py
    with dbc_write_lock:  # IT-247-E 统一结果库 read_only=False 配置 + 写锁串行
        con = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            cols = [r[0] for r in con.execute(f"DESCRIBE {_TABLE}").fetchall()]
            return [c for c in cols if c.startswith(_COL_PREFIX)]
        finally:
            con.close()


def get_status(tid):
    return _get_task(tid)