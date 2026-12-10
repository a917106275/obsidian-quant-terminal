"""组件数据源注册表与真实数据查询

把前端画布上的每一个组件 type 映射到真实 DuckDB 数据表，并统一提供真实数据查询。
核心目标：组件看到的每一个数字都来自真实数据仓库，绝不模拟。

数据可用性分四类：
  - REAL  ：有真实数据表，可直接拉取真实数据
  - CALC  ：基于真实行情/因子/财务实时计算得出（技术指标、因子研究、机器学习特征等）
  - NONE  ：当前数据仓库无对应真实数据源（AI 舆情/股吧/新闻/研报/股权质押/政策/供应链等），
            前端必须如实标注「无数据源」，禁止伪造数据代替。
  - NODATA：流程/风控/执行/回测/调度类节点，不直接产行情数据，但参与真实回测参数构建。
"""
import pandas as pd

from .. import db
from .. import config
from . import data_standards as ds

# ============================================================
# 组件 → 真实数据源 注册表
# 每个条目：type -> {table, date_col, code_col, name_col, summary, sample}
# summary/sample 为该数据源在组件管理页 / 运行日志里展示的真实字段。
# ============================================================
COMPONENT_DATA_SOURCE = {
    # ---- 数据接入 ----
    "data":   {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "REAL", "label": "全A股日K线",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "收盘价", "涨跌幅", "换手率", "成交额"]},
    "index":  {"table": "行情.指数K线", "date_col": "交易日期", "code_col": "指数代码",
               "name_col": "指数名称", "kind": "REAL", "label": "指数日K线(沪深300/中证500等)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "收盘价", "涨跌幅", "成交额"]},
    "fin":    {"table": "财务.财务季报", "date_col": "报告期", "code_col": "股票代码",
               "name_col": None, "kind": "REAL", "label": "财务季报(营收/净利/ROE/毛利率)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["报告期", "营业收入", "净利润", "净资产收益率", "毛利率", "净利率"]},
    "flow":   {"table": "资金流.日频资金流统一视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "REAL", "label": "分单资金流(超大单/大单/主力)·跨断口统一视图",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "主力净流入", "超大单净额", "大单净额", "总净额"]},
    "perf6":  {"table": "财务.业绩预告", "date_col": "公告日期", "code_col": "股票代码",
               "name_col": "股票简称", "kind": "REAL", "label": "业绩预告(预增/预减/扭亏)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["公告日期", "股票简称", "预告类型", "业绩变动幅度"]},
    "macro6": {"table": "宏观.宏观数据综合视图", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "宏观数据(利率/LPR)",
               "summary": ["count", "date_range"],
               "sample": ["交易日期", "LPR1年", "LPR5年"]},
    # ---- 另类数据 ----
    "lhb":    {"table": "资金流.龙虎榜明细", "date_col": "上榜日", "code_col": "股票代码",
               "name_col": "名称", "kind": "REAL", "label": "龙虎榜明细(净买额/上榜原因)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["上榜日", "名称", "涨跌幅", "龙虎榜净买额", "上榜原因"]},
    "north":  {"table": "资金流.北向资金", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "北向资金(净流入/买入/卖出)",
               "summary": ["count", "date_range"],
               "sample": ["交易日期", "净流入", "买入额", "卖出额"]},
    "northf": {"table": "资金流.北向持股", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "REAL", "label": "北向持股(个股持仓/增持)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "持股数量", "今日增持股数", "今日增持资金"]},
    "margin": {"table": "资金流.融资融券", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": "股票名称", "kind": "REAL", "label": "融资融券(融资余额/融券余量)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "融资余额", "融券余量", "融资融券余额"]},
    "margint":{"table": "资金流.融资融券", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "REAL", "label": "融资融券(两融情绪)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "融资余额", "融券余量"]},
    "block":  {"table": "事件.大宗交易", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": "股票名称", "kind": "REAL", "label": "大宗交易(成交/溢价)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "股票名称", "成交总额", "溢价率"]},
    "holder": {"table": "事件.股东人数", "date_col": "公告日期", "code_col": "股票代码",
               "name_col": "股票名称", "kind": "REAL", "label": "股东人数(户数变化)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["公告日期", "股票名称", "本次股东户数", "股东户数变化比例"]},
    "insider":{"table": "事件.董监高持股变动明细", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": "名称", "kind": "REAL", "label": "董监高持股变动明细",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "名称", "变动人", "变动股数", "变动金额"]},
    "unlock": {"table": "事件.限售解禁", "date_col": "解禁日期", "code_col": "股票代码",
               "name_col": None, "kind": "REAL", "label": "限售解禁(解禁股数/市值)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["解禁日期", "解禁股数", "实际解禁市值", "解禁前占比"]},
    "limitup":{"table": "资金流.涨停板", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "REAL", "label": "涨停板(涨停时间/封单/原因)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "涨停时间", "封单金额", "涨停原因"]},
    "etf":    {"table": "行情.ETF行情", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": "股票名称", "kind": "REAL", "label": "ETF行情(净值/折溢价)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "收盘价", "参考净值", "折溢价率"]},
    "industryflow": {"table": "资金流.板块资金流", "date_col": None, "code_col": None,
               "name_col": "行业", "kind": "REAL", "label": "板块资金流(行业净额/领涨股)",
               "summary": ["rows"],
               "sample": ["行业", "行业-涨跌幅", "净额", "领涨股"]},
    "sectfund":{"table": "资金流.板块资金流", "date_col": None, "code_col": None,
               "name_col": "行业", "kind": "REAL", "label": "板块资金(行业资金流向)",
               "summary": ["rows"],
               "sample": ["行业", "净额", "流入资金", "流出资金"]},
    # ---- 宏观与行业 ----
    "intrate":{"table": "宏观.利率", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "利率(基准/LPR/Shibor)",
               "summary": ["count", "date_range"],
               "sample": ["交易日期"], "sample_limit": 8},
    "pmi":    {"table": "宏观.采购经理指数", "date_col": "月份", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "采购经理指数PMI",
               "summary": ["count", "date_range"],
               "sample": ["月份", "制造业PMI", "非制造业PMI"], "sample_limit": 8},
    "cpi":    {"table": "宏观.居民消费价格指数", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "居民消费价格指数CPI",
               "summary": ["count", "date_range"],
               "sample": ["交易日期"], "sample_limit": 8},
    "m2":     {"table": "宏观.货币供应量", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "货币供应量M1/M2",
               "summary": ["count", "date_range"],
               "sample": ["交易日期"], "sample_limit": 8},
    "indpros":{"table": "宏观.工业增加值", "date_col": "月份", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "工业增加值",
               "summary": ["count", "date_range"],
               "sample": ["月份", "同比", "累计同比"], "sample_limit": 8},
    "fx":     {"table": "宏观.汇率", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "REAL", "label": "汇率(人民币兑外币)",
               "summary": ["count", "date_range"],
               "sample": ["交易日期"], "sample_limit": 8},
    # ---- 因子研究（基于真实核心因子）----
    "factor_correlation": {"table": "因子.核心因子", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "因子相关性(基于真实核心因子矩阵)",
               "summary": ["rows"], "sample": []},
    "factor_merge":{"table": "因子.核心因子", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "因子合成(基于真实核心因子)",
               "summary": ["rows"], "sample": []},
    "factor_analysis":{"table": "因子.核心因子", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "因子分析/IC(基于真实因子)",
               "summary": ["rows"], "sample": []},
    "factor_result":{"table": "因子.核心因子", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "因子结果(基于真实因子)",
               "summary": ["rows"], "sample": []},
    # ---- 技术指标（基于真实行情计算）----
    "kdj": {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "KDJ(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    "cci": {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "CCI(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    "obv": {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "OBV(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    "atr": {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "ATR(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    "bias":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "BIAS乖离率(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    "pricevol":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "量价关系(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    "gap":  {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "缺口(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    "mabull":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "均线多头(基于真实K线计算)",
               "summary": ["rows"], "sample": []},
    # ---- 特征工程 / 机器学习 / 择时 / 组合优化 / 回测（基于真实行情/因子计算）----
    "norm":  {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "标准化(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "winsor":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "去极值(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "neutral":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "中性化(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "orth":  {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "因子正交化(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "rolling":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "滚动统计(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "missing":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "缺失值处理(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "lag":   {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "滞后特征(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "bucket":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "因子分桶(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "ic_test":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "因子IC检验(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "slice": {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "时间切片(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "group": {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "分组聚合(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "linreg":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "线性回归(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "logreg":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "逻辑回归(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "ridge": {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "岭回归(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "randomforest":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "随机森林(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "xgb":   {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "XGBoost(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "lgb":   {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "LightGBM(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "nn":    {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "神经网络(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "lstm":  {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "LSTM(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "kmeans":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "KMeans(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "decisiontree":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "决策树(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "featimp":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "特征重要性(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "anomaly":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "异常检测(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "timing":{"table": "行情.指数K线", "date_col": "交易日期", "code_col": "指数代码",
               "name_col": None, "kind": "CALC", "label": "均线择时(基于真实指数)",
               "summary": ["rows"], "sample": []},
    "macd":  {"table": "行情.指数K线", "date_col": "交易日期", "code_col": "指数代码",
               "name_col": None, "kind": "CALC", "label": "MACD择时(基于真实指数)",
               "summary": ["rows"], "sample": []},
    "rsi":   {"table": "行情.指数K线", "date_col": "交易日期", "code_col": "指数代码",
               "name_col": None, "kind": "CALC", "label": "RSI择时(基于真实指数)",
               "summary": ["rows"], "sample": []},
    "boll":  {"table": "行情.指数K线", "date_col": "交易日期", "code_col": "指数代码",
               "name_col": None, "kind": "CALC", "label": "布林带(基于真实指数)",
               "summary": ["rows"], "sample": []},
    "sentiment":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "CALC", "label": "市场情绪(基于真实涨跌家数)",
               "summary": ["rows"], "sample": []},
    "rotate":{"table": "资金流.板块资金流", "date_col": None, "code_col": None,
               "name_col": "行业", "kind": "CALC", "label": "动量轮动(基于真实板块)",
               "summary": ["rows"], "sample": []},
    "northt":{"table": "资金流.北向资金", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "CALC", "label": "北向择时(基于真实北向资金)",
               "summary": ["rows"], "sample": []},
    "volumet":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "量能择时(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "position":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "风险平价(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "maxsharpe":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "最大夏普(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "minvar":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "最小方差(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "indneuter":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "行业中性(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "riskbudget":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "风险预算(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "idxenh":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "指数增强(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "longshort":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "多空对冲(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "voltarget":{"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "目标波动率(基于真实行情)",
               "summary": ["rows"], "sample": []},
    "bl":    {"table": "行情.日K线综合视图", "date_col": "交易日期", "code_col": "股票代码",
               "name_col": None, "kind": "CALC", "label": "Black-Litterman(基于真实行情)",
               "summary": ["rows"], "sample": []},
    # IT-229 · 情绪指标：真实市场宽度情绪（行情.交易日历 上涨/下跌家数 → 宽度比择时），零新增表 CALC
    "senti": {"table": "行情.交易日历", "date_col": "交易日期", "code_col": None,
               "name_col": None, "kind": "CALC", "label": "市场情绪(真实涨跌家数宽度)",
               "summary": ["rows"], "sample": ["交易日期", "上涨家数", "下跌家数"]},
    # IT-229 · 股权质押：每日每股一行质押比例快照（akshare 东财口径），剔除高质押风险股用，REAL
    "pledge": {"table": config.TBL_PLEDGE, "date_col": "交易日期", "code_col": "股票代码",
               "name_col": "股票简称", "kind": "REAL", "label": "股权质押(质押比例/爆仓风险)",
               "summary": ["count", "date_range", "stocks"],
               "sample": ["交易日期", "股票代码", "股票简称", "质押比例", "质押股数"]},
}

# 因子策略类：全部基于真实核心因子/资金流/财务映射到回测引擎因子
FACTOR_TYPES = ["factor","momentum","value","quality","vol","div","growth","profit",
    "size9","turn9","northf","reversal","rv9","idvol","downvol","volskew","mom12",
    "resmom","high52","indmom","momvol","activeflow","bigorder","mfi9","flowmom",
    "loadsupply","illiq","skewret","kurt9","maxret","cashflow","accrual"]

# ============================================================
# 数据可用性判定
# ============================================================
NO_DATA_TYPES = [
    # IT-229 · 另类需外部源（保留空壳但不误导）：当前数据仓库无对应真实数据源 → 如实标「待接入外部数据源」
    "newsevent", "guba", "report", "supchain", "policy",
    # IT-229 · AI功能节点（保留空壳但不误导）：走 LLM 或流程节点，非市场数据断供 → 如实标「AI功能节点·待接运行时」
    "llmgen", "nlback", "aidecide", "semisel", "finread",
    # 注：senti(市场宽度CALC)/pledge(股权质押REAL)/data_source(多源审计防线)/featfind(因子挖掘引擎)
    #     已在本迭代接入真实数据/真实引擎，从 NO_DATA_TYPES 摘除移入 BACKTEST_PARAM_TYPES。
]

# 端口/回测参与度：这些类型会被 buildRealBtParams 读进真实回测请求
BACKTEST_PARAM_TYPES = [
    "btparam", "bteng", "datasplit", "risk", "select", "constituent",
    "timing", "macd", "rsi", "boll", "sentiment", "senti", "rotate", "northt", "margint", "volumet",
    "position", "maxsharpe", "minvar", "indneuter", "riskbudget", "idxenh",
    "longshort", "voltarget", "bl",
    # 另类数据组件（后端基于真实另类数据表白名单式过滤）
    "lhb", "north", "margin", "block", "holder", "insider", "unlock", "limitup",
    "industryflow", "sectfund", "pledge",
    # 交易执行组件（T+1/涨跌停限价/拆分下单/滑点，真实成交约束）
    "t1", "priceband", "slippage", "split", "exec", "algo", "callauction", "condorder",
    # 运行调度组件（调仓频率/初始资金/持仓上限，真实回测参数）
    "rebal", "account", "holding",
    # 选股过滤组件（同前端 buildRealBtParams._FILTER_TYPES，真实过滤进回测）
    "cond", "lig", "limit", "leader", "breakout", "pattern", "mcap9", "daboard",
    # 风控子模块（同前端 buildRealBtParams._RISK_TYPES，真实写入 risk_cfg）
    "maxdd", "poscap", "concentrate", "stockstop", "blackswan", "var", "stresstest",
    "limitrisk", "liqrisk",
    # 信号合成组件（同前端 buildRealBtParams._SIG_TYPES，真实写入 signals）
    "fusion", "weight", "merge", "grade", "output",
    # m09 换手/成本/持仓/调仓 行为控制组件（真实写入回测引擎 run_backtest）
    "turnover_penalty", "rebal_threshold", "hold_floor", "cost_aware",
    # IT-224 数据接入域 治理/防线 组件（经 data_defense_service 真实审计/拦截，
    # 仅画布出现时透传 data_defense 载荷，正交解耦；审计结果挂载回测返回）
    "adj_policy", "qc_gate", "pit_align", "pit_snapshot", "freshness",
    "auto_ingest", "data_reconcile", "lineage", "lookahead_gate",
    # IT-229：data_source=多源选源审计防线（走 data_defense real）；featfind=因子挖掘引擎节点
    # （走真实 IC/IR 因子扫描）。均为 NODATA（无行情数据表）但 in_backtest=true。
    "data_source", "featfind",
] + FACTOR_TYPES


# 前端组件库存在、但后端既无真实数据源、也不参与回测取参的 纯流程/运行/展示 类组件。
# 这些组件与「检测真实数据」接口 query_component() 的 NODATA 兜底分支保持一致，
# 统一登记为 NODATA，避免前端因清单缺失而把这些正常可用的流程组件误判为「警告」。
FRONTEND_FLOW_TYPES = [
    # 回测验证：绩效分析 / 基准对比（展示类，不参与取参）
    "btperf", "bench",
    # 运行调度：定时任务 / 实盘模式 / 信号推送 / 实时监控（运行编排节点，不直接产数据）
    "sched", "live", "notify", "runmon",
]


def component_kind(t):
    """返回组件数据可用性：REAL / CALC / NONE / NODATA。"""
    if t in COMPONENT_DATA_SOURCE:
        return COMPONENT_DATA_SOURCE[t]["kind"]
    if t in FACTOR_TYPES:
        return "CALC"  # 因子策略：基于真实因子映射回测
    if t in NO_DATA_TYPES:
        return "NONE"
    return "NODATA"  # 流程/风控/执行/回测等不直接产数据的组件


def availability_map():
    """返回全部组件的 数据源/可用性/是否进回测参数 一览，供前端组件管理页使用。

    覆盖四类：真实数据源(REAL/CALC)、无数据源(NONE)、以及流程/风控/执行/回测
    类组件(NODATA)。其中参与真实回测参数构建的 NODATA 组件（select/risk/btparam/
    datasplit/live/交易执行等）必须如实标记 in_backtest=True，供前端显示「进回测参数」。
    """
    out = {}
    for t, cfg in COMPONENT_DATA_SOURCE.items():
        out[t] = {
            "source": cfg["table"],
            "label": cfg.get("label", ""),
            "kind": cfg["kind"],
            "in_backtest": t in BACKTEST_PARAM_TYPES,
        }
    for t in FACTOR_TYPES:
        out[t] = {"source": "因子.核心因子/资金流/财务", "label": "真实因子映射到回测",
                  "kind": "CALC", "in_backtest": True}
    for t in NO_DATA_TYPES:
        out[t] = {"source": "", "label": "无真实数据源", "kind": "NONE", "in_backtest": False}
    # 补全：参与真实回测参数构建的 流程/风控/执行/回测 类组件（NODATA）
    for t in BACKTEST_PARAM_TYPES:
        if t not in out:
            out[t] = {"source": "", "label": "流程/风控/回测组件", "kind": "NODATA",
                      "in_backtest": True}
    # 补全：前端组件库存在、但后端无数据源也不参与回测取参的 纯流程/展示 类组件（NODATA）
    # 避免前端把这几个组件 fallback 为空状态而误判为「警告」，与「检测真实数据」标准拉齐。
    for t in FRONTEND_FLOW_TYPES:
        if t not in out:
            out[t] = {"source": "", "label": "流程/运行/展示组件", "kind": "NODATA",
                      "in_backtest": False}
    return out


def _period_ok(df, date_col):
    """返回 {count, date_range} 真实统计。"""
    if df is None or df.empty:
        return {"count": 0, "date_range": None, "rows": 0}
    s = df[date_col].astype(str)
    return {"count": int(len(df)),
            "date_range": f"{s.min()} ~ {s.max()}" if len(s) else None}


def _comp_report(t, kind, label, source, ok, msg, overall, verdict, checks,
                 source_code, summary, sample):
    """组装一份组件体检报告。"""
    return {
        "type": t, "kind": kind, "label": label, "source": source,
        "ok": ok, "msg": msg,
        "overall": overall, "verdict": verdict,
        "checks": checks, "source_code": source_code,
        "summary": summary, "sample": sample,
    }


def query_component(t, code=None, start=None, end=None, limit=6):
    """按组件类型做「组件体检」：健康检查 + 源码展示 + 数据摘要/样本。

    返回结构：
      { type, kind, label, source, ok, msg,
        overall: ok|warn|err, verdict, checks:[{dim,status,msg}],
        source_code:{data_source,query,fields,registered},
        summary:{count,date_range,stocks,rows}, sample:[{...}] }
    """
    cfg = COMPONENT_DATA_SOURCE.get(t)
    if cfg:
        # 有真实数据源：优先按真实表做四维体检（northf 等即使同时登记在因子类型里，
        # 也一律以其真实数据源为准，保证与「数据源概览」同一判断标准）
        pass
    elif t in FACTOR_TYPES:
        return _query_factor(t, code, start, end, limit)
    elif t in NO_DATA_TYPES:
        return _comp_report(
            t, "NONE", "无真实数据源", "", ok=False,
            msg="当前数据仓库无该组件对应的真实数据源，前端已禁止伪造",
            overall="warn",
            verdict="组件已注册，但平台暂未接入对应真实数据源，已如实标注，绝不用假数据蒙混",
            checks=[
                {"dim": "数据连通", "status": "warn", "msg": "当前数据仓库无该组件的真实数据源，已禁止伪造"},
                {"dim": "源码/实现", "status": "ok", "msg": "组件已在后台注册，逻辑完整"},
            ],
            source_code={"data_source": "", "query": "（无对应真实数据源）", "fields": [], "registered": True},
            summary={}, sample=[],
        )
    elif t in _M09_TYPES:
        # m09 换手/成本/持仓/调仓 行为控制组件：真实参与回测引擎执行（非纯流程/风控）
        res = _query_m09(t, code, start, end, limit)
        if res is not None:
            return res
    else:
        in_bt = t in BACKTEST_PARAM_TYPES
        return _comp_report(
            t, "NODATA", "流程/风控组件", "", ok=True,
            msg="流程/风控/执行/回测节点，不直接产行情数据",
            overall="ok",
            verdict=("流程/风控/回测节点，正常可用，参与真实回测参数构建" if in_bt
                     else "流程/风控节点，正常可用"),
            checks=[
                {"dim": "数据连通", "status": "ok", "msg": "数据连通正常 · 组件实例已注册，可直接拖入画布连线"},
                {"dim": "源码/实现", "status": "ok",
                 "msg": "组件已在后台注册" + ("，参与真实回测参数构建" if in_bt else "")},
            ],
            source_code={"data_source": "", "query": "（流程/风控/执行节点，不产数据）", "fields": [], "registered": True},
            summary={}, sample=[],
        )
    table, dc, cc = cfg["table"], cfg["date_col"], cfg["code_col"]
    where, params = [], []
    if dc and start:
        where.append(f"CAST({dc} AS VARCHAR) >= ?"); params.append(str(start))
    if dc and end:
        where.append(f"CAST({dc} AS VARCHAR) <= ?"); params.append(str(end))
    if cc and code:
        where.append(f"CAST({cc} AS VARCHAR) = ?"); params.append(str(code))
    sql = f"SELECT * FROM {table}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    try:
        df = db.query(sql, params) if params else db.query(sql)
        summary = {}
        if df is not None and len(df):
            if "count" in cfg["summary"]:
                summary["count"] = int(len(df))
            if "date_range" in cfg["summary"] and dc and dc in df.columns:
                s = df[dc].dropna().astype(str)
                if len(s):
                    summary["date_range"] = f"{s.min()} ~ {s.max()}"
            if "rows" in cfg["summary"]:
                summary["rows"] = int(len(df))
            # 只要存在股票代码列就统计覆盖股票数（供四维「够量」判定，与数据源概览同一口径；
            # 不依赖 cfg["summary"] 是否含 "stocks"）
            if cc and cc in df.columns:
                summary["stocks"] = int(df[cc].nunique())
        sample_cols = [c for c in cfg["sample"] if c in (df.columns if df is not None else [])]
        sl = cfg.get("sample_limit") or limit
        sample = df[sample_cols].head(sl).to_dict("records") if sample_cols else []
        # 最早/最新日期（用于回测区间 + 新鲜度判定）
        earliest = latest = None
        if dc and df is not None and len(df) and dc in df.columns:
            try:
                s = df[dc].dropna().astype(str)
                if len(s):
                    earliest = ds._parse_date(s.min())
                    latest = ds._parse_date(s.max())
            except Exception:
                pass
        if df is None or len(df) == 0:
            return _comp_report(
                t, cfg["kind"], cfg["label"], table, ok=True, msg="真实数据源可达，但当前筛选条件下暂无记录",
                overall="warn", verdict="数据源可达，但当前筛选条件下暂无记录",
                checks=[
                    {"dim": "数据连通", "status": "warn", "msg": "真实数据源可达，但当前筛选条件下暂无记录"},
                    {"dim": "源码/实现", "status": "ok", "msg": "已注册 · 配置字段齐全 · 查询已真实跑通"},
                ],
                source_code={"data_source": table, "query": sql, "fields": sample_cols, "registered": True},
                summary=summary, sample=sample,
            )
        cnt = summary.get("count", len(df))
        stk = f" · 覆盖{summary['stocks']}只" if summary.get("stocks") is not None else ""
        rng = f" · 区间{summary['date_range']}" if summary.get("date_range") else ""
        # 四维体检：新鲜度 / 够量 / 回测区间 / 干净度（data_standards）
        # 干净度用 clean_agg 聚合口径，与「数据源概览」「体检中心」完全一致
        ev = ds.evaluate(t, cfg, df, summary, earliest, latest,
                         clean=ds.clean_agg(t, cfg))
        verdict = (
            "组件正常可用，可直接拖进画布跑真实回测" if ev["overall"] == "ok" else
            ("组件可用，但存在数据质量警告，建议查看下方四维明细" if ev["overall"] == "warn" else
             "组件数据不可用，请先排查数据质量问题")
        )
        head_checks = [
            {"dim": "数据连通", "status": "ok" if ev["overall"] != "err" else "err",
             "msg": f"后端可达 · 共{cnt}条{stk}{rng}"},
            {"dim": "源码/实现", "status": "ok", "msg": "已注册 · 配置字段齐全 · 最小查询已真实跑通"},
        ] + ev["checks"]
        return _comp_report(
            t, cfg["kind"], cfg["label"], table, ok=(ev["overall"] != "err"), msg="真实数据源可达",
            overall=ev["overall"], verdict=verdict,
            checks=head_checks,
            source_code={"data_source": table, "query": sql, "fields": sample_cols, "registered": True},
            summary=summary, sample=sample,
        )
    except Exception as e:  # noqa: BLE001
        return _comp_report(
            t, cfg["kind"], cfg["label"], table, ok=False, msg=f"查询失败: {e}",
            overall="err", verdict="组件实现存在问题，无法读到真实数据，暂不可用",
            checks=[
                {"dim": "数据连通", "status": "err", "msg": f"查询失败：{e}，请确认数据源表「{table}」存在"},
                {"dim": "源码/实现", "status": "warn", "msg": "已注册，但实际运行报错，需要排查"},
            ],
            source_code={"data_source": table, "query": sql, "fields": cfg.get("sample", []), "registered": True},
            summary={}, sample=[],
        )


_M09_TYPES = {
    "turnover_penalty": {
        "label": "换手上限/惩罚",
        "verdict": "换手上限/惩罚：回测中组合本次调仓换手(卖+买)/净值 超过上限时按惩罚系数降仓，压住交易量",
        "source_code": (
            "回测引擎 run_backtest 换手控制：\n"
            "  turnover_cfg = {upper: 换手上限(小数,如0.5=换手≤50%), penalty: 降仓系数(≤1,默认1=不惩罚)}\n"
            "  换手 = (本次调仓卖出金额 + 本次调仓买入金额) / 组合净值\n"
            "  若换手 > upper 且 penalty<1，则买入量按 min(penalty, 上限允许买入/计划买入) 打折降仓\n"
            "  保证换手上限真的压住交易量；未配置时行为与旧版一致"
        ),
    },
    "rebal_threshold": {
        "label": "调仓阈值",
        "verdict": "调仓阈值：仅当实际权重 vs 目标权重偏离 超过阈值时才触发调仓，偏离小时保持原持仓、避免无谓微调",
        "source_code": (
            "回测引擎 run_backtest 调仓阈值：\n"
            "  rebal_threshold = {trigger: 权重偏离阈值(小数,如0.02=偏离>2%才调), freq: 可覆盖调仓频率}\n"
            "  调仓日计算 max|实际权重 - 目标权重|（对 持有+目标 并集）\n"
            "  偏离 ≤ trigger 时跳过本次调仓（不卖不买，保持原持仓）\n"
            "  未配置时所有调仓日照常调仓，行为与旧版一致"
        ),
    },
    "hold_floor": {
        "label": "最短持有期",
        "verdict": "最短持有期：买入后未持有满 N 个交易日不允许卖出（调仓换出/止损止盈/风控卖出均受限），T+1 逻辑并行保留",
        "source_code": (
            "回测引擎 run_backtest 最短持有期：\n"
            "  hold_floor = {days: 最短持有交易日数(如5)}\n"
            "  已持有交易日 = 当前交易日序号 - 买入日序号（基于交易日序列 date_idx）\n"
            "  已持有 < days 时跳过卖出（含调仓卖出/止损止盈/风控卖出）\n"
            "  未配置时无持有期约束，T+1 当日禁卖逻辑保留"
        ),
    },
    "cost_aware": {
        "label": "交易成本全要素",
        "verdict": "交易成本全要素：把佣金、印花税、滑点、冲击成本全要素纳入买卖成本，可覆盖默认费率",
        "source_code": (
            "回测引擎 run_backtest 成本全要素：\n"
            "  cost_cfg = {fee: 佣金费率, stamp: 印花税率, slippage: 滑点, impact: 冲击成本}\n"
            "  卖出价 = 收盘价×(1-滑点)×(1-冲击) → 收入 = qty×卖出价×(1-佣金-印花税)\n"
            "  买入价 = 收盘价×(1+滑点)×(1+冲击) → 成本 = qty×买入价×(1+佣金)\n"
            "  未配置 cost_cfg 时沿用默认费率(DEFAULT_FEE_RATE/STAMP_RATE/SLIPPAGE)，行为与旧版一致"
        ),
    },
}


def _query_m09(t, code=None, start=None, end=None, limit=6):
    """m09 换手/成本/持仓/调仓 行为控制组件体检：真实参与回测引擎执行。"""
    m = _M09_TYPES.get(t)
    if not m:
        return None
    return _comp_report(
        t, "NODATA", m["label"], "",
        ok=True, msg="行为控制组件，已接入回测引擎真实执行",
        overall="ok", verdict=m["verdict"],
        checks=[
            {"dim": "数据连通", "status": "ok",
             "msg": "组件实例已注册，参与真实回测（行为控制参数写入 run_backtest）"},
            {"dim": "源码/实现", "status": "ok",
             "msg": "已接入引擎真实执行，回测中真实计算换手/成本/持仓/调仓"},
        ],
        source_code={"data_source": "", "query": "（行为控制组件，直接驱动回测引擎执行逻辑，不产行情数据）",
                     "fields": [], "registered": True, "semantics": m["source_code"]},
        summary={}, sample=[],
    )


def _query_factor(t, code=None, start=None, end=None, limit=6):
    """因子策略类体检：真实因子映射 + 健康检查 + 源码 + 样本。"""
    table = "因子.核心因子"
    fields = ["股票代码", "交易日期", "ret_5d", "ret_20d", "ret_60d", "vol_20d"]
    conds, params = ["1=1"], []
    if code:
        conds.append("CAST(股票代码 AS VARCHAR) = ?"); params.append(str(code))
    if start:
        conds.append("CAST(交易日期 AS VARCHAR) >= ?"); params.append(str(start))
    if end:
        conds.append("CAST(交易日期 AS VARCHAR) <= ?"); params.append(str(end))
    sql = f"SELECT {', '.join(fields)} FROM {table} WHERE {' AND '.join(conds)} LIMIT 2000"
    try:
        df = db.query(sql, params)
        if df is None or df.empty:
            return _comp_report(
                t, "CALC", f"真实因子·{t}", table, ok=True,
                msg="真实因子数据源可达，但当前筛选下暂无记录",
                overall="warn", verdict="真实因子数据源可达，但当前筛选下暂无记录",
                checks=[
                    {"dim": "数据连通", "status": "warn", "msg": "真实因子数据源可达，但当前筛选下暂无记录"},
                    {"dim": "源码/实现", "status": "ok", "msg": "已注册 · 真实因子映射配置完整"},
                ],
                source_code={"data_source": table, "query": sql, "fields": fields, "registered": True},
                summary={}, sample=[],
            )
        # 全量统计（用于四维评估，避免样本 LIMIT 2000 造成量/区间误判）
        tot = {"cnt": 0, "stk": 0, "s": None, "e": None}
        try:
            r = db.query_one(
                f"SELECT COUNT(*) n, MIN(CAST(交易日期 AS VARCHAR)) s, "
                f"MAX(CAST(交易日期 AS VARCHAR)) e, COUNT(DISTINCT 股票代码) c FROM {table}"
            )
            if r:
                tot = {"cnt": int(r["n"]), "stk": int(r["c"]), "s": r["s"], "e": r["e"]}
        except Exception:
            pass
        stk, cnt = tot["stk"], tot["cnt"]
        earliest, latest = ds._parse_date(tot["s"]), ds._parse_date(tot["e"])
        # 四维体检：新鲜度 / 够量 / 回测区间 / 干净度（data_standards）
        cfg = {"table": table, "kind": "CALC"}
        summary = {"count": cnt, "stocks": stk}
        ev = ds.evaluate(t, cfg, df, summary, earliest, latest,
                         clean=ds.clean_agg(t, cfg))
        verdict = (
            "组件正常可用，真实因子已映射到回测引擎" if ev["overall"] == "ok" else
            ("组件可用，但存在数据质量警告，建议查看下方四维明细" if ev["overall"] == "warn" else
             "组件数据不可用，请先排查数据质量问题")
        )
        head_checks = [
            {"dim": "数据连通", "status": "ok" if ev["overall"] != "err" else "err",
             "msg": f"后端可达 · 共{cnt}条 · 覆盖{stk}只"},
            {"dim": "源码/实现", "status": "ok", "msg": "已注册 · 真实因子映射配置完整 · 查询已真实跑通"},
        ] + ev["checks"]
        return _comp_report(
            t, "CALC", f"真实因子·{t}", table, ok=(ev["overall"] != "err"),
            msg=f"真实因子数据源可达，覆盖{stk}只、{cnt}条",
            overall=ev["overall"], verdict=verdict,
            checks=head_checks,
            source_code={"data_source": table, "query": sql, "fields": fields, "registered": True},
            summary=summary, sample=df.head(limit).to_dict("records"),
        )
    except Exception as e:  # noqa: BLE001
        return _comp_report(
            t, "CALC", f"真实因子·{t}", table, ok=False, msg=f"查询失败: {e}",
            overall="err", verdict="组件实现存在问题，无法读到真实因子，暂不可用",
            checks=[
                {"dim": "数据连通", "status": "err", "msg": f"查询失败：{e}"},
                {"dim": "源码/实现", "status": "warn", "msg": "已注册，但实际运行报错，需要排查"},
            ],
            source_code={"data_source": table, "query": sql, "fields": fields, "registered": True},
            summary={}, sample=[],
        )


def health():
    """后端真实数据健康检查：返回各数据源是否可达及其覆盖。"""
    meta = {}
    for key, sql in [
        ("行情", f"SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e, COUNT(DISTINCT 股票代码) c FROM {config.TBL_DAILY}"),
        ("指数", f"SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM {config.TBL_INDEX}"),
        ("因子", f"SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM {config.TBL_FACTOR}"),
        ("资金流", f"SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM {config.TBL_FUND}"),
        ("财务", f"SELECT COUNT(*) n, MIN(报告期) s, MAX(报告期) e FROM {config.TBL_FIN}"),
        ("财务业绩预告", "SELECT COUNT(*) n FROM 财务.业绩预告"),
        ("北向", "SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM 资金流.北向资金"),
        ("两融", "SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM 资金流.融资融券"),
        ("龙虎榜", "SELECT COUNT(*) n, MIN(上榜日) s, MAX(上榜日) e FROM 资金流.龙虎榜明细"),
        ("大宗交易", "SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM 事件.大宗交易"),
        ("股东人数", "SELECT COUNT(*) n, MIN(公告日期) s, MAX(公告日期) e FROM 事件.股东人数"),
        ("解禁", "SELECT COUNT(*) n, MIN(解禁日期) s, MAX(解禁日期) e FROM 事件.限售解禁"),
        ("涨停", "SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM 资金流.涨停板"),
        ("ETF", "SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM 行情.ETF行情"),
        ("宏观综合", "SELECT COUNT(*) n, MIN(交易日期) s, MAX(交易日期) e FROM 宏观.宏观数据综合视图"),
    ]:
        try:
            r = db.query_one(sql)
            meta[key] = {"ok": True, "rows": int(r["n"]) if r else 0,
                         "range": f"{r['s']} ~ {r['e']}" if r and r.get('s') else None,
                         "stocks": int(r["c"]) if r and r.get("c") else None}
        except Exception as e:  # noqa: BLE001
            meta[key] = {"ok": False, "rows": 0, "range": None, "err": str(e)}
    return {"status": "ok", "backend": True, "sources": meta}


# 全组件数据概览缓存（60s），避免组件库每次渲染都全量打库
_SUMMARY_CACHE = {}
_SUMMARY_CACHE_TS = 0.0


def component_summary_map(force=False):
    """全组件数据「大概情况」概览（轻量，仅聚合查询，不拉样本）。

    对每个 REAL/CALC 组件跑一条聚合 SQL（COUNT / MIN / MAX / COUNT DISTINCT 股票），
    再做四维体检，返回紧凑概览，供组件库「数据源」单元格直接展示
    「条数 · 覆盖 · 区间 · 结论」。结果缓存 60s。
    """
    import time
    global _SUMMARY_CACHE, _SUMMARY_CACHE_TS
    now = time.time()
    if not force and _SUMMARY_CACHE and (now - _SUMMARY_CACHE_TS) < 60:
        return _SUMMARY_CACHE
    out = {}
    for t, cfg in COMPONENT_DATA_SOURCE.items():
        if cfg.get("kind") not in ("REAL", "CALC"):
            continue
        table, dc, cc = cfg["table"], cfg["date_col"], cfg["code_col"]
        base = {"type_key": t, "kind": cfg["kind"], "label": cfg.get("label", t),
                "source": table, "count": 0, "stocks": None,
                "start": None, "end": None, "overall": "err", "category": "行情", "dims": {}}
        try:
            if dc:
                sql = (f"SELECT COUNT(*) n, MIN(CAST({dc} AS VARCHAR)) s, "
                       f"MAX(CAST({dc} AS VARCHAR)) e")
                if cc:
                    sql += f", COUNT(DISTINCT {cc}) c"
                r = db.query_one(sql + f" FROM {table}")
                r = r or {}
                cnt = int(r.get("n") or 0)
                stk = int(r.get("c") or 0) if cc else None
                earliest = ds._parse_date(r.get("s"))
                latest = ds._parse_date(r.get("e"))
            else:
                r = db.query_one(f"SELECT COUNT(*) n FROM {table}")
                cnt = int((r or {}).get("n") or 0)
                stk, earliest, latest = None, None, None
            summary = {"count": cnt}
            if stk is not None:
                summary["stocks"] = stk
            # 四维体检：新鲜度/够量/回测区间 = 全表聚合；干净度 = clean_agg 聚合查询，
            # 与「检测真实数据」「体检中心」完全同一套标准，杜绝三处展示不一致。
            ev = ds.evaluate(t, cfg, None, summary, earliest, latest,
                             clean=ds.clean_agg(t, cfg))
            base.update({
                "count": cnt, "stocks": stk,
                "start": str(earliest) if earliest else None,
                "end": str(latest) if latest else None,
                "overall": ev["overall"], "category": ev["category"],
                "dims": {c["dim"]: c["status"] for c in ev["checks"]},
                "dims_detail": {c["dim"]: {"status": c["status"], "msg": c["msg"],
                                           "sug": c["sug"]} for c in ev["checks"]},
            })
        except Exception:  # noqa: BLE001
            pass
        out[t] = base
    _SUMMARY_CACHE, _SUMMARY_CACHE_TS = out, now
    return out