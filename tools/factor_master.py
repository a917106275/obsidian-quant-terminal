"""因子主映射表（FACTOR_MASTER）
从公开策略源码中提炼出 34 个去重因子后，统一映射到：
  - 画布节点 type（积木）
  - 真实数据列（来源）
  - 因子库类别

来源说明（诚实标注）：
  neut      → 行情库 因子.核心因子中性化 的真实列（2018-2026，已中性化）
  custom    → 结果库 因子.自定义因子 宽表真实列（2020-2026，用户预计算）
  derived   → 由 行情.日K线综合视图 的 OHLCV 诚实派生（见 derive_col）
  none      → 暂无对应数据列，需补充数据后才能算（绝不伪造IC）

rank: 画布上该因子的期望排序方向（升/降），供选股方向。
"""
import json, hashlib

# 因子ID前缀：jq_（公开策略源码批量重现）
FACTOR_MASTER = [
    # (key, 名称, 类别, node_type, source, col, rank, 白话)
    ("jq_mktcap",   "市值",    "规模",   "size9",   "neut",   "total_mv",   "升序", "市值最小的票弹性大"),
    ("jq_pe",       "市盈率PE", "估值",   "value",   "neut",   "pe_ttm",     "升序", "PE越低越便宜"),
    ("jq_pb",       "市净率PB", "估值",   "value",   "neut",   "pb",         "升序", "PB越低越便宜"),
    ("jq_roe",      "净资产收益率ROE", "质量", "quality", "neut", "roe",      "降序", "ROE越高赚钱能力越强"),
    ("jq_roa",      "资产报酬率ROA", "质量", "profit",  "neut",   "roa",     "降序", "ROA越高资产回报越高"),
    ("jq_npm",      "净利润率", "质量",   "profit",   "neut",   "net_margin", "降序", "净利率越高利润越厚"),
    ("jq_gpm",      "毛利率",   "质量",   "profit",   "neut",   "gross_margin", "降序", "毛利率越高竞争力越强"),
    ("jq_cashflow", "经营现金流", "质量", "cashflow", "neut",  "ocf_to_np",  "降序", "经营现金流越稳越实"),
    ("jq_momentum", "动量",     "动量",   "momentum", "neut",  "ret_60d",    "降序", "过去60日涨得越强越有惯性"),
    ("jq_reversal", "反转",     "反转",   "reversal", "custom", "reversal_combo", "升序", "涨太多反转回落，炒超跌"),
    ("jq_vol",      "波动率",   "波动率", "vol",      "neut",  "vol_20d",    "升序", "波动越低越稳"),
    ("jq_turnover", "换手率",   "流动性", "turn9",    "neut",  "turnover",   "升序", "换手率越低筹码越稳"),
    ("jq_volprice", "量价关系", "量价",   "volumet",  "custom", "vol_price_div", "降序", "放量上涨是主动买入信号"),
    ("jq_volratio", "量能",     "量价",   "volumet",  "custom", "vol_ratio", "降序", "量能比放大代表资金进场"),
    ("jq_north",    "北向资金", "资金",   "northf",   "neut",  "north_flow_5d", "降序", "北向流入才是真钱真聪明"),
    ("jq_mainflow", "主力资金", "资金",   "activeflow", "neut", "main_force_ratio", "降序", "主力净流入占比高有人抬轿"),
    ("jq_mabull",   "均线系统", "技术",   "mabull",   "custom", "ma_diff",   "降序", "均线多头排列趋势向上"),
    ("jq_bias",     "乖离率",   "技术",   "bias",     "custom", "bias_ratio", "升序", "乖离过大易回归"),
    ("jq_rsi",      "RSI强弱",  "技术",   "rsi",      "custom", "rsi14",     "升序", "RSI超买回落"),
    ("jq_macd",     "MACD",     "技术",   "macd",     "derived", "macd_dif", "降序", "MACD红柱走强是趋势启动"),
    ("jq_kdj",      "KDJ随机指标","技术", "kdj",      "derived", "kdj_k",    "升序", "KDJ低位金叉是买点"),
    ("jq_boll",     "BOLL布林带","技术",  "boll",     "derived", "boll_z",   "升序", "跌破下轨反弹概率大"),
    ("jq_cci",      "CCI顺势指标","技术", "cci",      "derived", "cci",      "升序", "CCI超卖回落"),
    ("jq_obv",      "OBV能量潮", "量价",  "obv",      "derived", "obv",      "降序", "OBV创新高代表资金持续流入"),
    ("jq_atr",      "ATR真实波幅","波动率","atr",     "derived", "atr14",    "升序", "ATR低表示波动小更稳"),
    ("jq_high52",   "52周新高", "技术",   "high52",   "derived", "high52",   "降序", "创新高是强者恒强"),
    ("jq_limitup",  "涨停强度", "技术",   "limitup",  "derived", "limitup5", "降序", "近期涨停越多人气越旺"),
    # ---- 暂无真实数据列：诚实标注，不伪造IC ----
    ("jq_growth",   "成长",     "成长",   "growth",   "none",    None,      "降序", "需营收/净利增速基本面数据"),
    ("jq_div",      "股息率",   "价值",   "div",      "none",    None,      "降序", "需分红/派息数据"),
    ("jq_margin",   "融资融券", "资金",   "margint",  "none",    None,      "降序", "需两融余额数据"),
    ("jq_accrual",  "应计率",   "质量",   "accrual",  "none",    None,      "升序", "需应计项目数据"),
    # ---- 战术/模型类：无单一横截面IC，仅作画布节点 ----
    ("jq_timing",   "趋势择时", "择时",   "timing",   "tactic",  None,      None, "大盘择时过滤，非选股因子"),
    ("jq_rotate",   "行业轮动", "行业",   "rotate",   "tactic",  None,      None, "行业轮动仓位，非选股因子"),
    ("jq_ml",       "机器学习", "机器学习","factor",  "tactic",  None,      None, "机器学习黑盒因子，需专门训练"),
    # ---- 期货特有因子：无A股日K数据源，诚实标注，仅供因子库留档 ----
    ("jq_basis",    "期货基差", "期货",   "basis",    "none",    None,      "降序", "现货与期货价差，期货日K无数据源"),
    ("jq_inventory","期货库存", "期货",   "inventory","none",    None,      "降序", "商品库存/仓单数据，A股行情库不含"),
    ("jq_spread",   "近远月价差","期货",  "spread",   "none",    None,      "降序", "近月远月合约价差，需商品期货数据"),
    ("jq_roll",     "换月展期", "期货",   "roll",     "none",    None,      "降序", "展期收益/换月逻辑，需商品期货数据"),
]

_BY_KEY = {f[0]: f for f in FACTOR_MASTER}
_BY_NAME = {}
for _f in FACTOR_MASTER:
    _BY_NAME.setdefault(_f[1], _f)


def factor_by_name(name):
    return _BY_NAME.get(name.strip())


def factor_by_key(k):
    return _BY_KEY[k]


def fid_for(name):
    f = factor_by_name(name)
    return f[0] if f else ("jq_" + hashlib.md5(name.encode()).hexdigest()[:8])


def node_type_for(name):
    f = factor_by_name(name)
    return f[3] if f else "factor"


if __name__ == "__main__":
    from collections import Counter
    c = Counter(f[4] for f in FACTOR_MASTER)
    print("因子总数:", len(FACTOR_MASTER), "来源分布:", dict(c))
    print("有真实IC可算:", sum(v for k, v in c.items() if k in ("neut", "custom", "derived")))