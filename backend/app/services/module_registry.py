"""模块统一管理 · 注册中心 / 生命周期 / 闸门联动 / 一键复用 / 批量模板

IT-009 核心：把「12 模块 / 做法 / 组件」从静态清单升级为后台可复用的权威资产库。
- 注册中心：12 模块权威台账（身份/组成/生命周期/健康度/专属阀门/来源审计）
- 生命周期：草稿→已配置→已验证→已入库→已淘汰，带 D9 准入门槛 + 闸门拦截
- 闸门中心：每个模块的专属阀门验证台账（复用 GateEngine.run_for_module）
- 一键复用：模块 ⭢ 画布组件组成（node types + defaults + edges）
- 批量模板：已验证模块组合 ⭢ 策略配方（nodes + edges）

落库：bt_results.duckdb 的「模块管理」schema。幂等建表 + 幂等种子。
"""
import functools
import json
import uuid
from datetime import datetime

from .. import config, db


def _locked(fn):
    """把函数体纳入全局共享写锁（bt_results.duckdb 单写锁）。

    本模块所有读写都用可写连接（_connect()），与因子进化/配方实证/回测落库等
    写同一结果库的模块共用 app/db.dbc_write_lock，杜绝跨模块各自持锁导致的
    非全局串行化（"Conflict on update!" / "different configuration"）。
    """
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with db.dbc_write_lock:
            return fn(*args, **kwargs)
    return wrapper


def _connect():
    import duckdb
    return duckdb.connect(config.BT_DB_PATH, read_only=False)


def _now():
    return datetime.now()


def _fmt(dt):
    if not dt:
        return ""
    try:
        return dt.strftime("%m-%d %H:%M")
    except Exception:  # noqa: BLE001
        return str(dt)[:16]


# ==================== 模块主数据（12 模块 · IT-009 权威定义） ====================
# (module_id, 模块号, 名称, 所属层, 一句话职责, 默认做法清单)
MODULES = [
    ("m01_stockpool", "M01", "股票池", "上游", "圈定可交易、剔除不干净的股票集合",
     ["指数成分池", "ST/退市/停牌剔除", "流动性门槛过滤", "幸存偏差免疫"]),
    ("m02_selection_signal", "M02", "选股信号", "组装", "产出高且稳的选股打分信号",
     ["多因子打分", "因子中性化", "因子有效性检验(IC/IR)", "拥挤度控制"]),
    ("m03_selection_logic", "M03", "选股逻辑", "组装", "按信号真挑出名单、换手可控",
     ["名单生成", "集中度约束", "换手约束", "逻辑一致性校验"]),
    ("m04_timing", "M04", "择时过滤", "组装", "真躲大跌、不来回打脸",
     ["大盘择时", "回撤规避", "信号平滑", "震荡过滤"]),
    ("m05_trade_rule", "M05", "买卖规则", "组装", "贴实盘执行、成本真实",
     ["T+1合规", "涨跌停成交约束", "滑点成本", "资金约束"]),
    ("m06_position", "M06", "仓位", "组装", "实际仓位对齐目标、不超集中度",
     ["目标仓位", "集中度上限", "杠杆约束", "再平衡"]),
    ("m07_risk_control", "M07", "风控保护", "组装", "回撤真压住、尾部有兜底",
     ["止损止盈", "最大回撤约束", "VaR/压力测试", "黑天鹅兜底"]),
    ("m08_preprocess", "M08", "预处理", "组装", "清洗不引未来、不过度失真",
     ["标准化", "极值处理", "缺失处理", "未来泄漏免疫"]),
    ("m09_turnover_cost", "M09", "换手成本", "组装", "换手与成本真实可控",
     ["换手率上限", "成本模型", "交易频率控制"]),
    ("m10_attribution", "M10", "绩效归因", "闭环", "收益来源解释得清、账目闭环",
     ["收益归因", "选股/择时/成本闭环", "残差校验"]),
    ("m11_data_governance", "M11", "数据治理", "上游", "数据源合规、无未来/幸存偏差、口径一致",
     ["数据源白名单", "价格双轨", "未来函数免疫", "PIT对齐", "幸存偏差", "脏数据率", "新鲜度", "增量幂等"]),
    ("m12_multi_strategy", "M12", "多策略配置", "下游", "组合真分散、再平衡不亏、组合不过拟合",
     ["策略准入", "相关性约束", "风险平价", "再平衡成本", "组合回撤", "熔断", "组合过拟合"]),
]

# 前端组件类别 → IT-009 模块 映射（单一事实来源，与前端 C_MODULES.cat 对齐）
# 无独立类别归属的 m09/m11 由引擎/画布/配置统一强制，注册表标注"无独立组件"。
CAT_MODULE_MAP = {
    "数据接入": "m01_stockpool",
    "另类数据": "m01_stockpool",
    "特征工程": "m08_preprocess",
    "因子研究": "m02_selection_signal",
    "因子策略": "m02_selection_signal",
    "技术指标": "m02_selection_signal",
    "机器学习": "m02_selection_signal",
    "AI与大模型": "m02_selection_signal",
    "选股模块": "m03_selection_logic",
    "信号输出": "m03_selection_logic",
    "择时模块": "m04_timing",
    "宏观与行业": "m04_timing",
    "交易执行": "m05_trade_rule",
    "组合优化": "m06_position",
    "风控模块": "m07_risk_control",
    "回测验证": "m10_attribution",
    "运行调度": "m12_multi_strategy",
}

# 组件目录（type → (名称, 类别)）。来源：前端 C_MODULES 归类，后端作权威快照。
_COMPONENT_CATALOG = [
    # 数据接入
    ("data", "行情数据", "数据接入"), ("fin", "财务数据", "数据接入"),
    ("flow", "资金流数据", "数据接入"), ("index", "指数数据", "数据接入"),
    ("perf6", "业绩快报", "数据接入"), ("macro6", "宏观数据", "数据接入"),
    # 另类数据
    ("lhb", "龙虎榜", "另类数据"), ("north", "北向资金", "另类数据"),
    ("margin", "融资融券", "另类数据"), ("block", "板块数据", "另类数据"),
    ("holder", "股东户数", "另类数据"), ("insider", "高管增减持", "另类数据"),
    ("unlock", "解禁", "另类数据"), ("limitup", "涨停池", "另类数据"),
    ("etf", "ETF资金", "另类数据"), ("industryflow", "行业资金流", "另类数据"),
    ("sectfund", "板块资金", "另类数据"), ("senti", "情绪指数", "另类数据"),
    ("newsevent", "新闻事件", "另类数据"), ("guba", "股吧热度", "另类数据"),
    ("report", "研报覆盖", "另类数据"), ("supchain", "供应链", "另类数据"),
    ("policy", "政策舆情", "另类数据"), ("pledge", "股权质押", "另类数据"),
    # 特征工程
    ("norm", "标准化", "特征工程"), ("winsor", "极值处理", "特征工程"),
    ("neutral", "中性化", "特征工程"), ("orth", "正交化", "特征工程"),
    ("rolling", "滚动统计", "特征工程"), ("missing", "缺失填充", "特征工程"),
    ("lag", "滞后对齐", "特征工程"), ("bucket", "分箱", "特征工程"),
    ("ic_test", "IC检验", "特征工程"), ("slice", "样本切片", "特征工程"),
    ("group", "分组统计", "特征工程"),
    # 因子研究
    ("factor_correlation", "因子相关性", "因子研究"), ("factor_merge", "因子合并", "因子研究"),
    ("factor_analysis", "因子分析", "因子研究"), ("factor_result", "因子结果", "因子研究"),
    # 技术指标
    ("kdj", "KDJ", "技术指标"), ("cci", "CCI", "技术指标"), ("obv", "OBV", "技术指标"),
    ("atr", "ATR", "技术指标"), ("bias", "乖离率", "技术指标"),
    ("pricevol", "量价关系", "技术指标"), ("gap", "跳空缺口", "技术指标"),
    ("mabull", "均线多头", "技术指标"),
    # 因子策略
    ("factor", "多因子", "因子策略"), ("momentum", "动量", "因子策略"),
    ("value", "价值", "因子策略"), ("quality", "质量", "因子策略"),
    ("vol", "波动率", "因子策略"), ("div", "股息", "因子策略"),
    ("growth", "成长", "因子策略"), ("profit", "盈利", "因子策略"),
    ("size9", "市值", "因子策略"), ("turn9", "换手", "因子策略"),
    ("northf", "北向因子", "因子策略"), ("reversal", "反转", "因子策略"),
    ("rv9", "特质波动", "因子策略"), ("idvol", "异质波动", "因子策略"),
    ("downvol", "下行波动", "因子策略"), ("volskew", "波动偏度", "因子策略"),
    ("mom12", "12月动量", "因子策略"), ("resmom", "残差动量", "因子策略"),
    ("high52", "52周新高", "因子策略"), ("indmom", "行业动量", "因子策略"),
    ("momvol", "动量波动", "因子策略"), ("activeflow", "主动资金流", "因子策略"),
    ("bigorder", "大单净流入", "因子策略"), ("mfi9", "MFI", "因子策略"),
    ("flowmom", "资金流动量", "因子策略"), ("loadsupply", "吸筹", "因子策略"),
    ("illiq", "非流动性", "因子策略"), ("skewret", "收益偏度", "因子策略"),
    ("kurt9", "收益峰度", "因子策略"), ("maxret", "最大收益", "因子策略"),
    ("cashflow", "现金流", "因子策略"), ("accrual", "应计", "因子策略"),
    # 选股模块
    ("select", "条件选股", "选股模块"), ("cond", "条件过滤", "选股模块"),
    ("constituent", "成分股", "选股模块"), ("lig", "流动性过滤", "选股模块"),
    ("limit", "涨跌停过滤", "选股模块"), ("leader", "龙头股", "选股模块"),
    ("breakout", "突破选股", "选股模块"), ("pattern", "形态选股", "选股模块"),
    ("mcap9", "市值选股", "选股模块"), ("daboard", "打板", "选股模块"),
    # 择时模块
    ("timing", "大盘择时", "择时模块"), ("macd", "MACD", "择时模块"),
    ("rsi", "RSI", "择时模块"), ("boll", "BOLL", "择时模块"),
    ("sentiment", "情绪择时", "择时模块"), ("rotate", "行业轮动", "择时模块"),
    ("northt", "北向择时", "择时模块"), ("margint", "两融择时", "择时模块"),
    ("volumet", "量能择时", "择时模块"),
    # 机器学习
    ("linreg", "线性回归", "机器学习"), ("logreg", "逻辑回归", "机器学习"),
    ("ridge", "岭回归", "机器学习"), ("randomforest", "随机森林", "机器学习"),
    ("xgb", "XGBoost", "机器学习"), ("lgb", "LightGBM", "机器学习"),
    ("nn", "神经网络", "机器学习"), ("lstm", "LSTM", "机器学习"),
    ("kmeans", "KMeans聚类", "机器学习"), ("decisiontree", "决策树", "机器学习"),
    ("featimp", "特征重要性", "机器学习"), ("anomaly", "异常检测", "机器学习"),
    # AI与大模型
    ("aidecide", "AI决策", "AI与大模型"), ("llmgen", "LLM生成", "AI与大模型"),
    ("nlback", "舆情解读", "AI与大模型"), ("finread", "财报解读", "AI与大模型"),
    ("featfind", "特征发现", "AI与大模型"), ("semisel", "语义选股", "AI与大模型"),
    # 宏观与行业
    ("intrate", "利率", "宏观与行业"), ("pmi", "PMI", "宏观与行业"),
    ("cpi", "CPI", "宏观与行业"), ("m2", "M2", "宏观与行业"),
    ("indpros", "工业增加值", "宏观与行业"), ("fx", "汇率", "宏观与行业"),
    # 组合优化
    ("position", "仓位配置", "组合优化"), ("maxsharpe", "最大夏普", "组合优化"),
    ("minvar", "最小方差", "组合优化"), ("indneuter", "行业中性", "组合优化"),
    ("riskbudget", "风险平价", "组合优化"), ("idxenh", "指数增强", "组合优化"),
    ("longshort", "多空", "组合优化"), ("voltarget", "波动率目标", "组合优化"),
    ("bl", "Black-Litterman", "组合优化"),
    # 风控模块
    ("risk", "风控总控", "风控模块"), ("maxdd", "最大回撤", "风控模块"),
    ("poscap", "仓位上限", "风控模块"), ("concentrate", "集中度控制", "风控模块"),
    ("stockstop", "个股止损", "风控模块"), ("blackswan", "黑天鹅", "风控模块"),
    ("var", "VaR", "风控模块"), ("stresstest", "压力测试", "风控模块"),
    ("limitrisk", "涨跌停风控", "风控模块"), ("liqrisk", "流动性风险", "风控模块"),
    ("leverage", "杠杆控制", "风控模块"),
    # 交易执行
    ("exec", "交易执行", "交易执行"), ("algo", "算法交易", "交易执行"),
    ("slippage", "滑点模型", "交易执行"), ("split", "拆单", "交易执行"),
    ("condorder", "条件单", "交易执行"), ("t1", "T+1约束", "交易执行"),
    ("callauction", "集合竞价", "交易执行"), ("priceband", "价格区间", "交易执行"),
    # 信号输出
    ("output", "信号输出", "信号输出"), ("merge", "信号合并", "信号输出"),
    ("weight", "权重分配", "信号输出"), ("fusion", "多信号融合", "信号输出"),
    ("grade", "信号分级", "信号输出"),
    # 回测验证
    ("btparam", "回测参数", "回测验证"), ("datasplit", "数据切分", "回测验证"),
    ("bteng", "回测引擎", "回测验证"), ("btperf", "回测绩效", "回测验证"),
    ("bench", "基准设置", "回测验证"),
    # 运行调度
    ("sched", "定时调度", "运行调度"), ("live", "实盘", "运行调度"),
    ("holding", "持仓", "运行调度"), ("account", "账户", "运行调度"),
    ("notify", "通知", "运行调度"), ("rebal", "再平衡", "运行调度"),
    ("runmon", "运行监控", "运行调度"),
]

# 模块做法数（后端权威统计，随组件注册自动累加占位；真实做法数以注册表为准）
_MODULE_PRACTICE_EXTRA = {
    "m01_stockpool": [],
    "m09_turnover_cost": ["换手率上限", "成本模型", "交易频率控制"],
    "m11_data_governance": [],
}

# 模块流转状态机（与 IT-009 生命周期对齐）
MODULE_STATES = {"draft": "草稿", "configured": "已配置", "validated": "已验证",
                 "stored": "已入库", "retired": "已淘汰"}
_MODULE_TRANSITIONS = {
    "draft": ["configured", "retired"],
    "configured": ["draft", "validated", "retired"],
    "validated": ["configured", "stored", "retired"],
    "stored": ["retired"],
    "retired": [],
}


def _can_transit(old, new):
    if old is None:
        return True
    return new in _MODULE_TRANSITIONS.get(old, [])


# 一键复用模板：每个模块推荐的画布组件组成（node types + defaults + edges）
# edges: [fromType, toType, label] 语义连线，由前端按端口契约落位。
_MODULE_TEMPLATE_NODES = {
    "m01_stockpool": ["data", "index", "select"],
    "m02_selection_signal": ["data", "factor", "momentum", "value"],
    "m03_selection_logic": ["data", "select", "cond", "output"],
    "m04_timing": ["data", "timing", "macd", "sentiment"],
    "m05_trade_rule": ["exec", "t1", "slippage"],
    "m06_position": ["data", "position", "voltarget", "riskbudget"],
    "m07_risk_control": ["data", "risk", "maxdd", "stockstop"],
    "m08_preprocess": ["data", "norm", "winsor", "lag"],
    "m09_turnover_cost": ["btparam"],
    "m10_attribution": ["btperf", "bench"],
    "m11_data_governance": ["data", "fin"],
    "m12_multi_strategy": ["data", "position", "riskbudget", "rebal"],
}
_MODULE_TEMPLATE_EDGES = {
    "m01_stockpool": [["data", "select", "data"], ["index", "select", "data"]],
    "m02_selection_signal": [["data", "factor", "data"], ["factor", "momentum", "score"], ["momentum", "value", "score"]],
    "m03_selection_logic": [["data", "select", "data"], ["select", "cond", "pool"], ["cond", "output", "pool"]],
    "m04_timing": [["data", "timing", "data"], ["data", "macd", "data"], ["data", "sentiment", "data"]],
    "m05_trade_rule": [["exec", "t1", "order"], ["t1", "slippage", "order"]],
    "m06_position": [["data", "position", "data"], ["position", "voltarget", "pos"], ["voltarget", "riskbudget", "pos"]],
    "m07_risk_control": [["data", "risk", "data"], ["risk", "maxdd", "runtime"], ["maxdd", "stockstop", "runtime"]],
    "m08_preprocess": [["data", "norm", "data"], ["norm", "winsor", "data"], ["winsor", "lag", "data"]],
    "m09_turnover_cost": [],
    "m10_attribution": [["bench", "btperf", "backtest"]],
    "m11_data_governance": [],
    "m12_multi_strategy": [["data", "position", "data"], ["position", "riskbudget", "pos"], ["riskbudget", "rebal", "runtime"]],
}

# 每个模块的「分层预设选法」（IT-033）：把抽象模块拆成投资小散一读就懂的几组玩法，
# 直接按住一条「选法」拖进画布，整块（含预填参数+接线+分组框）落好。
# 结构：{moduleId: [ {group_name, group_note, items:[ {key,name,desc,icon, nodes:[{type,cfg}], edges:[[from,to,label]]} ]} ]}
# nodes[].cfg 会在落画布时覆盖组件默认参数（对应前端 C_MODULES 组件 defaults 同名字段）。
_MODULE_PRESETS = {
    "m01_stockpool": [
        {
            "group_name": "指数成分池",
            "group_note": "在指定宽基指数的成分股里挑，大盘偏稳、小盘弹性大",
            "items": [
                {"key": "hs300",  "name": "沪深300蓝筹", "desc": "龙头白马，波动较小，求稳首选", "icon": "🏦",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "constituent", "cfg": {"index": "沪深300"}}],
                 "edges": [["data", "constituent", "data"]]},
                {"key": "zz500",  "name": "中证500成长", "desc": "中等市值，成长弹性，攻守兼备", "icon": "🏢",
                 "nodes": [{"type": "data", "cfg": {"code": "000905.SH", "pool": "中证500"}},
                           {"type": "constituent", "cfg": {"index": "中证500"}}],
                 "edges": [["data", "constituent", "data"]]},
                {"key": "zz1000", "name": "中证1000小盘", "desc": "小盘股，题材活跃，弹性大风险也大", "icon": "📈",
                 "nodes": [{"type": "data", "cfg": {"code": "000852.CSI", "pool": "中证1000"}},
                           {"type": "constituent", "cfg": {"index": "中证1000"}}],
                 "edges": [["data", "constituent", "data"]]},
                {"key": "sh50",   "name": "上证50大盘", "desc": "超大盘，金融白酒核心资产，最稳", "icon": "🏛️",
                 "nodes": [{"type": "data", "cfg": {"code": "000016.SH", "pool": "上证50"}},
                           {"type": "constituent", "cfg": {"index": "上证50"}}],
                 "edges": [["data", "constituent", "data"]]},
            ],
        },
        {
            "group_name": "市值池",
            "group_note": "按公司大小圈范围，市值越大越稳、越小弹性越大",
            "items": [
                {"key": "cap-big",  "name": "大市值 · 500亿+", "desc": "千亿级龙头，机构重仓，波动小", "icon": "🐘",
                 "nodes": [{"type": "data", "cfg": {"code": "000985.CSI", "pool": "全市场"}},
                           {"type": "mcap9", "cfg": {"bucket": "大盘", "range": "500亿以上"}}],
                 "edges": [["data", "mcap9", "data"]]},
                {"key": "cap-mid",  "name": "中市值 · 100~500亿", "desc": "中坚力量，成长与稳健兼得", "icon": "🐋",
                 "nodes": [{"type": "data", "cfg": {"code": "000985.CSI", "pool": "全市场"}},
                           {"type": "mcap9", "cfg": {"bucket": "中盘", "range": "100-500亿"}}],
                 "edges": [["data", "mcap9", "data"]]},
                {"key": "cap-small", "name": "小市值 · 20~80亿", "desc": "小盘题材活跃，弹性大风险也高", "icon": "🐟",
                 "nodes": [{"type": "data", "cfg": {"code": "000985.CSI", "pool": "全市场"}},
                           {"type": "mcap9", "cfg": {"bucket": "小盘", "range": "20-80亿"}}],
                 "edges": [["data", "mcap9", "data"]]},
            ],
        },
        {
            "group_name": "行业池",
            "group_note": "圈在特定行业/主题里，吃板块行情；选中后按条件过滤该板块",
            "items": [
                {"key": "ind-single", "name": "单一行业", "desc": "只做某一个行业，如白酒、医药、新能源", "icon": "🎯",
                 "nodes": [{"type": "data", "cfg": {"code": "000985.CSI", "pool": "全市场"}},
                           {"type": "cond", "cfg": {"cond": "行业=某单一行业（如白酒）", "logic": "AND", "size": "中大盘"}}],
                 "edges": [["data", "cond", "data"]]},
                {"key": "ind-track",  "name": "热门赛道", "desc": "做当前资金追捧的赛道，如AI、半导体", "icon": "🔥",
                 "nodes": [{"type": "data", "cfg": {"code": "000985.CSI", "pool": "全市场"}},
                           {"type": "cond", "cfg": {"cond": "行业=热门赛道（如AI、半导体）", "logic": "AND", "size": "中盘"}}],
                 "edges": [["data", "cond", "data"]]},
                {"key": "ind-boom",   "name": "高景气行业", "desc": "选景气度上行、业绩确定的行业", "icon": "🚀",
                 "nodes": [{"type": "data", "cfg": {"code": "000985.CSI", "pool": "全市场"}},
                           {"type": "cond", "cfg": {"cond": "行业=高景气（景气度上行）", "logic": "AND", "size": "中盘"}}],
                 "edges": [["data", "cond", "data"]]},
            ],
        },
    ],
    "m02_selection_signal": [
        {
            "group_name": "怎么排队打分",
            "group_note": "给候选股按什么指标排强弱，选一种打法拖进去就知道拿到什么",
            "items": [
                {"key": "value-buy",   "name": "低估捡便宜", "desc": "按估值从低到高排，挑被低估的票买，喜欢安全边际", "icon": "🪙",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "value", "cfg": {"metric": "低估值", "low": "0.15", "high": "0.85"}}],
                 "edges": [["data", "value", "score"]]},
                {"key": "mom-buy",    "name": "追强势动量", "desc": "按近期涨势从强到弱排，只追正在走强的票", "icon": "🚀",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "momentum", "cfg": {"period": "20", "method": "动量", "freq": "日线"}}],
                 "edges": [["data", "momentum", "score"]]},
                {"key": "val-mom",    "name": "估值+动量双击", "desc": "既要便宜又要走强，两关都过的才给高分", "icon": "⚖️",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "value", "cfg": {"metric": "低估值"}},
                           {"type": "momentum", "cfg": {"period": "20", "method": "动量"}}],
                 "edges": [["data", "value", "score"], ["value", "momentum", "score"]]},
            ],
        },
    ],
    "m04_timing": [
        {
            "group_name": "什么时候进场",
            "group_note": "只在行情转好的时候才出手，躲开下跌段；选一种择时信号",
            "items": [
                {"key": "trend-enter", "name": "上升趋势才进", "desc": "大盘站上快线才算多头趋势，趋势向下就空仓躲跌", "icon": "📈",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "timing", "cfg": {"index": "沪深300", "fast": "20", "slow": "60"}}],
                 "edges": [["data", "timing", "data"]]},
                {"key": "macd-gold",  "name": "MACD 金叉买", "desc": "快慢线金叉时刻才建仓，经典波段入场信号", "icon": "⭐",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "macd", "cfg": {"fast": "12", "slow": "26", "signal": "9", "index": "沪深300"}}],
                 "edges": [["data", "macd", "data"]]},
                {"key": "hot-filter", "name": "情绪热度过滤", "desc": "行情太冷（没人气）就不进，只在热度回归时买", "icon": "🔥",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "sentiment", "cfg": {"metric": "换手率", "threshold": "高热度", "window": "20"}}],
                 "edges": [["data", "sentiment", "data"]]},
            ],
        },
    ],
    "m06_position": [
        {
            "group_name": "每只买多少",
            "group_note": "决定资金怎么分到各只股票上，别把鸡蛋都放一个篮子里",
            "items": [
                {"key": "equal-weight", "name": "等权分散", "desc": "资金平均分给每只股票，简单稳当不押单只", "icon": "🪖",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "position", "cfg": {"method": "等权", "maxTotal": "100%"}}],
                 "edges": [["data", "position", "data"]]},
                {"key": "vol-inverse", "name": "波动倒数分配", "desc": "波动小的多买、波动大的少买，整体更稳", "icon": "🌊",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "position", "cfg": {"method": "波动倒数"}},
                           {"type": "voltarget", "cfg": {"target": "目标波动", "rebalance": "每周", "floor": "0.3"}}],
                 "edges": [["data", "position", "data"], ["position", "voltarget", "pos"]]},
                {"key": "risk-budget", "name": "风险预算约束", "desc": "按各票风险贡献分钱，谁风险高谁拿的钱少", "icon": "🛡",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "position", "cfg": {"method": "风险平价"}},
                           {"type": "riskbudget", "cfg": {"budget": "平衡", "targetVola": "10%", "rebalance": "每周"}}],
                 "edges": [["data", "position", "data"], ["position", "riskbudget", "pos"]]},
            ],
        },
    ],
    "m07_risk_control": [
        {
            "group_name": "怎么兜底止损",
            "group_note": "给亏损画一条线，破了就降风险，避免一次亏太多",
            "items": [
                {"key": "stop-cut",    "name": "止损线兜底", "desc": "单票跌破止损线就卖出，不让一只票拖垮组合", "icon": "✂️",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "risk", "cfg": {}},
                           {"type": "stockstop", "cfg": {"cutoff": "-8%", "holding": "20%", "action": "清仓"}}],
                 "edges": [["data", "risk", "data"], ["risk", "stockstop", "runtime"]]},
                {"key": "maxdd-guard", "name": "组合回撤控制", "desc": "整个组合回撤过大就自动减仓，保住本金", "icon": "🛟",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "risk", "cfg": {}},
                           {"type": "maxdd", "cfg": {"maxDrawdown": "-15%", "reduce": "50%", "recover": "持续"}}],
                 "edges": [["data", "risk", "data"], ["risk", "maxdd", "runtime"]]},
            ],
        },
    ],
    "m05_trade_rule": [
        {
            "group_name": "怎么按规则买卖",
            "group_note": "贴近 A 股实盘的成交纪律，把 T+1、涨跌停、成本都算进去",
            "items": [
                {"key": "t1-discipline", "name": "A股 T+1 纪律", "desc": "今天买入明天才能卖，严格对齐 A 股真实规则不抄近路", "icon": "📋",
                 "nodes": [{"type": "exec", "cfg": {"slippage": "0.2%", "fee": "0.1%", "universe": "持仓"}},
                           {"type": "t1", "cfg": {"rule": "T+1", "settle": "次日", "warn": "1"}}],
                 "edges": [["exec", "t1", "order"]]},
                {"key": "full-cost",   "name": "算清手续费", "desc": "把手续费、印花税、滑点都算进去，别赚的不够交费", "icon": "🧮",
                 "nodes": [{"type": "exec", "cfg": {"slippage": "0.2%", "fee": "0.1%", "universe": "持仓"}},
                           {"type": "t1", "cfg": {"rule": "T+1", "settle": "次日"}},
                           {"type": "slippage", "cfg": {"impact": "2%", "passive": "2%", "mode": "双边"}}],
                 "edges": [["exec", "t1", "order"], ["t1", "slippage", "order"]]},
            ],
        },
    ],
    "m03_selection_logic": [
        {
            "group_name": "怎么定买哪几只",
            "group_note": "按打分的强弱真把名单定下来，只留够强的、换手可控",
            "items": [
                {"key": "topn-pick",  "name": "只买前N强", "desc": "按打分从高到低，只挑前 N 名落进名单，干净利落不上杂票", "icon": "🎯",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "select", "cfg": {"score": "综合评分", "topN": 20, "sort": "降序"}},
                           {"type": "output", "cfg": {"buy": "等级1", "sell": "等级3", "hold": "等级2"}}],
                 "edges": [["data", "select", "data"], ["select", "output", "pool"]]},
                {"key": "score-line",  "name": "过线才留", "desc": "打分低于一条线的直接剔除，只保留真正够强的当候选", "icon": "📏",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "cond", "cfg": {"cond": "综合评分≥70分位", "logic": "AND", "size": "中大盘"}},
                           {"type": "output", "cfg": {"buy": "等级1", "sell": "等级3", "hold": "等级2"}}],
                 "edges": [["data", "cond", "pool"], ["cond", "output", "pool"]]},
            ],
        },
        {
            "group_name": "怎么别天天折腾",
            "group_note": "控制单票集中度与持仓时长，避免把赚的又交回手续费",
            "items": [
                {"key": "conc-cap",  "name": "单票别押太重", "desc": "单只股票占总资金不超过上限，避免看错一只伤筋动骨", "icon": "🛑",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "select", "cfg": {"score": "综合评分", "topN": 10, "sort": "降序"}},
                           {"type": "concentrate", "cfg": {"industry": "全行业", "maxRatio": "8%", "check": "每日"}}],
                 "edges": [["data", "select", "data"], ["select", "concentrate", "pos"]]},
                {"key": "hold-floor", "name": "拿满几天再动", "desc": "买入后至少持有 N 天，防止手痒频繁买卖交手续费", "icon": "⏳",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "select", "cfg": {"score": "综合评分", "topN": 20, "sort": "降序"}},
                           {"type": "hold_floor", "cfg": {"days": "≥5日", "rule": "持有未满不可卖"}}],
                 "edges": [["data", "select", "data"], ["select", "hold_floor", "runtime"]]},
            ],
        },
    ],
    "m08_preprocess": [
        {
            "group_name": "怎么把指标拉齐",
            "group_note": "把所有指标变成同一刻度再算，不放大单个大数、不怕极端值",
            "items": [
                {"key": "zscore", "name": "统一量纲", "desc": "把所有指标变成同一个刻度再算，避免一个大数压过别的", "icon": "📐",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "norm", "cfg": {"method": "Z-Score", "window": 252, "clip": 3}}],
                 "edges": [["data", "norm", "data"]]},
                {"key": "minmax", "name": "归一化到0~1", "desc": "把指标压到 0~1 之间，好比较、抗个别怪值", "icon": "🏁",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "norm", "cfg": {"method": "MinMax", "window": 252, "clip": 0}}],
                 "edges": [["data", "norm", "data"]]},
            ],
        },
        {
            "group_name": "怎么处理怪数据",
            "group_note": "去掉过大过小的极端值、补齐缺失，别让一只票带偏整体",
            "items": [
                {"key": "winsor", "name": "极值截断", "desc": "把过大过小的怪值拉回合理区间，别让一只票拖垮整体", "icon": "✂️",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "norm", "cfg": {"method": "Z-Score", "window": 252, "clip": 3}}],
                 "edges": [["data", "norm", "data"]]},
                {"key": "missing-fill", "name": "缺失补全", "desc": "缺失数据按前值/行业均值补上，避免断档算不出分", "icon": "🩹",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "missing", "cfg": {"method": "前向填充", "threshold": "<5%", "fill": "行业均值"}}],
                 "edges": [["data", "missing", "data"]]},
            ],
        },
        {
            "group_name": "怎么防回测作弊",
            "group_note": "只用已发生的数据，杜绝未来泄漏，让回测结果作数",
            "items": [
                {"key": "lag-once", "name": "只用已发生数据", "desc": "指标统一滞后一期，禁止用到当天/未来数据，回测不作弊", "icon": "🛡",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "lag", "cfg": {"lags": "1", "align": "对齐", "fill": "前值"}}],
                 "edges": [["data", "lag", "data"]]},
            ],
        },
    ],
    "m09_turnover_cost": [
        {
            "group_name": "把成本都算进去",
            "group_note": "佣金、印花、滑点、冲击成本全计入，别赚的不够交费",
            "items": [
                {"key": "full-cost", "name": "完整成本模型", "desc": "佣金+印花税+滑点+冲击成本全部计入，买卖都算清", "icon": "🧮",
                 "nodes": [{"type": "cost_aware", "cfg": {"slippage": "0.1%", "fee": "万2.5", "impact": "冲击成本"}},
                           {"type": "btparam", "cfg": {"fee": "万2.5+印花"}}],
                 "edges": []},
            ],
        },
        {
            "group_name": "别换手太勤",
            "group_note": "控制换手频率与持仓时长，减少不必要的摩擦成本",
            "items": [
                {"key": "turn-limit", "name": "换手设上限", "desc": "组合换手超过上限就降频/减仓，避免高频交手续费", "icon": "🚦",
                 "nodes": [{"type": "turnover_penalty", "cfg": {"upper": "换手≤50%", "penalty": "超限减仓", "metric": "月换手"}},
                           {"type": "btparam", "cfg": {"fee": "万2.5+印花"}}],
                 "edges": []},
                {"key": "hold-floor", "name": "持仓天数下限", "desc": "买入后至少持有 N 天才能卖，防止手痒乱卖", "icon": "⏳",
                 "nodes": [{"type": "hold_floor", "cfg": {"days": "≥5日", "rule": "持有未满不可卖"}},
                           {"type": "btparam", "cfg": {"fee": "万2.5+印花"}}],
                 "edges": []},
            ],
        },
    ],
    "m10_attribution": [
        {
            "group_name": "把赚亏说清楚",
            "group_note": "回测不只给一个收益数，拆清赚亏到底来自哪儿、是不是真本事",
            "items": [
                {"key": "ret-attr", "name": "收益来源拆解", "desc": "回测后拆解赚亏来自哪几只票、靠选股还是择时", "icon": "🔍",
                 "nodes": [{"type": "btperf", "cfg": {"metric": "年化,夏普,回撤"}},
                           {"type": "factor_attr", "cfg": {"factor": "多空组合", "metric": "因子收益", "period": "近3年"}}],
                 "edges": []},
                {"key": "vs-bench", "name": "跟大盘比真假", "desc": "直接和沪深300比，看是真跑赢还是市场抬轿子", "icon": "📊",
                 "nodes": [{"type": "bench", "cfg": {"benchmark": "沪深300", "excess": "年化超额", "infoRatio": "信息比率"}},
                           {"type": "btperf", "cfg": {"metric": "年化,夏普,回撤"}}],
                 "edges": [["bench", "btperf", "backtest"]]},
            ],
        },
    ],
    "m11_data_governance": [
        {
            "group_name": "数据不可信就不碰",
            "group_note": "把未来函数、幸存者偏差这些隐性作弊拦在门外，回测才作数",
            "items": [
                {"key": "no-future", "name": "未来函数免疫", "desc": "全量扫描有没有用到未来数据，有就自动拦截修复", "icon": "🛡",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "lookahead_gate", "cfg": {"scan": "全因子", "fix": "重排对齐", "block": "违规拦截"}}],
                 "edges": []},
                {"key": "no-survival", "name": "幸存者偏差免疫", "desc": "用历史时点快照，把退市/ST 的都算进去，别只留活口", "icon": "🧟",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "survival_bias", "cfg": {"universe": "全部历史成分", "survivor": "剔除退市", "method": "时点快照"}}],
                 "edges": []},
            ],
        },
        {
            "group_name": "口径要一致",
            "group_note": "财报、价格用对时点，前复权/真实价各司其职，账目才对得上",
            "items": [
                {"key": "pit", "name": "PIT 时点对齐", "desc": "用财报披露日能拿到的数据，不用事后修正过的", "icon": "📅",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "pit_align", "cfg": {"align": "财报披露日", "point": "时点对齐", "lag": "防未来"}}],
                 "edges": []},
                {"key": "dual-price", "name": "价格双轨制", "desc": "打分用前复权、算盈亏用真实价，误差不串线", "icon": "💱",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "backalign", "cfg": {"align": "发布时间对齐", "prevent": "未来数据", "method": "时点对齐"}}],
                 "edges": []},
            ],
        },
    ],
    "m12_multi_strategy": [
        {
            "group_name": "把几套策略组起来",
            "group_note": "多策略组合要真分散，别几套一起同涨同跌",
            "items": [
                {"key": "strat-rp", "name": "风险平价组合", "desc": "按各策略风险贡献均衡配钱，真分散不赌一个", "icon": "⚖️",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "position", "cfg": {"method": "风险平价", "assets": "全持仓", "maxTotal": "100%"}},
                           {"type": "riskbudget", "cfg": {"budget": "等风险贡献", "targetVola": "15%", "rebalance": "月度"}}],
                 "edges": [["data", "position", "data"], ["position", "riskbudget", "pos"]]},
                {"key": "strat-corr", "name": "相关性约束", "desc": "监测各策略两两相关过头就提醒，别做重复押注", "icon": "🧬",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "strat_corr", "cfg": {"metric": "相关系数", "threshold": ">0.7提醒", "dim": "策略两两"}}],
                 "edges": []},
            ],
        },
        {
            "group_name": "组合别翻车",
            "group_note": "回撤、极端波动、带病策略都要有兜底，保住组合本金",
            "items": [
                {"key": "port-dd", "name": "组合回撤熔断", "desc": "组合回撤超限自动降仓，保住本金等回撤修复", "icon": "🛟",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "port_ddguard", "cfg": {"drawdown": "回撤>15%", "action": "降仓", "recover": "回撤修复"}}],
                 "edges": []},
                {"key": "circuit", "name": "极端熔断", "desc": "单日大跌超阈值暂停买入，次日冷却后恢复", "icon": "🔥",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "port_circuit", "cfg": {"trigger": "单日跌>5%", "action": "暂停买入", "cooldown": "次日恢复"}}],
                 "edges": []},
                {"key": "strat-gate", "name": "策略准入门槛", "desc": "新策略回测不达标不让进组合，防带病入场", "icon": "🚪",
                 "nodes": [{"type": "data", "cfg": {"code": "000300.SH", "pool": "沪深300"}},
                           {"type": "strat_gate", "cfg": {"criteria": "回测达标", "gate": "IC/回撤/换手", "block": "不达标拦截"}}],
                 "edges": []},
            ],
        },
    ],
}


# ==================== 建表 ====================

def init_schema(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS 模块管理")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.模块 (
            模块ID     VARCHAR PRIMARY KEY,
            模块号     VARCHAR,
            名称       VARCHAR,
            一句话职责 VARCHAR,
            所属层     VARCHAR,
            做法数     INTEGER,
            组件数     INTEGER,
            状态       VARCHAR,
            版本       VARCHAR,
            阈值JSON   VARCHAR,
            更新时间   TIMESTAMP,
            创建时间   TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.做法 (
            做法ID VARCHAR PRIMARY KEY,
            模块ID VARCHAR,
            做法族   VARCHAR,
            编号     VARCHAR,
            名称   VARCHAR,
            目标   VARCHAR,
            白话   VARCHAR,
            输出   VARCHAR,
            流程图JSON VARCHAR,
            版本     VARCHAR,
            状态   VARCHAR,
            更新时间 TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.做法族 (
            做法族ID VARCHAR PRIMARY KEY,
            模块ID   VARCHAR,
            字母     VARCHAR,
            名称     VARCHAR,
            说明     VARCHAR,
            做法数   INTEGER,
            状态     VARCHAR,
            更新时间 TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.组件 (
            组件type VARCHAR PRIMARY KEY,
            模块ID   VARCHAR,
            名称     VARCHAR,
            类别     VARCHAR,
            版本     VARCHAR,
            端口入JSON VARCHAR,
            端口出JSON VARCHAR,
            状态     VARCHAR,
            更新时间 TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.流转记录 (
            记录ID VARCHAR PRIMARY KEY,
            对象ID VARCHAR,
            原状态 VARCHAR,
            新状态 VARCHAR,
            备注 VARCHAR,
            时间 TIMESTAMP
        )
        """
    )
    # 幂等迁移：为旧版「做法」表补齐 IT-006 三层分类所需列
    for col, ddl in [
        ("做法族", "VARCHAR"), ("编号", "VARCHAR"), ("目标", "VARCHAR"),
        ("白话", "VARCHAR"), ("输出", "VARCHAR"), ("流程图JSON", "VARCHAR"),
        ("版本", "VARCHAR"),  # J-02：做法模板版本锚点
    ]:
        try:
            con.execute(f"ALTER TABLE 模块管理.做法 ADD COLUMN IF NOT EXISTS {col} {ddl}")
        except Exception:  # noqa: BLE001
            pass
    # J-02：存量做法补「初始基线版本」回填（幂等，仅空/缺版本列时回填 1.0.0）
    try:
        con.execute(
            "UPDATE 模块管理.做法 SET 版本='1.0.0' WHERE 版本 IS NULL OR TRIM(版本)=''"
        )
    except Exception:  # noqa: BLE001
        pass


# ==================== 种子数据（幂等） ====================

@_locked
def _seed_registry():
    con = None
    try:
        con = _connect()
        init_schema(con)
        nowt = _now()

        # 1) 模块 + 做法族 + 做法（三层分类，来自 IT-006）
        from . import it006
        for mid, no, name, layer, desc, default_practices in MODULES:
            con.execute(
                """
                INSERT INTO 模块管理.模块
                (模块ID, 模块号, 名称, 一句话职责, 所属层, 做法数, 组件数, 状态, 版本, 阈值JSON, 更新时间, 创建时间)
                VALUES (?, ?, ?, ?, ?, ?, 0, 'draft', '1.0.0', 'null', ?, ?)
                ON CONFLICT (模块ID) DO UPDATE SET
                  模块号=excluded.模块号, 名称=excluded.名称, 一句话职责=excluded.一句话职责,
                  所属层=excluded.所属层, 更新时间=excluded.更新时间
                """,
                [mid, no, name, desc, layer, len(default_practices), nowt, nowt],
            )
            # 该模块的 IT-006 做法族树
            tree = it006.module_tree(mid)
            for fam in tree.get("families", []):
                fid = f"{mid}:族:{fam['letter']}"
                con.execute(
                    """
                    INSERT INTO 模块管理.做法族 (做法族ID, 模块ID, 字母, 名称, 说明, 做法数, 状态, 更新时间)
                    VALUES (?, ?, ?, ?, ?, ?, 'registered', ?)
                    ON CONFLICT (做法族ID) DO UPDATE SET
                      名称=excluded.名称, 说明=excluded.说明, 做法数=excluded.做法数, 更新时间=excluded.更新时间
                    """,
                    [fid, mid, fam["letter"], fam["name"], fam["desc"], fam["practiceCount"], nowt],
                )
                for p in fam["practices"]:
                    pid = f"{mid}:做法:{fam['letter']}:{p['idx']}"
                    tpl = p.get("template", {})
                    con.execute(
                        """
                        INSERT INTO 模块管理.做法
                        (做法ID, 模块ID, 做法族, 编号, 名称, 目标, 白话, 输出, 流程图JSON, 版本, 状态, 更新时间)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '1.0.0', 'registered', ?)
                        ON CONFLICT (做法ID) DO UPDATE SET
                          做法族=excluded.做法族, 编号=excluded.编号, 名称=excluded.名称,
                          目标=excluded.目标, 白话=excluded.白话, 输出=excluded.输出,
                          流程图JSON=excluded.流程图JSON, 更新时间=excluded.更新时间
                        """,
                        [pid, mid, fam["letter"], str(p["idx"]), p["name"], p["goal"],
                         p["plain"], p["output"], json.dumps(tpl, ensure_ascii=False), nowt],
                    )

        # 1.5) 幂等清理：删除早期迭代遗留的「空做法族/空编号」脏做法，保证做法数与 IT-006 的 293 一致
        con.execute(
            "DELETE FROM 模块管理.做法 WHERE 做法族 IS NULL OR 做法族='' OR 编号 IS NULL OR 编号=''"
        )

        # 2) 组件映射（按类别 → 模块），含 IT-006 需扩库新建组件注册
        # 优先用 it006 自带 _mid（权威归属），避免按类别误归（如 m09/m11 组件被音到同类别模块）
        _NEW_COMP_MID = {c[0]: c[3] for c in it006.all_new_components()}
        catalog = list(_COMPONENT_CATALOG)
        catalog += [(c[0], c[1], c[2]) for c in it006.all_new_components()
                    if c[0] not in {x[0] for x in catalog}]
        comp_count = {}
        for ctype, cname, ccat in catalog:
            mid = _NEW_COMP_MID.get(ctype) or CAT_MODULE_MAP.get(ccat) or _new_comp_module(ccat)
            if not mid:
                continue
            comp_count[mid] = comp_count.get(mid, 0) + 1
            con.execute(
                """
                INSERT INTO 模块管理.组件
                (组件type, 模块ID, 名称, 类别, 版本, 端口入JSON, 端口出JSON, 状态, 更新时间)
                VALUES (?, ?, ?, ?, '1.0.0', '[]', '[]', 'registered', ?)
                ON CONFLICT (组件type) DO UPDATE SET
                  模块ID=excluded.模块ID, 名称=excluded.名称, 类别=excluded.类别, 更新时间=excluded.更新时间
                """,
                [ctype, mid, cname, ccat, nowt],
            )

        # 3) 回填组件数 + 做法数（幂等：以实际注册为准）
        for mid, cnt in comp_count.items():
            con.execute(
                "UPDATE 模块管理.模块 SET 组件数=?, 更新时间=? WHERE 模块ID=?",
                [cnt, nowt, mid],
            )
        for mid, no, name, layer, desc, default_practices in MODULES:
            prac_cnt = con.execute(
                "SELECT COUNT(*) FROM 模块管理.做法 WHERE 模块ID=?", [mid]
            ).fetchone()[0]
            con.execute(
                "UPDATE 模块管理.模块 SET 做法数=?, 更新时间=? WHERE 模块ID=?",
                [prac_cnt, nowt, mid],
            )

        con.commit()
        return {"success": True, "modules": len(MODULES), "components": sum(comp_count.values())}
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _new_comp_module(ccat):
    """新建组件类别 → 归属模块（无独立类别映射时所用）。"""
    return CAT_MODULE_MAP.get(ccat)


_registry_seeded = False


def ensure_registry():
    """幂等种子：仅进程首次真正入库，后续读取直接返回。

    此前每次 /registry /tree /detail 读取都触发 _seed_registry() 全量重建
    IT-006 做法树 + 数百条 upsert（实测约 1.9s），是模块中心加载慢的最大根因。
    改为进程内只种一次；若模块数与权威 MODULES 不一致（如新增模块/脏数据）才重种。
    """
    global _registry_seeded
    if _registry_seeded:
        return True
    con = None
    seeded_cnt = 0
    try:
        con = _connect()
        init_schema(con)
        seeded_cnt = con.execute("SELECT COUNT(*) FROM 模块管理.模块").fetchone()[0]
    except Exception:  # noqa: BLE001
        return False
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass
    if seeded_cnt != len(MODULES):
        res = _seed_registry()
        if not res.get("success"):
            return False
    _registry_seeded = True
    return True


# ==================== 组件三本账对账（P0-B · IT-016） ====================

def _authoritative_component_set(con):
    """读取权威组件表「模块管理.组件」的组件type集合（无表时回退到内存目录）。"""
    try:
        return set(
            r[0]
            for r in con.execute("SELECT 组件type FROM 模块管理.组件").fetchall()
        )
    except Exception:  # noqa: BLE001
        return {t for t, _, _ in _COMPONENT_CATALOG}


@_locked
def reconcile_frontend_catalog(frontend=()):
    """对账前端目录与后端权威组件表。
    frontend: [{type,cat,name}]（前端 C_MODULES 产物）。
    返回 {ok, total, registered, unregistered:[...], 解释}：unregistered 即账外组件，
    前端摆了、后端权威表里没有，属于"账外/幽灵组件"，需一键补注册。
    """
    con = None
    try:
        con = _connect()
        authoritative = _authoritative_component_set(con)
        if not isinstance(frontend, (list, tuple)):
            frontend = []
        alltypes = {x.get("type") for x in frontend if x and x.get("type")}
        unreg = [x for x in frontend if x and x.get("type") not in authoritative]
        return {
            "success": True,
            "total": len(alltypes),
            "registered": len(alltypes) - len(unreg),
            "unregistered": len(unreg),
            "unregistered_items": unreg,
            "explain": (
                "账外组件是指前端组件库里有、但后端「模块管理.组件」权威表里没有的组件。"
                "它们在画布上可以被摆放，但后端尚无权威登记，回测时可能不真实生效——属于必须补齐的一本账。"
                if unreg else "前端目录与后端权威组件表完全对齐，无账外组件。"
            ),
        }
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def apply_reconcile_frontend(frontend=()):
    """一键补注册：把账外组件补录进权威组件表「模块管理.组件」（幂等）。
    归属模块按 IT-006 权威映射或类别→模块映射兜底。
    返回 {success, added:[...], skipped:[...]}。
    """
    con = None
    try:
        from . import it006
        mid_override = {c[0]: c[3] for c in it006.all_new_components()}
    except Exception:  # noqa: BLE001
        mid_override = {}
    con = None
    try:
        con = _connect()
        authoritative = _authoritative_component_set(con)
        nowt = _now()
        added, skipped = [], []
        for x in frontend or []:
            if not x or not x.get("type"):
                continue
            ctype = x["type"]
            cname = x.get("name") or ctype
            ccat = x.get("cat") or ""
            if ctype in authoritative:
                skipped.append(ctype)
                continue
            mid = (mid_override.get(ctype)
                   or CAT_MODULE_MAP.get(ccat)
                   or _new_comp_module(ccat))
            if not mid:
                # 无归属模块也能登记，state=orphan 留痕，绝不丢
                mid = ""
            con.execute(
                """
                INSERT INTO 模块管理.组件
                (组件type, 模块ID, 名称, 类别, 版本, 端口入JSON, 端口出JSON, 状态, 更新时间)
                VALUES (?, ?, ?, ?, '1.0.0', '[]', '[]', 'orphan', ?)
                ON CONFLICT (组件type) DO UPDATE SET
                  模块ID=excluded.模块ID, 名称=excluded.名称, 类别=excluded.类别, 更新时间=excluded.更新时间
                """,
                [ctype, mid, cname, ccat, nowt],
            )
            added.append({"type": ctype, "name": cname, "cat": ccat, "moduleId": mid})
        con.commit()
        return {
            "success": True,
            "added": added,
            "skipped": skipped,
            "added_count": len(added),
            "explain": f"已补录 {len(added)} 个账外组件进权威表，{len(skipped)} 个已存在无需重复。",
        }
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# ==================== 注册中心查询 ====================

def _module_gate_overall(module_id):
    """查某模块最新闸门状态（红黄绿），复用于列表健康度。"""
    try:
        from ..gate.store import get_latest
        latest = get_latest("module", module_id)
        if isinstance(latest, dict):
            return latest
    except Exception:  # noqa: BLE001
        pass
    return {}


def _precheck_map():
    """读全部模块前置质量 → {moduleId: item}（组件健康度聚合，非回测）。"""
    try:
        from . import module_precheck
        res = module_precheck.get_all()
        return {it["moduleId"]: it for it in (res.get("items") or [])}
    except Exception:  # noqa: BLE001
        return {}


@_locked
def list_modules():
    """注册中心台账：12 模块 + 健康度 + 引用数 + 最新闸门状态。

    IT-031 性能：单连接一趟读——引用整表只扫一次、闸门批量查一次、种子进程内只种一次，
    替代原"逐模块各开库连接 + 重复整表扫描 + 每次全量重建种子"造成的约 2s 加载延迟。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        ensure_registry()
        rows = con.execute(
            "SELECT 模块ID, 模块号, 名称, 一句话职责, 所属层, 做法数, 组件数, 状态, 版本, 更新时间, 创建时间 "
            "FROM 模块管理.模块 ORDER BY 模块号"
        ).fetchall()
        cols = [d[0] for d in con.description]
        mids = [r[0] for r in rows]
        refcounts = _count_references_all(con, mids)
        gate_map = _batch_gate_overall_with(con, mids)
        pre = _precheck_map()
        out = []
        for r in rows:
            d = dict(zip(cols, r))
            mid = d.pop("模块ID")
            d["moduleId"] = mid
            d["moduleNo"] = d.pop("模块号")
            d["name"] = d.pop("名称")
            d["desc"] = d.pop("一句话职责")
            d["layer"] = d.pop("所属层")
            d["practiceCount"] = d.pop("做法数")
            d["componentCount"] = d.pop("组件数")
            d["status"] = d.pop("状态")
            d["version"] = d.pop("版本")
            d["updatedAt"] = _fmt(d.pop("更新时间"))
            d["createdAt"] = _fmt(d.pop("创建时间"))
            d["referencedBy"] = refcounts.get(mid, 0)
            d["gateLatest"] = gate_map.get(mid, {})
            d["statusName"] = MODULE_STATES.get(d["status"], d["status"])
            d["precheck"] = pre.get(mid, {})
            out.append(d)
        return {"success": True, "items": out}
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "items": []}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def module_palette():
    """模块拖拽调色板（IT-032）：给画布「新手引导整模块机架 / 连线释放模块选择器」用。

    返回全部 12 模块（不限已验证，仅供草稿搭建），并附整模块可复用模板（nodes/edges）、
    闸门红黄绿、生命周期状态、所属层与拖拽元信息。前端据此渲染模块卡片并整块落进画布。
    crossCutting 模块（无独立画布组件）不参与拖拽/连线。
    """
    res = list_modules()
    if not res.get("success"):
        return res
    items = []
    trees = _batch_module_trees([m["moduleId"] for m in res.get("items") or [] if m.get("moduleId")])
    for m in res.get("items") or []:
        mid = m["moduleId"]
        nodes = _MODULE_TEMPLATE_NODES.get(mid, [])
        edges = _MODULE_TEMPLATE_EDGES.get(mid, [])
        items.append({
            "moduleId": mid,
            "moduleNo": m.get("moduleNo", ""),
            "name": m.get("name", ""),
            "desc": m.get("desc", ""),
            "layer": m.get("layer", ""),
            "status": m.get("status", ""),
            "statusName": m.get("statusName", ""),
            "reusable": m.get("status") in ("validated", "stored"),
            "componentCount": m.get("componentCount", 0),
            "practiceCount": m.get("practiceCount", 0),
            "gate": m.get("gateLatest", {}),
            "crossCutting": not nodes,
            "nodes": nodes,
            "edges": edges,
            "presets": _MODULE_PRESETS.get(mid, []),
            # IT-034：做法树（完整「分类→子模块」），供机架全量展示 + 按做法拖入画布
            "tree": trees.get(mid, {"families": []}),
        })
    return {"success": True, "items": items}


def _batch_module_trees(module_ids):
    """一次连接批量取多模块的「做法族→做法」树，供机架全量展示。

    复用 module_tree 的数据口径（IT-006 做法族/做法表），但单连接只扫一次、
    只取做法拖拽/展示所需字段（idx/name/goal/plain/template），不重复组装 flow
    （flow 仅模块详情页用，运行重以列表精简件）。返回 {moduleId: {families:[...]}}。
    """
    if not module_ids:
        return {}
    con = None
    try:
        con = _connect()
        init_schema(con)
        ensure_registry()
        out = {mid: {"families": []} for mid in module_ids}
        ids = ",".join("?" * len(module_ids))
        rows = con.execute(
            f"SELECT 模块ID, 做法族ID, 字母, 名称, 说明, 做法数 FROM 模块管理.做法族 "
            f"WHERE 模块ID IN ({ids}) ORDER BY 模块ID, 字母", module_ids
        ).fetchall()
        fams_by_module = {}
        for r in rows:
            fams_by_module.setdefault(r[0], []).append(
                {"letter": r[2], "name": r[3], "desc": r[4],
                 "practiceCount": r[5], "practices": []})
        # 做法：按做法族聚合，带模板（节点类型数 + 节点类型列表）+ J-02 版本锚点
        p_rows = con.execute(
            f"SELECT 模块ID, 做法族, 编号, 名称, 目标, 白话, 流程图JSON, 版本 "
            f"FROM 模块管理.做法 WHERE 模块ID IN ({ids}) "
            f"ORDER BY 模块ID, 做法族, CASE WHEN 编号 GLOB '[0-9]*' THEN CAST(编号 AS INTEGER) ELSE 999999 END",
            module_ids
        ).fetchall()
        for p in p_rows:
            mid, fam, idx, name, goal, plain, tpl_json, version = p
            fams = fams_by_module.get(mid)
            if not fams:
                continue
            tpl = {}
            try:
                tpl = json.loads(tpl_json or "{}")
            except Exception:  # noqa: BLE001
                tpl = {}
            node_types = tpl.get("nodeTypes") or []
            practice = {
                "idx": idx, "name": name, "goal": goal, "plain": plain,
                "recipeId": f"{mid}:做法:{fam}:{idx}",  # J-02：做法模板唯一ID（作版本锚点血缘键）
                "version": str(version or "1.0.0"),      # J-02：当前做法模板版本
                "componentCount": len(node_types),
                "nodeTypes": node_types,
                "edges": tpl.get("edges", []) or [],
            }
            target = next((f for f in fams if f["letter"] == fam), None)
            (target or {}).setdefault("practices", []).append(practice)
        for mid, fams in fams_by_module.items():
            out[mid]["families"] = fams
        return out
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _count_references(con, module_id):
    """统计被多少条已入库策略引用（策略画布中出现属于该模块的组件）。"""
    try:
        rows = con.execute(
            "SELECT 节点JSON FROM 生命周期.策略 WHERE 状态 NOT IN ('draft','design')"
        ).fetchall()
    except Exception:  # noqa: BLE001
        return 0
    types = _module_comp_types(con, module_id)
    if not types:
        return 0
    tset = set(types)
    return sum(1 for r in rows if r[0] and (tset & set(_node_types(r[0]))))


def _count_references_all(con, module_ids):
    """多模块引用数一次扫清：策略表整表扫一次 + 组件表读一次 + 节点JSON遍历一次。
    原实现 _count_references 对每个模块各跑一次整表扫描（12 次）——IT-031 性能优化。
    语义与原实现完全一致（该模块任一组成组件出现在策略节点中即计 1 次）。
    """
    mids = [m for m in (module_ids or []) if m]
    if not mids:
        return {}
    counts = {m: 0 for m in mids}
    # 模块 -> 组件type 集合（一次读，替代 _module_comp_types 逐模块查）
    comp_types = {}
    try:
        comp_rows = con.execute(
            "SELECT 模块ID, 组件type FROM 模块管理.组件"
        ).fetchall()
    except Exception:  # noqa: BLE001
        comp_rows = []
    for mid, t in comp_rows:
        if mid in counts:
            comp_types.setdefault(mid, set()).add(t)
    try:
        rows = con.execute(
            "SELECT 节点JSON FROM 生命周期.策略 WHERE 状态 NOT IN ('draft','design')"
        ).fetchall()
    except Exception:  # noqa: BLE001
        rows = []
    for r in rows:
        nj = r[0]
        if not nj:
            continue
        try:
            types = set(n.get("type") for n in json.loads(nj))
        except Exception:  # noqa: BLE001
            continue
        if not types:
            continue
        for mid, tset in comp_types.items():
            if tset & types:
                counts[mid] += 1
    return counts


def _batch_gate_overall_with(con, module_ids):
    """批量查多模块最新闸门红黄绿（判定口径与 gate.store.get_latest 完全一致）。
    单连接两趟读（config / result），替代原实现对每模块各调 get_latest（各自开库连接）。
    """
    mids = [m for m in (module_ids or []) if m]
    if not mids:
        return {}
    try:
        from ..gate import store as gate_store
        gate_store._ensure_tables(con)  # 与 get_latest 内部 _conn 一致，保证闸门表存在
    except Exception:  # noqa: BLE001
        pass
    ph = ",".join(["?"] * len(mids))
    cfg = set()                          # (target_id, gate_id) 已启用配置
    result_pairs = set()                 # (target_id, gate_id) 已跑过结果
    latest = {}                          # (target_id, gate_id) -> (verdict, summary)
    try:
        for tid, gid in con.execute(
            f"SELECT DISTINCT target_id, gate_id FROM 闸门.gate_config "
            f"WHERE target_type='module' AND target_id IN ({ph}) AND enabled=TRUE",
            mids,
        ).fetchall():
            cfg.add((tid, gid))
    except Exception:  # noqa: BLE001
        pass
    try:
        rows = con.execute(
            f"SELECT target_id, gate_id, verdict, summary FROM 闸门.gate_result "
            f"WHERE target_type='module' AND target_id IN ({ph}) ORDER BY created_at DESC",
            mids,
        ).fetchall()
    except Exception:  # noqa: BLE001
        rows = []
    for tid, gid, v, s in rows:
        result_pairs.add((tid, gid))
        if (tid, gid) not in latest:      # ORDER BY created_at DESC → 首条即最新
            latest[(tid, gid)] = (v, s)
    out = {}
    for mid in mids:
        gate_ids = sorted({g for (t, g) in cfg if t == mid} | {g for (t, g) in result_pairs if t == mid})
        d = {}
        for gid in gate_ids:
            if (mid, gid) in latest:
                d[gid] = {"verdict": latest[(mid, gid)][0], "summary": latest[(mid, gid)][1]}
        out[mid] = d
    return out


def _node_types(nodes_json):
    try:
        return [n.get("type") for n in json.loads(nodes_json or "[]")]
    except Exception:  # noqa: BLE001
        return []


def _module_comp_types(con, module_id):
    try:
        rows = con.execute(
            "SELECT 组件type FROM 模块管理.组件 WHERE 模块ID=?", [module_id]
        ).fetchall()
        return [r[0] for r in rows]
    except Exception:  # noqa: BLE001
        return []


@_locked
def get_module(module_id):
    """模块详情：身份 + 组成(组件) + 做法 + 专属阀门配置 + 一键复用模板 + 引用。"""
    con = None
    try:
        con = _connect()
        init_schema(con)
        ensure_registry()
        row = con.execute(
            "SELECT 模块ID, 模块号, 名称, 一句话职责, 所属层, 做法数, 组件数, 状态, 版本, 阈值JSON, 更新时间, 创建时间 "
            "FROM 模块管理.模块 WHERE 模块ID=?", [module_id]
        ).fetchone()
        if not row:
            return {"success": False, "detail": f"未知模块：{module_id}"}
        cols = [d[0] for d in con.description]
        d = dict(zip(cols, row))
        mid = d.pop("模块ID")
        d["moduleId"] = mid
        d["moduleNo"] = d.pop("模块号")
        d["name"] = d.pop("名称")
        d["desc"] = d.pop("一句话职责")
        d["layer"] = d.pop("所属层")
        d["practiceCount"] = d.pop("做法数")
        d["componentCount"] = d.pop("组件数")
        d["status"] = d.pop("状态")
        d["statusName"] = MODULE_STATES.get(d["status"], d["status"])
        d["version"] = d.pop("版本")
        d["updatedAt"] = _fmt(d.pop("更新时间"))
        d["createdAt"] = _fmt(d.pop("创建时间"))

        # 组成：组件
        comps = con.execute(
            "SELECT 组件type, 名称, 类别, 版本 FROM 模块管理.组件 WHERE 模块ID=? ORDER BY 类别, 名称",
            [mid],
        ).fetchall()
        d["components"] = [
            {"type": c[0], "name": c[1], "cat": c[2], "version": c[3]} for c in comps
        ]
        # 跨模块闸门（无独立画布组件，由引擎/配置统一强制）
        d["crossCutting"] = len(d["components"]) == 0

        # 做法
        pracs = con.execute(
            "SELECT 名称, 描述, 状态 FROM 模块管理.做法 WHERE 模块ID=?", [mid]
        ).fetchall()
        d["practices"] = [{"name": p[0], "desc": p[1], "status": p[2]} for p in pracs]

        # 专属阀门配置
        d["gateConfig"] = _load_gate_config(mid)

        # 一键复用模板
        d["template"] = {
            "nodeTypes": _MODULE_TEMPLATE_NODES.get(mid, []),
            "edges": _MODULE_TEMPLATE_EDGES.get(mid, []),
        }

        # 引用与闸门
        d["referencedBy"] = _count_references(con, mid)
        d["gateLatest"] = _module_gate_overall(mid)
        d["precheck"] = _precheck_map().get(mid, {})
        return {"success": True, "item": d}
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def module_tree(module_id):
    """模块三层分类树：总模块 → 做法族 → 做法（含每种做法的组件组成图 + 模板 + 输出）。

    数据来自「模块管理.做法族 / 做法」表（IT-006 权威种子）。每种做法附：
      - flow：内部组件组成图（tag 现成/新建/通用 + 标签）
      - template：可载入画布的配方（nodeTypes + edges）
      - 健康度：该做法所含组件的健康度聚合（红黄绿），便于股民判断"这套做法干不干净"
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        ensure_registry()
        fam_rows = con.execute(
            "SELECT 做法族ID, 字母, 名称, 说明, 做法数 FROM 模块管理.做法族 "
            "WHERE 模块ID=? ORDER BY 字母", [module_id]
        ).fetchall()
        prac_rows = con.execute(
            "SELECT 做法ID, 做法族, 编号, 名称, 目标, 白话, 输出, 流程图JSON "
            "FROM 模块管理.做法 WHERE 模块ID=? "
            "ORDER BY 做法族, CASE WHEN 编号 GLOB '[0-9]*' THEN CAST(编号 AS INTEGER) ELSE 999999 END",
            [module_id]
        ).fetchall()
        # 组件级健康：逐组件 7 维聚合（组件体检明细最新 report 为唯一真源）
        comp_health_map = _comp_health_map()
        # 模块级健康：做法无独立组件组成时的回退基准
        mod_health = _practice_comp_health(module_id) or _default_comp_health()
        from . import module_precheck  # noqa: F401  (复用 _worst 做做法聚合)
        pracs_by_fam = {}
        new_types = _it006_new_types()
        for pr in prac_rows:
            letter = pr[1]
            tpl_json = pr[7] or "{}"
            try:
                tpl = json.loads(tpl_json)
            except Exception:  # noqa: BLE001
                tpl = {}
            node_types = tpl.get("nodeTypes") or []
            # 组件组成图：由模板 nodeTypes 重建，标注现成/新建 + 逐组件健康（组件级逐项）
            flow = []
            for t in node_types:
                ch = comp_health_map.get(t) or _default_comp_health()
                flow.append({"type": t, "tag": ("new" if t in new_types else "ex"),
                             "name": _comp_display_name(t), "health": ch})
            # 做法健康 = 组成组件健康最差；无组件组成回退模块级 overall
            if flow:
                prac_health = _health_dict(
                    module_precheck._worst([f["health"]["overall"] for f in flow]),
                    _PRAC_DETAIL)
            else:
                prac_health = mod_health
            pracs_by_fam.setdefault(letter, []).append({
                "idx": pr[2], "name": pr[3], "goal": pr[4], "plain": pr[5],
                "output": pr[6], "template": tpl, "flow": flow,
                "health": prac_health,
            })
        families = []
        for fr in fam_rows:
            letter = fr[1]
            families.append({
                "letter": letter, "name": fr[2], "desc": fr[3],
                "practiceCount": fr[4],
                "practices": pracs_by_fam.get(letter, []),
            })
        return {"success": True, "moduleId": module_id, "families": families}
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "families": []}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def practice_reuse(module_id, family_letter, practice_idx):
    """按做法一键复用：返回该做法的画布组件配方（nodes + edges）+ 白话说明。

    与模块级一键复用不同，这里以「具体做法」为粒度载入，满足"每个做法都可快速载入画布配置"。
    不要求模块已验证——做法本身是组成积木，可直接拖进画布配置（D9 门槛在模块入库时强制）。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        ensure_registry()
        mod = con.execute(
            "SELECT 名称, 状态 FROM 模块管理.模块 WHERE 模块ID=?", [module_id]
        ).fetchone()
        mod_name = mod[0] if mod else module_id
        row = con.execute(
            "SELECT 名称, 目标, 白话, 输出, 流程图JSON FROM 模块管理.做法 "
            "WHERE 模块ID=? AND 做法族=? AND 编号=?",
            [module_id, family_letter, str(practice_idx)]
        ).fetchone()
        if not row:
            return {"success": False, "detail": "未找到该做法，请刷新后重试。"}
        tpl = json.loads(row[4] or "{}")
        return {
            "success": True,
            "moduleId": module_id, "moduleName": mod_name,
            "family": family_letter,
            "idx": str(practice_idx), "name": row[0], "goal": row[1],
            "plain": row[2], "output": row[3],
            "nodes": tpl.get("nodeTypes", []), "edges": tpl.get("edges", []),
        }
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _it006_new_types():
    """IT-006 需扩库新建组件的 type 集合（用于做法组成图标"新建"）。"""
    try:
        from . import it006
        return {c[0] for c in it006.all_new_components()}
    except Exception:  # noqa: BLE001
        return set()


def _comp_display_name(ctype):
    """组件 type → 展示名（优先组件目录，其次新建组件，最后回退 type）。"""
    for t, nm, _cat in _COMPONENT_CATALOG:
        if t == ctype:
            return nm
    try:
        from . import it006
        for t, nm, _cat, _mid in it006.all_new_components():
            if t == ctype:
                return nm
    except Exception:  # noqa: BLE001
        pass
    return ctype


# 组件级健康状态字与颜色（与前端组件级红黄绿约定一致）
_HEALTH_K = {"ok": "达标", "warn": "需关注", "err": "不过关", "na": "未体检"}
_HEALTH_C = {"ok": "#1E8A5A", "warn": "#B26B00", "err": "#C43A3A", "na": "#8A93A3"}
# 做法聚合 / 模块回退 的白话结论
_PRAC_DETAIL = {
    "ok": "该做法组成组件的健康度全绿",
    "warn": "该做法部分组成组件健康度需关注（有黄灯项）",
    "err": "该做法有组成组件健康度不过关，请先修复组件",
    "na": "该做法尚未体检",
}
_MOD_DETAIL = {
    "ok": "该做法所属模块的组件健康度全绿",
    "warn": "该做法所属模块的组件健康度需关注（有黄灯项）",
    "err": "该做法所属模块的组件健康度不过关，请先修复组件",
    "na": "该做法所属模块尚未体检",
}


def _default_comp_health():
    """无任何体检数据的组件兜底健康（按 ok 算，不冤枉）。"""
    return {"overall": "ok", "k": "达标", "c": "#1E8A5A",
            "detail": "该组件七维健康全绿"}


def _health_dict(overall, detail_map):
    """overall → 标准健康结构 {overall, k, c, detail}。"""
    overall = overall if overall in _HEALTH_C else "na"
    return {"overall": overall, "k": _HEALTH_K[overall],
            "c": _HEALTH_C[overall],
            "detail": detail_map.get(overall, detail_map.get("na", ""))}


@_locked
def _comp_health_map():
    """组件 type → 组件级健康 {overall, k, c, detail}（逐组件 7 维聚合）。

    数据源：组件体检明细最新 report（复用 module_precheck._latest_comp_health）。
      - overall：该组件 7 维最差（err>warn>ok>na）；无任何体检数据的组件按 ok 算，不冤枉。
      - k：中文状态字（达标/需关注/不过关/未体检）
      - c：颜色红黄绿
      - detail：逐维白话，只列非 ok 维；全 ok 写"该组件七维健康全绿"
    """
    from . import module_precheck
    con = None
    try:
        con = _connect()
        health = module_precheck._latest_comp_health(con)
    except Exception:  # noqa: BLE001
        health = {}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass
    _DIMS = module_precheck._DIMS
    _DIM_CN = module_precheck._DIM_CN
    _SW = {"ok": "正常", "warn": "警告", "err": "异常", "na": "不适用"}
    out = {}
    for ctype, dims in health.items():
        states = [dims.get(d, "ok") for d in _DIMS]
        worst = module_precheck._worst(states)
        parts = []
        for d in _DIMS:
            st = dims.get(d, "ok")
            if st == "ok":
                continue
            cn = _DIM_CN[d]
            sw = _SW.get(st, "未知")
            if st == "warn":
                parts.append(f"{cn}:{sw}(有组件未达标)")
            else:
                parts.append(f"{cn}:{sw}")
        detail = "该组件七维健康全绿" if not parts else " · ".join(parts)
        out[ctype] = {"overall": worst, "k": _HEALTH_K.get(worst, "未体检"),
                      "c": _HEALTH_C.get(worst, _HEALTH_C["na"]), "detail": detail}
    return out


def _practice_comp_health(module_id):
    """模块级组件健康聚合（做法无组件组成时的回退基准）。

    复用 module_precheck 模块层前置质量（组件七维健康聚到模块层），作为
    "该做法没有独立组件组成图"时做法健康度的兜底结论。
    返回单条 {overall, k, c, detail}；无数据返回 None。
    """
    try:
        from . import module_precheck
        one = module_precheck.get_one(module_id)
        item = (one or {}).get("item") if isinstance(one, dict) else None
        overall = (item or {}).get("overall") if item else None
        if not overall:
            allres = module_precheck.compute_all()
            for it in (allres.get("items") or []):
                if it.get("moduleId") == module_id:
                    overall = it.get("overall")
                    break
        if not overall:
            return None
        return _health_dict(overall, _MOD_DETAIL)
    except Exception:  # noqa: BLE001
        return None


def _load_gate_config(module_id):
    """读模块专属闸门配置模板（module_gates/{module_id}.json）。"""
    try:
        from ..gate.config import load_gate_config
        cfg = load_gate_config(module_id)
        if not cfg:
            return {"module_id": module_id, "gates": []}
        return cfg
    except Exception:  # noqa: BLE001
        return {"module_id": module_id, "gates": []}


# ==================== 生命周期 + 闸门拦截 ====================

@_locked
def set_module_state(module_id, state, note=""):
    """更新模块生命周期状态，带 D9 准入门槛 + 闸门拦截 + 审计留痕。

    门槛（与 IT-009 状态机对齐）：
      configured：模块须已注册至少一个组件（组成完整）
      validated：模块专属闸门整体不为 fail（可进下一步）
      stored：模块专属闸门整体全绿（pass 才入库）
      retired：任意状态可淘汰
    """
    if state not in MODULE_STATES:
        return {"success": False, "detail": f"非法模块状态：{state}"}
    con = None
    try:
        con = _connect()
        init_schema(con)
        ensure_registry()
        row = con.execute(
            "SELECT 状态, 组件数, 做法数 FROM 模块管理.模块 WHERE 模块ID=?", [module_id]
        ).fetchone()
        old = (row[0] if row else None) or "draft"
        comp_cnt = row[1] if (row and row[1] is not None) else 0
        prac_cnt = row[2] if (row and row[2] is not None) else 0
        if not _can_transit(old, state):
            return {"success": False,
                    "detail": f"非法流转：模块当前为「{MODULE_STATES.get(old, old)}」，不能直接转为「{MODULE_STATES.get(state, state)}」",
                    "from": old, "to": state}

        # D9 准入门槛
        # "已配置" = 模块有可用组成：组件 >0，或（跨模块闸门，如换手成本/数据治理）由做法+引擎强制构成
        if state == "configured" and (comp_cnt == 0 and prac_cnt == 0):
            return {"success": False,
                    "detail": "模块既无组件也无既定做法，组成不完整，暂不能标记「已配置」。",
                    "from": old, "to": state}
        if state in ("validated", "stored"):
            if comp_cnt == 0 and prac_cnt == 0:
                return {"success": False,
                        "detail": "模块既无组件也无既定做法，无法验证，请先补齐组成。",
                        "from": old, "to": state}
            # 跑模块专属闸门作为准入裁判
            gate_res = _run_module_gate_for_lifecycle(module_id)
            overall = gate_res.get("overall", "warn")
            if state == "validated" and overall == "fail":
                return {"success": False,
                        "detail": f"模块专属闸门不过关，暂不能标记「已验证」：{gate_res.get('detail', '')}".strip(),
                        "from": old, "to": state, "gate_blocked": True, "gate": gate_res}
            if state == "stored" and overall != "pass":
                return {"success": False,
                        "detail": f"入库须模块专属闸门全绿，当前未达标：{gate_res.get('detail', '')}".strip(),
                        "from": old, "to": state, "gate_blocked": True, "gate": gate_res}

        con.execute(
            "UPDATE 模块管理.模块 SET 状态=?, 更新时间=? WHERE 模块ID=?", [state, _now(), module_id]
        )
        con.execute(
            "INSERT INTO 模块管理.流转记录 (记录ID, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?)",
            [str(uuid.uuid4()), module_id, old, state, note or "", _now()],
        )
        con.commit()
        return {"success": True, "moduleId": module_id, "from": old, "to": state}
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _run_module_gate_for_lifecycle(module_id):
    """生命周期准入跑模块专属闸门（复用 GateEngine.run_for_module，留痕）。"""
    try:
        from ..gate import GateEngine
        return GateEngine().run_for_module(module_id, "module", module_id, {}, "lifecycle")
    except Exception as e:  # noqa: BLE001
        return {"overall": "warn", "gates": [], "detail": f"闸门引擎执行异常：{str(e)[:120]}"}


@_locked
def list_module_trail(module_id=None, limit=50):
    """模块生命周期审计流。"""
    con = None
    try:
        con = _connect()
        init_schema(con)
        sql = "SELECT 记录ID, 对象ID, 原状态, 新状态, 备注, 时间 FROM 模块管理.流转记录"
        params = []
        if module_id:
            sql += " WHERE 对象ID=?"
            params.append(module_id)
        sql += " ORDER BY 时间 DESC LIMIT ?"
        params.append(int(limit))
        rows = con.execute(sql, params).fetchall()
        cols = [d[0] for d in con.description]
        out = []
        for r in rows:
            d = dict(zip(cols, r))
            d["recordId"] = d.pop("记录ID")
            d["moduleId"] = d.pop("对象ID")
            d["from"] = d.pop("原状态")
            d["to"] = d.pop("新状态")
            d["note"] = d.pop("备注")
            d["time"] = _fmt(d.pop("时间"))
            out.append(d)
        return {"success": True, "items": out}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300], "items": []}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# ==================== 闸门中心 ====================

def run_module_gate(module_id, report=None, trigger_by="manual"):
    """闸门中心：对单个模块跑专属闸门（供模块管理页单独验证）。"""
    try:
        from ..gate import GateEngine
        return GateEngine().run_for_module(module_id, "module", module_id, report or {}, trigger_by)
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"overall": "warn", "gates": [], "detail": f"闸门引擎执行异常：{str(e)[:200]}"}


def module_gate_history(module_id, gate_id="", limit=20):
    """闸门中心：模块验证台账历史。"""
    try:
        from ..gate.store import get_history
        return get_history("module", module_id, gate_id, limit)
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def module_gate_latest(module_id):
    """闸门中心：模块最新红黄绿状态。"""
    try:
        from ..gate.store import get_latest
        latest = get_latest("module", module_id)
        return latest if isinstance(latest, dict) else {}
    except Exception as e:  # noqa: BLE001
        return {}


# ==================== 一键复用 / 批量模板 ====================

@_locked
def module_reuse(module_id):
    """一键复用：返回模块的画布组件组成（nodes + defaults + edges），供拖入画布。"""
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute(
            "SELECT 名称, 状态, 版本 FROM 模块管理.模块 WHERE 模块ID=?", [module_id]
        ).fetchone()
        if not row:
            return {"success": False, "detail": f"未知模块：{module_id}"}
        name, status, version = row[0], row[1], row[2]
        if status not in ("validated", "stored"):
            return {"success": False,
                    "detail": f"模块「{name}」当前为「{MODULE_STATES.get(status, status)}」，未验证不可一键复用，请先验证。",
                    "moduleId": module_id, "status": status}
        node_types = _MODULE_TEMPLATE_NODES.get(module_id, [])
        edges = _MODULE_TEMPLATE_EDGES.get(module_id, [])
        return {
            "success": True,
            "moduleId": module_id,
            "name": name,
            "version": version,
            "status": status,
            "nodes": node_types,
            "edges": edges,
        }
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def build_strategy_template(module_ids):
    """批量模板：把已验证模块组合拼成一条策略配方（nodes + edges）。

    返回一条可落入画布的完整策略骨架：数据源(data) → 各模块节点 → 回测验证(btperf)。
    仅接受已验证/已入库模块；未验证模块会被剔除并提示。
    输出格式与 /reuse 一致：nodes 为 type 字符串数组，edges 为 [fromType, toType, label] 数组，
    由前端 modLoadTemplate 按 type 落位成画布节点/边（colOf 按首个出现 type 定位）。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        ensure_registry()
        picked = []
        skipped = []
        for mid in module_ids or []:
            row = con.execute(
                "SELECT 名称, 状态 FROM 模块管理.模块 WHERE 模块ID=?", [mid]
            ).fetchone()
            if not row:
                skipped.append({"moduleId": mid, "reason": "未知模块"})
                continue
            if row[1] not in ("validated", "stored"):
                skipped.append({"moduleId": mid, "name": row[0], "reason": "未验证"})
                continue
            picked.append({"moduleId": mid, "name": row[0]})

        if not picked:
            return {"success": False, "detail": "没有可用的已验证模块组合，请先验证模块。", "skipped": skipped}

        # 固定数据源起点（type 字符串）
        nodes = ["data"]
        edges = []
        prev_type = None
        for m in picked:
            types = _MODULE_TEMPLATE_NODES.get(m["moduleId"], [])
            if not types:
                continue
            first_type = types[0]
            # 数据源或上一模块链尾 → 本模块链首，type 语义连线
            link_from = prev_type if prev_type else "data"
            edges.append([link_from, first_type, "data"])
            nodes.extend(types)
            prev_type = types[-1]
        # 回测收尾
        nodes.append("btperf")
        if prev_type:
            edges.append([prev_type, "btperf", "backtest"])

        return {
            "success": True,
            "modules": picked,
            "skipped": skipped,
            "nodes": nodes,
            "edges": edges,
        }
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# 端口契约（供一键复用前端连线校验，与前端 _PORT_IO 语义一致）
PORT_TYPES = ["data", "score", "timing", "pool", "risk", "pos", "signal", "order", "backtest", "runtime"]