"""IT-006 权威数据层：三层分类（总模块→做法族→做法）+ 每种做法的组件组成图。

- 从 data/it006_registry.json 加载 IT-006 穷举结果（12 模块 / 72 做法族 / 293 做法）。
- 提供「组件标签 → 画布组件 type」映射，把每种做法的内部组件组成图转成可载入画布的配方
  (nodeTypes + edges)，供前端一键复用载入画布配置。
- 提供 42 个需扩库新建组件的注册清单。

本模块只做「分类 + 组成图 + 映射」，不承载执行逻辑（执行走 component_data / gate 引擎）。
"""
import json
from pathlib import Path

_REG_FILE = Path(__file__).resolve().parents[3] / "data" / "it006_registry.json"


def load_it006():
    try:
        return json.loads(_REG_FILE.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return []


IT006_MODULES = load_it006()

# 模块id 与 IT-006 模块名 的对应（与 module_registry.MODULES 的 (module_id, 名称) 对齐）
MODULE_NAME_TO_ID = {
    "股票池模块": "m01_stockpool",
    "选股信号模块": "m02_selection_signal",
    "选股逻辑模块": "m03_selection_logic",
    "择时过滤模块": "m04_timing",
    "买卖规则模块": "m05_trade_rule",
    "仓位模块": "m06_position",
    "风控保护模块": "m07_risk_control",
    "数据与因子预处理模块": "m08_preprocess",
    "换手与成本控制模块": "m09_turnover_cost",
    "绩效归因与复盘模块": "m10_attribution",
    "数据接入与质量治理模块": "m11_data_governance",
    "多策略资金配置模块": "m12_multi_strategy",
}

# 模块固有"公共前置组件"（做法族通用剔除，如股票池的 ST 剔除）+ 模块核心数据源
MODULE_PREFIX_TYPE = {
    "m01_stockpool": ["data"],
    "m04_timing": ["data"],
    "m06_position": ["data"],
    "m08_preprocess": ["data"],
    "m11_data_governance": ["data"],
}

# ==================== 组件标签 → 画布组件 type ====================
# 来源于 IT-006 组成图里的 .pn 节点标签。能直接识别的放这里；未命中回落模块默认配方。
_LABEL_TO_TYPE = {
    # ---- 数据源 ----
    "全A行情": "data", "行情数据": "data", "原始行情": "data", "历史数据": "data",
    "财务季报 fin": "fin", "财务数据": "fin", "行业财务": "fin", "财务": "fin",
    "主力资金流 flow": "flow", "资金流": "flow",
    "指数": "index", "指数数据": "index", "指数选择 index": "index",
    "宏观数据 macro6": "macro6", "利率": "intrate", "汇率 fx": "fx",
    "北向持股 north": "north", "北向资金": "north",
    "融资融券 margin": "margin", "融资融券": "margin",
    "龙虎榜 lhb": "lhb", "涨停板 limitup": "limitup",
    "大宗交易 block": "block", "业绩预告": "perf6", "股东人数 holder": "holder",
    "限售解禁 unlock": "unlock", "回购事件": "buyback", "板块资金流": "sectfund",
    # ---- 股票池 ----
    "成分·沪深300": "constituent", "成分·中证500": "constituent",
    "成分·中证1000": "constituent", "成分·上证50": "constituent",
    "成分·创业板指": "constituent", "成分·科创50": "constituent",
    "成分·北证50": "constituent", "成分·中证800": "constituent",
    "成分·中证2000": "constituent", "成分股": "constituent",
    "单行业成分": "constituent", "强势行业成分": "constituent",
    "市值窄区间 mcap9": "mcap9", "市值": "mcap9", "市值≥50亿": "mcap9",
    "市值≥30亿": "mcap9", "市值≥500亿": "mcap9", "市值100~500亿": "mcap9",
    "市值20~80亿": "mcap9", "市值<20亿": "mcap9",
    "流动性": "lig", "流动性过滤 lig": "lig", "流动性剔除 liqdrop": "lig",
    "龙头过滤 leader": "leader", "龙头股": "leader",
    "突破新高 breakout": "breakout", "突破过滤 breakout": "breakout",
    "板块动量 rotate": "rotate", "动量轮动 rotate": "rotate",
    "ST剔除": "stfilter", "ST/停牌剔除": "stfilter",
    "ST/退市/停牌剔除 stfilter": "stfilter", "风险剔除 stfilter": "stfilter",
    "股息率≥3% divyield": "divyield", "PB<1 pbval": "pbval",
    "近期实施 buyback": "buyback", "上市30~180天 newissue": "newissue",
    # ---- 选股信号因子 ----
    "动量因子 momentum": "momentum", "动量": "momentum",
    "12月动量 mom12": "mom12", "残差动量 resmom": "resmom",
    "52周高 high52": "high52", "行业动量 indmom": "indmom",
    "动量波动 momvol": "momvol",
    "反转因子 reversal": "reversal",
    "特质波动 idvol": "idvol", "特质波动 rv9": "rv9", "波动因子 vol": "vol",
    "下行波动 downvol": "downvol", "收益偏度 skewret": "skewret",
    "偏度因子 volskew": "volskew", "峰度因子 kurt9": "kurt9",
    "价值因子 value": "value", "PB因子": "value", "股息因子 div": "div",
    "现金流价值 cashflow": "cashflow", "现金流因子 cashflow": "cashflow",
    "盈利因子 profit": "profit", "盈利": "profit", "盈利成长 profit": "profit",
    "质量因子 quality": "quality", "成长因子 growth": "growth",
    "应计因子 accrual": "accrual", "规模因子 size9": "size9",
    "换手因子 turn9": "turn9", "非流动性 illiq": "illiq",
    "北向因子 northf": "northf", "大单因子 bigorder": "bigorder",
    "MFI因子 mfi9": "mfi9", "资金动量 flowmom": "flowmom",
    "主动资金流 activeflow": "activeflow",
    "KDJ kdj": "kdj", "KDJ": "kdj", "CCI cci": "cci", "OBV obv": "obv",
    "BIAS bias": "bias", "ATR atr": "atr", "量价 pricevol": "pricevol",
    "缺口 gap": "gap", "均线多头 mabull": "mabull",
    # ---- 特征工程 / 机器学习 ----
    "标准化 norm": "norm", "z-score标准化 norm": "norm", "中位数标准化 norm": "norm",
    "去极值 winsor": "winsor", "分位数去极值 winsor": "winsor",
    "MAD去极值 winsor": "winsor", "σ去极值 winsor": "winsor",
    "中性化 neutral": "neutral", "行业中性化 neutral": "neutral",
    "市值中性化 neutral": "neutral", "双重中性化 neutral": "neutral",
    "正交化 orth": "orth", "PCA正交化 orth": "orth", "施密特正交 orth": "orth",
    "排序标准化 rank": "norm",
    "缺失值处理 missing": "missing", "缺失处理": "missing",
    "滞后对齐 lag": "lag", "滚动统计 rolling": "rolling",
    "因子分桶 bucket": "bucket", "市值分桶 bucket": "bucket",
    "行业分组 group": "group", "IC检验 ic_test": "ic_test",
    "因子合成 factor_merge": "factor_merge", "因子合成": "factor_merge",
    "相关性 factor_correlation": "factor_correlation",
    "线性回归 linreg": "linreg", "逻辑回归 logreg": "logreg",
    "随机森林 rf": "randomforest", "XGBoost xgb": "xgb", "LightGBM lgb": "lgb",
    # ---- 选股逻辑 ----
    "条件过滤 cond": "cond", "双条件交叉 cond": "cond", "条件选股": "select",
    "信号融合 fusion": "fusion", "加权 weight": "weight", "归并 merge": "merge",
    "分级 grade": "grade", "排序输出 output": "output",
    "流动性过滤": "lig",
    # ---- 择时 ----
    "20日线判断 timing": "timing", "60日线判断 timing": "timing",
    "年线判断 timing": "timing", "多头排列 timing": "timing",
    "金叉死叉 timing": "timing", "大盘择时": "timing",
    "MACD macd": "macd", "RSI rsi": "rsi", "布林带 boll": "boll",
    "量能择时 volumet": "volumet",
    "涨跌家数 sentiment": "sentiment", "市场情绪 sentiment": "sentiment",
    "北向择时 northt": "northt", "两融择时 margint": "margint",
    # ---- 买卖规则 ----
    "执行器 exec": "exec", "T+1 t1": "t1", "T+1规则 t1": "t1",
    "涨跌停全跳 priceband": "priceband", "集合竞价 callauction": "callauction",
    "条件单 condorder": "condorder", "算法拆单 algo": "algo",
    "滑点0.1% slippage": "slippage", "拆分下单 split": "split",
    "本金设置 account": "account", "持仓≤20 holding": "holding",
    "实盘/模拟 live": "live", "调度 sched": "sched",
    "日轮动 rebal": "rebal", "周轮动 rebal": "rebal", "月轮动 rebal": "rebal",
    "季轮动 rebal": "rebal", "再平衡": "rebal",
    # ---- 仓位 ----
    "风险平价 position": "position", "风险预算 riskbudget": "riskbudget",
    "最大夏普 maxsharpe": "maxsharpe", "最小方差 minvar": "minvar",
    "BL bl": "bl", "行业中性 indneuter": "indneuter",
    "指数增强 idxenh": "idxenh", "目标波动 voltarget": "voltarget",
    "金字塔加仓 split": "split", "分批止盈 split": "split", "分批平滑 split": "split",
    "多空对冲 longshort": "longshort",
    # ---- 风控 ----
    "个股止损 stockstop": "stockstop", "最大回撤 maxdd": "maxdd",
    "仓位上限 poscap": "poscap", "集中度 concentrate": "concentrate",
    "VaR var": "var", "单票VaR var": "var", "压力测试 stresstest": "stresstest",
    "黑天鹅 blackswan": "blackswan", "流动性风控 liqrisk": "liqrisk",
    "涨跌停风控 limitrisk": "limitrisk",
    # ---- 归因 / 回测 ----
    "绩效分析 btperf": "btperf", "基准对比 bench": "bench", "基准": "bench",
    # ---- 多策略 ----
    "绩效": "btperf", "组合绩效": "btperf",
}

# 需要新建（需扩库）的组件 type —— 与 IT-006 汇总清单 42 个对齐
NEW_COMPONENTS = [
    # (type, 名称, 类别, 归属模块id)
    ("stfilter", "ST/退市/停牌剔除", "选股模块", "m01_stockpool"),
    ("divyield", "股息率筛选", "选股模块", "m01_stockpool"),
    ("pbval", "破净筛选", "选股模块", "m01_stockpool"),
    ("buyback", "回购/增持事件", "另类数据", "m01_stockpool"),
    ("newissue", "上市天数圈定", "选股模块", "m01_stockpool"),
    ("equity_premium", "股债利差择时", "择时模块", "m04_timing"),
    ("tail_trade", "尾盘14:50下单", "交易执行", "m05_trade_rule"),
    ("equal_weight", "等权分仓", "组合优化", "m06_position"),
    ("score_weight", "分数加权分仓", "组合优化", "m06_position"),
    ("vol_weight", "波动率加权分仓", "组合优化", "m06_position"),
    ("timing_weight", "择时档位联动", "组合优化", "m06_position"),
    ("kelly", "凯利公式定仓", "组合优化", "m06_position"),
    ("grid", "网格交易分仓", "组合优化", "m06_position"),
    ("trailing_stop", "移动止盈止损", "风控模块", "m07_risk_control"),
    ("dyn_neutral", "滚动动态中性化", "特征工程", "m08_preprocess"),
    ("debias", "因子去相关", "特征工程", "m08_preprocess"),
    ("backalign", "数据回溯对齐", "特征工程", "m08_preprocess"),
    ("turnover_penalty", "换手上限/惩罚", "风控模块", "m09_turnover_cost"),
    ("rebal_threshold", "调仓阈值", "运行调度", "m09_turnover_cost"),
    ("hold_floor", "最短持有期", "运行调度", "m09_turnover_cost"),
    ("cost_aware", "交易成本全要素感知", "交易执行", "m09_turnover_cost"),
    ("factor_attr", "因子收益归因", "回测验证", "m10_attribution"),
    ("industry_attr", "行业收益归因", "回测验证", "m10_attribution"),
    ("turnover_attr", "换手/再平衡归因", "回测验证", "m10_attribution"),
    ("data_source", "数据源选择/回退", "数据接入", "m11_data_governance"),
    ("adj_policy", "复权口径", "数据接入", "m11_data_governance"),
    ("qc_gate", "数据质量闸门", "数据接入", "m11_data_governance"),
    ("survival_bias", "存活偏差剔除", "数据接入", "m11_data_governance"),
    ("pit_align", "PIT对时对齐", "数据接入", "m11_data_governance"),
    ("lookahead_gate", "未来函数清零", "数据接入", "m11_data_governance"),
    ("pit_snapshot", "版本快照", "数据接入", "m11_data_governance"),
    ("freshness", "数据新鲜度", "数据接入", "m11_data_governance"),
    ("auto_ingest", "自动增量入库", "数据接入", "m11_data_governance"),
    ("data_reconcile", "数据对账校验", "数据接入", "m11_data_governance"),
    ("lineage", "数据血缘留痕", "数据接入", "m11_data_governance"),
    ("strat_gate", "策略准入闸门", "运行调度", "m12_multi_strategy"),
    ("strat_corr", "策略相关性矩阵", "运行调度", "m12_multi_strategy"),
    ("strat_riskparity", "风险平价资金配置", "组合优化", "m12_multi_strategy"),
    ("strat_rebal", "策略层动态再平衡", "运行调度", "m12_multi_strategy"),
    ("port_ddguard", "组合层回撤保护", "风控模块", "m12_multi_strategy"),
    ("port_circuit", "组合层极端熔断", "风控模块", "m12_multi_strategy"),
    ("port_attr", "多策略组合归因", "回测验证", "m12_multi_strategy"),
]

# 模块默认配方（IT-006 标签未命中时回落），保证每种做法都有可载入画布的最小骨架
_MODULE_FALLBACK = {
    "m01_stockpool": ["data", "constituent", "select"],
    "m02_selection_signal": ["data", "momentum", "factor_merge"],
    "m03_selection_logic": ["data", "select", "cond", "output"],
    "m04_timing": ["data", "timing", "sentiment"],
    "m05_trade_rule": ["exec", "t1", "slippage"],
    "m06_position": ["data", "position", "equal_weight"],
    "m07_risk_control": ["data", "risk", "maxdd", "stockstop"],
    "m08_preprocess": ["data", "norm", "winsor", "lag"],
    "m09_turnover_cost": ["rebal", "turnover_penalty"],
    "m10_attribution": ["btperf", "bench"],
    "m11_data_governance": ["data", "qc_gate", "pit_align"],
    "m12_multi_strategy": ["data", "strat_corr", "position"],
}

# 输出语义 → 边 label（与前端 _EDGE_LABEL 语义一致）
def _edge_label(to_type):
    m = {
        "select": "pool", "cond": "pool", "output": "pool", "factor_merge": "score",
        "momentum": "score", "neutral": "score", "norm": "data", "winsor": "data",
        "lag": "data", "timing": "timing", "sentiment": "timing", "rebal": "runtime",
        "exec": "order", "t1": "order", "slippage": "order", "split": "order",
        "position": "pos", "equal_weight": "pos", "risk": "risk", "maxdd": "risk",
        "stockstop": "risk", "btperf": "backtest", "bench": "backtest",
    }
    return m.get(to_type, "data")


def practice_template(module_id, family_letter, practice_idx):
    """把某做法的内部组件组成图转成 (nodeTypes, edges)。

    遍历该做法的 .pn 节点：命中映射用映射 type；新建组件直接注册 type；数据源类节点作起点；
    其余未命中标签跳过（由模块默认骨架兜底）。连线采用『按放置顺序自动串联端口合法相邻节点』，
    保证「数据源→…→输出」一线到底，与前端 modLoadTemplate 的傻瓜化降级一致。
    """
    mod = None
    for it in IT006_MODULES:
        if MODULE_NAME_TO_ID.get(it.get("name")) == module_id:
            mod = it
            break
    if not mod:
        return {"nodeTypes": _MODULE_FALLBACK.get(module_id, []), "edges": []}

    # 收集该做法组件
    types = []
    seen = set()
    for fam in mod.get("families", []):
        if fam.get("letter") != family_letter:
            continue
        practice = None
        for p in fam.get("practices", []):
            if str(p.get("idx")) == str(practice_idx):
                practice = p
                break
        if not practice:
            continue
        for node in practice.get("flow", []):
            t = _resolve_type(node.get("label", ""), node.get("tag", ""))
            if t and t not in seen:
                seen.add(t)
                types.append(t)
        break

    if not types:
        types = list(_MODULE_FALLBACK.get(module_id, []))

    # 生成边：按放置顺序自动串联端口合法相邻节点（与前端降级逻辑一致）
    edges = []
    for i in range(1, len(types)):
        a, b = types[i - 1], types[i]
        if a == b:
            continue
        edges.append([a, b, _edge_label(b)])
    return {"nodeTypes": types, "edges": edges}


def _resolve_type(label, tag):
    if tag == "new":
        # 新建组件：从标签里提取 token（最后一个空格/括号后的英文）
        for tok in _extract_tokens(label):
            if tok in {c[0] for c in NEW_COMPONENTS}:
                return tok
        return None
    if tag == "gen":
        tok = _lab_to_type_token(label)
        if tok:
            return tok
        return _LABEL_TO_TYPE.get(label)
    return _LABEL_TO_TYPE.get(label)


_TOKEN_IN_LABEL = {c[0]: c[0] for c in NEW_COMPONENTS}


def _extract_tokens(label):
    import re
    out = []
    for m in re.finditer(r"[a-zA-Z_][a-zA-Z0-9_]*", label):
        out.append(m.group(0))
    return out


def _lab_to_type_token(label):
    import re
    for m in re.finditer(r"[a-zA-Z_][a-zA-Z0-9_]*", label):
        tok = m.group(0)
        if tok in _LABEL_TO_TYPE.values() or tok in _TOKEN_IN_LABEL:
            return tok
    return None


def module_tree(module_id):
    """返回某模块的三层树：{families:[{letter,name,desc,practices:[{idx,name,goal,plain,flow,output,template}]}]}"""
    for it in IT006_MODULES:
        if MODULE_NAME_TO_ID.get(it.get("name")) == module_id:
            fams = []
            for fam in it.get("families", []):
                pracs = []
                for p in fam.get("practices", []):
                    tpl = practice_template(module_id, fam.get("letter"), p.get("idx"))
                    pracs.append({
                        "idx": p.get("idx"),
                        "name": p.get("name"),
                        "goal": p.get("goal"),
                        "plain": p.get("plain"),
                        "flow": p.get("flow", []),
                        "output": p.get("output"),
                        "template": tpl,
                    })
                fams.append({
                    "letter": fam.get("letter"),
                    "name": fam.get("name"),
                    "desc": fam.get("desc"),
                    "practiceCount": len(pracs),
                    "practices": pracs,
                })
            return {"moduleId": module_id, "name": it.get("name"), "count": it.get("count"),
                    "families": fams}
    return {"moduleId": module_id, "name": "", "count": 0, "families": []}


def all_new_components():
    return NEW_COMPONENTS