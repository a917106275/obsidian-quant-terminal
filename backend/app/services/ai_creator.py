"""AI 策略创作 · 全程提问式策略生成（IT-012 阶段E·AI Agent 介入画布搭策略）

用户给一句目标（如"做沪深300里低波动高股息的股票"）→ AI 先提问澄清 → 用户回答 →
AI 基于「合法组件白名单」生成一条可直接加载到画布的策略配方（nodes + edges + params）。

核心原则：
  - 白名单约束：LLM 只能从合法组件类型里选，禁止幻觉出不存在的 type。
  - 后端强校验：生成后再用 dag_engine 校验拓扑 + 过滤非法节点/无效连线，绝不把坏配方交给前端。
  - 绝不臆造：LLM 失败 → 降级为确定性规则配方（source='rule'）。

流程（两段式，前端可逐步引导）：
  start(goal)   → LLM 返回澄清问题数组 questions（最多 N 个）
  build(goal, answers) → LLM 返回 recipe{nodes, edges, params}，后端校验后交前端落画布
"""
from ..engine import dag_engine
from . import llm_gateway

# ==================== 合法组件白名单（按四层沉淀，供 LLM 选择） ====================
# 格式：type: (中文名, 所属层, 一句话作用)
_COMPONENT_WHITELIST = {
    # ---- 数据 → 组件 ----
    "data": ("股票池", "数据", "圈定可交易股票集合"),
    "index": ("指数行情", "数据", "指数K线/成分"),
    "fin": ("财务数据", "数据", "营收/利润/估值等财务"),
    "flow": ("资金流数据", "数据", "主力/北向资金流"),
    "north": ("北向资金", "数据", "北向持股变动"),
    "factor": ("自定义因子", "组件", "自定义打分因子"),
    "momentum": ("动量因子", "组件", "股价动量/反转"),
    "value": ("价值因子", "组件", "估值/低估值"),
    "quality": ("质量因子", "组件", "盈利质量/ROE"),
    "vol": ("波动因子", "组件", "低波动/高波动"),
    "div": ("股息因子", "组件", "高股息率"),
    "growth": ("成长因子", "组件", "业绩成长"),
    "kdj": ("KDJ指标", "组件", "随机指标择时"),
    "macd": ("MACD指标", "组件", "趋势择时"),
    "rsi": ("RSI指标", "组件", "超买超卖择时"),
    "boll": ("BOLL布林", "组件", "波动带择时"),
    # ---- 组件 → 模块 ----
    "select": ("选股模块", "模块", "按信号生成股票名单与换手"),
    "cond": ("条件过滤", "模块", "按条件过滤股票"),
    "timing": ("择时模块", "模块", "大盘/回撤择时切换"),
    "sentiment": ("情绪择时", "模块", "市场情绪过滤"),
    "position": ("仓位模块", "模块", "组合仓位/集中度分配"),
    "maxsharpe": ("最大夏普仓位", "模块", "风险调整后最优仓位"),
    "risk": ("风控模块", "模块", "止损/回撤/集中度保护"),
    "maxdd": ("最大回撤风控", "模块", "回撤约束"),
    "exec": ("交易执行", "模块", "T+1/涨跌停/滑点成交约束"),
    # ---- 模块 → 策略 ----
    "bteng": ("回测引擎", "策略", "执行回测"),
    "btparam": ("回测参数", "策略", "区间/资金/频率"),
    "btperf": ("绩效归因", "策略", "收益来源解释"),
    "attribution": ("收益归因", "策略", "选股/择时/成本分解"),
    "rebal": ("调仓调度", "策略", "调仓频率"),
    "account": ("账户资金", "策略", "初始资金"),
    "holding": ("持仓上限", "策略", "最大持仓数"),
    "portfolio": ("多策略组合", "策略", "多策略配置"),
}

# 每层必备的关键锚点（规则兜底 / 校验用）
_SOURCE_KEYS = ["data", "index", "fin", "flow", "north"]
_SIGNAL_KEYS = ["factor", "momentum", "value", "quality", "vol", "div", "growth"]
_LOGIC_KEYS = ["select", "cond"]
_SINK_KEYS = ["bteng", "btperf", "btparam", "attribution", "portfolio"]

_MAX_QUESTIONS = 3


# ==================== 1. AI 提问澄清 ====================

def start(goal):
    """用户给一句目标 → AI 返回澄清问题数组。"""
    goal = (goal or "").strip()
    rule = _start_rule(goal)
    if not goal:
        return {"ok": True, "source": "rule", "questions": rule["questions"], "message": rule["message"]}

    resp = llm_gateway.chat([
        {"role": "system", "content": _SYS_CREATOR_START},
        {"role": "user", "content": f"用户策略目标：{goal}\n请输出严格 JSON。"},
    ])
    data = llm_gateway.parse_json(resp.get("text") if resp.get("ok") else None)
    if data and isinstance(data, dict):
        qs = data.get("questions")
        if isinstance(qs, list) and qs:
            qs = [str(q) for q in qs][:_MAX_QUESTIONS]
            return {"ok": True, "source": "llm", "questions": qs,
                    "message": data.get("message") or "请回答以下问题，帮你把策略目标落地成可回测的配方。"}
    return {"ok": True, "source": "rule", "questions": rule["questions"], "message": rule["message"]}


def _start_rule(goal):
    g = goal or "你的策略目标"
    return {
        "questions": [
            f"「{g}」——你主要在哪个股票池选股？（如沪深300/中证500/全市场）",
            "你更看重哪类信号？（如低波动/高股息/动量/价值/成长）",
            "你期望的持有周期和调仓频率？（如月度/周度/季度）",
        ],
        "message": "已识别你的目标，先用 3 个问题锁定股票池、选股信号、调仓节奏。",
    }


# ==================== 2. AI 生成策略配方 ====================

def build(goal, answers=None):
    """用户给目标 + 回答 → AI 生成长画布策略配方（nodes+edges+params），后端强校验。"""
    goal = (goal or "").strip()
    answers = answers or []
    ans_txt = "\n".join(f"- {a}" for a in answers) if answers else "（未填写）"

    # 把白名单喂给 LLM，禁止越界
    whitelist_txt = "\n".join(
        f"  {t}: {name}（{layer}）—— {desc}" for t, (name, layer, desc) in _COMPONENT_WHITELIST.items()
    )

    user_prompt = (
        f"用户策略目标：{goal}\n"
        f"用户回答：\n{ans_txt}\n"
        f"可用组件白名单（只能从这些 type 里选，禁止编造其他 type）：\n{whitelist_txt}\n"
        f"请生成一条完整策略配方，输出严格 JSON，结构为：\n"
        f"{{\"nodes\":[{{\"id\":\"n1\",\"type\":\"data\",\"cfg\":{{}}}}]," 
        f"\"edges\":[{{\"from\":\"n1\",\"to\":\"n2\"}}],\"params\":{{}},\"summary\":\"一两句白话说明\"}}\n"
        f"要求：nodes 至少含一个数据源、一个信号/逻辑、一个回测/绩效节点；edges 用节点 id 连接出真实数据流；"
        f"params 可填 pool/start/end/topN/freq/cash 等回测参数。"
    )

    rule = _rule_recipe(goal, answers)
    resp = llm_gateway.chat([
        {"role": "system", "content": _SYS_CREATOR_BUILD},
        {"role": "user", "content": user_prompt},
    ], max_tokens=2200)
    data = llm_gateway.parse_json(resp.get("text") if resp.get("ok") else None)
    # 一次重试：LLM 偶发返回非规范文本时，再问一次，避免误落规则兜底
    if data is None and resp.get("ok"):
        resp = llm_gateway.chat([
            {"role": "system", "content": _SYS_CREATOR_BUILD + " 只输出 JSON，不要任何多余文字。"},
            {"role": "user", "content": user_prompt},
        ], max_tokens=2200)
        data = llm_gateway.parse_json(resp.get("text") if resp.get("ok") else None)
    if data and isinstance(data, dict):
        recipe = _sanitize_recipe(data)
        if recipe["ok"]:
            return {"ok": True, "source": "llm", "recipe": recipe["recipe"],
                    "summary": data.get("summary") or recipe["recipe"].get("_summary", ""),
                    "issues": recipe["issues"]}
        return {"ok": True, "source": "rule", "recipe": rule["recipe"],
                "summary": "AI 生成的配方未通过后端校验，已回退到可靠的规则配方。请稍后重试或手动调整。",
                "issues": recipe["issues"]}
    return {"ok": True, "source": "rule", "recipe": rule["recipe"],
            "summary": "暂以规则配方兜底（LLM 未返回可用结果）。",
            "issues": [resp.get("detail") or "LLM 未返回可用配方"]}


def _sanitize_recipe(data):
    """强校验 LLM 配方：过滤非法 type、修正 id、DAG 校验。返回 {ok, recipe, issues}。"""
    issues = []
    nodes = data.get("nodes") if isinstance(data, dict) else None
    edges = data.get("edges") if isinstance(data, dict) else None
    params = data.get("params") if isinstance(data, dict) else {}
    if not isinstance(nodes, list) or not isinstance(edges, list):
        return {"ok": False, "recipe": {}, "issues": ["AI 返回的配方结构不完整"]}

    # 过滤非法 type
    valid_nodes = []
    id_map = {}
    for i, n in enumerate(nodes):
        tp = (n or {}).get("type")
        if tp not in _COMPONENT_WHITELIST:
            issues.append(f"忽略非法组件类型：{tp}")
            continue
        nid = (n or {}).get("id") or f"n{i+1}"
        valid_nodes.append({"id": nid, "type": tp, "cfg": (n or {}).get("cfg") or {}})
        id_map[nid] = tp

    # 修正/过滤 edges
    valid_ids = set(id_map)
    valid_edges = []
    for e in edges:
        f, t = (e or {}).get("from"), (e or {}).get("to")
        if f in valid_ids and t in valid_ids and f != t:
            valid_edges.append({"from": f, "to": t})

    # 确保至少一个数据源、一个信号/逻辑、一个出口
    types = set(id_map.values())
    if not (types & set(_SOURCE_KEYS)):
        issues.append("缺少数据源组件")
    if not (types & set(_SIGNAL_KEYS)) and not (types & set(_LOGIC_KEYS)):
        issues.append("缺少选股信号/逻辑组件")
    if not (types & set(_SINK_KEYS)):
        issues.append("缺少回测/绩效组件")

    # DAG 拓扑校验
    dag = dag_engine._validate(valid_nodes, valid_edges)
    if not dag.get("ok"):
        dag_issues = dag.get("issues") or []
        issues.extend(dag_issues)
        # 兜底：若连边无效，退化为"数据→信号→逻辑→回测"的直线
        if not valid_edges:
            valid_edges = _auto_chain(valid_nodes, types)

    if not valid_nodes:
        return {"ok": False, "recipe": {}, "issues": issues or ["AI 未生成任何合法组件"]}

    recipe = {"nodes": valid_nodes, "edges": valid_edges, "params": _clean_params(params)}
    recipe["_summary"] = "；".join(issues) if issues else "配方校验通过"
    return {"ok": True, "recipe": recipe, "issues": issues}


def _auto_chain(nodes, types):
    """兜底：按 数据→信号→逻辑→策略 顺序把节点连成直线。"""
    def pick(keys):
        for n in nodes:
            if n["type"] in keys:
                return n["id"]
        return None
    order = []
    for keys in (_SOURCE_KEYS, _SIGNAL_KEYS, _LOGIC_KEYS, _SINK_KEYS):
        hit = pick(keys)
        if hit and hit not in order:
            order.append(hit)
    # 追加未归类的
    for n in nodes:
        if n["id"] not in order:
            order.append(n["id"])
    return [{"from": order[i], "to": order[i+1]} for i in range(len(order) - 1)]


def _clean_params(params):
    if not isinstance(params, dict):
        return {}
    keep = {k: params[k] for k in ("pool", "start", "end", "topN", "freq", "cash", "benchmark") if k in params}
    return keep


def _rule_recipe(goal, answers):
    """确定性规则配方：根据目标关键词选择组件，保证永远可用。"""
    g = (goal or "").lower()
    ans = " ".join(answers or []).lower()
    # 选股信号偏好
    signal = "value"
    if any(w in g + ans for w in ("低波动", "波动", "低波")):
        signal = "vol"
    if any(w in g + ans for w in ("股息", "红利", "分红")):
        signal = "div"
    if any(w in g + ans for w in ("动量", "趋势", "强势")):
        signal = "momentum"
    if any(w in g + ans for w in ("成长", "增长")):
        signal = "growth"
    if any(w in g + ans for w in ("质量", "roe", "盈利")):
        signal = "quality"
    # 股票池
    pool = "沪深300"
    if "中证500" in g + ans:
        pool = "中证500"
    elif "中证1000" in g + ans:
        pool = "中证1000"
    elif "全市场" in g + ans or "全A" in g + ans:
        pool = "全市场"
    # 调仓频率
    freq = "月度"
    if any(w in g + ans for w in ("周度", "每周", "周")):
        freq = "周度"
    elif "季度" in g + ans:
        freq = "季度"

    nodes = [
        {"id": "n1", "type": "data", "cfg": {}},
        {"id": "n2", "type": signal, "cfg": {}},
        {"id": "n3", "type": "select", "cfg": {"topN": 20}},
        {"id": "n4", "type": "risk", "cfg": {"stopLoss": "-10%", "takeProfit": "+30%"}},
        {"id": "n5", "type": "bteng", "cfg": {}},
        {"id": "n6", "type": "btparam", "cfg": {}},
    ]
    edges = [
        {"from": "n1", "to": "n2"},
        {"from": "n2", "to": "n3"},
        {"from": "n3", "to": "n5"},
        {"from": "n4", "to": "n5"},
        {"from": "n6", "to": "n5"},
    ]
    params = {"pool": pool, "start": "2019-01-01", "end": "2026-05-31", "topN": 20, "freq": freq, "cash": 1000000}
    return {"recipe": {"nodes": nodes, "edges": edges, "params": params}}


# ==================== System Prompts ====================

_SYS_CREATOR_START = (
    "你是A股量化策略创作Agent，负责把用户的策略想法通过提问落地成可执行方案。"
    "只输出严格 JSON：{\"questions\":[最多3个问题],\"message\":\"引导语\"}。"
    "问题要具体、可回答，聚焦股票池、选股信号、持仓周期/调仓频率。用股民能懂的白话。"
)

_SYS_CREATOR_BUILD = (
    "你是A股量化策略创作Agent，负责根据用户目标与回答生成一条完整、可回测的策略配方。"
    "只输出严格 JSON，结构必须为：{\"nodes\":[{\"id\":\"n1\",\"type\":\"...\",\"cfg\":{}}],"
    "\"edges\":[{\"from\":\"n1\",\"to\":\"n2\"}],\"params\":{},\"summary\":\"白话说明\"}。"
    "只能用白名单里的 type，确保数据流从数据源→信号→逻辑→回测一路连通。params 填 pool/start/end/topN/freq/cash。"
)


# 统一入口
def run(action, **kwargs):
    if action == "start":
        return start(**kwargs)
    if action == "build":
        return build(**kwargs)
    return {"ok": False, "detail": f"未知 AI 创作动作：{action}"}