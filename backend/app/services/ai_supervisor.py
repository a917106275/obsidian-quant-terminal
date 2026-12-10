"""AI 监督服务 · DeepSeek Agent 监督（IT-012 阶段E）

按「数据→组件→模块→策略」四层沉淀架构，在三处注入 AI Agent 监督：
  1. 模块质量监督（supervise_module）：对模块的健康度/闸门结论做白话解读 + 风险提示 + 改进建议
  2. 搭策建议（build_advice）：基于画布节点+连线，AI 检查数据流是否断链、缺哪层、下一步建议
  3. 策略评估校验（evaluate_strategy）：对回测报告 + 闸门结论做总体解读，识别过拟合风险，给结论

核心原则（与 llm_gateway 同源）：
  - 绝不臆造：LLM 不可用 / 失败 / 解析失败时，降级为确定性的规则结论（source='rule'）。
  - 所有 AI 结论都附加简洁依据，供前端展示"AI 为什么这么说"。
  - 统一返回结构 {ok, source, ai, degraded_reason}，source ∈ 'llm' | 'rule'。
"""
import json

from . import llm_gateway

# 判定优先级（与 gate 引擎同口径）
_VERDICT_RANK = {"pass": 0, "warn": 1, "fail": 2}


def _worst(verdicts):
    if not verdicts:
        return "pass"
    return max(verdicts, key=lambda v: _VERDICT_RANK.get(v, 0))


def _gate_summary(latest):
    """把闸门 latest（{gate_id: {verdict, summary}}）浓缩成一行文本，供 prompt 用。"""
    if not latest:
        return "（无闸门验证记录）"
    parts = []
    for gid, v in latest.items():
        verdict = (v or {}).get("verdict", "pass")
        summary = (v or {}).get("summary", "")
        parts.append(f"  - {gid}: {verdict} {summary}")
    return "\n".join(parts)


def _worst_text(latest):
    return _worst([(v or {}).get("verdict", "pass") for v in latest.values()])


# ============================================================
# 1. 模块质量监督
# ============================================================

def supervise_module(module, latest_gate, realtime=None):
    """对单个模块做 AI 质量监督。

    module:     模块台账项（含 module_id / name / components / lifecycle 等）
    latest_gate: 该模块最新闸门状态（gate latest 结构）
    realtime:   可选，组件实时健康度摘要文本
    返回 {ok, source, ai, degraded_reason}
    """
    module_id = module.get("module_id") or module.get("moduleId") or "?"
    name = module.get("name") or "?"
    components = module.get("components") or []
    if isinstance(components, list):
        comp_txt = "、".join(
            c.get("name") or c.get("title") or c.get("type") or str(c) if isinstance(c, dict) else str(c)
            for c in components
        )
    else:
        comp_txt = str(components)
    lifecycle = module.get("lifecycle") or module.get("state") or "未知"
    gate_txt = _gate_summary(latest_gate)
    realtime_txt = realtime or "（无）"

    user_prompt = (
        f"请以资深量化研究员 + 风控的视角，对下面这个策略模块做一次质量监督，输出严格 JSON。\n"
        f"模块：{name}（{module_id}）\n"
        f"生命周期：{lifecycle}\n"
        f"组成组件：{comp_txt}\n"
        f"最新闸门验证：\n{gate_txt}\n"
        f"组件实时健康度：\n{realtime_txt}\n"
    )

    rule = _supervise_module_rule(name, lifecycle, latest_gate)

    resp = llm_gateway.chat([
        {"role": "system", "content": _SYS_SUPERVISE},
        {"role": "user", "content": user_prompt},
    ])
    data = llm_gateway.parse_json(resp.get("text") if resp.get("ok") else None)
    if data and isinstance(data, dict):
        data = _ensure_fields(data, rule)
        return {"ok": True, "source": "llm", "ai": data, "degraded_reason": None}
    return {"ok": True, "source": "rule", "ai": rule,
            "degraded_reason": resp.get("detail") or "LLM 未返回可用结论，已用规则结论兜底。"}


def _supervise_module_rule(name, lifecycle, latest_gate):
    worst = _worst_text(latest_gate)
    if worst == "fail":
        verdict, level = "存在风险", "red"
        points = ["存在闸门不通过项，需先修复再推进生命周期。", "重点检查回测合规与过拟合判定。"]
    elif worst == "warn":
        verdict, level = "需关注", "yellow"
        points = ["存在警告项，建议先解决再复用，避免带病沉淀。", "关注数据质量与过拟合相关的警告。"]
    else:
        verdict, level = "状态良好", "green"
        points = ["闸门全部通过，可进入规模化复用与监控。", "建议继续监控其引用策略的表现。"]
    return {
        "verdict": verdict,
        "level": level,
        "conclusion": f"模块「{name}」当前生命周期为「{lifecycle}」，最新闸门综合判定为「{worst}」。",
        "points": points,
        "suggestion": "；".join(points),
        "basis": f"来源：闸门日志 {worst}（AI 规则兜底）。",
    }


# ============================================================
# 2. 搭策建议（画布 AI 介入）
# ============================================================

def build_advice(nodes, edges, report=None):
    """基于画布节点+连线，AI 给出搭策建议（数据流是否断链 / 缺哪层 / 下一步）。

    nodes: [{type, title, ...}]  edges: [{from, to, ...}]
    report: 可选，已有回测报告（便于在画布上提示优化方向）
    返回 {ok, source, ai, degraded_reason}
    """
    node_txt = "\n".join(f"  - {n.get('type')}「{n.get('title') or ''}」" for n in (nodes or []))
    edge_txt = "\n".join(f"  - {e.get('from')} → {e.get('to')}" for e in (edges or []))
    report_txt = json.dumps(report, ensure_ascii=False) if report else "（尚未回测）"

    user_prompt = (
        f"你是策略搭建导师。请审阅下面的画布（节点=功能块，连线=数据流），判断这条策略配方是否完整、是否断链、缺什么、下一步该怎么走。输出严格 JSON。\n"
        f"节点列表：\n{node_txt}\n"
        f"连线列表：\n{edge_txt}\n"
        f"已有回测报告：\n{report_txt}\n"
    )

    rule = _build_advice_rule(nodes, edges)

    resp = llm_gateway.chat([
        {"role": "system", "content": _SYS_BUILD},
        {"role": "user", "content": user_prompt},
    ])
    data = llm_gateway.parse_json(resp.get("text") if resp.get("ok") else None)
    if data and isinstance(data, dict):
        data = _ensure_fields(data, rule)
        return {"ok": True, "source": "llm", "ai": data, "degraded_reason": None}
    return {"ok": True, "source": "rule", "ai": rule,
            "degraded_reason": resp.get("detail") or "LLM 未返回可用结论，已用规则结论兜底。"}


# 画布节点类型 → 所属四层（用于规则检查数据流完整性）
_LAYER_MARK = {
    "data": "数据", "index": "数据", "fin": "数据", "flow": "数据",
    "factor": "组件", "kdj": "组件", "momentum": "组件", "value": "组件",
    "select": "模块", "cond": "模块", "timing": "模块", "macd": "模块",
    "exec": "模块", "position": "模块", "risk": "模块",
    "bteng": "策略", "btparam": "策略", "btperf": "策略",
}


def _build_advice_rule(nodes, edges):
    nodes = nodes or []
    edges = edges or []
    issues = []
    suggestions = []

    types = {n.get("type") for n in nodes}
    has_data = any(t in {"data", "index", "fin", "flow"} for t in types)
    has_signal = any(t in {"factor", "kdj", "momentum", "value", "select", "cond"} for t in types)
    has_backtest = any(t in {"bteng", "btparam", "btperf"} for t in types)

    if not nodes:
        issues.append("画布还是空的，还没有任何功能块。")
        suggestions.append("从组件库拖入一个数据源（如股票池）开始。")
    if not has_data:
        issues.append("缺少数据源功能块，策略没有输入数据。")
        suggestions.append("先接一个数据源（股票池/指数/财务）。")
    if not has_signal and has_data:
        issues.append("已接入数据但还没有选股信号/逻辑，策略不会产生交易名单。")
        suggestions.append("添加选股信号（如因子打分）和选股逻辑（如名单生成）。")
    if not has_backtest:
        issues.append("尚未放置回测/绩效模块，无法验证策略好坏。")
        suggestions.append("接上回测与绩效归因模块，先跑一次看结果。")

    # 断链检查：每个节点是否至少有入边或出边（数据源除外）
    has_in = {e.get("to") for e in edges}
    has_out = {e.get("from") for e in edges}
    dangling = [n.get("type") for n in nodes if n.get("type") not in has_in and n.get("type") not in has_out]
    if dangling:
        issues.append(f"存在未连线/孤立的功能块：{', '.join(sorted(dangling))}。")
        suggestions.append("把孤立功能块连入主线，或删除不再需要的功能块。")

    if not issues:
        verdict, level = "配方完整", "green"
        conclusion = "这条策略配方数据流完整，可以进入回测验证。"
    else:
        verdict, level = "配方待完善", "yellow"
        conclusion = "策略配方存在需要补齐的地方，建议按下述建议调整后再回测。"

    return {
        "verdict": verdict,
        "level": level,
        "conclusion": conclusion,
        "issues": issues,
        "suggestions": suggestions,
        "basis": f"来源：对 {len(nodes)} 个节点、{len(edges)} 条连线的数据流检查（AI 规则兜底）。",
    }


# ============================================================
# 3. 策略评估校验
# ============================================================

def evaluate_strategy(strategy, report, latest_gate):
    """对策略回测报告 + 闸门结论做 AI 总体评估校验。

    strategy: 策略信息（name/id）
    report:   回测/寻优报告（含 metrics 等）
    latest_gate: 策略最新闸门状态
    返回 {ok, source, ai, degraded_reason}
    """
    name = (strategy or {}).get("name") or "该策略"
    sid = (strategy or {}).get("id") or "?"
    metrics = (report or {}).get("metrics") or (report or {}).get("summary") or report or {}
    if isinstance(metrics, dict):
        json_part = json.dumps(metrics, ensure_ascii=False)
    else:
        json_part = str(metrics)
    gate_txt = _gate_summary(latest_gate)

    user_prompt = (
        f"请以量化投研总监视角，对该策略做一次总体评估校验，输出严格 JSON。\n"
        f"策略：{name}（{sid}）\n"
        f"回测指标：\n{json_part}\n"
        f"三级闸门结论：\n{gate_txt}\n"
    )

    rule = _evaluate_strategy_rule(name, metrics, latest_gate)

    resp = llm_gateway.chat([
        {"role": "system", "content": _SYS_EVALUATE},
        {"role": "user", "content": user_prompt},
    ])
    data = llm_gateway.parse_json(resp.get("text") if resp.get("ok") else None)
    if data and isinstance(data, dict):
        data = _ensure_fields(data, rule)
        return {"ok": True, "source": "llm", "ai": data, "degraded_reason": None}
    return {"ok": True, "source": "rule", "ai": rule,
            "degraded_reason": resp.get("detail") or "LLM 未返回可用结论，已用规则结论兜底。"}


def _evaluate_strategy_rule(name, metrics, latest_gate):
    if not isinstance(metrics, dict):
        metrics = {}
    m = {k.lower(): v for k, v in metrics.items()}
    annual = m.get("annual_return") or m.get("年化收益")
    sharpe = m.get("sharpe") or m.get("夏普比率")
    maxdd = m.get("max_drawdown") or m.get("最大回撤")
    win = m.get("win_rate") or m.get("胜率")

    worst = _worst_text(latest_gate)
    points = []
    if worst == "fail":
        points.append("三级闸门存在不通过项，策略暂不可上实盘，需先修复。")
    elif worst == "warn":
        points.append("三级闸门存在警告项，需关注过拟合与数据质量风险。")
    if sharpe is not None:
        try:
            s = float(sharpe)
            points.append(f"夏普 {s:.2f}：" + ("优秀（≥2）" if s >= 2 else "尚可（1~2）" if 1 <= s < 2 else "偏弱（<1）"))
        except Exception:
            pass
    if maxdd is not None:
        try:
            dd = float(maxdd)
            points.append(f"最大回撤 {abs(dd)*100:.1f}%：" + ("可控（<20%）" if abs(dd) < 0.2 else "偏大（≥20%）"))
        except Exception:
            pass

    if worst == "fail":
        verdict, level = "不建议推进", "red"
        conclusion = f"「{name}」总体评估不通过，建议先修复闸门问题再考虑实盘。"
    elif worst == "warn":
        verdict, level = "需审慎", "yellow"
        conclusion = f"「{name}」总体评估为需审慎，进一步验证过拟合风险后再决定。"
    else:
        verdict, level = "评估通过", "green"
        conclusion = f"「{name}」总体评估通过，可进入监控与组合阶段。"
    if not points:
        points.append("缺少回测指标与闸门记录，无法给出量化判断，建议先跑回测并完成闸门验证。")

    return {
        "verdict": verdict,
        "level": level,
        "conclusion": conclusion,
        "points": points,
        "suggestion": "；".join(points),
        "basis": f"来源：闸门 {worst} + 回测指标规则判定（AI 规则兜底）。",
    }


# ============================================================
# 工具
# ============================================================

def _ensure_fields(data, rule):
    """确保 AI 返回的 JSON 含关键字段（缺字段用规则结论补齐，绝不让前端拿到空壳）。"""
    for k, v in rule.items():
        if k not in data or data[k] in (None, "", []):
            data[k] = v
    return data


# ============================================================
# System Prompts（要求 LLM 输出严格 JSON，字段与规则结论对齐）
# ============================================================

_SYS_SUPERVISE = (
    "你是A股量化平台的AI质量监督员，负责对策略模块做白话化、可行动的监督结论。"
    "只输出严格 JSON，不要任何多余文字。JSON 结构必须包含："
    "verdict(结论标签，如'状态良好/需关注/存在风险')，level(绿yellow red 之一：green/yellow/red)，"
    "conclusion(两三句白话总结)，points(风险点数组)，suggestion(改进建议，一句话)，basis(结论依据一句)。"
    "用股民/研究员能看懂的语言，不要堆术语。"
)

_SYS_BUILD = (
    "你是A股量化策略搭建导师，负责审阅用户在画布上搭的策略配方（节点+连线），给出白话指导。"
    "只输出严格 JSON，不要任何多余文字。JSON 结构必须包含："
    "verdict(配方是否完整，如'配方完整/配方待完善')，level(green/yellow/red)，"
    "conclusion(一两句总结)，issues(问题数组，每条一句)，suggestions(下一步建议数组，每条一句)，basis(依据一句)。"
    "重点检查：是否有数据源输入、是否有选股信号/逻辑、是否有回测验证、是否有孤立未连线节点、返回结果是否合理。"
)

_SYS_EVALUATE = (
    "你是A股量化投研总监，负责对策略回测结果做总体评估校验，特别警惕过拟合。"
    "只输出严格 JSON，不要任何多余文字。JSON 结构必须包含："
    "verdict(如'评估通过/需审慎/不建议推进')，level(green/yellow/red)，"
    "conclusion(两三句总体评价)，points(要点数组)，suggestion(是否可实盘/下一步建议)，basis(依据一句)。"
    "结合夏普、最大回撤、胜率、年化与三级闸门结论给出审慎判断，宁可保守不要夸大。"
)


# 统一入口：供 API 按 action 分发
def run(action, **kwargs):
    if action == "supervise_module":
        return supervise_module(**kwargs)
    if action == "build_advice":
        return build_advice(**kwargs)
    if action == "evaluate_strategy":
        return evaluate_strategy(**kwargs)
    return {"ok": False, "detail": f"未知 AI 监督动作：{action}"}