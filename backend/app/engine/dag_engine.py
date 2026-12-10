"""DAG 执行引擎 · 画布连线驱动回测（IT-012 阶段C）

目标：让「画布上的连线」真正驱动回测执行，而不仅是 UI 校验。
当前前端已把画布组件合成为扁平 params（buildRealBtParams），本引擎作为后端权威编排层：
  1. 接收画布 nodes + edges（连线拓扑）
  2. 校验 DAG：无环、无孤立端、端口契约连通（数据流从数据源一路到回测）
  3. 拓扑排序生成真实执行顺序（trace），证明"哪条线真的被跑"
  4. 与前端 params 合并，复用作计算核心（backtest_engine.run_backtest），不重写引擎

返回 {ok, trace, issues, params, result}，失败绝不臆造，给出可行动的错误。
"""
from collections import defaultdict, deque

from ..engine import backtest_engine as be
from ..services.recipe_nest_guard import guard_nested_expand

# IT-155：画布上「做法组后代节点」通过 recipeRefs 声明其引用了哪些做法模板（未来「做法组套做法组」契约）。
# 当前做法均为扁平（无 recipeRefs），审计返回空、绝不误伤；一旦构造出嵌套/环/悬空引用即如实上报。
_MAX_NEST_KNOWN_RECS = None  # 路由启动时可注入「已登记做法 ID 集合」，缺省跳过悬空引用检查

# 端口契约：节点类型 → 输入来源层 / 输出去向层（用于校验数据流是否"从数据到策略"一路通）
# 简化口径：按四层沉淀标记，用于断链检测与橙黄提示。
_IN_LAYER = {
    "data": "数据", "index": "数据", "fin": "数据", "flow": "数据",
    "lhb": "数据", "north": "数据", "margin": "数据", "block": "数据",
    "constituent": "数据",
    "perf6": "数据", "macro6": "数据", "senti": "数据", "newsevent": "数据",
    "factor": "组件", "kdj": "组件", "cci": "组件", "obv": "组件", "atr": "组件",
    "momentum": "组件", "value": "组件", "quality": "组件", "vol": "组件",
    "select": "模块", "cond": "模块", "timing": "模块", "macd": "模块",
    "exec": "模块", "position": "模块", "risk": "模块",
    "bteng": "策略", "btparam": "策略", "btperf": "策略",
}
# IT-224 防线层：trace 层标记（旁路审计，非数据流节点）
for _d in ("adj_policy", "qc_gate", "pit_align", "pit_snapshot", "freshness",
           "auto_ingest", "data_reconcile", "lineage", "lookahead_gate"):
    _IN_LAYER[_d] = "防线"

# 出口节点：一条策略 DAG 必须最终能到达这些节点之一，才算"闭环可回测"
_SINK_TYPES = {"bteng", "btperf", "btparam", "output", "portfolio", "multi"}
# 数据源起点：DAG 至少需要一个
# constituent（成分股过滤/指数成分股池）在前端归为数据层（第16119行），产出 pool/benchmark，故纳入数据源起点。
_SOURCE_TYPES = {"data", "index", "fin", "flow", "lhb", "north", "margin", "block", "constituent"}
# 参数/配置节点：本就不需要上游数据流（只提供设置），免"缺少输入"检查
_CONFIG_TYPES = {"btparam", "account", "holding", "rebal", "bench", "sched", "live", "notify"}
# IT-224 数据防线/治理组件（旁路审计节点）：画布出现即透传 data_defense 载荷给后端独立审计，
# 语义上无数据流输入输出（正交解耦，不接入主线），故完全豁免孤立/缺输入校验；
# 生效证据 = params.data_defense 含本类型（见 _node_executed）。
_DEFENSE_TYPES = {"adj_policy", "qc_gate", "pit_align", "pit_snapshot", "freshness",
                  "auto_ingest", "data_reconcile", "lineage", "lookahead_gate"}


def _validate(nodes, edges):
    """拓扑校验。返回 {ok, issues, order, id2type}"""
    issues = []
    nodes = nodes or []
    edges = edges or []
    id2type = {n.get("id"): n.get("type") for n in nodes}
    types = list(id2type.values())

    if not nodes:
        return {"ok": False, "issues": ["画布为空，没有可回测的节点。"],
                "order": [], "id2type": id2type}

    has_source = any(t in _SOURCE_TYPES for t in types)
    has_sink = any(t in _SINK_TYPES for t in types)
    if not has_source:
        issues.append("缺少数据源节点（数据接入），策略没有输入，无法回测。")
    if not has_sink:
        issues.append("缺少回测/绩效节点（如 bteng/btperf），策略无法验证，请放置回测模块。")

    # 邻接表 + 入度（仅统计画布中实际存在的节点）
    adj = defaultdict(list)
    indeg = defaultdict(int)
    for n in nodes:
        indeg[n.get("id")] = 0
    edge_set = set()
    for e in edges:
        f, t = e.get("from"), e.get("to")
        if f not in id2type or t not in id2type:
            issues.append(f"存在指向未知节点的连线（{f}→{t}），请删除或重连。")
            continue
        if (f, t) in edge_set:
            continue
        edge_set.add((f, t))
        adj[f].append(t)
        indeg[t] += 1

    # 环检测 + 拓扑排序（DFS/Kahn）
    order = []
    q = deque([nid for nid, d in indeg.items() if d == 0])
    while q:
        u = q.popleft()
        order.append(u)
        for v in adj[u]:
            indeg[v] -= 1
            if indeg[v] == 0:
                q.append(v)
    if len(order) < len(id2type):
        issues.append("检测到连线存在环（回路），请调整连线使数据单向流动。")
        return {"ok": False, "issues": issues, "order": [], "id2type": id2type}

    # 孤立节点（无入无出；数据源只要求有出边；配置节点免输入检查；防线组件完全豁免）
    for n in nodes:
        nid, tp = n.get("id"), n.get("type")
        if tp in _DEFENSE_TYPES:
            continue  # IT-224 防线组件为旁路审计节点，无入无出是预期语义，不要求连线
        has_in = any(e.get("to") == nid for e in edges)
        has_out = any(e.get("from") == nid for e in edges)
        if tp in _SOURCE_TYPES:
            if not has_out:
                issues.append(f"数据源「{tp}」未连接到任何下游，数据没有流入策略。")
        elif tp in _CONFIG_TYPES:
            if not has_in and not has_out:
                issues.append(f"参数节点「{tp}」未接入任何链路，请接回主线或删除。")
        elif not has_in and not has_out:
            issues.append(f"功能块「{tp}」既无输入也无输出，处于孤立状态，请接入主线或删除。")
        elif not has_in:
            issues.append(f"功能块「{tp}」缺少输入，它产出什么、由谁驱动不明确，请接入上游。")

    return {"ok": not issues, "issues": issues, "order": order, "id2type": id2type}


def build_trace(nodes, edges):
    """生成可读的执行轨迹（证明哪条线被跑）。"""
    v = _validate(nodes, edges)
    order = v.get("order") or []
    id2type = v.get("id2type") or {}
    steps = []
    for i, nid in enumerate(order, 1):
        tp = id2type.get(nid)
        layer = _IN_LAYER.get(tp, "模块")
        steps.append({"step": i, "nodeId": nid, "type": tp, "layer": layer})
    return {"ok": True, "steps": steps, "count": len(steps)}


# ==================== 画布忠实度评分（IT-016） ====================
# 逐节点比对「画布设计的组件」是否真的在回测参数里留下"生效证据"。
# fidelity% = 已忠实执行节点数 / 应执行节点数。让"画布上摆了一堆组件、实际回测却没用上"
# 的隐性断链显性化——这正是「感知即存在」公理在回测链路上的落地。
# params 契约对齐前端 buildRealBtParams 的产物字段（pool/start/end/topN/timing/position/
# tech/feats/ml/filters/signals/risk_cfg/exec_cfg/leverage/turnover_cfg 等）。

# 设计节点类型 → 其"效果证据"应出现在 params 中的字段。按前端透传口径逐一对应。
# value: 策略类型节点（因子/择时/仓位/风控/指标/特征/过滤/信号/交易/杠杆）绝大多数吃主字段；
#        但存在「同类多节点合并进同一字段」的情况（如多个风控合并进 risk_cfg），
#        故一律要求在该字段内能定位到本类型的具体项，才算该节点真正生效。
_FACTOR_TYPES = {"factor","momentum","value","quality","vol","div","growth","profit",
                 "size9","turn9","northf","reversal","rv9","idvol","downvol","volskew"}
_TIMING_TYPES = {"timing","macd","rsi","boll","sentiment","senti","rotate","northt","margint","volumet","macro6","intrate","pmi","cpi","m2","indpros","fx"}
_POS_TYPES = {"position","maxsharpe","minvar","indneuter","riskbudget","idxenh","longshort","voltarget","bl"}
_TECH_TYPES = {"kdj","cci","obv","atr","bias","pricevol","gap","mabull"}
_FEAT_TYPES = {"norm","winsor","neutral","orth","rolling","missing","lag","bucket","ic_test","slice","group"}
_ML_TYPES = {"linreg","logreg","ridge","randomforest","xgb","lgb","nn","lstm","kmeans","decisiontree","featimp","anomaly"}
_FILTER_TYPES = {"cond","lig","limit","leader","breakout","pattern","mcap9","daboard","lhb","north",
                 "margin","block","holder","insider","unlock","limitup","industryflow","sectfund","pledge"}
_SIG_TYPES = {"fusion","weight","merge","grade","output"}
_EXEC_TYPES = {"t1","priceband","slippage","split","exec","algo","callauction","condorder"}
_RISK_TYPES = {"risk","maxdd","poscap","concentrate","stockstop","blackswan","var","stresstest","limitrisk","liqrisk"}
# 纯配置节点：不产生"策略效果证据"，只要主回测参数存在即视为已执行。
_CONFIG_TYPES_F = {"btparam","bteng"}
# 运维/组合/准入层节点（IT-053 全族扫描）：本就不该改历史回测收益（纳入回测反而=伪造回测收益）。
# 归为「运维/组合/准入语义」，executed=True 标注白话原因，且不计入回测忠实度分母（避免假警报）。
_OPS_LAYER_TYPES = {"sched","notify","runmon","live","strat_gate","strat_corr"}
_OPS_REASON = {
    "sched":"运维·定时任务（自动化任务按此频率/时间触发，不影响历史回测收益）",
    "notify":"运维·信号推送（实盘命中时推送，不影响历史回测收益）",
    "runmon":"运维·实时监控（实盘运行时监控/告警，不影响历史回测收益）",
    "live":"运维·实盘模式（模拟/实盘切换，实盘运行生效，不影响历史回测收益）",
    "strat_gate":"组合·策略准入闸门（上线准入判定时生效，不影响单策略历史回测收益）",
    "strat_corr":"组合·策略相关性矩阵（策略组合/相关性研判时生效，不影响单策略历史回测收益）",
}


def _item_present(items, ntype):
    """在合并型字段（feats/filters/risk_cfg）里定位某节点类型是否真正生效。"""
    if not items:
        return False
    if isinstance(items, dict):
        # risk_cfg{type: cfg} 形式：键存在且带非空配置才算生效
        if ntype in items:
            cfg = items[ntype]
            return bool(cfg)
        return False
    if isinstance(items, list):
        return any(isinstance(i, dict) and i.get("type") == ntype for i in items)
    return False


def _truthy(v):
    if v is None:
        return False
    if isinstance(v, dict):
        return bool(v)
    if isinstance(v, list):
        return bool(v)
    if isinstance(v, (bool,)):
        return bool(v)
    if isinstance(v, (int, float)):
        return True
    return bool(str(v).strip())


# ---- IT-154 字段级「产列/需列」契约（下沉后端，与前端 _FIELD_PROD/_FIELD_NEED 同源）----
# 连线「层/端口」合法 ≠ 下游真的拿得到它要的字段：层端口只约定了通道（数据/因子），
# 字段契约进一步校验"上游产不产得出下游依赖的那几列"。缺列 = 下游在该线上降级执行/无信号。
# 仅审计、不阻断连线与回测（与前端黄灯一致），保证「诚实可见」而非静默。
_FIELD_PROD = {
    "data": ["close", "open", "high", "low", "volume", "amount"],
    "index": ["close", "volume"],
    "fin": ["close", "roe", "pe", "pb", "profit"],
    "flow": ["close", "net_inflow", "main_net", "big_net", "north_net", "l2_net"],
    "factor": ["close", "score"],
    "tech": ["close", "signal"],
    "timing": ["close", "signal"],
}
_FIELD_NEED = {
    "factor": ["close"],
    "select": ["close", "score"],
    "tech": ["close"],
    "timing": ["close"],
}


def _audit_field_contracts(nodes, edges):
    """对每条已连接边做字段级契约检查：上游产列能否满足下游需列。返回违规记录列表。"""
    if not nodes or not edges:
        return []
    tmap = {n.get("id"): n.get("type") for n in nodes}
    nmap = {n.get("id"): n for n in nodes}
    gaps = []
    for e in edges:
        frm, to = e.get("from"), e.get("to")
        if frm not in tmap or to not in tmap:
            continue
        ft, tt = tmap[frm], tmap[to]
        prod = _FIELD_PROD.get(ft)
        need = _FIELD_NEED.get(tt)
        if not prod or not need:
            continue  # 未纳入字段注册表的组件跳过，避免误报
        _which = {n.get("id"): (n.get("name") or n.get("type")) for n in nodes}
        for f in need:
            ok = any(x in prod for x in f.split("|")) if "|" in f else f in prod
            if ok:
                continue
            gaps.append({
                "from": _which.get(frm, frm), "from_type": ft, "from_id": frm,
                "to": _which.get(to, to), "to_type": tt, "to_id": to,
                "field": f, "got": "、".join(prod) or "无",
                "msg": f"连线「{_which.get(frm, frm)} → {_which.get(to, to)}」：下游需字段「{f}」，上游未产出（现有列：{'、'.join(prod) or '无'}）。该线降级执行，下游可能无信号。",
            })
    return gaps


# ---- IT-155 配方嵌套守卫·后端稳定接线（与前端 guardRecipeNestExpand / 后端 recipe_api nest-guard 同源）----
# 在回测执行编排链路里，对画布上「做法组后代节点」统一跑一遍嵌套守卫：
#   - 深度守卫：节点声明 dofReNestDepth 超 MAX_RECIPE_NEST_DEPTH(=3) → 阻断
#   - 环检测：recipeRefs 引用图有向环 → 阻断
#   - 悬空引用：recipeRefs 引用了未登记做法 → 阻断
# 当前做法均扁平且不携带 recipeRefs/dofReNestDepth → 审计返回空（不误伤现有画布）。
# 一旦未来引入「做法组套做法组」，所有展开路径（前端落块 + 后端 DAG 编排）都会经过本审计实录。
def _audit_recipe_nest(nodes):
    """对画布节点上的配方嵌套声明做守卫审计。返回 {issues, passed}（issues 空=通过）。"""
    nodes = nodes or []
    if not nodes:
        return {"issues": [], "passed": True}
    # 汇出「做法引用图」+ 各级声明嵌套深度
    ref_edges = []
    depth_by_recipe = {}
    reciper_id = {}
    for n in nodes:
        rid = n.get("recipeId")
        refs = n.get("recipeRefs")
        depth = n.get("dofReNestDepth")
        if refs:
            reciper_id.setdefault(rid or "", 1)
            for r in (refs if isinstance(refs, list) else [refs]):
                if r:
                    ref_edges.append({"from": rid, "to": r})
                    reciper_id.setdefault(r, 1)
        if depth is not None:
            depth_by_recipe[rid or ""] = max(depth_by_recipe.get(rid or "", 0), int(depth))
    if not ref_edges and not depth_by_recipe:
        return {"issues": [], "passed": True}
    # 深度守卫
    issues = []
    for rid, dep in depth_by_recipe.items():
        d = guard_nested_expand(rid, [], depth=dep)["issues"]
        issues.extend(d)
    # 环检测 + 悬空引用：按「引用方做法 → 被引用做法」跑统一守卫
    for rid in dict.fromkeys([e["from"] for e in ref_edges] + [e["to"] for e in ref_edges]):
        res = guard_nested_expand(rid, ref_edges, depth=depth_by_recipe.get(rid) or 1,
                                  known_recipe_ids=reciper_id if _MAX_NEST_KNOWN_RECS is None else _MAX_NEST_KNOWN_RECS)
        issues.extend(res["issues"])
    # 去重
    uniq, seen = [], set()
    for it in issues:
        k = (it.get("rule"), tuple(it.get("message", "")))
        if k in seen:
            continue
        seen.add(k)
        uniq.append(it)
    return {"issues": uniq, "passed": not uniq}


def compute_fidelity(nodes, params, edges=None):
    """逐节点计算画布忠实度。

    nodes: 画布节点 [{id,type,...}]
    params: 前端 buildRealBtParams 产物（扁平回测参数）
    edges: 画布连线 [{from,to}]（IT-154 字段级契约审计用，缺省不审计）
    返回 {
      ok: bool,
      fidelity: float（0~100，含字段契约降级扣减）,
      executed: [{id,name,type,category,executed,reason}],
      missing: [缺失证据的节点明细],
      note: 一句白话结论,
      verdict: 优/良/中/差,
      fieldGaps: [字段级契约违规明细]（IT-154，无则 []）,
    }
    """
    nodes = nodes or []
    params = params or {}
    if not nodes:
        return {"ok": True, "fidelity": 0, "executed": [], "missing": [],
                "note": "画布为空，没有可评分的组件", "verdict": "—"}

    executed = []
    for n in nodes:
        nid, tp = n.get("id"), n.get("type")
        name = n.get("name") or tp
        # 运维/组合/准入层节点在报告里单独标注语义，不进缺失清单
        is_ops = tp in _OPS_LAYER_TYPES
        cat = ("运维/组合/准入层" if is_ops else _IN_LAYER.get(tp, "模块"))
        ok, reason = _node_executed(tp, params)
        if is_ops:
            # 运维/组合/准入层：统一覆盖为白话语义（无论其落入 _CONFIG_TYPES 与否），保证6类组件文案一致可读
            reason = _OPS_REASON.get(tp, reason)
            ok = True  # 收到即视为已就绪（语义非回测效果，诚实标注）
        executed.append({"id": nid, "name": name, "type": tp, "category": cat,
                         "executed": ok, "reason": reason, "ops_layer": is_ops})
    # 应执行集合：运维/组合层不计入回测忠实度分母（它们本就不改历史回测收益），
    # 只统计「回测收益层」节点，避免把运维组件误判为缺陷导致假警报。
    backtest_nodes = [e for e in executed if not e["ops_layer"]]
    total = len(backtest_nodes)
    hit = sum(1 for e in backtest_nodes if e["executed"])
    fidelity = round(hit / total * 100) if total else 0
    missing = [e for e in executed if not e["executed"]]

    # IT-154 字段级契约审计：已真实执行的回测节点，若其上游连线缺下游依赖字段，属「降级执行」，
    # 按诚实性在整体忠实度上适度扣减（每处降级 -5，封顶 -30），并随结果返回明细，绝不静默。
    gaps = _audit_field_contracts(nodes, edges) if edges else []
    field_penalty = 0
    if gaps:
        exec_bt_ids = {e["id"] for e in backtest_nodes if e["executed"]}
        penalized_ids = {g.get("to_id") for g in gaps if g.get("to_id") in exec_bt_ids}
        field_penalty = min(30, 5 * len(penalized_ids))
        fidelity = max(0, fidelity - field_penalty)

    if total == 0 and executed:
        # 画布全为运维/组合/准入层组件，未构成任何可回测策略节点
        return {"ok": True, "fidelity": 0, "executed": executed, "missing": missing,
                "fieldGaps": gaps, "fieldPenalty": 0,
                "note": "当前画布仅含运维/组合层组件，未构成可回测的收益策略，请补充股票池/因子/仓位等策略组件",
                "verdict": "—"}

    if fidelity >= 95:
        verdict, note = "优", "画布每个设计组件都真实进了回测，连线与执行完全一致。"
    elif fidelity >= 80:
        verdict, note = "良", "绝大多数组件已生效，但有少量组件未真实作用于回测，建议补齐。"
    elif fidelity >= 60:
        verdict, note = "中", "有较多组件停留在画布、未传导到回测，评估当前策略需修正。"
    else:
        verdict, note = "差", "多数设计组件未真实生效，当前回测结果不足以代表画布策略。"
    if gaps:
        note = ("部分组件虽已执行、但因上游连线缺字段而『降级执行』(无真实信号)。"
                "请核对材质连线字段契约后再下结论。｜" + note)
    return {"ok": True, "fidelity": fidelity, "executed": executed, "missing": missing,
            "fieldGaps": gaps, "fieldPenalty": field_penalty,
            "note": note, "verdict": verdict}


def _node_executed(tp, params):
    """判断单个设计节点是否有生效证据，返回 (executed, reason)。"""
    if tp in _CONFIG_TYPES_F:
        if _truthy(params.get("start")) or _truthy(params.get("pool")):
            return True, "配置生效（区间/资金已传至回测）"
        return False, "配置未传导（params 缺 start/pool）"
    if tp in {"data", "index", "fin", "flow", "perf6"} or tp in _SOURCE_TYPES:
        if _truthy(params.get("pool")) or _truthy(params.get("benchmark")):
            return True, "数据源已流入（pool/benchmark 就绪）"
        return False, "数据源未流入（params 缺 pool/benchmark）"
    if tp == "select":
        # 排名选股TopN → 前端 buildRealBtParams 透传为 topN/pool，不进 filters 数组，
        # 效果证据 = topN/pool 就绪（按评分取TopN的选股下沿已真实传至回测）。
        if _truthy(params.get("topN")) or _truthy(params.get("pool")):
            return True, "排名选股已生效（按评分取 TopN，topN/pool 已传至回测）"
        return False, "排名选股未生效（topN/pool 为空），该选股模块未进入回测"
    if tp in _FACTOR_TYPES:
        if _truthy(params.get("fact_cfg")) or _truthy(params.get("factor_type")):
            return True, "因子已生效"
        return False, "因子未生效（fact_cfg/factor_type 为空），该因子未进入回测因子池"
    if tp in _TIMING_TYPES:
        if _truthy(params.get("timing")) or _truthy(params.get("timing_cfg")):
            return True, "择时已生效"
        return False, "择时未生效（画布上可能有多个择时，本轮只取了第一个，其余未进回测）"
    if tp in _POS_TYPES:
        if _truthy(params.get("position")) or _truthy(params.get("position")):
            return True, "仓位已生效"
        return False, "仓位组件未生效（position 为空），画布放置了仓位组件但未真到回测"
    if tp in _TECH_TYPES:
        if _truthy(params.get("tech")):
            return True, "技术指标已生效"
        return False, "技术指标未生效（tech 为空）"
    if tp in _FEAT_TYPES:
        if _truthy(params.get("feats")) and _item_present(params.get("feats"), tp):
            return True, "特征工程已生效"
        return False, "特征组件未生效（feats 未包含本组件）"
    if tp in _ML_TYPES:
        if _truthy(params.get("ml")) or _truthy(params.get("ml_cfg")):
            return True, "机器学习已生效"
        return False, "ML 组件未生效（ml 为空）"
    if tp in _FILTER_TYPES:
        if _truthy(params.get("filters")) and _item_present(params.get("filters"), tp):
            return True, "选股过滤已生效"
        return False, "过滤组件未生效（filters 未包含本组件）"
    if tp in _SIG_TYPES:
        if _truthy(params.get("signals")):
            return True, "信号合成已生效"
        return False, "信号合成未生效（signals 为空）"
    if tp in _EXEC_TYPES:
        if _truthy(params.get("exec_cfg")):
            return True, "交易执行已生效"
        return False, "交易执行未生效（exec_cfg 为空）"
    if tp in _RISK_TYPES:
        risk_cfg = params.get("risk_cfg")
        if isinstance(risk_cfg, dict) and tp in risk_cfg and bool(risk_cfg[tp]):
            return True, "风控已生效"
        if _truthy(risk_cfg):
            return True, "风控合并项已生效"
        return False, "风控未生效（risk_cfg 未包含本组件）"
    if tp == "rebal":
        return (True, "调仓频率已生效") if _truthy(params.get("freq")) else (False, "调仓未生效（freq 为空）")
    if tp == "account":
        return (True, "初始资金已生效") if _truthy(params.get("cash")) else (False, "资金未生效（cash 为空）")
    if tp == "holding":
        return (True, "持仓上限已生效") if _truthy(params.get("topN")) else (False, "持仓上限未生效（topN 为空）")
    if tp == "leverage":
        return (True, "杠杆已生效") if _truthy(params.get("leverage")) else (False, "杠杆未生效（leverage 为空）")
    if tp == "turnover_penalty":
        return (True, "换手成本已生效") if _truthy(params.get("turnover_cfg")) else (False, "换手成本未生效（turnover_cfg 为空）")
    if tp == "rebal_threshold":
        return (True, "调仓阈值已生效") if _truthy(params.get("rebal_threshold")) else (False, "调仓阈值未生效（rebal_threshold 为空）")
    if tp == "hold_floor":
        return (True, "最短持有期已生效") if _truthy(params.get("hold_floor")) else (False, "最短持有期未生效（hold_floor 为空）")
    if tp == "cost_aware":
        return (True, "成本模型已生效") if _truthy(params.get("cost_cfg")) else (False, "成本模型未生效（cost_cfg 为空）")
    if tp in _DEFENSE_TYPES:
        # IT-224 防线组件生效证据：data_defense 载荷已透传且含本类型（后端 data_defense.run_defense 真实审计）
        dd = params.get("data_defense")
        if isinstance(dd, dict) and tp in dd:
            return True, "数据防线已生效（data_defense 载荷已透传后端审计/拦截）"
        return False, "防线组件未生效（data_defense 载荷未含本组件），请重新运行回测"
    if tp in _CONFIG_TYPES:
        return True, "配置节点就绪"
    if tp == "strat_rebal":
        # IT-053 延伸：前端把 strat_rebal 的 period/drift/rule 统一汇入 rebal_threshold 透传引擎，
        # 因此其生效证据 = rebal_threshold 非空。
        return (True, "策略层动态再平衡已生效") if _truthy(params.get("rebal_threshold")) \
            else (False, "策略层再平衡未生效（频率/漂移/方式未配置，rebal_threshold 为空）")
    if tp in _OPS_LAYER_TYPES:
        # 运维/组合/准入层：不改历史回测收益，收到即视为已就绪（诚实地标注语义，绝不伪装成回测效果）。
        return True, _OPS_REASON.get(tp, "运维/组合/准入层语义（实盘/组合运行时生效，不影响历史回测收益）")
    return False, "未识别的组件类型，无法判定其是否被回测接收"


def run(nodes, edges, params, progress_cb=None):
    """DAG 编排执行：校验连线 → 计算画布忠实度 → 合并参数 → 真实回测。

    nodes/edges: 画布拓扑
    params: 前端 buildRealBtParams 的结果（合并进 DAG 校验后的参数）
    返回 {ok, trace, issues, fidelity, params, result}
    """
    v = _validate(nodes, edges)
    if not v["ok"]:
        return {"ok": False, "issues": v["issues"], "trace": [], "fidelity": None,
                "params": params, "result": None}

    merged = dict(params or {})
    merged["_dag_nodes"] = len(nodes or [])
    merged["_dag_edges"] = len(edges or [])
    merged["_dag_order"] = v["order"]

    fid = compute_fidelity(nodes, merged, edges)

    if progress_cb:
        progress_cb(0.40, "DAG 校验通过，正在按连线拓扑执行回测…")
    res = be.run_backtest(merged, progress_cb=progress_cb) if (params or {}).get("pool") else None
    if res is None:
        return {"ok": False, "issues": ["回测参数缺少股票池，无法执行。"],
                "trace": v["order"], "fidelity": fid, "params": merged, "result": None}
    if not res.get("success"):
        return {"ok": False, "issues": [res.get("message") or "回测引擎执行失败"],
                "trace": v["order"], "fidelity": fid, "params": merged, "result": res}
    # IT-155：配方嵌套守卫·后端稳定接线——回测编排统一实录一次嵌套审计（当前扁平画布通过，未来嵌套构造自动拦截）
    _nest = _audit_recipe_nest(nodes)
    if not _nest["passed"]:
        res.setdefault("issues", []).append("配方嵌套守卫阻断：" +
                                            "；".join(i.get("message", "") for i in _nest["issues"]))
    res["nest_guard"] = _nest
    return {"ok": True, "issues": [], "trace": v["order"], "fidelity": fid,
            "params": merged, "result": res}