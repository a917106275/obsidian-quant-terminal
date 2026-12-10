# -*- coding: utf-8 -*-
"""J-03 复合模块嵌套守卫（骨架 + 可复用守卫，防递归爆栈/死循环）。

背景（seed_knowledge R1.3）：当前拖拽为「展平原子组件列表」，尚无「做法组套做法组」的
递归路径，因此环/死循环目前构造不出来。本守卫是【未来防御性守卫】：等将来引入用户级
复合模块（做法组内再嵌做法组）时，递归展开路径【必须】经过本模块的守卫入口，防止
  (a) 嵌套深度无限增长 → 爆栈；
  (b) 做法组 A 引用 B、B 又引用 A → 递归死循环。

与实况对齐：当前阶段不产生递归，un-nested/非环场景一律放行，不误伤现有画布；
只有将来深度 >MAX 或出现有向环时才拦（防御性阻断，超限即软阻断并给出可读原因）。

可复用范式（所有未来的递归展开都必须复用）：
  - MAX_RECIPE_NEST_DEPTH = 3        : 建议最大嵌套深度（做法组套做法组最多 3 层）
  - detect_nested_cycle(edges)       : 有向环检测（Kahn 拓扑残余），返回成环节点路径
  - validate_nest_depth(depth)       : 深度守卫（超出上限返回超限诊断）
  - guard_nested_expand(recipe_id, edges, depth): 守卫总入口——子层递归展开前调用一次，
    返回 {ok, issues}；ok=False 时调用方必须停止展开（防御性阻断）。
"""
from enum import Enum

MAX_RECIPE_NEST_DEPTH = 3  # 做法组嵌套最大允许层数（含该层自身）


class NestedGuardIssue(Enum):
    MAX_DEPTH = "max_depth"   # 超限：嵌套层数 > MAX_RECIPE_NEST_DEPTH
    CYCLE = "cycle"           # 死循环：做法组引用形成有向环
    NO_REF = "no_ref"         # 悬空引用：引用了不存在的做法模板（配套保护，防孤儿展开）


def validate_nest_depth(depth):
    """深度守卫：depth 为当前要展开的嵌套层数（从 1 起）。
    超过 MAX_RECIPE_NEST_DEPTH(=3) 返回超限诊断 dict；否则返回 None。"""
    if depth > MAX_RECIPE_NEST_DEPTH:
        return {
            "ok": False,
            "rule": NestedGuardIssue.MAX_DEPTH.value,
            "limit": MAX_RECIPE_NEST_DEPTH,
            "current": depth,
            "message": (f"做法组嵌套深度达到 {depth} 层，超过允许上限 "
                        f"{MAX_RECIPE_NEST_DEPTH} 层（防止递归爆栈）。请把复合做法拆浅或改回原子组件。"),
        }
    return None


def detect_nested_cycle(edges):
    """有向环检测：Kahn 拓扑排序，邻接 from->to。返回成环节点路径列表。
    edges 形如 [{from:'R_A', to:'R_B'}, ...]。无环返回 []。
    做法：反复移除「入度=0」节点；最终残余节点必处于某环（有向环上至少一个点入度>0）。
    环路径按残余节点在拓扑残余邻接中回溯，给出可读的环链。"""
    if not edges:
        return []
    adj = {}
    indeg = {}
    nodes = set()
    edges_n = 0
    for e in edges:
        f = e.get("from")
        t = e.get("to")
        if not f or not t:
            continue
        nodes.add(f)
        nodes.add(t)
        adj.setdefault(f, []).append(t)
        indeg.setdefault(t, 0)
        indeg[t] = indeg.get(t, 0) + 1
        if f not in indeg:
            indeg[f] = indeg.get(f, 0)
        edges_n += 1
    if not nodes:
        return []
    from collections import deque
    q = deque([n for n in nodes if indeg.get(n, 0) == 0])
    removed = set()
    while q:
        u = q.popleft()
        removed.add(u)
        for v in adj.get(u, []):
            indeg[v] = indeg.get(v, 0) - 1
            if indeg[v] == 0:
                q.append(v)
    residual = [n for n in nodes if n not in removed]
    if not residual:
        return []
    # 追踪成环节点链：从残余邻接抽取环（每个残余点至少一条出边指向残余点/自环）
    cycles = []
    seen = set()
    for start in residual:
        if start in seen:
            continue
        path = []
        cur = start
        guard = 0
        while cur not in seen and guard <= len(residual):
            if cur not in residual:
                break
            seen.add(cur)
            path.append(cur)
            nxts = [v for v in adj.get(cur, []) if v in residual]
            if not nxts:
                break
            cur = nxts[0]
            guard += 1
        if path:
            path.append(start)
            cycles.append(path)
    return cycles


def guard_nested_expand(recipe_id, edges=None, depth=1, known_recipe_ids=None):
    """守卫总入口（J-03 强制要求：未来「做法组套做法组」递归展开路径必须在每层展开前调用）。

    params:
      recipe_id         : 当前要展开的做法组 ID（仅用于报错定位，可为空字符串）
      edges             : 本层做法组引用的子做法组/子组件边 [{from,to}]
      depth             : 当前嵌套层数（从 1 起）
      known_recipe_ids  : 已登记的做法模板 ID 集合（支持悬空引用检查；缺省跳过）
    returns            : {"ok": bool, "recipe_id": str, "depth": int, "issues": [dict,...]}
                          ok=False 时调用方必须停止展开（防御性阻断）。
    """
    issues = []
    d_err = validate_nest_depth(depth)
    if d_err:
        issues.append(d_err)
    cycles = detect_nested_cycle(edges)
    for c in cycles:
        issues.append({
            "ok": False,
            "rule": NestedGuardIssue.CYCLE.value,
            "cycle": c,
            "message": f"做法组引用形成死循环：{'→'.join(c)}。禁止递归展开（防止死循环）。",
        })
    if known_recipe_ids and edges:
        for e in edges:
            ref = e.get("to")
            if ref and ref not in known_recipe_ids:
                issues.append({
                    "ok": False,
                    "rule": NestedGuardIssue.NO_REF.value,
                    "ref": ref,
                    "message": f"引用不存在/未登记的做法模板「{ref}」，禁止展开（悬空引用）。",
                })
    ok = not issues
    return {"ok": ok, "recipe_id": recipe_id or "", "depth": depth, "issues": issues}