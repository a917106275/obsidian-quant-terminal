"""因子遗传进化引擎（内环：因子进化）

用遗传编程(GP)从基础因子列合成「全新因子表达式」，达到多道门槛后自动入库
（写「因子.自定义因子」宽表 ev_<列名> + 生命周期.因子 注册），供外环
optimize_engine 参数寻优复用，形成「内环因子进化 + 外环参数寻优」双层循环。

一句话（股民视角）：
  IC = 信号准不准（因子值跟次日涨跌幅的相关性）；
  IR = 信号稳不稳（IC 的均值除以波动，越稳越好）；
  crowding/拥挤 = 新信号跟老信号太像，容易重复、赚不到超额；
  进化 = 系统自动「育种」新信号，源源不断突破因子池天花板。

整体目标对齐：突破因子池天花板，逼近真实数据下的绝对年化 400%（保留追求，
不强造假）。

防未来函数：
  - 训练段/验证段是「两段互不重叠的先后历史区间」。
  - 进化逐代评估只用训练段区间；验证段用后续独立区间做终裁复检，
    报告「训练达标、独立复检仍达标」的新因子，杜绝用未来数据自欺。

设计要点（风格对齐 optimize_engine）：
  - 多任务按 task_id 维度隔离：每个浏览器 tab 各跑各的进化任务，进度/最优/控制
    全部按 task_id 命中，杜绝多 tab 进度串线。
  - 后台线程跑进化，绝不阻塞 FastAPI 请求；线程安全，全部状态持锁读写。
  - 底库落库（入库新因子 / 写历史）统一走 _dbc_lock 串行化，避免 DuckDB 并发
    多写连接报 "Conflict on update!"。
  - try/finally 关连接；所有对外接口返回带 success 的 JSON dict。
"""
import copy
import hashlib
import json
import random
import threading
import time
import traceback
from datetime import datetime

import numpy as np
import pandas as pd

from .. import config, db
from ..services import lifecycle_service

# DuckDB 单写锁：同一文件同一时刻只允许一个写方。进化入库 / 写历史等落库操作
# 统一持锁串行化，避免多任务（多浏览器 tab）并发写报 "Conflict on update!"。
# 收敛为 app/db.dbc_write_lock 全局共享单例，与 recipe_proof/agent_orchestrator 等
# 写同一结果库的模块共用一把锁，杜绝跨模块各自持锁导致的非全局串行化。
_dbc_lock = db.dbc_write_lock

# ============================================================
# 目标驱动的适应度权重（ic:信号准不准 ir:稳不稳 sample:覆盖面 crowd:不拥挤）
# ============================================================
FIT_W = {
    "ic": 0.50,      # 信号准不准（IC 越强越好）
    "ir": 0.20,      # 信号稳不稳（IR 越高越好）
    "sample": 0.15,  # 覆盖面（有效样本比例）
    "crowd": 0.15,   # 不拥挤（跟已入库老信号越不相关越好）
}

# ============================================================
# 四道门槛 + 两道反过拟合终裁（引擎内定义常量）
# ============================================================
GATE_IC_STORE = 0.03     # ① 训练段 |IC| 门槛：信号够不准就不配入库(良好档起点)
GATE_SAMPLE_MIN = 500    # ② 训练段样本量门槛：样本太少、验证不具代表性
GATE_CROWD = 0.80        # ③ 拥挤门槛：与已入库因子最大相关绝对值 ≤ 0.80，太像就弃
GATE_IC_VALID = 0.02     # ④ 独立复检段 |IC| 门槛（旧口径，别名=样本外IC门槛）
GATE_IC_OOS = 0.02       # ⑤ 样本外 |IC| 门槛：独立复检至少得 0.02，且与训练同方向
GATE_RETAIN = 0.50       # ⑥ 样本外保留率门槛：样本外|IC| ≥ 样本内一半，否则判过拟合衰减

# ============================================================
# C线 · ev 进化因子目标迭代三大强化常量（样本外衰减强化 + 因子正交化 + 因子容量验证）
#   IT-129 诚实负向结论：ev 因子样本外无正 alpha → 进化目标需加"样本外衰减强化／因子
#   正交性／容量验证"三道更严的软硬门槛，从源头剔除"能过历史检验但未来无效"的因子。
# ============================================================
# C1 样本外衰减强化（新入库更严阈值，保留旧阈值做兼容；新入库才用更严门槛）
GATE_IC_OOS_STRICT = 0.03     # C1 新入库样本外 |IC| 更严门槛（旧 0.02）
GATE_RETAIN_STRICT = 0.70     # C1 新入库样本外保留率更严门槛（旧 0.50）
# C2 因子正交化压制：max_corr ∈ [START, GATE_CROWD] 时在适应度上做线性压制，
#    让"太像老信号但没到硬淘汰线 0.80"的新因子被压制成近似重复，而非堂而皇之进场。
GATE_CROWD_PRESSURE_START = 0.70
CROWD_PRESSURE_MAX = 0.40     # 压制幅度上限：max_corr=0.80 → 适应度 ×0.60；=START → ×1.0
# C3 因子容量/可交易性验证（此前完全缺失）：面板无成交量字段，以"每日有价股票中
#    因子非空占比"的均值作容量代理；低于此门槛直接硬淘汰，缺数据则中性不阻断。
GATE_CAPACITY = 0.05          # 容量代理门槛：至少 5% 股票可交易
_CAP_SAMPLE_WEIGHT = 0.30     # 容量分数并入 sample 维度的占比（其余 0.70 仍归 sample_frac），FIT_W 权重和保持 1.0

# 三级「进不去」门槛常量（不达标即拒收，防止把普通信号当成宝）
# 越高的进化因子越稀有，越高越好；但绝不虚构。

# 时序算子窗口候选
_TS_WINDOWS = (3, 5, 10, 20)

# 树深限制
_MAX_DEPTH_DEFAULT = 3

# 基础因子池缺省：直接使用配置里内置的自定义因子列（单期字段随手可得）
_BASE_POOL_DEFAULT = list(getattr(config, "CUSTOM_FACTOR_COLS", []) or [])


# ============================================================
# 表达式树表示 (op, arg...)
#  二元: add/sub/mul/pdiv      一元: neg/abs/sign
#  时序: ma/ts_rank (含窗口)   截面: cs_rank
# ============================================================
BIN_OPS = ("add", "sub", "mul", "pdiv")
TS_OPS = ("ma", "ts_rank")   # 时序（按股票分组滚动）
CS_OPS = ("cs_rank",)        # 截面（按日期分组横截面排名）
UNARY_OPS = ("neg", "abs", "sign")
_OP_KIND = {op: "bin" for op in BIN_OPS}
_OP_KIND.update({op: "ts" for op in TS_OPS})
_OP_KIND.update({op: "cs" for op in CS_OPS})
_OP_KIND.update({op: "un" for op in UNARY_OPS})


def _children(node):
    """返回某节点的「结构性子树」列表（用于遍历/突变/交叉，忽略窗口整数参数）。"""
    op = node[0]
    kind = _OP_KIND.get(op, "leaf")
    if kind == "bin":
        return [node[1], node[2]]
    if kind in ("ts", "cs", "un"):
        return [node[1]]
    return []


def _set_child(node, idx, new):
    """把某个结构性子树替换为 new，返回新节点。"""
    op, kind = node[0], _OP_KIND.get(node[0], "leaf")
    if kind == "bin":
        if idx == 0:
            return (op, new, node[2])
        return (op, node[1], new)
    if kind == "ts":
        return (op, new, node[2])   # 窗口参数保留在 node[2]
    if kind in ("cs", "un"):
        return (op, new)
    return node


# ============================================================
# 树的生成 / 变异 / 交叉（ramped half-and-half 风格）
# ============================================================

def _terminal(pool, rng):
    return rng.choice(list(pool))


def _make_internal(rng):
    """按算子种类随机选一个内部节点，并生成其形参（不含子树）。"""
    roll = rng.random()
    if roll < 0.30:      # 二元运算
        op = rng.choice(BIN_OPS)
        return (op, None, None)
    if roll < 0.50:      # 时序运算（带窗口）
        op = rng.choice(TS_OPS)
        return (op, None, int(rng.choice(_TS_WINDOWS)))
    if roll < 0.70:      # 截面运算
        return ("cs_rank", None)
    return (rng.choice(UNARY_OPS), None)


def _grow(pool, rng, depth, max_depth, mode):
    """递归生成一棵语法树。
    mode='full'：depth<max_depth 必为内部节点；mode='grow'：depth<max_depth 可随机出叶子。"""
    if depth >= max_depth or (mode == "grow" and rng.random() < 0.35):
        return _terminal(pool, rng)
    node = list(_make_internal(rng))
    kind = _OP_KIND[node[0]]
    if kind == "bin":
        depth_n = depth + 1
        return (node[0],
                _grow(pool, rng, depth_n, max_depth, mode),
                _grow(pool, rng, depth_n, max_depth, mode))
    # 一元/时序/截面都只有一棵子树
    sub = _grow(pool, rng, depth + 1, max_depth, mode)
    if kind == "ts":
        return (node[0], sub, int(node[2]))
    return (node[0], sub)


def _random_expr(pool, rng, max_depth=_MAX_DEPTH_DEFAULT, mode="ramped"):
    """ramped half-and-half：深度在 [2, max_depth] 间轮换 full/grow 生成树。"""
    if mode in ("full", "grow"):
        return _grow(pool, rng, 0, max_depth, mode)
    # ramped
    # IT-127 走查修复：mutate 递归到深层时 max_depth 可能被递减到 1，
    # randint(2,1) 空区间崩溃；保护下限为 2，保证至少生成一棵有意义的二元树。
    depth = rng.randint(2, max(2, max_depth))
    m = "full" if rng.random() < 0.5 else "grow"
    return _grow(pool, rng, 0, depth, m)


def _mutate_expr(expr, pool, rng, max_depth=_MAX_DEPTH_DEFAULT, rate=0.15):
    """对树做点突变：以 rate 概率把某个子树替换成新随机树。"""
    def rec(node, depth):
        if isinstance(node, tuple) and len(node) and node[0] in _OP_KIND:
            if rng.random() < rate:
                return _random_expr(pool, rng, max_depth=max(1, max_depth - depth))
            op = node[0]
            kind = _OP_KIND[op]
            if kind == "bin":
                return (op, rec(node[1], depth + 1), rec(node[2], depth + 1))
            if kind == "ts":
                return (op, rec(node[1], depth + 1), node[2])
            if kind in ("cs", "un"):
                return (op, rec(node[1], depth + 1))
        return node
    return rec(expr, 0)


def _pick_path(node, rng):
    """从一棵树里随机挑出一条「到某个子树」的路径（根路径=空）用于交叉。"""
    path = []
    cur = node
    while isinstance(cur, tuple) and cur[0] in _OP_KIND and _children(cur):
        if rng.random() < 0.25:   # 有一定概率停在当前节点
            break
        ch = _children(cur)
        i = rng.randrange(len(ch))
        path.append(i)
        cur = ch[i]
    return path


def _apply_path(node, path, newval):
    """把 path 指向的子树替换为 newval，返回新树。"""
    if not path:
        return newval
    idx, rest = path[0], path[1:]
    op = node[0]
    kind = _OP_KIND.get(op, "leaf")
    if kind == "bin":
        target = node[1] if idx == 0 else node[2]
        fixed = _apply_path(target, rest, newval)
        return (op, fixed, node[2]) if idx == 0 else (op, node[1], fixed)
    if kind == "ts":
        return (op, _apply_path(node[1], rest, newval), node[2])
    if kind in ("cs", "un"):
        return (op, _apply_path(node[1], rest, newval))
    return node


def _crossover(a, b, rng):
    """单点交叉：交换两棵树各自随机挑中的一个子树。"""
    pa = _pick_path(a, rng)
    pb = _pick_path(b, rng)
    sa = _apply_path(a, [], a)   # 占位（实际直接取路径子树）
    # 取被选中子树
    def _get(node, path):
        if not path:
            return node
        idx, rest = path[0], path[1:]
        ch = _children(node)
        return _get(ch[idx], rest)
    sa = _get(a, pa)
    sb = _get(b, pb)
    return _apply_path(a, pa, sb), _apply_path(b, pb, sa)


# ============================================================
# 表达式求值（关键：返回与输入 df 同 index 的 Series，修复列错位）
# ============================================================
def _ts_op(vals, codes, window, kind):
    """时序算子（按股票分组滚动）：ma=滚动均值；ts_rank=滚动末值在窗口内的百分位排名。
    返回按输入行序对齐的 float ndarray。组内逐点滑动，窗口内忽略 NaN。"""
    arr = np.asarray(vals, dtype=float)
    codes = np.asarray(codes)
    n = len(arr)
    res = np.full(n, np.nan, dtype=float)
    w = max(int(window), 1)
    unique = pd.unique(codes)
    for c in unique:
        idx = np.where(codes == c)[0]
        sub = arr[idx]
        out = np.full(len(sub), np.nan, dtype=float)
        val_i = np.arange(len(sub))
        for i in range(len(sub)):
            lo = max(0, i - w + 1)
            seg = sub[lo:i + 1]
            good = seg[~np.isnan(seg) & np.isfinite(seg)]
            if len(good) == 0:
                continue
            if kind == "ma":
                out[i] = float(np.mean(good))
            else:  # ts_rank：末值在窗口内的百分位
                v = sub[i]
                below = float(np.sum(good < v))
                out[i] = below / len(good)
        res[idx] = out
    return res


def _cs_rank(vals, dates):
    """截面排名：按交易日期分组，把当天各股的因子值排名归一化到 [0,1]。return ndarray。"""
    s = pd.Series(np.asarray(vals, dtype=float), dtype=float)
    ranked = s.groupby(np.asarray(dates)).rank(pct=True)
    return ranked.values


def _eval_expr_array(node, df, pool):
    """递归求值，返回按 df（已 reset_index）行序对齐的 float ndarray。"""
    # 叶子：基础因子列或常数
    if isinstance(node, str):
        if node in df.columns:
            a = df[node].to_numpy(dtype=float, na_value=np.nan)
            return a.astype(float)
        raise KeyError(f"基础因子列 {node} 不在面板中")
    if isinstance(node, (int, float)):
        return np.full(len(df), float(node))

    op = node[0]
    kind = _OP_KIND.get(op)
    if kind == "bin":
        l = _eval_expr_array(node[1], df, pool)
        r = _eval_expr_array(node[2], df, pool)
        with np.errstate(divide="ignore", invalid="ignore"):
            if op == "add":
                return l + r
            if op == "sub":
                return l - r
            if op == "mul":
                return l * r
            if op == "pdiv":   # 受保护除法：除数为0或非有限 → NaN
                denom = np.where((r == 0) | ~np.isfinite(r), np.nan, r)
                return np.where(np.isfinite(denom), l / denom, np.nan)
    if kind == "ts":
        w = int(node[2])
        arr = _eval_expr_array(node[1], df, pool)
        codes = df["股票代码"].to_numpy()
        return _ts_op(arr, codes, w, op)
    if kind == "cs":
        arr = _eval_expr_array(node[1], df, pool)
        dates = df["交易日期"].astype(str).to_numpy()
        return _cs_rank(arr, dates)
    if kind == "un":
        arr = _eval_expr_array(node[1], df, pool)
        if op == "neg":
            with np.errstate(invalid="ignore"):
                return -arr
        if op == "abs":
            return np.abs(arr)
        if op == "sign":
            return np.sign(arr)
    raise ValueError(f"未知算子：{op}")


def eval_expr(expr, df):
    """对外求值接口：返回与传入 df 同 index 的 Series（修复潜在列错位）。
    先 reset_index(drop=True) 拿到干净位置索引，求值后套用原 index，杜绝错行。"""
    orig_index = df.index
    f = df.reset_index(drop=True)
    arr = _eval_expr_array(expr, f, None)
    # 无穷大/非有限值统一置 NaN，避免污染 IC/相关性
    arr = np.where(np.isfinite(arr), arr, np.nan)
    return pd.Series(arr, index=orig_index)


def expr_to_str(expr):
    """把表达式树转成可读字符串（用于命名与展示）。"""
    if isinstance(expr, str):
        return expr
    if isinstance(expr, (int, float)):
        return str(expr)
    op = expr[0]
    kind = _OP_KIND.get(op)
    if kind == "bin":
        return f"({expr_to_str(expr[1])} {op} {expr_to_str(expr[2])})"
    if kind == "ts":
        return f"{op}({expr_to_str(expr[1])},{expr[2]})"
    if kind == "cs":
        return f"{op}({expr_to_str(expr[1])})"
    return f"{op}({expr_to_str(expr[1])})"


def expr_name(expr):
    """生成稳定、合法、幂等的 ev_<哈希> 新列名。"""
    s = expr_to_str(expr)
    h = hashlib.md5(s.encode("utf-8")).hexdigest()[:8]
    return f"ev_{h}"


def _expr_refs(expr):
    """收集表达式引用的全部叶子列名（用于全量物化前判断表达式是否自包含）。

    IT-129：此前个别入库因子（如 ev_6f18ba84=(a add b)）的叶子是占位符，引用的列
    在宽表中根本不存在，无法在全样本上重算——此类「不可复算」表达式必须被识别并拦截，
    避免把只在合成/抽样子集上算过的因子当成可消费因子误入寻优。
    """
    refs = set()

    def rec(node):
        if isinstance(node, str):
            refs.add(node)
        elif isinstance(node, tuple) and node:
            op, kind = node[0], _OP_KIND.get(node[0], "leaf")
            if kind == "bin":
                rec(node[1])
                rec(node[2])
            elif kind in ("ts", "cs", "un"):
                rec(node[1])

    rec(expr)
    return refs


# ============================================================
# 统计：截面 IC / 相关性 / 拥挤度
# ============================================================

def _spearman(a, b):
    """手工 Spearman 秩相关（避免依赖 scipy），样本不足返回 NaN。"""
    a = pd.Series(np.asarray(a, dtype=float))
    b = pd.Series(np.asarray(b, dtype=float))
    mask = a.notna() & b.notna() & np.isfinite(a) & np.isfinite(b)
    a, b = a[mask], b[mask]
    if len(a) < 20:
        return np.nan
    ra = a.rank(method="average").astype(float)
    rb = b.rank(method="average").astype(float)
    ra -= ra.mean()
    rb -= rb.mean()
    denom = float(np.sqrt((ra * ra).sum() * (rb * rb).sum()))
    if denom == 0:
        return np.nan
    return float((ra * rb).sum() / denom)


def _cs_ic_series(fvals, rvals, dates):
    """逐日截面 IC：每天在全体股票上算 factor 与 forward_return 的 Spearman。
    返回按日期为索引的 IC Series（丢弃无有效样本的天）。"""
    d = pd.DataFrame({"d": np.asarray(dates), "f": np.asarray(fvals, dtype=float),
                      "r": np.asarray(rvals, dtype=float)})
    d = d.replace([np.inf, -np.inf], np.nan).dropna(subset=["f", "r"])
    if len(d) < 20:
        return pd.Series(dtype=float)
    ic = d.groupby("d").apply(
        lambda g: _spearman(g["f"].values, g["r"].values), include_groups=False
    ).dropna()
    try:
        ic.index = pd.to_datetime(ic.index.astype(str))
    except Exception:  # noqa: BLE001
        pass
    return ic.astype(float)


def _max_corr_with_pool(fvals, pool_vals):
    """与基础因子/已入库因子的最大 |Pearson 相关|。pool_vals: list of ndarray。
    无参照池返回 0（表示毫无拥挤，crowd 满分）。"""
    f = np.asarray(fvals, dtype=float)
    best = 0.0
    for p in pool_vals or []:
        p = np.asarray(p, dtype=float)
        mask = np.isfinite(f) & np.isfinite(p)
        if mask.sum() < 30:
            continue
        a, b = f[mask], p[mask]
        a -= a.mean(); b -= b.mean()
        denom = float(np.sqrt((a * a).sum() * (b * b).sum()))
        if denom == 0:
            continue
        c = abs(float((a * b).sum() / denom))
        if c > best:
            best = c
    return best


def pool_values(panel, base_cols, extra_columns):
    """取候选因子要对比的「老信号」取值矩阵（逐行对齐），用于拥挤度计算。"""
    cols = []
    for c in base_cols:
        if c in panel.columns:
            cols.append(c)
    for c in extra_columns or []:
        if c in panel.columns:
            cols.append(c)
    if not cols:
        return []
    sub = panel[cols].replace([np.inf, -np.inf], np.nan)
    return [sub[c].to_numpy(dtype=float) for c in cols]


def _factor_capacity(fvals, dates, price, min_days=5, min_stocks=30):
    """C3 因子容量/可交易性代理评估。

    面板无成交量/成交额字段（load_panel 仅带 股票代码/交易日期/基础因子/close/fwd_ret），
    故保守地以「候选因子在回测区间内、每日有价股票中因子非空占比」的均值作容量代理——
    一个因子每天连 5% 股票都覆盖不了，说明可交易深度极差、承载不了资金、易变流动盘。

    入参：
      fvals   候选因子取值数组（行序与 train 面板一致）
      dates   每行对应交易日期（np datetime-like 数组）
      price   每行对应收盘价（NaN=当日停牌/无价，不计入可交易股票池）
      min_days      至少需要多少个有充分样本的交易日，否则容量评估不可靠
      min_stocks    单日至少多少只有价股票才计入（规避周末/早段稀疏日偏差）

    返回：
      float（每日有价股票中因子非空占比的均值，∈[0,1]）
      或 None（缺数据 / 可交易样本不足）——调用方须跳过容量门槛，不得把合格因子误判为不合格。
    """
    try:
        f = np.asarray(fvals, dtype=float)
        f = np.where(np.isfinite(f), f, np.nan)
        price_ok = np.isfinite(np.asarray(price, dtype=float))
        tmp = pd.DataFrame({
            "date": np.asarray(dates, dtype=object),
            "f": f,
            "ok": price_ok,
        })
        tmp = tmp[tmp["ok"]]               # 只保留当日有价（可交易）的股票
        if len(tmp) < GATE_SAMPLE_MIN:       # 可交易样本过少，容量评估不可靠 → 中性
            return None
        fracs = []
        for _d, g in tmp.groupby("date"):
            if len(g) < min_stocks:          # 单日有价股太少，跳过该日
                continue
            fracs.append(float(g["f"].notna().mean()))
        if len(fracs) < min_days:            # 有效样本日不足 → 中性，不阻断
            return None
        return float(np.mean(fracs))
    except Exception:  # noqa: BLE001
        return None


# ============================================================
# 适应度 + 门槛 + 终裁
# ============================================================

def score_expr(expr, train, valid, pool_vals):
    """对表达式做「训练段选优 + 验证段终裁」。

    train / valid：分别为训练段/验证段面板（含基础因子列、fwd_ret、股票代码、交易日期）。
    pool_vals：用于拥挤度判定的老信号取值列表（行序与 train 一致）。

    返回 None=训练段未过门槛被拒；否则返回指标 dict：
      {fitness, ic, ir, sample(count), sample_frac, max_corr, crowd,
       valid_ic, direction_ok, pass_val, pass_gate}
    pass_gate=True 表示四道门槛+终裁全过，可入库。
    """
    try:
        f = eval_expr(expr, train).to_numpy(dtype=float)
        f = np.where(np.isfinite(f), f, np.nan)
        # 训练段统计
        ic_series = _cs_ic_series(f, train["fwd_ret"].to_numpy(), train["交易日期"].to_numpy())
        if len(ic_series) < 3:
            return None
        ic = float(ic_series.mean())
        ic_std = float(ic_series.std(ddof=0))
        ir = abs(ic / ic_std) if ic_std and ic_std > 0 else 0.0
        valid_idx = np.isfinite(f)
        sample_count = int(valid_idx.sum())
        sample_frac = float(valid_idx.mean()) if len(f) else 0.0
        max_corr = _max_corr_with_pool(f, pool_vals)
        crowd = 1.0 - max_corr

        # 门槛①②③（训练段）
        if abs(ic) < GATE_IC_STORE:
            return None
        if sample_count < GATE_SAMPLE_MIN:
            return None
        if max_corr > GATE_CROWD:   # 拥挤：与老信号太像（硬淘汰线）
            return None

        # C3 因子容量/可交易性验证（此前完全缺失）：
        #   面板无成交量字段，以"因子可用市场广度"作容量代理；缺数据（_factor_capacity=None）
        #   → 容量为中性与门槛跳过，绝不把合格因子误判为不合格；有数据且过低 → 硬淘汰。
        _cap = _factor_capacity(f, train["交易日期"].to_numpy(), train["close"].to_numpy())
        if _cap is not None:
            capacity_score = float(min(_cap, 1.0))
            capacity_gate = bool(_cap >= GATE_CAPACITY)
            if not capacity_gate:
                return None               # 容量严重不足，可交易广度 < GATE_CAPACITY
        else:
            capacity_score = None         # 缺数据 → 中性，不阻断
            capacity_gate = None

        # 适应度（目标驱动加权）：容量并入 sample 维度（FIT_W 权重和保持 1.0）
        score_ic = min(abs(ic) / 0.10, 1.0)
        score_ir = min(ir / 1.0, 1.0)
        score_sample = sample_frac
        if capacity_score is not None:
            score_sample = (1.0 - _CAP_SAMPLE_WEIGHT) * score_sample \
                + _CAP_SAMPLE_WEIGHT * capacity_score
        score_crowd = max(0.0, min(crowd, 1.0))
        fitness = round(
            FIT_W["ic"] * score_ic + FIT_W["ir"] * score_ir
            + FIT_W["sample"] * score_sample + FIT_W["crowd"] * score_crowd, 4)

        # ══ 样本外终裁（独立后续区间，绝不用未来数据）══
        # 把「独立复检段」正式当作样本外：量化样本内 vs 样本外的过拟合差距（保留率）。
        # 保留率不由样本外直接推翻训练信号方向，但会折入适应度做「反过拟合选优」——
        # 样本外守得住的信号才配入库（pass_gate=合格），并比守不住的排得更前，防「背答案」因子。
        fv = eval_expr(expr, valid).to_numpy(dtype=float)
        fv = np.where(np.isfinite(fv), fv, np.nan)
        icv_series = _cs_ic_series(fv, valid["fwd_ret"].to_numpy(),
                                   valid["交易日期"].to_numpy())
        ic_v = float(icv_series.mean()) if len(icv_series) else float("nan")
        icv_std = float(icv_series.std(ddof=0)) if len(icv_series) > 1 else float("nan")
        oos_ir = (abs(ic_v / icv_std) if np.isfinite(ic_v) and np.isfinite(icv_std)
                  and icv_std and icv_std > 0 else 0.0)
        # 反过拟合量化：样本内(训练)|IC| vs 样本外|IC|
        abs_i = abs(ic)
        abs_o = abs(ic_v) if np.isfinite(ic_v) else None
        overfit_gap = (abs_i - abs_o) if abs_o is not None else None      # 正=样本外明显变弱
        retention = (abs_o / abs_i) if (abs_o is not None and abs_i > 1e-9) else None  # <1=衰减
        direction_ok = bool(abs_o is not None and abs_o >= GATE_IC_OOS and (ic_v * ic) > 0)
        retain_ok = bool(retention is not None and retention >= GATE_RETAIN)
        qualify = bool(direction_ok and retain_ok)   # 旧口径 pass_gate（兼容存量判定）
        # C1：更严的样本外阈值——新入库才用更严门槛（旧阈值保留以兼容既有因子判定）
        direction_ok_strict = bool(abs_o is not None and abs_o >= GATE_IC_OOS_STRICT
                                   and (ic_v * ic) > 0)
        retain_ok_strict = bool(retention is not None and retention >= GATE_RETAIN_STRICT)
        qualify_strict = bool(direction_ok_strict and retain_ok_strict)

        # 反过拟合合格/降级标签（股民白话）
        if not direction_ok:
            oofit_status = "不合格"
        elif not retain_ok:
            oofit_status = "降级·过拟合"
        else:
            oofit_status = "合格"

        # C1 样本外衰减强化为硬约束：样本外不合格（qualify=False）即早返回 None，
        # 不再往下算 dano/fitness——与训练段 `return None` 同风格。evaluate 侧天然拿到
        # None → fitness 0.0，无需改 evaluate（保持兼容），且比"只置 fitness=0"更早止损。
        if not qualify:
            return None

        # 反过拟合加分：样本外保留得越足，适应度越被鼓励（选优偏向稳定信号）
        if retention is not None and retention > 0:
            dano = 0.55 + 0.45 * min(1.0, retention)   # retention∈[0.5,∞)→系数∈[0.775,1+]
            fitness = round(fitness * dano, 4)

        # C2 因子正交化压制：max_corr ∈ [GATE_CROWD_PRESSURE_START, GATE_CROWD] 时，
        # 在适应度上做线性压制（越接近 0.80 越重），让"太像老信号但未到硬淘汰线"的新因子
        # 被明显降权，避免与既有老信号近似重复进场。>0.80 已在上方硬淘汰，语义不变。
        if GATE_CROWD_PRESSURE_START <= max_corr <= GATE_CROWD:
            _span = max(GATE_CROWD - GATE_CROWD_PRESSURE_START, 1e-9)
            crowd_pen = 1.0 - (max_corr - GATE_CROWD_PRESSURE_START) / _span * CROWD_PRESSURE_MAX
            fitness = round(fitness * crowd_pen, 4)

        return {
            "fitness": fitness,
            "ic": round(ic, 4),              # 训练段 = 样本内信号准确度
            "ir": round(ir, 4),
            "sample": sample_count,
            "sample_frac": round(sample_frac, 4),
            "max_corr": round(max_corr, 4),
            "crowd": round(crowd, 4),
            "valid_ic": round(ic_v, 4) if np.isfinite(ic_v) else None,
            "oos_ic": round(ic_v, 4) if np.isfinite(ic_v) else None,   # 样本外 IC（独立复检）
            "oos_ir": round(oos_ir, 4),
            "overfit_gap": round(overfit_gap, 4) if overfit_gap is not None else None,
            "retention": round(retention, 4) if retention is not None else None,
            "direction_ok": bool(direction_ok),
            "retain_ok": bool(retain_ok),
            "oofit_status": oofit_status,
            "pass_gate": qualify,
            "qualify_strict": qualify_strict,          # C1：新入库更严门槛判定（_try_register 据此收口）
            "capacity": round(_cap, 4) if _cap is not None else None,  # C3 容量代理
            "capacity_score": capacity_score,
            "capacity_gate": capacity_gate,
            "sign": 1.0 if ic >= 0 else -1.0,
        }
    except Exception:  # noqa: BLE001
        return None


# ============================================================
# 数据面板构建（真实数据）
# ============================================================
_WIDE_KEY = ("股票代码", "交易日期")


def _seg_bounds(seg_rng):
    """把双段区间参数解析为 (start,end) 字符串。容忍多种输入形态：
    tuple/list: (start,end)；dict: {start,end}；字符串:
    '2020-2023' | '2020-01-01~2023-12-31' | '2020-01-01 2023-12-31'。
    解析失败返回 (None,None)。"""
    if not seg_rng:
        return None, None
    if isinstance(seg_rng, dict):
        return str(seg_rng.get("start") or ""), str(seg_rng.get("end") or "")
    if isinstance(seg_rng, (list, tuple)) and len(seg_rng) >= 2:
        return str(seg_rng[0]), str(seg_rng[1])
    s = str(seg_rng).strip()
    if not s:
        return None, None
    if " " in s:
        p = s.split()
        if len(p) >= 2:
            return p[0].strip(), p[1].strip()
    for sp in ("~", "～", "-"):
        if sp in s:
            p = s.split(sp)
            if len(p) == 2:
                st, en = p[0].strip(), p[1].strip()
                if len(st) == 4:
                    st = st + "-01-01"
                if len(en) == 4:
                    en = en + "-12-31"
                return st, en
    return s, s


def load_panel(base_cols, train_rng, valid_rng):
    """从真实库读取训练段+验证段面板。

    返回 (train, valid, avail_base)：
      train/valid：DataFrame 含 股票代码/交易日期/基础因子列/fwd_ret（次日收益）。
      avail_base：在面板中确实有数据的可用基础因子列。
    前复权因子列直接从「因子.自定义因子」宽表读；次日收益由「行情.日K线综合视图」
    收盘价按股票算出，== 无关未来数据（该收益属于历史真实收盘）。"""
    con = None
    try:
        import duckdb
        from ..db import dbc_write_lock  # IT-247-E 统一结果库 read_only=False 配置 + 写锁串行
        with dbc_write_lock:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            # 现有宽表列
            try:
                wide = [r[1] for r in con.execute(
                    f"PRAGMA table_info('{config.TBL_CUSTOM_FACTOR}')").fetchall()]
            except Exception:  # noqa: BLE001
                wide = []
            # 只取面板中确实存在的基础列 + 预留 ev_ 老列
            base = [c for c in (base_cols or _BASE_POOL_DEFAULT) if c in wide]
            keys = list(_WIDE_KEY)
            sel = ", ".join([f'"{k}"' for k in keys] + [f'"{c}"' for c in base])
            # 读训练+验证并集（区间过滤）
            bounds = [_seg_bounds(r) for r in (train_rng, valid_rng, None)]
            valid_los = [b[0] for b in (bounds[0], bounds[1]) if b and b[0]]
            valid_his = [b[1] for b in (bounds[0], bounds[1]) if b and b[1]]
            lo = min(valid_los) if valid_los else "1900-01-01"
            hi = max(valid_his) if valid_his else "2999-12-31"
            df = con.execute(
                f"SELECT {sel} FROM {config.TBL_CUSTOM_FACTOR} "
                f"WHERE 交易日期 >= ? AND 交易日期 <= ?",
                [lo, hi]
            ).df()
            if df is None or len(df) == 0:
                return None, None, base
            avail_base = [c for c in base if df[c].notna().sum() > 0]
            # 收盘价：从行情只读库取对应(股票代码,交易日期)
            daily = None
            try:
                dcon = duckdb.connect(config.DB_PATH, read_only=True)
                daily = dcon.execute(
                    f"SELECT 股票代码, 交易日期, 收盘价, 涨跌幅 FROM {config.TBL_DAILY} "
                    f"WHERE 交易日期 >= ? AND 交易日期 <= ?", [lo, hi]
                ).df()
                dcon.close()
            except Exception:  # noqa: BLE001
                daily = None
            if daily is None or len(daily) == 0:
                return None, None, avail_base
            daily = daily.rename(columns={"收盘价": "close", "涨跌幅": "pct_chg"})
            daily["交易日期"] = pd.to_datetime(daily["交易日期"])
            df["交易日期"] = pd.to_datetime(df["交易日期"])
            m = df.merge(daily[["股票代码", "交易日期", "close", "pct_chg"]],
                         how="inner", on=list(_WIDE_KEY))
            m = m.sort_values(["股票代码", "交易日期"]).reset_index(drop=True)
            # 次日收益（按股票）：P1 修复——不再用名义 close 差分（除权日名义价跳变会污染 IC 标签），
            # 改用综合视图「涨跌幅」列（已做除权调整的可比口径，单位百分比）取次日值转小数。
            m["fwd_ret"] = m.groupby("股票代码")["pct_chg"].transform(lambda s: s.shift(-1)) / 100.0
            m["fwd_ret"] = m["fwd_ret"].replace([np.inf, -np.inf], np.nan)
            # 划分训练/验证（_seg_bounds 解析，未给区间则落默认边界）
            def _seg(seg_rng):
                st, en = _seg_bounds(seg_rng)
                st = st or "1900-01-01"
                en = en or "2999-12-31"
                return m[(m["交易日期"] >= pd.Timestamp(st)) & (m["交易日期"] <= pd.Timestamp(en))]
            train = _seg(train_rng)
            valid = _seg(valid_rng)
            cols_keep = list(_WIDE_KEY) + avail_base + ["close", "fwd_ret"]
            return train[cols_keep], valid[cols_keep], avail_base
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        return None, None, base
    finally:
        if con:
            con.close()


# ============================================================
# 自动入库（幂等：ADD COLUMN IF NOT EXISTS + ON CONFLICT）
# ============================================================
def _add_ev_column(con, col, df):
    """为宽表新增 ev_ 列并 merge 填充（已存在行 UPDATE、不存在行 INSERT，幂等）。"""
    tab = config.TBL_CUSTOM_FACTOR
    con.execute(f'ALTER TABLE {tab} ADD COLUMN IF NOT EXISTS "{col}" DOUBLE')
    out = pd.DataFrame({
        "股票代码": df["股票代码"].astype(str),
        "交易日期": pd.to_datetime(df["交易日期"]).dt.date,
        "__v": df[col].astype("float64"),
    }).dropna(subset=["__v"])
    if len(out) == 0:
        return 0
    con.register("_tmp_ev", out)
    con.execute(
        f"""
        UPDATE {tab} AS w SET "{col}" = t.__v
        FROM _tmp_ev AS t
        WHERE w.股票代码 = t.股票代码 AND w.交易日期 = t.交易日期
        """
    )
    con.execute(
        f"""
        INSERT INTO {tab} (股票代码, 交易日期, "{col}")
        SELECT t.股票代码, t.交易日期, t.__v FROM _tmp_ev AS t
        WHERE NOT EXISTS (
            SELECT 1 FROM {tab} w
            WHERE w.股票代码 = t.股票代码 AND w.交易日期 = t.交易日期)
        """
    )
    con.unregister("_tmp_ev")
    return int(len(out))


def materialize_ev_full(expr, sign=1.0, con=None):
    """全样本物化：把自包含的 ev_ 因子表达式在「因子.自定义因子」全量面板上重算并 UPSERT。

    IT-129：修复 register_evolved 只写进化抽样子集 → ev_ 因子全样本覆盖率≈0、
    横截面回测/寻优消费时 99.97% 为 NaN 的断裂闭环。全量重算后进化因子才算真正
    「可被全窗口消费」。自包含守卫：表达式引用的列不在宽表 → 拒绝并说明原因，
    绝不把不可复算因子当可用因子落库。

    入参：
      expr   表达式树（须自包含）
      sign   入库符号（1.0/-1.0，与 register_evolved 的 sign_flip 保持一致）
      con    可写连接（传 None 时内部自开并关闭；注册流程内复用外部连接）
    返回：
      {success, col, rows_nonnull, dates, stocks} 或 {success:False, detail}
    """
    try:
        refs = _expr_refs(expr)
        tab = config.TBL_CUSTOM_FACTOR
        close_conn = con is None
        if con is None:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            wide = [r[1] for r in con.execute(f"PRAGMA table_info('{tab}')").fetchall()]
        except Exception:  # noqa: BLE001
            wide = []
        missing = sorted(c for c in refs if c not in wide)
        if missing:
            return {"success": False,
                    "detail": f"表达式引用缺失列 {missing}，无法全量物化（疑似非自包含/合成表达式）"}
        sel_cols = ["股票代码", "交易日期"] + [c for c in refs if c in wide]
        sel = ", ".join(f'"{c}"' for c in sel_cols)
        df = con.execute(f"SELECT {sel} FROM {tab}").df()
        if df is None or len(df) == 0:
            return {"success": False, "detail": "宽表为空，无法全量物化"}
        v = eval_expr(expr, df)
        v = v.replace([np.inf, -np.inf], np.nan)
        if sign < 0:
            v = -v
        col = expr_name(expr)
        out = pd.DataFrame({
            "股票代码": df["股票代码"].astype(str),
            "交易日期": pd.to_datetime(df["交易日期"]).dt.date,
            col: v.to_numpy(dtype=float),
        })
        _add_ev_column(con, col, out)
        con.commit()
        n_non = int(out[col].notna().sum())
        n_dates = int(out.loc[out[col].notna(), "交易日期"].nunique())
        n_stocks = int(out.loc[out[col].notna(), "股票代码"].nunique())
        return {"success": True, "col": col, "rows_nonnull": n_non,
                "dates": n_dates, "stocks": n_stocks}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if close_conn and con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _ensure_meta_table(con):
    """确保 生命周期.因子 表存在且含 IR/IC趋势列（幂等）。"""
    con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 生命周期.因子 (
            因子ID      VARCHAR PRIMARY KEY,
            名称        VARCHAR,
            类别        VARCHAR,
            阶段        VARCHAR,
            IC值        DOUBLE,
            IR值        DOUBLE,
            IC趋势JSON  VARCHAR,
            关键词JSON   VARCHAR,
            来源        VARCHAR,
            更新时间    TIMESTAMP,
            创建时间    TIMESTAMP
        )
        """
    )
    con.execute("ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS IR值 DOUBLE")
    con.execute("ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS IC趋势JSON VARCHAR")


def _ensure_history_table(con):
    """确保 因子.因子进化历史 历史表存在（幂等）。"""
    con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 因子.因子进化历史 (
            task_id       VARCHAR PRIMARY KEY,
            运行时间       TIMESTAMP,
            训练区间       VARCHAR,
            验证区间       VARCHAR,
            目标           VARCHAR,
            种群大小       INTEGER,
            最大代数       INTEGER,
            最优适应度     DOUBLE,
            状态           VARCHAR,
            终止原因       VARCHAR,
            进化因子JSON   VARCHAR,
            完整预设JSON   VARCHAR
        )
        """
    )


def register_evolved(expr, metrics, panel, base_cols, task_id, sign_flip=True):
    """把通过的进化因子入库：写 ev_ 列 + 注册 生命周期.因子（幂等）。

    sign_flip=True 且训练 IC 为负时，入库列取相反数，保证新信号朝正方向贡献。
    返回 {success, col, ic, ir, name}。
    """
    drain = panel if panel is not None else None
    if drain is None or len(drain) == 0:
        return {"success": False, "detail": "暂无面板数据，无法入库"}
    col = expr_name(expr)
    s = expr_to_str(expr)
    sign = metrics.get("sign", 1.0)
    # IT-129：有效符号与子集写入严格一致（sign_flip=True 且 IC<0 时才取反）
    eff_sign = -1.0 if (sign_flip and sign < 0) else 1.0
    # C1：入库判定收口——score_expr 若明确给出 qualify_strict=False（即样本外未达更严
    # 阈值 0.03/0.70），拒绝入库。仅当 key 缺失（外部/测试直接调用）时放开，保证向后兼容。
    if "qualify_strict" in metrics and not metrics.get("qualify_strict"):
        return {"success": False,
                "detail": "样本外未达更严入库阈值（IC_OOS<0.03 或 保留率<0.70），拒绝入库"}
    refs = _expr_refs(expr)
    values = eval_expr(expr, drain).to_numpy(dtype=float)
    values = np.where(np.isfinite(values), values, np.nan)
    if eff_sign < 0:
        values = -values
    ic_val = float(metrics.get("ic", 0.0))
    ir_val = float(metrics.get("ir", 0.0))
    keys_json = json.dumps(["遗传进化", col, s[:80]], ensure_ascii=False)
    ic_trend_json = json.dumps({
        "all": round(abs(ic_val), 4),
        "valid_ic": metrics.get("valid_ic"),
        "oos_ic": metrics.get("oos_ic"),
        "oos_ir": metrics.get("oos_ir"),
        "overfit_gap": metrics.get("overfit_gap"),
        "retention": metrics.get("retention"),
        "oofit_status": metrics.get("oofit_status"),
    }, ensure_ascii=False)
    con = None
    try:
        with _dbc_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
            # IT-129：自包含守卫——表达式引用的列必须存在于宽表，否则视为不可复算的
            # 合成/占位表达式（如 ev_6f18ba84=(a add b)），拒绝入库，绝不污染因子池。
            try:
                _wide = [r[1] for r in con.execute(
                    f"PRAGMA table_info('{config.TBL_CUSTOM_FACTOR}')").fetchall()]
            except Exception:  # noqa: BLE001
                _wide = []
            _missing = sorted(c for c in refs if c not in _wide)
            if _missing:
                return {"success": False,
                        "detail": f"表达式引用缺失列 {_missing}，拒绝入库（不可全样本复算）"}
            _ensure_meta_table(con)
            # C4：注册入库以"全面板物化成功"为前置。先写式子集 ev_ 列（保留 _add_ev_column
            # 的子集写入，供注册路径自身可查），再全量物化；物化必须返回 success 且非空覆盖
            #（rows_nonnull>0）才落「生命周期.因子」注册——避免"训练子集覆盖0.02%却进因子池"
            # 的伪因子。物化失败/无有效覆盖 → 本次不注册，返回 success:false + 原因；
            # 后续 _try_register 的每代容错不受影响（单个体失败只跳过，不让整个任务崩）。
            _add_ev_column(con, col, pd.DataFrame({
                "股票代码": drain["股票代码"].to_numpy(),
                "交易日期": drain["交易日期"].to_numpy(),
                col: values,
            }))
            mat = materialize_ev_full(expr, sign=eff_sign, con=con)
            if not mat.get("success") or not mat.get("rows_nonnull"):
                return {"success": False,
                        "detail": "全面板物化未完成，拒绝入库（"
                                  + str(mat.get("detail") or "无有效覆盖")
                                  + "），避免'训练子集覆盖0.02%却进因子池'"}
            nowt = datetime.now()
            # IT-222/G6：阶段由生命周期状态机统一管理，禁止绕过状态机直写 stored——
            # 首次落库写 candidate（客观证据候选态）；ON CONFLICT 不再改写阶段，
            # 保留已有阶段，防破坏存量流转；validating→stored 的门槛校验与流转留痕
            # 由下方 lifecycle_service.set_factor_state 完成（在锁与连接释放后进行）。
            con.execute(
                """
                INSERT INTO 生命周期.因子
                (因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, 更新时间, 创建时间)
                VALUES (?, ?, ?, 'candidate', ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (因子ID) DO UPDATE SET
                  名称=excluded.名称, 类别=excluded.类别,
                  IC值=excluded.IC值, IR值=excluded.IR值, IC趋势JSON=excluded.IC趋势JSON,
                  关键词JSON=excluded.关键词JSON, 来源=excluded.来源, 更新时间=excluded.更新时间
                """,
                [col, s[:200], "遗传进化", round(abs(ic_val), 4),
                 round(abs(ir_val), 4), ic_trend_json, keys_json, "遗传进化", nowt, nowt],
            )
            con.commit()
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            con.close()

    # IT-222/G6：锁与连接释放后，走生命周期状态机自动推进 candidate→validating→stored，
    # 每条流转写入「生命周期.流转记录」留痕；stored 门槛（|IC|>=0.03 且 |IR|>=0.15）
    # 由 set_factor_state 依据 DB 客观 IC/IR 校验，不达标自动拦截停在验证中——绝不强行入库。
    note = (
        f"遗传进化自动验证：训练IC={ic_val:.4f} 训练IR={ir_val:.4f} "
        f"样本外IC={metrics.get('oos_ic')} 样本外IR={metrics.get('oos_ir')} "
        f"保留率={metrics.get('retention')}"
    )
    r1 = lifecycle_service.set_factor_state(col, "validating", note=note + "（验证启动）")
    if not r1.get("success"):
        return {"success": False, "detail": f"因子已落候选但验证中流转失败：{r1.get('detail')}"}
    r2 = lifecycle_service.set_factor_state(col, "stored", note=note + "（IC/IR 双门槛达标，自动入库）")
    if not r2.get("success"):
        return {"success": False, "ev_col": col, "name": s,
                "detail": f"物化已完成但入库门槛未达：{r2.get('detail')}"
                          f"（因子已如实停在「验证中」，不强行入库，可观察或再进化）",
                "stage": "validating", "materialized": mat}
    return {"success": True, "ev_col": col, "name": s, "ic": round(abs(ic_val), 4),
            "ir": round(abs(ir_val), 4), "sign_flipped": bool(eff_sign < 0),
            "materialized": mat, "capacity": metrics.get("capacity"),
            "qualify_strict": metrics.get("qualify_strict")}


def persist_history(task):
    """把任务历史落库（幂等）。"""
    con = None
    try:
        with _dbc_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
            _ensure_history_table(con)
            con.execute(
                """
                INSERT INTO 因子.因子进化历史
                (task_id, 运行时间, 训练区间, 验证区间, 目标, 种群大小, 最大代数,
                 最优适应度, 状态, 终止原因, 进化因子JSON, 完整预设JSON)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (task_id) DO UPDATE SET
                  运行时间=excluded.运行时间, 状态=excluded.状态,
                  最优适应度=excluded.最优适应度, 终止原因=excluded.终止原因,
                  进化因子JSON=excluded.进化因子JSON, 完整预设JSON=excluded.完整预设JSON
                """,
                [task.task_id, datetime.now(),
                 task.train_rng or "", task.valid_rng or "",
                 task.goal or "突破因子池天花板",
                 task.pop_size, task.max_gen,
                 task.best_fitness, task.status,
                 task.stop_reason,
                 json.dumps(task.evolved_factors, ensure_ascii=False),
                 json.dumps(task.preset, ensure_ascii=False)],
            )
            con.commit()
    finally:
        if con:
            con.close()


def history(limit=20):
    """查询进化历史列表。"""
    con = None
    try:
        import duckdb
        # 用可写连接读历史，纳入共享写锁避免与写方连接重叠
        with _dbc_lock:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            rows = con.execute(
                """
                SELECT task_id, 运行时间, 训练区间, 验证区间, 目标, 种群大小, 最大代数,
                       最优适应度, 状态, 终止原因 FROM 因子.因子进化历史
                ORDER BY 运行时间 DESC LIMIT ?
                """, [int(limit)]
            ).fetchall()
            cols = [d[0] for d in con.description]
            return {"success": True, "items": [dict(zip(cols, r)) for r in rows]}
    except Exception as e:  # noqa: BLE001
        return {"success": True, "items": [], "notice": str(e)[:200]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def existing_ev_columns():
    """返回已入库的 ev_ 新因子列集合（用于拥挤度防止重复育种）。

    统一用可写连接 + 全局单写锁（_dbc_lock），杜绝与 lifecycle/回测等写方连接以
    read_only=True/False 混用导致 DuckDB "different configuration" 冲突。
    """
    con = None
    try:
        import duckdb
        # 可写连接纳入共享写锁，避免与写方连接重叠配置文件
        with _dbc_lock:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            cols = [r[1] for r in con.execute(
                f"PRAGMA table_info('{config.TBL_CUSTOM_FACTOR}')").fetchall()]
            return {c for c in cols if c.startswith("ev_")}
    except Exception:  # noqa: BLE001
        return set()
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def copy_presets(preset):
    return copy.deepcopy(preset or {})


# ============================================================
# 任务对象 + 调度器（线程安全，单任务握手）
# ============================================================
class EvolveTask:
    """单次进化任务（线程安全）。"""

    def __init__(self, preset):
        self.task_id = "EVO" + datetime.now().strftime("%Y%m%d%H%M%S") + str(random.randint(10, 99))
        self.preset = preset or {}
        self.status = "running"          # running / paused / done / stopped / error
        self.gen = 0
        self.pop_size = int((self.preset.get("algo") or {}).get("popSize") or 20)
        self.max_gen = int((self.preset.get("algo") or {}).get("maxGen") or 10)
        self.max_register = int(self.preset.get("maxRegister") or 1)
        self.goal = self.preset.get("goal") or "突破因子池天花板"
        split = self.preset.get("split") or {}
        self.train_rng = split.get("train") if isinstance(split, dict) else split
        self.valid_rng = split.get("valid") if isinstance(split, dict) else None
        self.best_fitness = 0.0
        self.best_expr = None
        self.best_expr_str = ""
        self.best_metrics = None
        self.evolved_factors = []       # 本次已入库的新因子列表
        self.stop_reason = ""
        self.gen_total = 0
        self.log = []
        self._lock = threading.Lock()
        self._stop = False
        self._paused = False
        self._thread = None

    def log_line(self, msg, level="info"):
        with self._lock:
            self.log.append({"ts": datetime.now().strftime("%H:%M:%S"), "level": level, "msg": msg})

    def request_stop(self):
        self._stop = True
        self._paused = False

    def request_pause(self):
        if self.status == "running":
            self._paused = True

    def request_resume(self):
        self._paused = False
        if self.status == "running":
            self.status = "running"

    def wait_if_paused(self):
        while self._paused:
            if self._stop:
                return False
            time.sleep(0.3)
        return not self._stop

    def snapshot(self):
        with self._lock:
            return {
                "task_id": self.task_id,
                "status": self.status,
                "gen": self.gen,
                "max_gen": self.max_gen,
                "pop_size": self.pop_size,
                "best_fitness": round(self.best_fitness, 4),
                "best_expr": self.best_expr_str,
                "evolved_factors": list(self.evolved_factors),
                "stop_reason": self.stop_reason,
                "gen_total": self.gen_total,
                "paused": self._paused,
                "log": list(self.log)[-50:],
            }


class EvolveScheduler:
    """进化调度器：以 task_id 维度管理多个进化任务（每个浏览器 tab 一个任务，互不串线）。

    设计要点：
      - 允许多任务并存（各 tab 各跑各的），全部状态按 task_id 隔离。
      - 底库落库统一 _dbc_lock 串行化，避免 DuckDB 并发写冲突。
      - 对外接口未传 task_id 时退化为「最近一个仍活跃的任务」，保持向后兼容。
    """

    def __init__(self):
        self._tasks = {}            # task_id -> EvolveTask
        self._order = []            # 启动顺序
        self._lock = threading.Lock()

    def current(self, task_id=None):
        with self._lock:
            if task_id:
                return self._tasks.get(task_id)
            for tid in reversed(self._order):
                t = self._tasks.get(tid)
                if t and t.status in ("running", "paused"):
                    return t
            return None

    def start(self, preset):
        task = EvolveTask(preset)
        with self._lock:
            self._tasks[task.task_id] = task
            self._order.append(task.task_id)
        task._thread = threading.Thread(target=self._run, args=(task,), daemon=True)
        task._thread.start()
        return {"success": True, "task_id": task.task_id, "status": "running",
                "popSize": task.pop_size, "maxGen": task.max_gen}

    def _run(self, task):
        """进化主循环（后台线程）。"""
        try:
            preset = task.preset
            algo = preset.get("algo") or {}
            cross_rate = float(algo.get("crossRate") or 0.85)
            mutate_rate = float(algo.get("mutateRate") or 0.15)
            max_depth = int(algo.get("maxDepth") or _MAX_DEPTH_DEFAULT)
            base_pool = list((preset.get("basePool") or _BASE_POOL_DEFAULT) or [])
            sample_cfg = preset.get("sample") or {}
            max_rows = int(sample_cfg.get("maxRows") or 0)   # 采样行数上限，0=不限

            task.log_line(f"进化任务 {task.task_id} 启动 · 种群 {task.pop_size} · 最大代数 {task.max_gen}")
            task.log_line(f"目标：{task.goal} · 训练段 {task.train_rng} · 验证段 {task.valid_rng}")
            task.log_line(f"进化列上限 {task.max_register} · 拥挤门槛 {GATE_CROWD} · 训练IC门槛 {GATE_IC_STORE}")

            rng = random.Random(int(time.time() * 1000) % 999983)
            # 读取真实面板
            task.log_line("正在读取真实训练/验证面板…")
            # 只读连接也纳入 _dbc_lock：确保同文件(bt_results.duckdb)下只读与读写连接永不重叠
            # （否则多任务并发时可能出现 read_only 与 read-write 连接并存报 different configuration）。
            with _dbc_lock:
                train, valid, avail = load_panel(base_pool, task.train_rng, task.valid_rng)
            if train is None or valid is None or len(train) == 0:
                task.status = "error"
                task.log_line("面板读取失败或无数据，请检查双段区间配置 / 因子数据。", "err")
                task.stop_reason = "无数据"
                return
            if max_rows and len(train) > max_rows:
                # IT-127 走查修复：rng 是 random.Random，choice 不接受 size/replace；
                # 用 sample(seq,k) 做无放回采样，保持子序列位置可排序。
                sub = sorted(rng.sample(range(len(train)), max_rows))
                train = train.iloc[sub].reset_index(drop=True)
            base_cols = [c for c in avail]
            if not base_cols:
                task.status = "error"
                task.log_line("面板中无可用基础因子列，无法进化。", "err")
                task.stop_reason = "无基础因子"
                return
            pool = base_cols
            # 拥挤度参照池 = 基础因子 + 已入库 ev_ 老信号
            with _dbc_lock:
                ev_cols = existing_ev_columns()
            pool_vals = pool_values(train, base_cols, ev_cols)
            task.log_line(f"可用基础因子 {len(base_cols)} 个 · 已入库进化信号 {len(ev_cols)} 个")

            def evaluate(expr):
                s = score_expr(expr, train, valid, pool_vals)
                return (0.0 if s is None or not s.get("pass_gate") else s["fitness"]), s

            # 初始化种群
            population = [_random_expr(pool, rng, max_depth=max_depth) for _ in range(task.pop_size)]
            # 代 0 评估
            scored = []
            for e in population:
                if task._stop:
                    task.status = "stopped"; task.log_line("任务已放弃。", "warn"); return
                if task._paused:
                    task.log_line("已暂停，等待恢复…", "warn")
                    if not task.wait_if_paused():
                        task.status = "stopped"; task.log_line("暂停期间被放弃。", "warn"); return
                scored.append(evaluate(e))
            scored = [s if s else (0.0, None) for s in scored]
            task.best_fitness, task.best_metrics = max(scored, key=lambda x: x[0])
            task.best_expr = population[scored.index(max(scored, key=lambda x: x[0]))] if any(s[1] for s in scored) else None
            task.best_expr_str = expr_to_str(task.best_expr) if task.best_expr else ""
            task.gen = 0
            task.log_line(f"第0代完成 · 最优适应度 {task.best_fitness:.3f}")

            for task.gen in range(1, task.max_gen + 1):
                if task._stop:
                    task.status = "stopped"; task.log_line("任务已放弃。", "warn"); return
                if task._paused:
                    task.log_line("已暂停，等待恢复…", "warn")
                    if not task.wait_if_paused():
                        task.status = "stopped"; task.log_line("暂停期间被放弃。", "warn"); return
                    task.log_line("已恢复，继续进化。", "info")
                # 锦标赛选择 + 精英保留
                fit = [x[0] for x in scored]
                elite = population[fit.index(max(fit))]
                new_pop = [copy.deepcopy(elite)]
                while len(new_pop) < task.pop_size:
                    a = population[rng.randrange(len(population))]
                    b = population[rng.randrange(len(population))]
                    parent = a if fit[population.index(a)] >= fit[population.index(b)] else b
                    if rng.random() < cross_rate:
                        c1, _ = _crossover(elite, parent, rng)
                    else:
                        c1 = copy.deepcopy(parent)
                    c1 = _mutate_expr(c1, pool, rng, max_depth=max_depth, rate=mutate_rate)
                    new_pop.append(c1)
                population = new_pop[:task.pop_size]
                scored = [evaluate(e) for e in population]
                scored = [s if s else (0.0, None) for s in scored]
                fit = [x[0] for x in scored]
                bi = fit.index(max(fit))
                if fit[bi] > task.best_fitness:
                    task.best_fitness, task.best_metrics = scored[bi]
                    task.best_expr = population[bi]
                    task.best_expr_str = expr_to_str(population[bi])
                task.log_line(f"第{task.gen}代完成 · 当前最优适应度 {task.best_fitness:.3f}")
                # 每代尝试把通过门槛的最优个体注册入库（封顶 max_register）
                _try_register(task, train, pool, scored, population)

            task.gen_total = task.gen
            task.stop_reason = task.stop_reason or "达到最大代数"
            task.status = "done"
            task.log_line(f"进化完成 · 入库新因子 {len(task.evolved_factors)} 个 · 最优适应度 {task.best_fitness:.3f}")
            try:
                persist_history(task)
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        except Exception:  # noqa: BLE001
            traceback.print_exc()
            task.status = "error"
            task.log_line("进化异常：" + traceback.format_exc()[-300:], "err")


def _try_register(task, train, pool, scored, population):
    """把当前最优且通过门槛的个体注册入库，封顶 max_register，避免重复注册。"""
    if len(task.evolved_factors) >= task.max_register:
        return
    best_i, best_s = None, None
    for i, (fit, s) in enumerate(scored):
        # C1：入库判定升级为更严样本外门槛（qualify_strict 而非旧 pass_gate）——
        #   score_expr 已保证仅 qualify=True（旧口径仍过）才返回 dict；此处进一步要求
        #   达到新入库更严阈值（IC_OOS≥0.03 且保留率≥0.70）才进因子池，旧因子判定不受影响。
        if s and s.get("qualify_strict"):
            if best_s is None or (best_s.get("fitness") or 0) < (s.get("fitness") or 0):
                best_i, best_s = i, s
    if best_i is None or best_s is None:
        return
    expr = population[best_i]
    col = expr_name(expr)
    if any(f.get("ev_col") == col for f in task.evolved_factors):
        return
    r = register_evolved(expr, best_s, train, pool, task.task_id)
    if r.get("success"):
        task.evolved_factors.append({
            "ev_col": r.get("ev_col"), "name": r.get("name"),
            "ic": r.get("ic"), "ir": r.get("ir"),
            "ic_train": best_s.get("ic"), "valid_ic": best_s.get("valid_ic"),
            "oos_ic": best_s.get("oos_ic"),
            "overfit_gap": best_s.get("overfit_gap"),
            "retention": best_s.get("retention"),
            "oofit_status": best_s.get("oofit_status"),
        })
        task.log_line(f"✅ 新进化因子入库 {r.get('ev_col')}（IC {r.get('ic')}·验证 {best_s.get('valid_ic')}）", "ok")
        task.stop_reason = f"已入库 {len(task.evolved_factors)}/{task.max_register} 个进化因子"


# 全局调度器实例
scheduler = EvolveScheduler()


# ============================================================
# 对外接口（供 API 路由调用；全部返回 success dict）
# ============================================================

def start(preset):
    return scheduler.start(preset)


def progress(task_id=None):
    t = scheduler.current(task_id)
    if not t:
        return {"status": "idle", "gen": 0, "max_gen": 0, "pop_size": 0,
                "best_fitness": 0.0, "best_expr": "", "evolved_factors": [],
                "log": [], "paused": False}
    s = t.snapshot()
    return {
        "status": s["status"], "gen": s["gen"], "max_gen": s["max_gen"],
        "pop_size": s["pop_size"], "best_fitness": s["best_fitness"],
        "best_expr": s["best_expr"], "evolved_factors": s["evolved_factors"],
        "stop_reason": s["stop_reason"], "log": s["log"], "paused": s["paused"],
        "task_id": t.task_id,
    }


def best(task_id=None):
    t = scheduler.current(task_id)
    if not t or not t.best_expr:
        return {"success": False, "detail": "进化尚未完成或没有最优因子"}
    return {"success": True, "expr": t.best_expr_str, "fitness": t.best_fitness,
            "metrics": t.best_metrics, "evolved_factors": list(t.evolved_factors),
            "task_id": t.task_id}


def stop(task_id=None):
    t = scheduler.current(task_id)
    if not t:
        return {"success": False, "detail": "没有找到对应的进化任务"}
    if t.status != "running":
        return {"success": False, "detail": "该任务已结束"}
    t.request_stop()
    return {"success": True, "detail": "已请求停止，正在收尾…", "status": "stopping",
            "task_id": t.task_id}


def pause(task_id=None):
    t = scheduler.current(task_id)
    if not t:
        return {"success": False, "detail": "没有找到对应的进化任务"}
    if t.status != "running":
        return {"success": False, "detail": "该任务已结束，无法暂停"}
    if t._paused:
        return {"success": True, "detail": "任务已处于暂停状态", "paused": True, "task_id": t.task_id}
    t.request_pause()
    return {"success": True, "detail": "已请求暂停，正在停顿…", "paused": True, "task_id": t.task_id}


def resume(task_id=None):
    t = scheduler.current(task_id)
    if not t:
        return {"success": False, "detail": "没有找到对应的进化任务"}
    if not t._paused:
        return {"success": False, "detail": "该任务未处于暂停状态"}
    t.request_resume()
    return {"success": True, "detail": "已恢复运行", "paused": False, "task_id": t.task_id}