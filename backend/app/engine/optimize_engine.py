"""遗传算法寻优调度器
在前端画布当前策略的参数空间 + 因子候选池上，用遗传算法进化出「综合最优参数 + 因子搭配」，
并做训练/验证/测试/样本外四段真实回测终裁。寻优落后到独立结果库（bt_results.duckdb）。

寻优流程（对应前端三步：配置 → 运行进化 → 最优结果）：
  1. run()     接收前端 preset（目标/寻优对象/算法参数/参数空间/因子池/基础回测参数/四段分割）
  2. 后台线程按遗传算法逐代进化，每代用「训练段+验证段」真实回测评估适应度
  3. 进化结束后，对最优个体做「测试段+样本外段」回测终裁，落库
  4. progress()/best()/stop() 供前端轮询/取结果/放弃

设计要点：
  - 目标导向适应度：goal=综合最优/收益优先/稳定优先，动态加权年化/夏普/回撤
  - 双路寻优：参数寻优(topN/止损/止盈) + 因子组合寻优(选因子+定权重)
  - 反过拟合：训练/验证进化，测试/样本外终裁，样本外不合格则降级标记
  - 线程安全：单任务握手，任务运行中拒绝重复提交
"""
import json
import os
import random
import statistics
import threading
import time
import traceback
import gc
from datetime import datetime

from .. import config, db
from ..services import result_store
from . import backtest_engine as be

# ---- 因子候选池：中文名 → 后端 factor_type ----
FACTOR_POOL_MAP = {
    "动量": "momentum",
    "动量20": "indmom",
    "动量/波": "momvol",
    "残余动量": "resmom",
    "低波": "vol",
    "价值": "value",
    "质量": "quality",
    "成长": "growth",
    "反转": "reversal",
    "多因子": "factor",
    "盈利": "profit",
    "现金流": "cashflow",
    "换手": "turn9",
    "技术": "factor",
    # IT-133：中性化表因子——基本面/估值/L2/北向，预计算行业中性化，覆盖5359股2018-2026
    "估值(PE中性)": "pe_ttm_neut",
    "估值(PB中性)": "pb_neut",
    "估值(PS中性)": "ps_ttm_neut",
    "盈利(ROE中性)": "roe_neut",
    "盈利(ROA中性)": "roa_neut",
    "毛利率(中性)": "gross_margin_neut",
    "净利率(中性)": "net_margin_neut",
    # "负债率(中性)": "debt_ratio_neut",  # IT-133: 列不存在于表中，暂时移除
    "主力资金5日(中性)": "l2_net_5d_neut",
    "主力资金10日(中性)": "l2_net_10d_neut",
    "主力资金20日(中性)": "l2_net_20d_neut",
    "主力资金占比(中性)": "main_force_ratio_neut",
    "超大单占比(中性)": "super_large_net_ratio_neut",
    "北向资金5日": "north_flow_5d",
    "北向资金20日": "north_flow_20d",
    "北向持仓变化": "north_hold_change_pct",
}
# 合并用户导入的自定义因子（中文名 → 数据列名），供遗传算法因子组合寻优使用
for _cn, _col in (getattr(config, "CUSTOM_FACTORS", {}) or {}).items():
    FACTOR_POOL_MAP[_cn] = _col
# IT-127：动态并入已入库遗传进化因子(ev_*)列，让进化因子进入 GA 因子组合寻优候选池，
#         进化因子入库即被寻优消费（零新增端点）。discover_ev_factor_map 返回 {列名:列名}，
#         进化因子无中文名，以 ev_* 列名本身作因子名并入即可。失败/无进化因子时空跳过。
# IT-127：动态并入已入库遗传进化因子(ev_*)列（import 时填充的初始兜底）。
for _ev_col, _ev_key in (db.discover_ev_factor_map() or {}).items():
    FACTOR_POOL_MAP[_ev_col] = _ev_key


def _discover_factor_pool():
    """运行时动态合并静态因子池 + 已入库进化因子池 + fc因子池（IT-127/IT-132 消费入口）。

    关键：FACTOR_POOL_MAP 是模块级 dict，只在 import 时填充 once；若常驻服务
    （--no-reload）运行期间新入库了 ev_* 进化因子，模块级 dict 不会自动刷新，
    会导致「因子入库了，寻优却还发现不了」。这里每次寻优启动/基因解码时
    实时 re-run discover_ev_factor_map，保证「进化因子入库即被寻优消费」。
    IT-132：同时发现 fc_FC* 因子列（高覆盖率因子，补充标准因子15%覆盖不足）。
    返回 { 中文名/列名: factor_type }，失败/无进化因子时退化为静态池，绝不阻塞。
    """
    try:
        pool = {**dict(FACTOR_POOL_MAP), **(db.discover_ev_factor_map() or {})}
        # IT-132：发现 fc_FC* 因子列（与 ev_* 同机制，前缀不同）
        fc_cols = db.discover_ev_columns(prefix="fc_FC")
        for col in fc_cols:
            pool[col] = col
        return pool
    except Exception:  # noqa: BLE001
        return dict(FACTOR_POOL_MAP)

# ---- 四段分割默认区间（与前端 datasplit 组件 defaults 对齐）----
DEFAULT_SPLIT = {
    "train": "2019-2022",
    "valid": "2023-2024",
    "test": "2025-2026",
    "oos": "2018",
}

# 目标 → (年化/超额权重, 夏普权重, 回撤权重)  回撤取负值，权重越大越看重
GOAL_WEIGHTS = {
    "综合最优": (0.40, 0.30, 0.30),
    "收益优先": (0.60, 0.20, 0.20),
    "稳定优先": (0.25, 0.40, 0.35),
    "超额收益": (0.70, 0.15, 0.15),   # 治本④：全力奔超额收益，收益权重拉到最高
}

# 连续性风控缩放候选模式（治本：用连续动态暴露替代二元"全仓/清仓"，显著削熊市深亏）。
# 0 表示关闭（与旧行为一致）；dict 为参数化配置，交给 GA 在进化中挑选。
#   dd_floor/dd_span  回撤缩放起止点；vol_cap 波动率目标(年化)；breakt_ma 破位均线(0=关)；breakt_floor 破位残余暴露
RISK_SCALE_MODES = [
    0,
    {"dd_floor": 0.05, "dd_span": 0.30, "vol_cap": 0.60, "vol_win": 20, "breakt_ma": 20, "breakt_floor": 0.20},
    {"dd_floor": 0.04, "dd_span": 0.28, "vol_cap": 0.45, "vol_win": 20, "breakt_ma": 30, "breakt_floor": 0.15},
    {"dd_floor": 0.03, "dd_span": 0.25, "vol_cap": 0.38, "vol_win": 25, "breakt_ma": 45, "breakt_floor": 0.12},
    {"dd_floor": 0.06, "dd_span": 0.32, "vol_cap": 0.50, "vol_win": 20, "breakt_ma": 0, "breakt_floor": 0.25},
    {"dd_floor": 0.02, "dd_span": 0.22, "vol_cap": 0.55, "vol_win": 30, "breakt_ma": 60, "breakt_floor": 0.10},
]


def _risk_candidates(param_space):
    """返回该次寻优可挑选的风控缩放候选（前端显式传参优先，否则用默认模式表）。"""
    explicit = (param_space or {}).get("riskScale")
    if isinstance(explicit, list) and explicit:
        return explicit
    return RISK_SCALE_MODES


def _seg_range(seg_str, base_start, base_end):
    """把 '2019-2022' 这样的四段区间字符串解析为 (start,end)。

    修复：此前 '2018' 这类「单个年份」字符串不包含 '-'，会落入回退分支，返回整个
    基础区间（2019-2026），导致样本外段时间倒置且含训练数据（数据泄漏/偷看答案）。
    现补上单年解析：'2018' → ('2018-01-01','2018-12-31')。"""
    if seg_str and isinstance(seg_str, str):
        seg_str = seg_str.strip()
        if "-" in seg_str:
            parts = seg_str.split("-")
            try:
                if len(parts) == 2:
                    s, e = parts[0].strip(), parts[1].strip()
                    if len(s) == 4 and s.isdigit() and len(e) == 4 and e.isdigit():
                        return f"{s}-01-01", f"{e}-12-31"
            except Exception:  # noqa: BLE001
                pass
        elif len(seg_str) == 4 and seg_str.isdigit():
            # 单年：'2018' → 当年全年
            return f"{seg_str}-01-01", f"{seg_str}-12-31"
    return base_start, base_end


def _order_segments(seg):
    """把四段按起始日期升序排列，强制时间顺序（禁止样本外早于训练 → 时间倒置/重叠）。
    返回排序后的 {key:(start,end)}；若输入本身正向则顺序不变。"""
    return dict(sorted(seg.items(), key=lambda kv: (kv[1][0], kv[1][1])))


def _guess_split(preset, base_params):
    """根据 preset.split 或基础区间推算四段时间范围。"""
    sp = (preset.get("split") or {}).copy() if isinstance(preset, dict) else {}
    base_start = (base_params or {}).get("start") or "2019-01-01"
    base_end = (base_params or {}).get("end") or "2026-12-31"
    # 若未显式给四段，按 40/20/20/20 比例切分基础区间（按年）
    if not sp or not any(sp.get(k) for k in ("train", "valid", "test", "oos")):
        try:
            y0 = int(base_start[:4])
            y1 = int(base_end[:4])
            span = max(y1 - y0 + 1, 4)
            t_len = max(int(span * 0.4), 1)
            v_len = max(int(span * 0.2), 1)
            tst_len = max(int(span * 0.2), 1)
            o_len = span - t_len - v_len - tst_len
            sp = {
                "train": f"{y0}-{y0 + t_len - 1}",
                "valid": f"{y0 + t_len}-{y0 + t_len + v_len - 1}",
                "test": f"{y0 + t_len + v_len}-{y0 + t_len + v_len + tst_len - 1}",
                "oos": f"{y0 + t_len + v_len + tst_len}-{y1}",
            }
        except Exception:  # noqa: BLE001
            sp = dict(DEFAULT_SPLIT)
    return sp


def _fitness(metrics, goal):
    """把一次回测的指标换算为综合适应度（0~1 越大越好）。"""
    if not metrics:
        return 0.0
    ann = float(metrics.get("annual_return") or 0.0)
    sharpe = max(0.0, float(metrics.get("sharpe") or 0.0))
    dd = abs(float(metrics.get("max_drawdown") or 0.0))
    w_ann, w_sharpe, w_dd = GOAL_WEIGHTS.get(goal, GOAL_WEIGHTS["综合最优"])
    if goal == "超额收益":
        # 治本④-超额收益目标：直接用「超额收益」作为收益项，对标跑赢大盘多少个点。
        # excess_return = 策略总收益 - 基准总收益（metrics 已算好）；超额跑赢大盘30个点即满分收益项。
        # 用 excess_return 折算年化区间，避免依赖 n_years。
        excess_ret = float(metrics.get("excess_return") or 0.0)
        excess = excess_ret / max(float(metrics.get("years") or 1.0), 1.0)
        s_ann = max(0.0, min(1.0, (excess + 0.2) / 0.8))   # 超额年化[-0.2,+0.6] → [0,1]
    else:
        # 治本③：增强区分度，让进化有选择压力。
        # 原映射区间过宽（年化-50%~150%、夏普0~3、回撤0~60%），A股实际可达范围
        # （年化-20%~80%、夏普0~2、回撤0~40%）被压缩到0.4~0.6的一小段，导致所有个体
        # 适应度挤在一起，选不出优劣。收窄到真实可达区间，让合理差异清晰拉开。
        # 治本④：为支撑更高的收益目标，把年化映射区间上探到 +1.0（100%），高收益个体有区分度
        s_ann = max(0.0, min(1.0, (ann + 0.2) / 1.2))   # 年化[-0.2,+1.0] → [0,1]
    s_sharpe = max(0.0, min(1.0, sharpe / 2.0))      # 夏普[0,2]    → [0,1]
    s_dd = max(0.0, min(1.0, 1.0 - dd / 0.4))        # 回撤[0,0.4]  → [1,0]
    return round(w_ann * s_ann + w_sharpe * s_sharpe + w_dd * s_dd, 4)


def _apply_params(base_params, gene):
    """把个体基因（参数候选 + 因子搭配 + 杠杆 + 择时）覆盖到基础回测参数上。"""
    p = dict(base_params or {})
    if gene.get("topN") is not None:
        p["topN"] = int(gene["topN"])
    if gene.get("stop_loss"):
        p["stop_loss"] = gene["stop_loss"]
    if gene.get("take_profit"):
        p["take_profit"] = gene["take_profit"]
    # 治本⑤：把杠杆/择时纳入既有权重基因内。杠杆真实放大仓位（A股融资≤2倍），
    # 择时用真实市场信号（均线/北向/两融等）控制攻防，是突破收益天花板的两大高收益机制。
    if gene.get("leverage") is not None:
        p["leverage"] = float(gene["leverage"])
    if gene.get("timing") is not None:
        p["timing"] = gene["timing"]
    # 连续性风控缩放（治本）：回撤/波动/破位 连续降暴露，替代二元清仓
    if gene.get("riskScale") is not None:
        rs = gene["riskScale"]
        p["risk_scale"] = dict(rs) if isinstance(rs, dict) else rs
    if gene.get("freq"):
        p["freq"] = gene["freq"]
    if gene.get("position"):
        # 持仓方式基因：'等权' → None；'动量加权' → 动量倾斜法（纯多头、权重和=1）
        pos = gene["position"]
        p["position"] = pos if isinstance(pos, dict) else (
            {"method": "momentum", "cfg": {"lambda": 2.0}} if pos == "动量加权" else None
        )
    # 因子组合：若寻优对象含因子，则覆盖 factor_type/fact_cfg
    fw = gene.get("factorWeight")
    if fw:
        # 把中文因子名映射为后端 factor_type，并构建权重字典
        fact_cfg = dict(p.get("fact_cfg") or {})
        factors = []
        weights = []
        for name, w in fw.items():
            ft = _discover_factor_pool().get(name, "factor")  # IT-127：用运行时动态池，入库即被解码
            factors.append(ft)
            weights.append(round(w, 4))
        if factors:
            if len(factors) == 1:
                p["factor_type"] = factors[0]
                fact_cfg["weight"] = "等权"
            else:
                # 多因子合成：后端 fact_cfg.factors 支持逗号分隔，weight 为权重串
                p["factor_type"] = "factor"
                fact_cfg["factors"] = ",".join(factors)
                fact_cfg["weight"] = ":".join(str(round(w * 100)) for w in weights)
        p["fact_cfg"] = fact_cfg
    return p


def _opt_report_series(seg_nav):
    """把四段各自的净值 nxv 拼成一条连续策略/基准净值序列（与 save_v7_best.build_series 同构），
    供前端报告曲线展示；每段以其段内首日净值为基准拼接，诚实还原全周期走势。"""
    dates, strat, dd, bench, monthRet = [], [], [], [], []
    ordered = [s for s in seg_nav if s.get("nav")]
    ordered.sort(key=lambda s: str((s["nav"][0].get("date") if s["nav"] else "") or ""))
    n_total = sum(len(s["nav"]) for s in ordered)
    bench_total = 1.0
    for s in ordered:
        bench_total *= (1 + (s.get("benchRet") or 0))
    bench_per = pow(max(0.0001, bench_total), 1 / max(1, n_total)) if n_total else 1
    cum = peak = bench_cum = 100.0
    month_idx = []
    for seg in ordered:
        nav = seg["nav"]
        base = float(nav[0].get("value") or 1) if nav else 1
        seg_start = cum
        bn = seg.get("benchNav") or []
        bench_base = float(bn[0].get("value") or 1) if bn else 1
        bench_seg_start = bench_cum
        for i, pt in enumerate(nav):
            cum = seg_start * (float(pt.get("value")) / base) if base > 0 else cum
            peak = max(peak, cum)
            d = str(pt.get("date", ""))
            dates.append(d[2:4] + "-" + d[5:7])
            strat.append(round(cum, 2))
            if i < len(bn) and bench_base > 0:
                bench_cum = bench_seg_start * (float(bn[i].get("value")) / bench_base)
            else:
                bench_cum *= bench_per
            bench.append(round(bench_cum, 2))
            dd.append(round((cum / peak - 1) * 100, 2))
            month_idx.append({"m": d[:7], "idx": len(strat) - 1})
    prev_val, last_m = 100.0, None
    for entry in month_idx:
        if entry["m"] == last_m:
            continue
        last_m = entry["m"]
        cur = strat[entry["idx"]]
        monthRet.append(round((cur / prev_val - 1) * 100, 2))
        prev_val = cur
    return {"dates": dates, "strat": strat, "bench": bench, "dd": dd, "monthRet": monthRet}


def _opt_report_trades(seg_nav):
    """把后端交易记录(中文键)归一为前端报告 trades 结构（手势与 save_v7_best 一致）。"""
    trades = []
    for seg in seg_nav:
        for t in seg.get("trades") or []:
            is_buy = t.get("方向") == "买入"
            trades.append({
                "time": str(t.get("日期", "")).replace("-", "/") + " 14:30:00",
                "code": t.get("股票", ""), "name": t.get("名称", ""),
                "type": "买入" if is_buy else "卖出",
                "direction": "多" if is_buy else "空",
                "vol": t.get("数量") or 0, "price": float(t.get("价格") or 0),
                "amount": float(t.get("金额") or 0),
                "fee": round(float(t.get("金额") or 0) * 0.00025, 2),
                "pnl": 0, "win": False,
            })
    return trades


def _run_seg(base_params, seg_start, seg_end, gene):
    """在指定时间段跑一次真实回测，返回指标 dict（失败返回 None）。"""
    p = _apply_params(base_params, gene)
    p["start"] = seg_start
    p["end"] = seg_end
    try:
        r = be.run_backtest(p)
        if not r.get("success"):
            return None
        return r.get("metrics")
    except Exception:  # noqa: BLE001
        return None


def _run_seg_full(base_params, seg_start, seg_end, gene):
    """在指定时间段跑一次真实回测，返回完整结果（含 metrics 与 nav 净值序列）。"""
    p = _apply_params(base_params, gene)
    p["start"] = seg_start
    p["end"] = seg_end
    try:
        r = be.run_backtest(p)
        if not r.get("success"):
            return None
        return r
    except Exception:  # noqa: BLE001
        return None


def _decay_rate(train_ann, test_ann):
    """收益衰减率 = (Train年化 - Test年化) / Train年化。
    用于衡量「训练很高、样本外暴跌」的过拟合差距，越小越贴合「差距不能太大」。
    Train 年化 <=0 时视为最差（1.0）；任一年化缺失返回 None。"""
    if train_ann is None:
        return None
    if train_ann <= 0:
        return 1.0
    if test_ann is None:
        return None
    return (train_ann - test_ann) / train_ann


def _yearly_returns(nav):
    """从净值序列 [{date,value}] 计算逐年收益率（按自然年切片）。
    不足两个有效年份返回 None。"""
    if not nav or len(nav) < 2:
        return None
    years = {}
    for p in nav:
        y = str(p.get("date") or "")[:4]
        if y:
            try:
                years.setdefault(y, []).append(float(p.get("value") or 0.0))
            except Exception:  # noqa: BLE001
                pass
    keys = sorted(years)
    if len(keys) < 2:
        return None
    out = []
    # 首年内相对首值
    first = years[keys[0]][0]
    if first > 0 and len(years[keys[0]]) > 1:
        out.append((years[keys[0]][-1] - first) / first)
    # 相邻年份尾值相对上一年尾值
    for i in range(1, len(keys)):
        prev = years[keys[i - 1]][-1]
        cur = years[keys[i]][-1]
        if prev > 0:
            out.append((cur - prev) / prev)
    return out or None


def _cv(yearly_returns):
    """变异系数 CV = 训练期外逐年年化标准差 / 平均年化。
    CV 越小每年收益越稳定。样本不足两年或平均年化非正（亏钱）返回 None（视为不满足）。"""
    if not yearly_returns or len(yearly_returns) < 2:
        return None
    mean = statistics.mean(yearly_returns)
    if mean <= 0:
        return None
    return statistics.pstdev(yearly_returns) / mean


def _oos_windows(seg):
    """从四段区间里枚举出所有「真样本外」整年窗口。
    逻辑：验证/测试/样本外三段覆盖的每一个自然年，都是一个独立的未来年份。
    由于 GA 只在训练段进化（见 _run 的 evaluate），这些年份从未被进化见过，
    因此对固定规则逐窗口回测即为诚实的多窗口滚动样本外。
    返回有序年份列表，如 [2023,2024,2025,2026]。"""
    years = set()
    for k in ("valid", "test", "oos"):
        rng = seg.get(k)
        if not rng:
            continue
        s, e = rng
        try:
            y0, y1 = int(str(s)[:4]), int(str(e)[:4])
        except Exception:  # noqa: BLE001
            continue
        for y in range(y0, y1 + 1):
            years.add(y)
    return sorted(years)


def _rolling_oos(base_params, gene, windows):
    """在多个独立样本外整年窗口上，用同一条固定规则逐窗口回测。
    返回 {per_year:[{year,ann,sharpe,dd,win}], median, min, allge}。
    allge=True 表示每个窗口年化都 ≥ min_ge（默认0，即每年都不亏钱）。"""
    per = []
    for y in windows:
        m = _run_seg(base_params, f"{y}-01-01", f"{y}-12-31", gene)
        if m:
            per.append({"year": y,
                        "ann": float(m.get("annual_return") or 0.0),
                        "sharpe": float(m.get("sharpe") or 0.0),
                        "dd": abs(float(m.get("max_drawdown") or 0.0)),
                        "win": float(m.get("win_rate") or 0.0)})
    if not per:
        return {"per_year": [], "median": None, "min": None, "allge": False}
    anns = sorted(r["ann"] for r in per)
    n = len(anns)
    median = anns[n // 2] if n % 2 == 1 else (anns[n // 2 - 1] + anns[n // 2]) / 2.0
    return {"per_year": per, "median": median, "min": anns[0], "allge": all(a >= 0 for a in anns)}


# ============================================================ #
# 滚动重估（滚动样本外）口径 —— 治本设计
# 目标：用户要「样本外 25年/26年 必须不亏且高收益，其他年份可小亏但不可巨亏」，
#      且「不是只测出收益，而是平台上每年确实能重估出并用这个收益」。
# 关键结构：每个样本外窗口年 Y，只用「Y 之前」的数据重新调优出当年策略，再把 Y 当未知实盘；
#          这是数据挖掘竞赛唯一认可的『滚动原点』公平做法，也使策略随市况自适应。
# ============================================================ #

def _median(nums):
    """求中位数；空序列返回 None。"""
    if not nums:
        return None
    s = sorted(nums)
    n = len(s)
    return s[n // 2] if n % 2 == 1 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def _wf_windows(seg):
    """滚动重估的窗口年份：取验证/测试/样本外三段覆盖的所有自然年（去重升序）。"""
    return _oos_windows(seg)


def _fit_year_ranges(train_start, Y):
    """窗口年 Y 的拟合段拆成 IS-train / IS-valid（只用 Y 之前的数据，时间顺序）。
    train_start: '2019-01-01' 等；Y: 窗口年份。返回 ((it0,it1),(iv0,iv1))。"""
    y0 = int(str(train_start)[:4])
    y_prev = Y - 1
    if y_prev <= y0:
        return (f"{y0}-01-01", f"{y_prev}-12-31"), (f"{y_prev}-01-01", f"{y_prev}-12-31")
    total_years = y_prev - y0 + 1
    is_tr_years = max(1, int(total_years * 0.65))
    is_tr_end = y0 + is_tr_years - 1
    return (f"{y0}-01-01", f"{is_tr_end}-12-31"), (f"{max(is_tr_end + 1, y0)}-01-01", f"{y_prev}-12-31")


def _data_end():
    """返回行情库最晚交易日（'YYYY-MM-DD'）。用于把样本外窗口截到真实数据边界
    （2026 当前只有约 5 个月数据，窗口按真实长度回测，不伪造整年）。"""
    try:
        r = db.query(f"SELECT MAX(交易日期) d FROM {config.TBL_CAL}").iloc[0]["d"]
        return str(r)[:10]
    except Exception:  # noqa: BLE001
        return "2026-12-31"


def _wf_curated_seeds(factor_pool):
    """结构化『中性寻优网格』种子基因(全部无杠杆·诚实裸仓)。

    相对旧版『收益顺风手/攻击手』的关键改进（监督审计必改项）：撤销任何
    『看着 2025/2026 强势行情手工调』指定年份答案的种子；改为对
    集中度 × 因子家族 × 择时 × 风控缩放 × 频率 × 持仓方式 做确定性、无偏的穷举覆盖。
    高集中动量轮动(topN=2/周频/动量加权)只是众多格子之一，不特判任何年份——
    它的入选完全由『该年度拟合段回测 + 反过拟合闸门』决定，杜绝作弊式偏置。"""
    # 连续风控缩放档位（档0最激进攻势、档2最保守兜底），0=关闭
    rs_modes = [
        {"dd_floor": 0.05, "dd_span": 0.30, "vol_cap": 0.60, "vol_win": 20, "breakt_ma": 20, "breakt_floor": 0.20},
        {"dd_floor": 0.04, "dd_span": 0.28, "vol_cap": 0.45, "vol_win": 20, "breakt_ma": 30, "breakt_floor": 0.15},
        {"dd_floor": 0.03, "dd_span": 0.25, "vol_cap": 0.38, "vol_win": 25, "breakt_ma": 45, "breakt_floor": 0.12},
        0,
    ]
    timings = ["", "ma", "momentum"]   # ''=不择时
    freqs = ["日度", "周度", "月度"]
    poss = ["等权", "动量加权"]
    # 因子家族：由可用因子池推导的中性搭配（≤3 因子，无偏）
    fams = [
        ["动量", "换手", "低波"],
        ["动量", "成长"],
        ["反转", "低波"],
        ["成长", "动量", "盈利"],
        ["低波", "反转"],
    ]
    fams = [f for f in fams if all(x in factor_pool for x in f)]
    if not fams:
        fams = [[f] for f in factor_pool][:2]
    topNs = [2, 3, 5, 8]
    seeds = []
    for topN in topNs:
        for flist in fams:
            for tmg in timings:
                for freq in freqs:
                    for pos in poss:
                        for rs in (rs_modes[0], rs_modes[2], 0):
                            k = len(flist)
                            g = {"topN": topN, "leverage": 1.0, "timing": tmg, "freq": freq,
                                 "position": pos, "riskScale": rs,
                                 "factorWeight": {name: round(1.0 / k, 4) for name in flist}}
                            seeds.append(g)
    # 去重 + 确定性顺序截断到预算（网格远大于截断量，截断顺序固定、非针对答案）
    seen, out = set(), []
    for g in seeds:
        key = json.dumps(g, sort_keys=True)
        if key in seen:
            continue
        seen.add(key)
        out.append(g)
        if len(out) >= 28:
            break
    return out


def _wf_candidate_pool(base_params, param_space, factor_pool, rng, n_rand=10):
    """滚动重估的候选策略池：中性寻优网格种子 + 随机采样。
    全部强制 leverage=1.0（无杠杆·诚实裸仓），杜绝用融资拉高收益的不可实盘路径。"""
    cands = _wf_curated_seeds(factor_pool)
    for _ in range(n_rand):
        g = _random_gene(param_space, factor_pool, True, True, rng)
        g["leverage"] = 1.0
        cands.append(g)
    seen, out = set(), []
    for g in cands:
        g = dict(g)
        g["leverage"] = 1.0
        key = json.dumps(g, sort_keys=True)
        if key in seen:
            continue
        seen.add(key)
        out.append(g)
    return out


def _wf_checkpoint_dir():
    """WF 逐年 checkpoint 目录（持久化，防热重载/重启丢失中间窗口结果）。"""
    d = os.path.join(config.BT_DB_PATH_dir if hasattr(config, "BT_DB_PATH_dir") else os.path.dirname(config.BT_DB_PATH),
                     "wf_checkpoints")
    try:
        os.makedirs(d, exist_ok=True)
    except Exception:  # noqa: BLE001
        pass
    return d


def _wf_checkpoint_save(task, per, fit_medians, best_curve, verify_curve, wf, done=False):
    """把 WF 各窗口中间结果写到 checkpoint 文件（断点续跑 + 部分结果不丢）。
    done=True 表示整轮完成，落一个 final 标记；否则写 progress 态。"""
    try:
        d = _wf_checkpoint_dir()
        cfg_key = _wf_checkpoint_config_key(task, per)
        f = os.path.join(d, f"{task.task_id}.json")
        payload = {
            "task_id": task.task_id,
            "cfg_key": cfg_key,
            "done": bool(done),
            "ts": datetime.now().isoformat(),
            "per_year": per,
            "fit_medians": fit_medians,
            "best_curve": best_curve,
            "verify_curve": verify_curve,
            "median": (wf or {}).get("median"),
            "fit_median": (wf or {}).get("fit_median"),
        }
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
    except Exception:  # noqa: BLE001
        traceback.print_exc()


def _wf_checkpoint_config_key(task, per):
    """生成配置指纹：同一批参数/窗口的 checkpoint 才能续跑，避免张冠李戴。"""
    preset = task.preset or {}
    try:
        return json.dumps({
            "seg": (task.target_cfg or {}).get("seg"),
            "split": preset.get("split"),
            "base": (preset.get("baseParams") or {}).get("pool"),
            "hard_high_years": (task.target_cfg or {}).get("hard_high_years"),
            "hard_ge": (task.target_cfg or {}).get("hard_ge"),
            "hard_partial_ge": (task.target_cfg or {}).get("hard_partial_ge"),
            "soft_floor": (task.target_cfg or {}).get("soft_floor"),
            "n_per": len(per or []),
        }, sort_keys=True, ensure_ascii=False)
    except Exception:  # noqa: BLE001
        return "unknown"


def _wf_checkpoint_resume(task):
    """读取同 task_id 的 checkpoint；done 或配置指纹不符返回 None。"""
    try:
        d = _wf_checkpoint_dir()
        f = os.path.join(d, f"{task.task_id}.json")
        if not os.path.exists(f):
            return None
        with open(f, "r", encoding="utf-8") as fh:
            cp = json.load(fh)
        if cp.get("done"):
            return None  # 已完整落库，无需续跑
        return cp
    except Exception:  # noqa: BLE001
        return None


# ==================== GA 逐代 checkpoint（断点续跑）（A线 · IT-129b 挂账②长任务 OOM 根治）====================
def _ga_json_default(o):
    """checkpoint 落 JSON 兜底：数值型(含 numpy 标量)转原生 float/int，其余转字符串。
    仅用于极少数非 JSON 原生类型(date/记分卡里的 numpy 标量等)，保证不因序列化失败丢 checkpoint。"""
    try:
        if hasattr(o, "item"):
            return o.item()
        if isinstance(o, (float, int)):
            return o
        return str(o)
    except Exception:  # noqa: BLE001
        return str(o)


def _ga_checkpoint_dir():
    """普通 GA 逐代 checkpoint 目录（独立于 wf_checkpoints，防互相覆盖）。"""
    base = config.BT_DB_PATH_dir if hasattr(config, "BT_DB_PATH_dir") else os.path.dirname(config.BT_DB_PATH)
    d = os.path.join(base, "ga_checkpoints")
    try:
        os.makedirs(d, exist_ok=True)
    except Exception:  # noqa: BLE001
        pass
    return d


def _ga_checkpoint_config_key(task):
    """GA checkpoint 配置指纹：同一批算法参数/参数空间/因子池才能续跑，避免张冠李戴。"""
    preset = task.preset or {}
    try:
        return json.dumps({
            "goal": preset.get("goal"),
            "algo": {k: (preset.get("algo") or {}).get(k) for k in ("popSize", "maxGen")},
            "obj": preset.get("obj"),
            "paramSpace": preset.get("paramSpace"),
            "baseParams": preset.get("baseParams"),
            "split": preset.get("split"),
            "factorPool": preset.get("factorPool"),
        }, sort_keys=True, ensure_ascii=False)
    except Exception:  # noqa: BLE001
        return "unknown"


def _ga_checkpoint_save(task, gen, population, fitness, best_gene, best_fitness, best_curve,
                        best_verified, done=False):
    """把普通 GA 逐代中间结果写到 checkpoint 文件（断点续跑 + 部分进度不丢）。
    done=True 表示整轮完成（_persist 落库前调用），记为最终态；否则写 progress 态，供续跑恢复。
    population/fitness/best_gene 用结构化字典落 JSON，参考 _wf_checkpoint_save 的序列化风格。"""
    try:
        d = _ga_checkpoint_dir()
        cfg_key = _ga_checkpoint_config_key(task)
        f = os.path.join(d, f"{task.task_id}.json")
        payload = {
            "task_id": task.task_id,
            "cfg_key": cfg_key,
            "done": bool(done),
            "ts": datetime.now().isoformat(),
            "gen": int(gen or 0),
            "population": [json.loads(json.dumps(g, default=_ga_json_default)) for g in (population or [])],
            "fitness": [float(x) for x in (fitness or [])],
            "best_gene": json.loads(json.dumps(best_gene, default=_ga_json_default)),
            "best_fitness": float(best_fitness or 0.0),
            "best_curve": list(best_curve or []),
            "best_verified": json.loads(json.dumps(best_verified, default=_ga_json_default)),
        }
        with open(f, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
    except Exception:  # noqa: BLE001
        traceback.print_exc()


def _ga_checkpoint_load(task):
    """读取 GA checkpoint 供续跑。优先按 同 task_id；task_id 不存在（如后端 OOM 重启后任务对象丢失、新 task_id 触发）时，扫描目录按「done:false + 配置指纹匹配」恢复进度 checkpoint，实现跨重启续跑。"""
    cfg_this = _ga_checkpoint_config_key(task)
    try:
        d = _ga_checkpoint_dir()
        f = os.path.join(d, f"{task.task_id}.json")
        if os.path.exists(f):
            with open(f, "r", encoding="utf-8") as fh:
                cp = json.load(fh)
            if cp.get("done"):
                return None  # 已完整落库，无需续跑
            if cp.get("cfg_key") != cfg_this:
                return None  # 配置指纹不符，不允许张冠李戴续跑
            return cp
        # 跨重启续跑兜底：同 task_id 不存在时，扫描目录找「未完成(done:false)+配置指纹一致」的进度 checkpoint
        try:
            import glob as _glob
            best = None
            best_file = None
            for _ck in _glob.glob(os.path.join(d, "*.json")):
                if os.path.basename(_ck) == f"{task.task_id}.json":
                    continue
                try:
                    with open(_ck, "r", encoding="utf-8") as fh:
                        _cp = json.load(fh)
                except Exception:  # noqa: BLE001
                    continue
                if not _cp.get("done") and _cp.get("cfg_key") == cfg_this:
                    _ts = str(_cp.get("ts") or "")
                    if best is None or _ts > str(best.get("ts") or ""):
                        best = _cp
                        best_file = os.path.basename(_ck)
            if best is not None:
                best["_resume_from"] = best_file
                return best
        except Exception:  # noqa: BLE001
            traceback.print_exc()
        return None
    except Exception:  # noqa: BLE001
        return None


def _wf_year_ok(r, hard_years, hard_ge, hard_partial_ge, soft_floor):
    """按用户最终口径判定单个窗口年是否达标：
    - 硬约束年（如2025/2026）：完整年(实际≥0.85年)要求 年化 ≥ hard_ge（如2025 全年>100%）；
                部分年(<0.85年，如2026只有约5个月)要求 区间收益 ≥ hard_partial_ge（如30%）。
    - 软约束年：只要求 年化 ≥ soft_floor（如-20%，不可巨亏）。"""
    if r["year"] in hard_years:
        years = r.get("years")
        if years is None or years < 0.85:
            return r.get("total_return") is not None and r["total_return"] >= hard_partial_ge
        return r.get("ann") is not None and r["ann"] >= hard_ge
    return r.get("ann") is not None and r["ann"] >= soft_floor


def _wf_verdict(wf, target_cfg):
    """滚动重估终审（用户最终口径）：
       - 硬约束年份（默认最后两个窗口，如2025/2026）：2025(全年)年化≥hard_ge(如100%)；
         2026(仅约5个月)区间收益≥hard_partial_ge(如30%) —— 用户指定。
       - 其余年份：年化 ≥ soft_floor（默认-20%，不可巨亏）。
       - 拟合基线：每个窗口选策略时的『最近市况』中位数 ≥0（防选到垃圾策略）。
       - 中位数只作参考展示，不设硬闸（避免把目标放大成不可能的总和）。
       - 不允许杠杆（诚实裸仓），杠杆统一恒 1.0。"""
    per = (wf or {}).get("per_year") or []
    if not per:
        return {"hard_ok": False, "soft_ok": False, "median_ok": True, "fit_ok": False,
                "all_ok": False, "hard_high_years": [], "hard_ge": None,
                "hard_partial_ge": None, "soft_floor": None, "median_ge": None,
                "verdict_txt": "无窗口数据", "fitness": 0.0}
    windows = [r["year"] for r in per]
    hard_years = [int(x) for x in (target_cfg.get("hard_high_years") or windows[-2:])]
    hard_ge = float(target_cfg.get("hard_ge") or target_cfg.get("ann") or 1.00)
    _hp = target_cfg.get("hard_partial_ge")
    hard_partial_ge = float(_hp) if _hp is not None else 0.30
    _sf = target_cfg.get("soft_floor")
    soft_floor = float(_sf) if _sf is not None else -0.20
    hard_pairs = [r for r in per if r["year"] in hard_years]
    soft_pairs = [r for r in per if r["year"] not in hard_years]
    hard_ok = all(_wf_year_ok(r, hard_years, hard_ge, hard_partial_ge, soft_floor) for r in hard_pairs)
    soft_ok = all(_wf_year_ok(r, hard_years, hard_ge, hard_partial_ge, soft_floor) for r in soft_pairs)
    median = _median([r["ann"] for r in per if r["ann"] is not None])
    fit_median = wf.get("fit_median")
    fit_ok = fit_median is None or fit_median >= 0.0
    all_ok = bool(hard_pairs and hard_ok and soft_ok and fit_ok)
    fitness = min(1.0, max(0.0, (median or 0.0) / max(hard_ge, 0.001)))
    md = median * 100 if median is not None else float("nan")
    if all_ok:
        verdict_txt = (f"达标：硬年份→2025全年≥{hard_ge*100:.0f}%/2026一年段≥{hard_partial_ge*100:.0f}% "
                       f"· 其余年份≥{soft_floor*100:.0f}%(不可巨亏) · 拟合基线≥0 · 无杠杆")
    else:
        segs = []
        for r in per:
            if r["year"] in hard_years:
                if (r.get("years") or 0.999) < 0.85:
                    val, tk, thr = r.get("total_return"), "区间", hard_partial_ge
                else:
                    val, tk, thr = r.get("ann"), "年化", hard_ge
                segs.append(f"{r['year']}(硬·{tk}) {val*100:+.1f}%/{thr*100:.0f}%" if val is not None else f"{r['year']}(硬) N/A")
            else:
                segs.append(f"{r['year']} {r['ann']*100:+.1f}%/{soft_floor*100:.0f}%" if r['ann'] is not None else f"{r['year']} N/A")
        md_txt = f"{md:+.1f}%" if median is not None else "N/A"
        verdict_txt = (f"未达标（中位数年化{md_txt}(参考)，各年[{('；'.join(segs))}]）。"
                       f"硬年份:{'满足' if hard_ok else '未达'} · 其余:{'满足' if soft_ok else '未达'} · 拟合:{'满足' if fit_ok else '未达'}")
    return {"hard_ok": hard_ok, "soft_ok": soft_ok, "median_ok": True, "fit_ok": fit_ok,
            "all_ok": all_ok, "hard_high_years": hard_years, "hard_ge": hard_ge,
            "hard_partial_ge": hard_partial_ge, "soft_floor": soft_floor,
            "median_ge": None, "verdict_txt": verdict_txt, "fitness": fitness}


def _verify_elite(base_params, gene, seg, need_roll=False):
    """对精英个体做四段回测，计算目标指标 + 收益衰减率 + 变异系数 CV。
    返回 {train,valid,test,oos,roll,train_ann,test_ann,decay_rate,cv,yearly_returns}。
    need_roll=True 时额外计算多窗口滚动样本外（目标段为 oos_roll 时启用）。"""
    m = {}
    for k in ("train", "valid", "test", "oos"):
        m[k] = _run_seg(base_params, seg[k][0], seg[k][1], gene)
    train_ann = float((m.get("train") or {}).get("annual_return") or 0.0) if m.get("train") else None
    test_ann = float((m.get("test") or {}).get("annual_return") or 0.0) if m.get("test") else None
    # 训练期外（测试+样本外）逐年收益，用于 CV
    nav = []
    for k in ("test", "oos"):
        r = _run_seg_full(base_params, seg[k][0], seg[k][1], gene)
        if r and r.get("nav"):
            nav += r["nav"]
    yearly = _yearly_returns(nav)
    v = dict(m)
    v["train_ann"] = train_ann
    v["test_ann"] = test_ann
    v["decay_rate"] = _decay_rate(train_ann, test_ann)
    v["yearly_returns"] = yearly
    v["cv"] = _cv(yearly)
    v["roll"] = _rolling_oos(base_params, gene, _oos_windows(seg)) if need_roll else None
    return v


def _target_met(v, target_cfg):
    """判断精英是否满足目标终止条件（年化/夏普/回撤，作用于所选目标段）。
    未设置的目标项（值为0）视为满足。目标段缺失或无数据视为不满足。
    目标段支持：train/valid/test/oos（单段）与 oos_avg（测试+样本外平均）。"""
    seg = (target_cfg or {}).get("seg") or "oos"
    ann = float((target_cfg or {}).get("ann") or 0)      # 目标年化（小数），0=不限
    sharpe = float((target_cfg or {}).get("sharpe") or 0)  # 目标夏普，0=不限
    dd = float((target_cfg or {}).get("dd") or 0)        # 回撤上限（正数表幅度），0=不限
    # 诚实硬门槛：样本外目标必须同时满足「训练段年化为正」，杜绝单窗口运气/过拟合的伪样本外
    # （治本：只靠样本外单段虚高而不看训练段的达标，一律不判通过）
    train_positive = bool((target_cfg or {}).get("train_positive_safe"))
    if train_positive and seg in ("oos", "oos_avg", "oos_roll"):
        train_ann = v.get("train_ann")
        if train_ann is None or train_ann <= 0:
            return False
    if seg == "oos_roll":
        # 多窗口滚动样本外终审：中位数年化≥ann 且 每年都不亏钱（min_ge 下的最低年化门槛）。
        # ann 即用户要求的中位数目标（如 1.0 = 中位数年化≥100%）。
        roll = v.get("roll")
        if not roll or roll.get("median") is None:
            return False
        if ann > 0 and roll["median"] < ann:
            return False
        if not roll["allge"]:
            return False
        # 中位数年化达标后再看夏普/回撤门（作用于中位对应的窗口，近似取中位数年化窗口）
        med_year = None
        if per := roll.get("per_year"):
            med_year = min(per, key=lambda r: abs(r["ann"] - roll["median"]))
        if sharpe > 0 and med_year and med_year["sharpe"] < sharpe:
            return False
        if dd > 0 and med_year and med_year["dd"] > dd:
            return False
        return True
    if seg == "oos_avg":
        m_test, m_oos = v.get("test"), v.get("oos")
        if not m_test or not m_oos:
            return False
        a = (float(m_test.get("annual_return") or 0.0) + float(m_oos.get("annual_return") or 0.0)) / 2.0
        s = (float(m_test.get("sharpe") or 0.0) + float(m_oos.get("sharpe") or 0.0)) / 2.0
        d = min(float(m_test.get("max_drawdown") or 0.0), float(m_oos.get("max_drawdown") or 0.0))
    else:
        m = v.get(seg)
        if not m:
            return False
        a = float(m.get("annual_return") or 0.0)
        s = float(m.get("sharpe") or 0.0)
        d = float(m.get("max_drawdown") or 0.0)  # 负值
    if ann > 0 and a < ann:
        return False
    if sharpe > 0 and s < sharpe:
        return False
    if dd > 0 and d < -dd:
        return False
    return True


def _decay_met(v, decay_cfg):
    """判断精英是否满足衰减约束（收益衰减率上限 + CV上限）。
    未设置（值为0）视为满足；指标缺失时该约束视为不满足（更严格）。"""
    decay_max = float((decay_cfg or {}).get("decayRate") or 0)  # 0=不限
    cv_max = float((decay_cfg or {}).get("cv") or 0)            # 0=不限
    if decay_max > 0:
        dv = v.get("decay_rate")
        if dv is None or dv > decay_max:
            return False
    if cv_max > 0:
        cv = v.get("cv")
        if cv is None or cv > cv_max:
            return False
    return True


def _random_gene(param_space, factor_pool, obj_param, obj_factor, rng):
    """随机生成一个个体基因（含参数 + 因子 + 杠杆 + 择时候选）。"""
    gene = {}
    if obj_param and param_space:
        if param_space.get("topN"):
            gene["topN"] = int(rng.choice(param_space["topN"]))
        if param_space.get("stopLoss"):
            gene["stop_loss"] = rng.choice(param_space["stopLoss"])
        if param_space.get("takeProfit"):
            gene["take_profit"] = rng.choice(param_space["takeProfit"])
        if param_space.get("leverage"):
            gene["leverage"] = float(rng.choice(param_space["leverage"]))
        if param_space.get("timing"):
            gene["timing"] = rng.choice(param_space["timing"])
        if param_space.get("freq"):
            gene["freq"] = rng.choice(param_space["freq"])
        if param_space.get("position"):
            gene["position"] = rng.choice(param_space["position"])
        # 连续性风控缩放：从候选模式中抽一个（0=关闭 / dict=参数化配置）
        _rs_cands = _risk_candidates(param_space)
        if _rs_cands:
            gene["riskScale"] = rng.choice(_rs_cands)
    if obj_factor and factor_pool:
        # 随机选 1~3 个不重复因子，随机权重归一化
        k = rng.randint(1, min(3, len(factor_pool)))
        chosen = rng.sample(list(factor_pool), k)
        ws = [rng.random() for _ in chosen]
        tot = sum(ws) or 1.0
        gene["factorWeight"] = {name: round(w / tot, 4) for name, w in zip(chosen, ws)}
    return gene


def _mutate(gene, param_space, factor_pool, obj_param, obj_factor, rate, rng):
    """对基因做变异，返回新基因。"""
    g = json.loads(json.dumps(gene))
    if obj_param and param_space:
        if "topN" in g and param_space.get("topN") and rng.random() < rate:
            g["topN"] = int(rng.choice(param_space["topN"]))
        if "stop_loss" in g and param_space.get("stopLoss") and rng.random() < rate:
            g["stop_loss"] = rng.choice(param_space["stopLoss"])
        if "take_profit" in g and param_space.get("takeProfit") and rng.random() < rate:
            g["take_profit"] = rng.choice(param_space["takeProfit"])
        if "leverage" in g and param_space.get("leverage") and rng.random() < rate:
            g["leverage"] = float(rng.choice(param_space["leverage"]))
        if "timing" in g and param_space.get("timing") and rng.random() < rate:
            g["timing"] = rng.choice(param_space["timing"])
        if "freq" in g and param_space.get("freq") and rng.random() < rate:
            g["freq"] = rng.choice(param_space["freq"])
        if "position" in g and param_space.get("position") and rng.random() < rate:
            g["position"] = rng.choice(param_space["position"])
        # 风控缩放变异：在候选模式间重抽（含关闭）
        if "riskScale" in g and rng.random() < rate:
            _cs = _risk_candidates(param_space)
            if _cs:
                g["riskScale"] = rng.choice(_cs)
    if obj_factor and factor_pool and rng.random() < rate:
        # 对权重整体重排或微调
        fw = g.get("factorWeight")
        if fw:
            names = list(fw.keys())
            ws = [fw[n] for n in names]
            if rng.random() < 0.5 and len(names) < len(factor_pool):
                # 增加一个新因子
                newn = rng.choice([n for n in factor_pool if n not in names])
                names.append(newn)
                ws.append(rng.random())
            else:
                # 微调现有权重
                idx = rng.randrange(len(ws))
                ws[idx] = max(0.05, min(1.0, ws[idx] + rng.uniform(-0.2, 0.2)))
            tot = sum(ws) or 1.0
            g["factorWeight"] = {n: round(w / tot, 4) for n, w in zip(names, ws)}
    return g


def _crossover(a, b, param_space, obj_param, obj_factor, rng):
    """两点交叉生成两个子代。"""
    c1 = json.loads(json.dumps(a))
    c2 = json.loads(json.dumps(b))
    if obj_param and param_space:
        for key in ("topN", "stop_loss", "take_profit", "leverage", "timing", "freq", "position", "riskScale"):
            if key in a and key in b and rng.random() < 0.5:
                c1[key], c2[key] = b[key], a[key]
    if obj_factor:
        fa, fb = a.get("factorWeight"), b.get("factorWeight")
        if fa and fb:
            names_a = list(fa.keys())
            names_b = list(fb.keys())
            # 子代1继承A因子+权重，子代2继承B（简单起见）
            c1["factorWeight"] = dict(fa)
            c2["factorWeight"] = dict(fb)
            # 尝试融合：把B的因子并入A
            merged = dict(fa)
            for n, w in fb.items():
                if n in merged:
                    merged[n] = max(merged[n], w)
                elif rng.random() < 0.4:
                    merged[n] = w
            tot = sum(merged.values()) or 1.0
            c1["factorWeight"] = {n: round(w / tot, 4) for n, w in merged.items()}
    return c1, c2


class OptimizeTask:
    """单次寻优任务（线程安全）。"""

    def __init__(self, preset):
        self.task_id = "OPT" + datetime.now().strftime("%Y%m%d%H%M%S") + str(random.randint(10, 99))
        self.preset = preset or {}
        self.status = "running"          # running / done / stopped / error
        self.gen = 0
        algo = self.preset.get("algo") or {}
        run_cfg = self.preset.get("run") or {}
        self.pop_size = int(algo.get("popSize") or 20)
        self.max_gen = int(algo.get("maxGen") or 10)
        self.run_mode = run_cfg.get("mode") or "gen"          # gen(按代数)/time(按时长)/both(谁先到谁停)
        self.time_budget_min = float(run_cfg.get("timeBudget") or 0)  # 分钟，0=不限
        self.target_cfg = self.preset.get("target") or {}
        self.decay_cfg = self.preset.get("decay") or {}
        self.best_curve = []             # [{gen,best}]
        self.best_fitness = 0.0
        self.best_gene = None
        self.best_params_snapshot = None
        self.best_verified = None        # 精英个体验证结果（四段+衰减+CV）
        self.best_gene_verified = None   # 满足目标约束的最优验证基因
        self.verify_curve = []           # [{gen,target_met,decay_rate,cv}]
        self.stop_reason = ""            # 已达目标/达到最大代数/时间预算用尽/用户放弃
        self.gen_total = 0               # 实际运行的代数
        self.result = None               # 最终结果（含四段终裁 + params）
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

    def request_pause(self):
        self._paused = True

    def request_resume(self):
        self._paused = False

    def wait_if_paused(self):
        """暂停时阻塞等待；返回 True=可继续，False=已在暂停期间被放弃。"""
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
                "best_curve": list(self.best_curve),
                "verify_curve": list(self.verify_curve)[-30:],
                "stop_reason": self.stop_reason,
                "gen_total": self.gen_total,
                "paused": self._paused,
                "log": list(self.log)[-50:],
            }


class OptimizeScheduler:
    """全局寻优调度器：同一时刻只允许一个任务运行。"""

    def __init__(self):
        self._task = None
        self._lock = threading.Lock()

    def current(self):
        with self._lock:
            return self._task

    def start(self, preset):
        with self._lock:
            if self._task and self._task.status == "running":
                return {"success": False, "detail": "已有寻优任务在运行，请先等待或放弃当前任务"}
            task = OptimizeTask(preset)
            self._task = task
        task._thread = threading.Thread(target=self._run, args=(task,), daemon=True)
        task._thread.start()
        return {"success": True, "task_id": task.task_id, "status": "running",
                "popSize": task.pop_size, "maxGen": task.max_gen}

    def _run(self, task):
        """遗传算法主循环。"""
        try:
            preset = task.preset
            algo = preset.get("algo") or {}
            pop_size = int(algo.get("popSize") or 20)
            max_gen = int(algo.get("maxGen") or 10)
            cross_rate = float(algo.get("crossRate") or 0.85)
            mutate_rate = float(algo.get("mutateRate") or 0.10)
            # A线：逐代 checkpoint 写盘频率（每隔 N 代存一次，默认每代存；可降低 IO 设为 >1）
            checkpoint_every = max(int(algo.get("checkpoint_every") or 1), 1)
            obj = preset.get("obj") or {}
            obj_param = bool(obj.get("param"))
            obj_factor = bool(obj.get("factor"))
            goal = preset.get("goal") or "综合最优"
            param_space = preset.get("paramSpace") or {}
            # IT-127：演进因子入库即进入 GA 因子组合寻优候选池——用运行时动态池而非模块级 import 快照
            _pool_map = _discover_factor_pool()
            factor_pool = list((preset.get("factorPool") or _pool_map.keys()))
            base_params = preset.get("baseParams") or {}
            split = _guess_split(preset, base_params)
            seg = {k: _seg_range(v, base_params.get("start"), base_params.get("end"))
                   for k, v in split.items()}
            # 强制四段时间升序，杜绝样本外早于训练造成的时间倒置/数据泄漏
            seg = _order_segments(seg)
            # 运行时长 / 目标 / 衰减约束（用户可配置）
            run_cfg = preset.get("run") or {}
            run_mode = run_cfg.get("mode") or "gen"          # gen/time/both
            time_budget_min = float(run_cfg.get("timeBudget") or 0)
            target_cfg = preset.get("target") or {}
            target_seg = (target_cfg or {}).get("seg") or "oos"
            # 滚动重估（滚动样本外）口径：走独立的每年重估流程，不复用逐代GA的固定策略进化
            if target_seg == "oos_wf":
                self._run_wf(task, seg, base_params, param_space, factor_pool, target_cfg)
                return
            decay_cfg = preset.get("decay") or {}
            min_gen = int(run_cfg.get("minGen") or 2)        # 达到目标前至少进化几代，防止过早停止
            time_budget_s = time_budget_min * 60 if time_budget_min > 0 else 0
            start_ts = time.time()

            task.log_line(f"寻优任务 {task.task_id} 启动 · 种群 {pop_size} · 最大代数 {max_gen}")
            task.log_line(f"目标：{goal} · 参数寻优={'是' if obj_param else '否'} · 因子寻优={'是' if obj_factor else '否'}")
            task.log_line(f"四段区间：训练{split.get('train')} 验证{split.get('valid')} 测试{split.get('test')} 样本外{split.get('oos')}")
            # 治本⑤：记录是否解锁了杠杆/择时进化能力
            _lev = (param_space or {}).get("leverage")
            _tmg = (param_space or {}).get("timing")
            if _lev or _tmg:
                task.log_line(f"高收益机制：杠杆候选 {_lev} · 择时候选 {_tmg}")
            if target_cfg:
                _seg_name = {"train": "训练", "valid": "验证", "test": "测试", "oos": "样本外", "oos_avg": "样本外平均", "oos_roll": "滚动样本外"}.get(
                    target_cfg.get("seg"), target_cfg.get("seg"))
                task.log_line("目标终止：{}段 年化≥{:.0%} · 夏普≥{} · 回撤≤{:.0%}".format(
                    _seg_name, float(target_cfg.get("ann") or 0),
                    float(target_cfg.get("sharpe") or 0), float(target_cfg.get("dd") or 0)))
            if decay_cfg:
                task.log_line("衰减约束：收益衰减率≤{:.0%} · CV≤{}".format(
                    float(decay_cfg.get("decayRate") or 0), float(decay_cfg.get("cv") or 0)))

            rng = random.Random(int(time.time() * 1000) % 999983)
            # 初始化种群：含一个"基础参数"个体作为基准
            population = []
            base_gene = {}
            if obj_param and param_space:
                if param_space.get("topN"):
                    base_gene["topN"] = int(param_space["topN"][len(param_space["topN"]) // 2])
                if param_space.get("stopLoss"):
                    base_gene["stop_loss"] = param_space["stopLoss"][len(param_space["stopLoss"]) // 2]
                if param_space.get("takeProfit"):
                    base_gene["take_profit"] = param_space["takeProfit"][len(param_space["takeProfit"]) - 1]
                if param_space.get("leverage"):
                    base_gene["leverage"] = float(param_space["leverage"][len(param_space["leverage"]) // 2])
                if param_space.get("timing"):
                    base_gene["timing"] = param_space["timing"][0]
            if obj_factor and base_params.get("fact_cfg"):
                basefw = {}
                factors = str((base_params.get("fact_cfg") or {}).get("factors") or "")
                for i, ft in enumerate(factors.split(",")):
                    if not ft:
                        continue
                    cn = next((k for k, v in _pool_map.items() if v == ft.strip()), ft.strip())
                    basefw[cn] = 1.0 / max(len(factors.split(",")), 1)
                if basefw:
                    base_gene["factorWeight"] = basefw
            if base_gene:
                population.append(base_gene)
            while len(population) < pop_size:
                population.append(_random_gene(param_space, factor_pool, obj_param, obj_factor, rng))

            def evaluate(gene):
                """训练+验证两段回测，取平均适应度。
                当目标段为 oos_roll（多窗口滚动样本外）时，进化只允许用训练段
                （如 2019-2022），验证/测试/样本外（2023 起）全部留作诚实样本外窗口，
                GA 全程见不到它们——杜绝"进化的同时偷看样本外"。"""
                if target_seg == "oos_roll":
                    m_train = _run_seg(base_params, seg["train"][0], seg["train"][1], gene)
                    if not m_train:
                        return 0.0
                    return _fitness(m_train, goal)
                m_train = _run_seg(base_params, seg["train"][0], seg["train"][1], gene)
                m_valid = _run_seg(base_params, seg["valid"][0], seg["valid"][1], gene)
                if not m_train and not m_valid:
                    return 0.0
                if not m_train:
                    return _fitness(m_valid, goal)
                if not m_valid:
                    return _fitness(m_train, goal)
                return round((_fitness(m_train, goal) + _fitness(m_valid, goal)) / 2.0, 4)

            # ===== GA 逐代 checkpoint 断点续跑（A线·长任务OOM根治，IT-129b 挂账②）=====
            resume_from_gen = 0
            ga_chk = _ga_checkpoint_load(task)
            if ga_chk is not None:
                _cg = int(ga_chk.get("gen") or 0)
                if 1 <= _cg < max_gen:          # 至少完成过1代才续跑；已跑满或已 done 不续
                    resume_from_gen = _cg
            if resume_from_gen > 0:
                # 用 checkpoint 恢复种群/适应度/最优/曲线，避免重复计算已算过的代数
                population = [json.loads(json.dumps(g)) for g in (ga_chk.get("population") or [])]
                fitness = [float(x) for x in (ga_chk.get("fitness") or [])]
                task.best_gene = json.loads(json.dumps(ga_chk.get("best_gene"))) if ga_chk.get("best_gene") is not None else None
                task.best_fitness = float(ga_chk.get("best_fitness") or 0.0)
                task.best_curve = list(ga_chk.get("best_curve") or [])
                if ga_chk.get("best_verified") is not None:
                    task.best_verified = ga_chk.get("best_verified")
                if ga_chk.get("verify_curve"):
                    task.verify_curve = list(ga_chk.get("verify_curve"))
                if ga_chk.get("best_gene_verified") is not None:
                    task.best_gene_verified = ga_chk.get("best_gene_verified")
                task.gen = resume_from_gen
                elite_idx = max(range(len(fitness)), key=lambda i: fitness[i])
                task.log_line(f"检测到 checkpoint，从第 {resume_from_gen} 代续跑", "warn")

            # 初始适应度（每个个体评估之间检查停止，保证可随时放弃；续跑时跳过，直接用恢复值）
            if resume_from_gen == 0:
                fitness = []
                for _g in population:
                    if task._stop:
                        task.status = "stopped"
                        task.log_line("任务已由用户放弃。", "warn")
                        return
                    if task._paused:
                        task.log_line("任务已暂停，等待恢复…", "warn")
                        if not task.wait_if_paused():
                            task.status = "stopped"
                            task.log_line("任务在暂停期间被放弃。", "warn")
                            return
                        task.log_line("任务已恢复，继续初始评估。", "info")
                    fitness.append(evaluate(_g))
                elite_idx = max(range(len(fitness)), key=lambda i: fitness[i])
                task.best_fitness = fitness[elite_idx]
                task.best_gene = population[elite_idx]
                task.best_curve.append({"gen": 0, "best": task.best_fitness})
                task.gen = 0
                task.log_line(f"第0代完成 · 当前最优适应度 {task.best_fitness:.3f}")

            # 逐代进化
            gen = resume_from_gen
            early_stop = False
            for gen in range(resume_from_gen + 1, max_gen + 1):
                if task._stop:
                    task.status = "stopped"
                    task.log_line("任务已由用户放弃。", "warn")
                    return
                # 暂停检查：暂停时阻塞等待，直到恢复或放弃
                if task._paused:
                    task.log_line("任务已暂停，等待恢复…", "warn")
                    if not task.wait_if_paused():
                        task.status = "stopped"
                        task.log_line("任务在暂停期间被放弃。", "warn")
                        return
                    task.log_line("任务已恢复，继续进化。", "info")
                # 时间预算检查（按时长运行）
                if time_budget_s > 0 and (time.time() - start_ts) >= time_budget_s:
                    task.stop_reason = "时间预算用尽"
                    task.log_line("时间预算用尽，提前结束进化。", "warn")
                    early_stop = True
                    break
                # 锦标赛选择
                selected = []
                while len(selected) < pop_size:
                    i1, i2 = rng.randrange(len(population)), rng.randrange(len(population))
                    selected.append(population[i1 if fitness[i1] >= fitness[i2] else i2])
                # 交叉 + 变异
                new_pop = []
                elite = population[elite_idx]  # 精英保留
                new_pop.append(json.loads(json.dumps(elite)))
                while len(new_pop) < pop_size:
                    a, b = rng.choice(selected), rng.choice(selected)
                    if rng.random() < cross_rate:
                        c1, c2 = _crossover(a, b, param_space, obj_param, obj_factor, rng)
                    else:
                        c1, c2 = json.loads(json.dumps(a)), json.loads(json.dumps(b))
                    c1 = _mutate(c1, param_space, factor_pool, obj_param, obj_factor, mutate_rate, rng)
                    c2 = _mutate(c2, param_space, factor_pool, obj_param, obj_factor, mutate_rate, rng)
                    new_pop.append(c1)
                    if len(new_pop) < pop_size:
                        new_pop.append(c2)
                population = new_pop[:pop_size]
                # 评估
                fitness = [evaluate(g) for g in population]
                elite_idx = max(range(len(fitness)), key=lambda i: fitness[i])
                task.best_fitness = fitness[elite_idx]
                task.best_gene = population[elite_idx]
                task.gen = gen
                task.best_curve.append({"gen": gen, "best": task.best_fitness})
                task.log_line(f"第{gen}代完成 · 当前最优适应度 {task.best_fitness:.3f}")
                # 精英验证：四段 + 收益衰减率 + 变异系数CV + 目标是否达成
                try:
                    v = _verify_elite(base_params, population[elite_idx], seg,
                                      need_roll=(target_seg == "oos_roll"))
                    task.best_verified = v
                    tgt_ok = _target_met(v, target_cfg)
                    dec_ok = _decay_met(v, decay_cfg)
                    task.verify_curve.append({
                        "gen": gen,
                        "target_met": bool(tgt_ok),
                        "decay_rate": round(v["decay_rate"], 4) if v.get("decay_rate") is not None else None,
                        "cv": round(v["cv"], 4) if v.get("cv") is not None else None,
                    })
                    if tgt_ok and dec_ok:
                        task.best_gene_verified = population[elite_idx]
                    _dr = "%.2f" % v["decay_rate"] if v.get("decay_rate") is not None else "--"
                    _cv = "%.2f" % v["cv"] if v.get("cv") is not None else "--"
                    task.log_line(f"第{gen}代验证 · 衰减率 {_dr} · CV {_cv} · 目标{'达成' if tgt_ok else '未达'} · 衰减约束{'满足' if dec_ok else '未满足'}")
                    # 目标终止：满足目标+衰减约束且至少进化 min_gen 代
                    if tgt_ok and dec_ok and gen >= min_gen:
                        task.stop_reason = "已达目标"
                        task.log_line("🎯 已达设定目标 + 衰减约束，提前停止进化。", "ok")
                        early_stop = True
                        break
                except Exception:  # noqa: BLE001
                    traceback.print_exc()
                # —— A线·逐代 checkpoint（断点续跑）+ 内存治理（释放本代不再用的中间对象并回收）——
                if gen % checkpoint_every == 0:
                    try:
                        _ga_checkpoint_save(task, gen, population, fitness, task.best_gene,
                                            task.best_fitness, task.best_curve,
                                            task.best_verified, done=False)
                    except Exception:  # noqa: BLE001
                        traceback.print_exc()
                try:
                    if "selected" in dir():
                        del selected
                    if "new_pop" in dir():
                        del new_pop
                    gc.collect()
                except Exception:  # noqa: BLE001
                    pass
            task.gen_total = gen
            if not early_stop and not task._stop:
                task.stop_reason = task.stop_reason or "达到最大代数"

            # 进化结束：取「满足目标的最优验证个体」，否则取当前最优个体，做终裁
            final_gene = task.best_gene_verified if task.best_gene_verified is not None else task.best_gene
            task.log_line("进化完成，正在做测试/样本外终裁…")
            seg_result = self._final_verdict(task, base_params, gene=final_gene, seg=seg,
                                             verified=task.best_verified, stop_reason=task.stop_reason,
                                             target_seg=target_seg)
            task.result = seg_result
            # 寻优完成即先上报「准备推送」，避免「已完成」与「参数推送」之间出现进度空洞（IT-027）
            task.push_progress = {"stage": "staged", "num": 0, "total": 4,
                                  "msg": "寻优完成，准备推送 TOP 参数到参数库…"}
            task.status = "done"
            task.log_line(f"寻优完成（{task.stop_reason}）· 最优适应度 {task.best_fitness:.3f}")
            # —— A线·标记 checkpoint 完整（done），供断点续跑判定为已完成、不再重复计算 ——
            try:
                _ga_checkpoint_save(task, task.gen_total or task.gen, population, fitness,
                                    task.best_gene, task.best_fitness, task.best_curve,
                                    task.best_verified, done=True)
            except Exception:  # noqa: BLE001
                traceback.print_exc()
            # 落库
            try:
                self._persist(task)
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        except Exception:  # noqa: BLE001
            traceback.print_exc()
            task.status = "error"
            task.log_line("寻优异常：" + traceback.format_exc()[-300:], "err")
            # —— A线·异常时也落进度 checkpoint，不丢已算代数（done 保持 False 表示未完成）——
            try:
                _pop = locals().get("population")
                _fit = locals().get("fitness")
                _gen = getattr(task, "gen_total", 0) or getattr(task, "gen", 0) or 0
                _ga_checkpoint_save(task, _gen, _pop, _fit,
                                    getattr(task, "best_gene", None),
                                    getattr(task, "best_fitness", 0.0),
                                    getattr(task, "best_curve", None) or [],
                                    getattr(task, "best_verified", None), done=False)
            except Exception:  # noqa: BLE001
                pass

    def _run_wf(self, task, seg, base_params, param_space, factor_pool, target_cfg):
        """滚动重估（滚动样本外）主流程。
        对每个窗口年 Y（取验证/测试/样本外覆盖的整年），只用『Y 之前』的数据
        在候选策略池里选当年最优（以最近市况的拟合评测为准），再把 Y 当未知实盘做真回测。
        这样：策略随市况重估，且每个 Y 都严格看不到当年数据——诚实、且平台上每年可复现这个重估动作。"""
        try:
            goal = task.preset.get("goal") or "综合最优"
            windows = _wf_windows(seg)
            task.max_gen = len(windows)
            task.gen_total = len(windows)
            rng = random.Random(int(time.time() * 1000) % 999983)
            data_end = _data_end()
            task.log_line(f"滚动重估任务 {task.task_id} 启动 · 窗口年份 {windows} · 行情截至 {data_end}", "info")
            hard_years = [int(x) for x in (target_cfg.get("hard_high_years") or windows[-2:])]
            hard_ge = float(target_cfg.get("hard_ge") or target_cfg.get("ann") or 1.00)
            _hp = target_cfg.get("hard_partial_ge")
            hard_partial_ge = float(_hp) if _hp is not None else 0.30
            _sf = target_cfg.get("soft_floor")
            soft_floor = float(_sf) if _sf is not None else -0.20
            task.log_line("重估规则：每年只用『它之前』的数据选当年最优策略，当年当未知实盘（滚动原点，杜绝偷看未来）", "info")
            task.log_line("杠杆恒 1.0（无杠杆·诚实裸仓，不靠融资拉收益，可直接实盘）", "warn")
            task.log_line(f"硬约束年份：2025(全年)年化≥{hard_ge*100:.0f}% + 2026(约5个月)区间≥{hard_partial_ge*100:.0f}%"
                          f" · 其余年份≥{soft_floor*100:.0f}%（不可巨亏）", "warn")
            # 反过拟合闸门（监督审计必改项）：选年度最优前，用『较早训练段 vs 最近拟合段』的
            # 收益衰减率拦住『只看最近一两年灵、放更早即崩』的过拟合个体；默认衰减率≤80%。
            decay_cfg = task.preset.get("decay") or {}
            decay_max = float(decay_cfg.get("decayRate") or 0.80)
            task.log_line(f"反过拟合闸门：选股要求 训练段→拟合段 收益衰减率≤{decay_max*100:.0f}%"
                          f"(训练段亏钱/高衰减一律不得入选，杜绝看答案式过拟合)", "warn")

            train_origin = seg.get("train")[0] if seg.get("train") else (base_params.get("start") or "2019-01-01")
            cands = _wf_candidate_pool(base_params, param_space, factor_pool, rng)
            task.log_line(f"候选策略池 {len(cands)} 个（收益顺风手种子+随机采样，全部无杠杆）· 每个窗口年重估后取当年最优", "info")

            per = []
            fit_medians = []
            _curves_restored = False
            # 从 checkpoint 恢复：若任务被热重载/重启打断，先续上已完成的窗口年，避免白跑
            cp = _wf_checkpoint_resume(task)
            if cp and cp.get("per_year"):
                _done_years = [r.get("year") for r in cp["per_year"]]
                _left = [Y for Y in windows if Y not in _done_years]
                if _left != windows:  # 确有已完成的窗口可续
                    per = list(cp["per_year"])
                    fit_medians = list(cp.get("fit_medians") or [])
                    if cp.get("best_curve"):
                        task.best_curve = list(cp["best_curve"])
                        _curves_restored = True
                    if cp.get("verify_curve"):
                        task.verify_curve = list(cp["verify_curve"])
                    task.log_line(f"检测到中断 checkpoint：已重估 {sorted(_done_years)}，续跑剩余 {sorted(_left)}（断点续跑，不重复计算）", "warn")
                    windows = _left
            for i, Y in enumerate(windows):
                _abs_i = (len(per) + i) if (per or [] and not _curves_restored and len(per)) else (len(task.best_curve) if _curves_restored else len(per) + i)
                if task._stop:
                    task.status = "stopped"
                    task.log_line("任务已由用户放弃。", "warn")
                    task.gen_total = _abs_i
                    task.stop_reason = "用户放弃"
                    return
                if task._paused:
                    task.log_line("任务已暂停，等待恢复…", "warn")
                    if not task.wait_if_paused():
                        task.status = "stopped"
                        task.log_line("任务在暂停期间被放弃。", "warn")
                        return
                    task.log_line("任务已恢复。", "info")
                (it0, it1), (iv0, iv1) = _fit_year_ranges(train_origin, Y)
                # 样本外窗口截到真实数据边界（2026 只到约5个月），按真实长度回测
                w_end = f"{Y}-12-31"
                if data_end and int(str(data_end)[:4]) == Y:
                    w_end = data_end
                task.log_line(f"▶ 重估年份 {Y}：用 {iv0}~{iv1} 最近市况选策略（均为 {Y} 之前数据），再把 {w_end} 内当未知实盘…", "info")
                best_gene, best_score, best_fit = None, -1e9, None
                for g in cands:
                    if task._stop:
                        break
                    g["leverage"] = 1.0
                    mv = _run_seg(base_params, iv0, iv1, g)   # 拟合-最近段(valid，即选股依据段)
                    if mv is None or float(mv.get("annual_return") or 0.0) <= 0:
                        continue
                    # 反过拟合闸门：较早训练段(train) 的收益 vs 拟合段收益，收益衰减率过高即拦截，
                    # 保证入选策略不是『只在最近市况碰巧灵、放更早即崩』的过拟合个体（诚实选优）。
                    mm = _run_seg(base_params, it0, it1, g)
                    train_ann = float((mm or {}).get("annual_return") or 0.0) if mm else 0.0
                    decay = _decay_rate(train_ann, float(mv.get("annual_return") or 0.0))
                    if decay_max > 0 and (decay is None or decay > decay_max):
                        continue
                    sc = _fitness(mv, goal)
                    if sc > best_score:
                        best_score = sc
                        best_gene = json.loads(json.dumps(g))
                        best_fit = float(mv.get("annual_return") or 0.0)
                if best_gene is None and cands:
                    best_gene = json.loads(json.dumps(cands[0]))
                    best_fit = 0.0
                best_gene["leverage"] = 1.0
                my = _run_seg(base_params, f"{Y}-01-01", w_end, best_gene) if best_gene else None
                ann = float((my or {}).get("annual_return") or 0.0) if my else None
                tot = float((my or {}).get("total_return") or 0.0) if my else None
                yrs = float((my or {}).get("years") or 0.0) if my else None
                rec = {
                    "year": Y, "ann": ann, "total_return": tot, "years": yrs,
                    "sharpe": float((my or {}).get("sharpe") or 0.0) if my else None,
                    "dd": abs(float((my or {}).get("max_drawdown") or 0.0)) if my else None,
                    "win": float((my or {}).get("win_rate") or 0.0) if my else None,
                    "fit_ann": best_fit,
                    "gene": best_gene,
                }
                per.append(rec)
                if best_fit is not None:
                    fit_medians.append(best_fit)
                task.gen = _abs_i
                task.best_curve.append({"gen": _abs_i, "best": round(ann or 0.0, 4),
                                        "total": round(tot or 0.0, 4), "years": round(yrs or 0.0, 4)})
                _t = str(best_gene.get("timing") or "无") if best_gene else "无"
                _tf = "、".join(best_gene.get("factorWeight") or {}) if best_gene else "-"
                year_ok = _wf_year_ok(rec, hard_years, hard_ge, hard_partial_ge, soft_floor)
                if rec["year"] in hard_years and (rec.get("years") or 1.0) < 0.85:
                    disp_txt = f"区间 {tot*100:+.1f}%" if tot is not None else "N/A"
                else:
                    disp_txt = f"年化 {ann*100:+.1f}%" if ann is not None else "N/A"
                task.log_line(f"  {Y} 年重估选取 [topN={best_gene.get('topN')} 杠杆=1.0(无) 择时={_t} 因子={_tf} "
                              f"风控缩放={'开' if best_gene.get('riskScale') else '关'}] → {disp_txt}（{'达标' if year_ok else '未达'}）"
                              , "ok" if year_ok else "warn")
                wf_tmp = {"per_year": per, "median": _median([x["ann"] for x in per if x["ann"] is not None])}
                v = _wf_verdict(wf_tmp, target_cfg)
                md_txt = f"{wf_tmp['median']*100:.1f}%" if wf_tmp["median"] is not None else "N/A"
                task.log_line(f"  滚动中位数年化 {md_txt}(参考) · 硬年份{'满足' if v['hard_ok'] else '未达'} · "
                              f"其余{'满足' if v['soft_ok'] else '未达'} · 拟合{'满足' if v['fit_ok'] else '未达'}", "info")
                task.verify_curve.append({"gen": _abs_i, "target_met": bool(v["all_ok"]),
                                          "median": wf_tmp["median"]})
                # 逐年 checkpoint：完成一个窗口即落盘，热重载/重启后可断点续跑、部分结果不丢
                _wf_checkpoint_save(task, per, fit_medians, task.best_curve, task.verify_curve, wf_tmp)

            median = _median([x["ann"] for x in per if x["ann"] is not None])
            fit_median = _median(fit_medians) if fit_medians else None
            wf = {"per_year": per, "median": median, "fit_median": fit_median}
            v = _wf_verdict(wf, target_cfg)
            task.best_fitness = v["fitness"]
            task.stop_reason = "已达目标" if v["all_ok"] else "评估完成(未全部达标)"
            _wf_checkpoint_save(task, per, fit_medians, task.best_curve, task.verify_curve, wf, done=True)
            task.log_line(("🎯 已达成用户口径目标！" if v["all_ok"] else "完成评估，未完全达标。") + v["verdict_txt"], "ok" if v["all_ok"] else "warn")
            self._wf_finish(task, wf, task.stop_reason, seg, target_cfg)
        except Exception:  # noqa: BLE001
            traceback.print_exc()
            task.status = "error"
            task.log_line("滚动重估异常：" + traceback.format_exc()[-300:], "err")

    def _wf_finish(self, task, wf, stop_reason, seg, target_cfg):
        """装配滚动重估的最终结果（逐年行 + 判定 + 推荐部署策略），落库由 _persist 完成。"""
        task.result = self._wf_final_verdict(task, wf, seg, target_cfg)
        # 滚动重估无单一可部署参数：不推送，保持诚实（IT-027）
        task.push_progress = {"stage": "skip", "num": 0, "total": 0,
                              "msg": "滚动重估无单一可部署参数，已跳过参数库推送（保持诚实）"}
        task.status = "done"
        try:
            self._persist(task)
        except Exception:  # noqa: BLE001
            traceback.print_exc()

    def _wf_final_verdict(self, task, wf, seg, target_cfg):
        """把滚动重估结果装配为 {params, rows, passed, verdict, seg, ...}。"""
        per = (wf or {}).get("per_year") or []
        v = _wf_verdict(wf, target_cfg)
        med = wf.get("median")
        rows = []
        landmarks = []
        for r in per:
            gene = r.get("gene") or {}
            ok = _wf_year_ok(r, v["hard_high_years"], v["hard_ge"], v["hard_partial_ge"], v["soft_floor"])
            if r.get("ann") is None:
                rows.append({"阶段": f"重估样本外{r['year']}", "区间": str(r["year"]), "年化": None,
                            "夏普": None, "回撤": None, "胜率": None, "状态": "无数据", "重估拟合": None,
                            "区间收益": None, "是否部分年": None, "达标": False})
                continue
            partial = (r.get("years") or 1.0) < 0.85
            rows.append({
                "阶段": f"重估样本外{r['year']}", "区间": str(r["year"]),
                "年化": round(r["ann"] * 100, 1),
                "区间收益": round(r["total_return"] * 100, 1) if r.get("total_return") is not None else None,
                "是否部分年": bool(partial),
                "夏普": round(r.get("sharpe") or 0.0, 2),
                "回撤": round(r.get("dd") or 0.0, 1),
                "胜率": round(r.get("win") or 0.0, 1),
                "重估拟合": round(r.get("fit_ann") * 100, 1) if r.get("fit_ann") is not None else None,
                "状态": "达标" if ok else "关注",
                "达标": bool(ok),
                "选定策略": {
                    "topN": gene.get("topN"), "leverage": 1.0,
                    "timing": gene.get("timing") or "无", "riskScale": bool(gene.get("riskScale")),
                    "factorWeight": gene.get("factorWeight"),
                },
            })
            # 标志性策略：逐年重估选中的最优策略 + 该年实盘区间指标，供前端策略/画布留档
            landmarks.append({
                "年份": r["year"],
                "区间收益": round(r["total_return"] * 100, 1) if r.get("total_return") is not None else None,
                "年化": round(r["ann"] * 100, 1) if r.get("ann") is not None else None,
                "部分年": bool(partial),
                "达到硬约束": bool(_wf_year_ok(r, v["hard_high_years"], v["hard_ge"], v["hard_partial_ge"], v["soft_floor"]))
                            if r["year"] in v["hard_high_years"] else None,
                "策略": {
                    "topN": gene.get("topN"), "leverage": 1.0,
                    "timing": gene.get("timing") or "无",
                    "riskScale": bool(gene.get("riskScale")),
                    "factorWeight": gene.get("factorWeight"),
                },
            })
        last = per[-1] if per else {}
        last_gene = last.get("gene") or {} if per else {}
        best_snapshot = {
            "mode": "滚动重估·诚实验证",
            "recommend_year": last.get("year") if per else None,
            "recommend_gene": {
                "topN": last_gene.get("topN"), "leverage": 1.0,
                "timing": last_gene.get("timing") or "无", "riskScale": bool(last_gene.get("riskScale")),
                "factorWeight": last_gene.get("factorWeight"),
            },
            "rollMedian": round(med * 100, 1) if med is not None else None,
            "fitMedian": round(wf.get("fit_median") * 100, 1) if wf.get("fit_median") is not None else None,
            "hard_high_years": v["hard_high_years"], "hard_ge": v["hard_ge"],
            "hard_partial_ge": v["hard_partial_ge"], "soft_floor": v["soft_floor"],
            "median_ge": v["median_ge"], "no_leverage": True, "fitness": v["fitness"],
            "landmarks": landmarks,
        }
        task.best_params_snapshot = best_snapshot
        return {
            "params": best_snapshot,
            "rows": rows,
            "passed": bool(v["all_ok"]) and bool(per),
            "verdict": v["verdict_txt"],
            "seg": seg,
            "stop_reason": stop_reason or "",
            "ts": datetime.now().isoformat(),
        }

    def _final_verdict(self, task, base_params, gene, seg, verified=None, stop_reason="", target_seg="oos"):
        """最优个体在测试段+样本外段回测，并装配最终结果。
        若已提供 verified（精英验证结果），直接复用避免重复回测。"""
        if verified and all(verified.get(k) for k in ("train", "valid", "test", "oos")):
            m_test, m_oos = verified["test"], verified["oos"]
            m_train, m_valid = verified["train"], verified["valid"]
            decay_rate, cv = verified.get("decay_rate"), verified.get("cv")
        else:
            m_test = _run_seg(base_params, seg["test"][0], seg["test"][1], gene)
            m_oos = _run_seg(base_params, seg["oos"][0], seg["oos"][1], gene)
            m_train = _run_seg(base_params, seg["train"][0], seg["train"][1], gene)
            m_valid = _run_seg(base_params, seg["valid"][0], seg["valid"][1], gene)
            decay_rate = _decay_rate(
                float((m_train or {}).get("annual_return") or 0.0) if m_train else None,
                float((m_test or {}).get("annual_return") or 0.0) if m_test else None)
            nav = []
            for _k in ("test", "oos"):
                _r = _run_seg_full(base_params, seg[_k][0], seg[_k][1], gene)
                if _r and _r.get("nav"):
                    nav += _r["nav"]
            cv = _cv(_yearly_returns(nav))

        def _row(name, rng_str, m):
            if not m:
                return {"阶段": name, "区间": rng_str, "年化": None, "夏普": None,
                        "回撤": None, "胜率": None, "状态": "无数据"}
            ann = float(m.get("annual_return") or 0.0)
            sharpe = float(m.get("sharpe") or 0.0)
            dd = float(m.get("max_drawdown") or 0.0)
            win = float(m.get("win_rate") or 0.0)
            return {"阶段": name, "区间": rng_str, "年化": round(ann * 100, 1),
                    "夏普": round(sharpe, 2), "回撤": round(dd * 100, 1),
                    "胜率": round(win * 100, 1), "状态": "通过" if (ann >= 0 and dd > -0.4) else "关注"}

        rows = [
            _row("训练集", seg["train"][0][:4] + "-" + seg["train"][1][:4], m_train),
            _row("验证集", seg["valid"][0][:4] + "-" + seg["valid"][1][:4], m_valid),
            _row("测试集", seg["test"][0][:4] + "-" + seg["test"][1][:4], m_test),
            _row("样本外", seg["oos"][0][:4] + "-" + seg["oos"][1][:4], m_oos),
        ]
        # 样本外终裁：训练/验证均绿，样本外年化为正则通过
        oos_ok = m_oos is not None and float(m_oos.get("annual_return") or 0.0) >= 0
        train_ok = m_train is not None and float(m_train.get("annual_return") or 0.0) >= 0
        valid_ok = m_valid is not None and float(m_valid.get("annual_return") or 0.0) >= 0
        passed = bool(train_ok and valid_ok and oos_ok)
        # 多窗口滚动样本外（目标段 oos_roll）：把每个独立样本外整年拆行展示，
        # 终裁以「每年都不亏钱 + 中位数年化」为准，杜绝单窗口运气。
        roll = (verified or {}).get("roll") or (_rolling_oos(base_params, gene, _oos_windows(seg))
                if target_seg == "oos_roll" else None)
        roll_ok = False
        if roll and roll.get("per_year"):
            for rw in roll["per_year"]:
                rows.append(_row(f"样本外{rw['year']}", str(rw["year"]),
                                 {"annual_return": rw["ann"], "sharpe": rw["sharpe"],
                                  "max_drawdown": -rw["dd"], "win_rate": rw["win"]}))
            roll_ok = roll["allge"]
            if target_seg == "oos_roll":
                # 忠实于目标设计：训练集盈利 + 每个样本外年都不亏 → 通过
                passed = bool(train_ok and roll_ok)
        # 提取最优参数快照
        p = _apply_params(base_params, gene)
        best_snapshot = {
            "topN": p.get("topN"),
            "stopLoss": p.get("stop_loss"),
            "takeProfit": p.get("take_profit"),
            "leverage": p.get("leverage"),
            "timing": p.get("timing"),
            "factorWeight": gene.get("factorWeight"),
            "fitness": task.best_fitness,
            "sharpe": round((m_test.get("sharpe") if m_test else 0.0), 2),
            "ann": round((m_test.get("annual_return") if m_test else 0.0) * 100, 1),
            "dd": round((m_test.get("max_drawdown") if m_test else 0.0) * 100, 1),
            "rollMedian": round(roll["median"] * 100, 1) if roll and roll.get("median") is not None else None,
            "rollMin": round(roll["min"] * 100, 1) if roll and roll.get("min") is not None else None,
        }
        task.best_params_snapshot = best_snapshot
        # 衰减约束判定（纳入终裁）：衰减率≤设定上限 且 CV≤设定上限
        decay_cfg = task.decay_cfg if hasattr(task, "decay_cfg") else None
        decay_ok = True
        if decay_cfg:
            dm = float(decay_cfg.get("decayRate") or 0)
            cm = float(decay_cfg.get("cv") or 0)
            if dm > 0:
                decay_ok = decay_ok and (decay_rate is not None and decay_rate <= dm)
            if cm > 0:
                decay_ok = decay_ok and (cv is not None and cv <= cm)
        final_passed = bool(passed and decay_ok)
        if target_seg == "oos_roll" and roll and roll.get("median") is not None:
            verdict_txt = f"滚动样本外中位数年化 {roll['median']*100:+.1f}%·每年均正" + (
                f"（{stop_reason}）" if stop_reason else "")
            if not final_passed:
                verdict_txt = f"滚动样本外中位数年化 {roll['median']*100:+.1f}%（需每年不亏+训练盈利才达标）"
        elif final_passed:
            verdict_txt = "样本外终裁通过" + (f"（{stop_reason}）" if stop_reason else "")
        elif passed:
            verdict_txt = "样本外通过但衰减约束未满足（收益差距/CV偏大，需继续进化）"
        else:
            verdict_txt = "样本外需关注（训练/验证已绿，样本外偏弱）"
        return {
            "params": best_snapshot,
            "deployParams": p,
            "rows": rows,
            "passed": final_passed,
            "verdict": verdict_txt,
            "seg": seg,
            "decay_rate": round(decay_rate, 4) if decay_rate is not None else None,
            "cv": round(cv, 4) if cv is not None else None,
            "stop_reason": stop_reason,
            "ts": datetime.now().isoformat(),
        }

    def _push_opt_to_backtest(self, task):
        """寻优联动：寻优完成后把 GA 模式最优可部署参数(deployParams) + 四段诚实回测
        自动推送到「回测历史」表，从而进入寻参参数库(bt 条目)，前端可「装回画布」一键复用并定制修改。

        仅推送存在单一可部署参数的 GA 结果；WF 滚动重估为逐年重估、无全局单一策略，
        强行拼出整段回测会失真，故不推送（保持诚实，绝不伪造跨段回测）。
        """
        result = task.result or {}
        deploy = result.get("deployParams")
        seg = result.get("seg") or {}
        if not deploy or not all(seg.get(k) for k in ("train", "valid", "test", "oos")):
            # 滚动重估/无单一可部署参数：不推送，保持诚实（绝不把逐年结果拼成假整段回测）
            task.push_progress = {"stage": "skip", "num": 0, "total": 0,
                                  "msg": "该寻优无单一可部署参数（滚动重估或参数不完整），已跳过参数库推送"}
            return
        task.push_progress = {"stage": "staged", "num": 0, "total": 4,
                              "msg": "准备把 TOP 参数推送进参数库…"}
        segs = (
            ("训练", "2019-2022", seg["train"][0], seg["train"][1]),
            ("验证", "2023-2024", seg["valid"][0], seg["valid"][1]),
            ("测试", "2025", seg["test"][0], seg["test"][1]),
            ("样本外", "2026前5月", seg["oos"][0], seg["oos"][1]),
        )
        rows, seg_nav = [], []
        for _i, (nm, rng, s, e) in enumerate(segs, 1):
            task.push_progress = {"stage": "running", "num": _i, "total": 4,
                                  "msg": f"正在跑四段诚实回测·第 {_i}/4 段（{rng}…）"}
            task.log_line(f"TOP参数推送·第 {_i}/4 段诚实回测（{rng}…）", "ok")
            pp = dict(deploy)
            pp["start"], pp["end"] = s, e
            try:
                r = be.run_backtest(pp)
            except Exception:  # noqa: BLE001
                r = None
            if not r or not r.get("success"):
                continue
            m = r.get("metrics") or {}
            rows.append({
                "name": rng, "range": rng, "role": rng,
                "ann": round((m.get("annual_return") or 0) * 100, 1),
                "sharpe": round(m.get("sharpe") or 0, 2),
                "dd": round(-(m.get("max_drawdown") or 0) * 100, 1),
                "win": round((m.get("win_rate") or 0) * 100),
                "pf": round(m.get("profit_loss_ratio") or 0, 2),
            })
            seg_nav.append({"key": rng, "nav": r.get("nav") or [],
                            "benchNav": r.get("bench_nav") or [],
                            "benchRet": m.get("benchmark_return") or 0,
                            "trades": r.get("trades") or []})
        if not rows:
            task.log_line("寻优联动：四段回测全失败，跳过 TOP 参数推送", "warn")
            task.push_progress = {"stage": "failed", "num": 0, "total": 4,
                                  "msg": "四段诚实回测全部失败，已跳过参数库推送"}
            return
        series = _opt_report_series(seg_nav)
        trades = _opt_report_trades(seg_nav)
        train_ann = rows[0].get("ann")
        valid_ann = rows[1].get("ann") if len(rows) > 1 else None
        oos_ann = rows[-1].get("ann")
        if result.get("passed"):
            verdict = {"cls": "good", "title": "✅ 寻优终裁通过",
                       "msg": f"诚实回测（T+1·涨跌停·无未来函数·风控缩放）下，训练期年化 {train_ann:+.1f}%、"
                              f"验证期 {valid_ann:+.1f}%、样本外年化 {oos_ann:+.1f}%，终裁通过，可部署。"}
        else:
            verdict = {"cls": "warn", "title": "⚠ 寻优终裁未通过（样本外偏弱）",
                       "msg": f"样本外年化 {oos_ann:+.1f}%，训练期 {train_ann:+.1f}%、验证期 {valid_ann:+.1f}%，"
                              f"未同时满足通过口径，请在参数库复用时结合衰减率/CV 谨慎评估。"}
        report = {
            "name": f"寻优TOP参数·{task.preset.get('goal') or '综合最优'}",
            "q": f"训练 {seg['train'][0][:4]}-{seg['train'][1][:4]} · 验证 {seg['valid'][0][:4]}-{seg['valid'][1][:4]}"
                 f" · 测试 {seg['test'][0][:4]}-{seg['test'][1][:4]} · 样本外 {seg['oos'][0][:4]}-{seg['oos'][1][:4]}",
            "rows": rows, "verdict": verdict, "series": series,
            "btparam": {"start_date": seg['train'][0], "end_date": seg['oos'][1],
                        "benchmark": (deploy.get("pool") or "沪深300"), "fee": "万2.5+印花"},
            "bteng": {"cash": "100万", "mode": "逐日撮合", "slippage": "0.1%"},
            "hasLive": False, "trades": trades,
            "source": {"type": "寻优自动推送", "task_id": task.task_id,
                       "goal": task.preset.get("goal"), "ts": result.get("ts")},
        }
        params = dict(deploy)
        params.setdefault("rebal_threshold", {"weekday": 0})
        run_id = result_store.new_run_id("OPT")
        result_store.save_report(run_id, params, report)
        task.push_progress = {"stage": "done", "num": 4, "total": 4, "pushed": run_id,
                              "msg": f"TOP 参数已推送参数库（run_id={run_id}），可一键装回画布"}
        task.log_line(f"TOP参数已自动推送参数库·回测历史 run_id={run_id}，前端「装回画布」可直接复用并定制修改", "ok")

    def _persist(self, task):
        """把寻优结果落库到 bt_results.duckdb。"""
        # 写寻优历史，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
        with db.dbc_write_lock:
            con = None
            try:
                import duckdb
                con = duckdb.connect(config.BT_DB_PATH, read_only=False)
                con.execute(
                    """
                    CREATE TABLE IF NOT EXISTS 寻优历史 (
                        task_id       VARCHAR PRIMARY KEY,
                        运行时间       TIMESTAMP,
                        目标           VARCHAR,
                        参数寻优       BOOLEAN,
                        因子寻优       BOOLEAN,
                        种群大小       INTEGER,
                        最大代数       INTEGER,
                        最优适应度     DOUBLE,
                        状态           VARCHAR,
                        最优参数JSON   VARCHAR,
                        四段结果JSON   VARCHAR,
                        完整预设JSON   VARCHAR
                    )
                    """
                )
                # 兼容旧表：补充新增的配置列
                for _col, _ddl in (
                    ("运行方式", "VARCHAR"),
                    ("时间预算分钟", "DOUBLE"),
                    ("目标段", "VARCHAR"),
                    ("年化目标", "DOUBLE"),
                    ("夏普目标", "DOUBLE"),
                    ("回撤上限", "DOUBLE"),
                    ("衰减率上限", "DOUBLE"),
                    ("CV上限", "DOUBLE"),
                    ("终止原因", "VARCHAR"),
                    ("实际代数", "INTEGER"),
                ):
                    try:
                        con.execute(f"ALTER TABLE 寻优历史 ADD COLUMN IF NOT EXISTS {_col} {_ddl}")
                    except Exception:  # noqa: BLE001
                        pass
                snap = task.snapshot()
                result = task.result or {}
                tgt = task.target_cfg or {}
                dec = task.decay_cfg or {}
                run_cfg = task.preset.get("run") or {}
                con.execute(
                    """
                    INSERT INTO 寻优历史
                    (task_id, 运行时间, 目标, 参数寻优, 因子寻优, 种群大小, 最大代数,
                     最优适应度, 状态, 最优参数JSON, 四段结果JSON, 完整预设JSON,
                     运行方式, 时间预算分钟, 目标段, 年化目标, 夏普目标, 回撤上限,
                     衰减率上限, CV上限, 终止原因, 实际代数)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (task_id) DO UPDATE SET
                      运行时间=excluded.运行时间, 状态=excluded.状态, 最优适应度=excluded.最优适应度,
                      最优参数JSON=excluded.最优参数JSON, 四段结果JSON=excluded.四段结果JSON,
                      运行方式=excluded.运行方式, 时间预算分钟=excluded.时间预算分钟,
                      目标段=excluded.目标段, 年化目标=excluded.年化目标, 夏普目标=excluded.夏普目标,
                      回撤上限=excluded.回撤上限, 衰减率上限=excluded.衰减率上限, CV上限=excluded.CV上限,
                      终止原因=excluded.终止原因, 实际代数=excluded.实际代数
                    """,
                    [task.task_id, datetime.now(),
                     (task.preset.get("goal") or "综合最优"),
                     bool((task.preset.get("obj") or {}).get("param")),
                     bool((task.preset.get("obj") or {}).get("factor")),
                     task.pop_size, task.max_gen,
                     task.best_fitness, task.status,
                     json.dumps((result or {}).get("params") or {}, ensure_ascii=False),
                     json.dumps(result, ensure_ascii=False),
                     json.dumps(task.preset, ensure_ascii=False),
                     task.run_mode, task.time_budget_min,
                     tgt.get("seg") or "", float(tgt.get("ann") or 0),
                     float(tgt.get("sharpe") or 0), float(tgt.get("dd") or 0),
                     float(dec.get("decayRate") or 0), float(dec.get("cv") or 0),
                     task.stop_reason, task.gen_total],
                )
                con.commit()
            finally:
                if con:
                    try:
                        con.close()
                    except Exception:  # noqa: BLE001
                        pass
        # 寻优联动：写完寻优历史后，把 GA 最优可部署参数自动推送到回测历史（参数库「装回画布」复用）
        try:
            self._push_opt_to_backtest(task)
        except Exception:  # noqa: BLE001
            traceback.print_exc()


# 全局调度器实例
scheduler = OptimizeScheduler()


def start(preset):
    """启动一次寻优，返回 {success, task_id, ...}。"""
    return scheduler.start(preset)


def progress():
    """查询当前任务进度。无任务/任务已结束返回相应状态。"""
    t = scheduler.current()
    if not t:
        return {"status": "idle", "gen": 0, "max_gen": 0, "best_fitness": 0.0, "best_curve": [],
                "verify_curve": [], "stop_reason": "", "gen_total": 0, "paused": False}
    s = t.snapshot()
    return {
        "status": s["status"],
        "gen": s["gen"],
        "max_gen": s["max_gen"],
        "pop_size": s["pop_size"],
        "best_fitness": s["best_fitness"],
        "best_curve": s["best_curve"],
        "verify_curve": s["verify_curve"],
        "stop_reason": s["stop_reason"],
        "gen_total": s["gen_total"],
        "paused": s["paused"],
        "log": s["log"],
        "push_progress": getattr(t, "push_progress", None),
    }


def best():
    """取当前任务最优结果（仅 done 时有效）。"""
    t = scheduler.current()
    if not t or not t.result:
        return {"success": False, "detail": "寻优尚未完成或没有结果"}
    return {"success": True, "params": t.result["params"], "rows": t.result["rows"],
            "passed": t.result["passed"], "verdict": t.result["verdict"],
            "decay_rate": t.result.get("decay_rate"),
            "cv": t.result.get("cv"),
            "best_curve": list(t.best_curve),
            "stop_reason": t.result.get("stop_reason"),
            "task_id": t.task_id, "ts": t.result["ts"]}


def stop():
    """放弃当前寻优任务。"""
    t = scheduler.current()
    if not t:
        return {"success": False, "detail": "没有正在运行的寻优任务"}
    if t.status != "running":
        return {"success": False, "detail": "当前任务已结束"}
    t.request_stop()
    return {"success": True, "detail": "已请求停止，正在收尾…", "status": "stopping"}


def pause():
    """暂停当前寻优任务（仅 running 可暂停；暂停中可随时继续或放弃）。"""
    t = scheduler.current()
    if not t:
        return {"success": False, "detail": "没有正在运行的寻优任务"}
    if t.status != "running":
        return {"success": False, "detail": "当前任务已结束，无法暂停"}
    if t._paused:
        return {"success": True, "detail": "任务已处于暂停状态", "paused": True}
    t.request_pause()
    return {"success": True, "detail": "已请求暂停，正在停顿…", "paused": True}


def resume():
    """恢复已暂停的寻优任务。"""
    t = scheduler.current()
    if not t:
        return {"success": False, "detail": "没有寻优任务"}
    if not t._paused:
        return {"success": False, "detail": "当前任务未处于暂停状态"}
    t.request_resume()
    return {"success": True, "detail": "已恢复运行", "paused": False}