"""分钟策略引擎 · 模型A（隔夜 T+1 · 日内低吸 → 次日冲高止盈/止损）

对单只 A股，在 5分钟K 上执行「日内低吸买入 → 次日冲高止盈/止损」的隔夜轮动，
用股民视角验证"日内是否真有更好的买卖时点"。

【A股 铁律 · 绝对遵守】
- T+1 锁仓：当日买入的仓位，最早只能次日卖出——当日绝不可卖出当日新建仓。
- 涨跌停判定用日K「涨跌幅」：涨停日不追买、跌停日不割卖（无法成交，顺延）。
  （统一视图分钟K行的「涨跌幅」多为 NULL，故涨跌停一律由日K截面判定，与主引擎同口径。）
- 成本：买入佣金、卖出佣金+印花税、双边滑点。

【范围与诚实性说明】
- 单票·单仓轮动演示：同一时刻最多持有一笔仓位。
- 仅只读：不落写、不新增/不改任何库表；只读行情主库，不触碰 L2 重建写锁。
- 成交价采用触发分钟K的收盘价近似（简化，诚实标注）；未模拟连续跌停封死、停牌等极端。
"""
from datetime import datetime

import numpy as np
import pandas as pd

from .. import config
from ..services.data_service import _source_disabled, get_5min

# 固定成本（保守值，与主引擎口径一致）
_FEE_RATE = 0.0003        # 佣金 万3（双边）
_STAMP_RATE = 0.0005      # 印花税 千0.5（仅卖出）
_SLIP_RATE = 0.001        # 滑点 千1
_LOT = 100


def _daily_meta(code, start, end):
    """读单只股票日K的 (交易日期, 开盘价, 收盘价, 涨跌幅)，用于涨跌停判定 + 估值 + 买持基准。"""
    if _source_disabled(config.TBL_DAILY):
        return pd.DataFrame()
    _cat, _, _tbl = config.TBL_DAILY.partition(".")
    src = f'"{_cat}"."{_tbl}"'
    sql = f"SELECT 交易日期, 开盘价, 收盘价, 涨跌幅 FROM {src} WHERE 股票代码 = ?"
    params = [str(code)]
    if start:
        sql += " AND 交易日期 >= ?"
        params.append(str(start))
    if end:
        sql += " AND 交易日期 <= ?"
        params.append(str(end))
    sql += " ORDER BY 交易日期"
    from .. import db
    return db.query(sql, params)


def run_minute_backtest(params):
    """执行一次 模型A 单票分钟回测，返回股民语言 metrics/trades/nav/白话结论。只读。"""
    code = str(params.get("code") or "600519")
    start = str(params.get("start") or "2024-01-01")
    end = str(params.get("end") or "2026-08-25")
    low_buy_pct = _pf(params.get("low_buy_pct"), 2.0)        # 日内较开盘回落≥X% → 低吸
    take_profit = _pf(params.get("take_profit"), 3.0)        # 次日较成本上涨≥X% → 冲高止盈
    stop_loss = _pf(params.get("stop_loss"), 3.0)            # 次日较成本下跌≥X% → 止损
    max_hold_days = int(_pf(params.get("max_hold_days"), 5))  # 最长持仓交易日，期满尾盘强平
    init_cash = _pf(params.get("init_cash"), 100000.0)       # 初始资金
    pos_pct = _pf(params.get("pos_pct"), 100.0)              # 单次买入占可用资金%

    daily = _daily_meta(code, start, end)
    minute = get_5min(code, start, end)

    def _fail(msg):
        return {"success": False, "message": msg}

    if daily is None or daily.empty:
        return _fail(f"日K数据为空（{code} {start}~{end}），请检查数据源或区间。")
    if minute is None or minute.empty:
        return _fail(f"5分钟K数据为空（{code} {start}~{end}），模型A需要分钟K驱动。")

    # 交易日序列（按日K顺序）
    day_dates = [str(r["交易日期"])[:10] for _, r in daily.iterrows()]
    if not day_dates:
        return _fail("交易日序列为空。")
    date_idx = {d: i for i, d in enumerate(day_dates)}

    # 涨跌停 map：交易日期 -> (涨停, 跌停)
    day_flags = {}
    for _, r in daily.iterrows():
        chg = r["涨跌幅"]
        nd = pd.isna(chg)
        day_flags[str(r["交易日期"])[:10]] = (
            False if nd else float(chg) >= 9.8,
            False if nd else float(chg) <= -9.8,
        )

    # 分钟K按交易日分组（升序）
    day_bars = {}
    for _, r in minute.iterrows():
        d = str(r["交易日期"])[:10]
        day_bars.setdefault(d, []).append({
            "t": str(r["时间标签"]), "o": float(r["开盘"]), "h": float(r["最高"]),
            "l": float(r["最低"]), "c": float(r["收盘"]),
        })
    for d in day_bars:
        day_bars[d].sort(key=lambda b: b["t"])

    cash = float(init_cash)
    pos = None   # {qty, cost, buy_date, buy_price}
    trades = []
    nav_path = []
    span_days = (datetime.strptime(day_dates[-1], "%Y-%m-%d")
                 - datetime.strptime(day_dates[0], "%Y-%m-%d")).days or 1

    for d in day_dates:
        zt, dt = day_flags.get(d, (False, False))
        bars = day_bars.get(d, [])
        day_close = _cell(daily, d, "收盘价")
        day_open = bars[0]["o"] if bars else (_cell(daily, d, "开盘价") or 0.0)

        # ---------- 1) 卖出（仅可售仓位：买入日 != 当日 · T+1）----------
        if pos is not None and pos["buy_date"] != d:
            hold = date_idx[d] - date_idx[pos["buy_date"]]
            sell_px = None
            reason = None
            sell_at = None
            if not dt:
                tp = pos["cost"] * (1 + take_profit / 100.0)
                sl = pos["cost"] * (1 - stop_loss / 100.0)
                for b in bars:
                    if b["h"] >= tp:
                        sell_px, reason, sell_at = b["c"], "次日冲高止盈", b["t"]
                        break
                    if b["l"] <= sl:
                        sell_px, reason, sell_at = b["c"], "次日止损", b["t"]
                        break
                if sell_px is None and hold >= max_hold_days:
                    if bars:
                        sell_px, reason, sell_at = bars[-1]["c"], "持满强平(未触发止盈/止损)", bars[-1]["t"]
                    elif day_close:
                        sell_px, reason, sell_at = day_close, "持满强平(未触发止盈/止损)", "日K收盘"
                if sell_px is None:
                    reason = "继续持有(当日未触发且未到期)"
            if sell_px is not None:
                proceeds = pos["qty"] * sell_px * (1 - _FEE_RATE - _STAMP_RATE - _SLIP_RATE)
                cash += proceeds
                pnl = proceeds - pos["qty"] * pos["cost"]
                trades.append({
                    "买入日期": pos["buy_date"], "卖出日期": d,
                    "方向": "卖出", "价格": round(float(sell_px), 3),
                    "数量": pos["qty"], "金额": round(float(proceeds), 2),
                    "持有天数": hold, "盈亏": round(float(pnl), 2),
                    "盈亏率%": round(float(pnl) / (pos["qty"] * pos["cost"]) * 100, 2),
                    "原因": reason, "卖出时点": sell_at, "买入时点": pos["buy_t"],
                })
                pos = None
        elif pos is not None:
            # 当日买入（T+1：当日绝不卖出），或跌停日无法卖出 → 顺延持有
            pass

        # ---------- 2) 买入（空仓 + 非涨停日 → 扫描日内分钟K低吸）----------
        if pos is None:
            if not zt and bars:
                ref = bars[0]["o"]
                target = ref * (1 - low_buy_pct / 100.0)
                for b in bars[:-1]:   # 跳过 15:00 收盘根，避免收盘追买
                    if b["c"] <= target:
                        buy_px = b["c"]
                        budget = cash * (pos_pct / 100.0)
                        unit = buy_px * (1 + _FEE_RATE + _SLIP_RATE)
                        qty = int(budget / unit / _LOT) * _LOT
                        cost = qty * unit
                        if cost > cash and qty > 0:
                            qty = int(cash / unit / _LOT) * _LOT
                            cost = qty * unit
                        if qty > 0:
                            cash -= cost
                            pos = {"qty": qty, "cost": float(buy_px), "buy_date": d,
                                   "buy_price": float(buy_px), "buy_t": b["t"]}
                            trades.append({
                                "买入日期": d, "卖出日期": "", "方向": "买入",
                                "价格": round(float(buy_px), 3), "数量": qty,
                                "金额": round(float(cost), 2), "持有天数": None,
                                "盈亏": None, "盈亏率%": None, "原因": "日内低吸",
                                "买入时点": b["t"], "卖出时点": None,
                            })
                            break

        # ---------- 3) 日终净值 ----------
        mv = 0.0
        if pos is not None:
            px = day_close if day_close else pos["cost"]
            mv = pos["qty"] * px if px else 0.0
        nav_path.append({"日期": d, "净值": round(float(cash + mv), 2)})

    # ---------- 绩效汇总 ----------
    final_equity = nav_path[-1]["净值"] if nav_path else float(init_cash)
    total_ret = (final_equity / init_cash - 1) * 100 if init_cash else 0.0
    annual_ret = (pow(final_equity / init_cash, 365.0 / span_days) - 1) * 100 \
        if final_equity > 0 and init_cash > 0 else 0.0
    nav_arr = np.array([n["净值"] for n in nav_path]) if nav_path else np.array([init_cash])
    mdd = _max_drawdown(nav_arr)
    closed = [t for t in trades if t["方向"] == "卖出"]
    wins = [t for t in closed if (t["盈亏"] or 0) > 0]
    win_rate = len(wins) / len(closed) * 100 if closed else 0.0
    losses = closed if not wins else [t for t in closed if (t["盈亏"] or 0) <= 0]
    avg_win = float(np.mean([t["盈亏"] for t in wins])) if wins else 0.0
    avg_loss = float(np.mean([t["盈亏"] for t in losses])) if losses else 0.0
    pl_ratio = (abs(avg_win) / abs(avg_loss)) if avg_loss != 0 else (float("inf") if avg_win != 0 else 0.0)
    avg_hold = float(np.mean([t["持有天数"] for t in closed])) if closed else 0.0

    first_open = _cell(daily, day_dates[0], "开盘价")
    last_close = _cell(daily, day_dates[-1], "收盘价")
    bh_ret = (last_close / first_open - 1) * 100 if (first_open and last_close and first_open > 0) else None
    excess = (total_ret - bh_ret) if bh_ret is not None else None

    return {
        "success": True,
        "message": "模型A（日内低吸→次日冲高止盈/止损）单票分钟回测完成",
        "code": code, "start": day_dates[0], "end": day_dates[-1],
        "params": {"low_buy_pct": low_buy_pct, "take_profit": take_profit,
                   "stop_loss": stop_loss, "max_hold_days": max_hold_days, "pos_pct": pos_pct},
        "metrics": {
            "total_return": round(total_ret, 2),
            "annual_return": round(annual_ret, 2),
            "max_drawdown": round(mdd, 2),
            "win_rate": round(win_rate, 2),
            "profit_loss_ratio": round(pl_ratio, 2) if pl_ratio != float("inf") else None,
            "trade_count": len(closed),
            "avg_hold_days": round(avg_hold, 2),
            "buy_hold_return": round(bh_ret, 2) if bh_ret is not None else None,
            "excess_return": round(excess, 2) if excess is not None else None,
            "final_equity": round(final_equity, 2),
            "init_cash": round(init_cash, 2),
        },
        "trades": trades,
        "nav": nav_path,
        "conclusion": _conclusion(code, total_ret, annual_ret, mdd, win_rate, closed,
                                  excess, bh_ret, take_profit, stop_loss, low_buy_pct),
        "honesty": "演示引擎：全程只读回测、未落真实资金；涨跌停判定用日K涨跌幅（分钟K行涨跌幅多为NULL）；"
                   "成交价采用触发分钟K收盘价近似；未模拟连续跌停封死、停牌等极端；基准为同票买入持有，未含大盘指数。",
    }


def _conclusion(code, total_ret, annual_ret, mdd, win_rate, closed, excess, bh_ret, tp, sl, low):
    n = len(closed)
    head = f"模型A（日内低吸≥{low}% → 次日冲高≥{tp}%止盈/≤{sl}%止损）对 {code} 共完成 {n} 次完整轮动。"
    if n == 0:
        return head + "期间无触发交易（该区间未出现满足条件的低吸时点），策略收益由现金构成，无法评判有效性。"
    perf = f"策略总收益 {total_ret:+.2f}%，年化 {annual_ret:+.2f}%，最大回撤 {mdd:.2f}%，胜率 {win_rate:.1f}%。"
    if excess is not None:
        if excess > 0:
            verdict = f"对比买入持有 {code}（{bh_ret:+.2f}%），策略跑赢 {excess:+.2f} 个百分点——该区间做T轮动确实捕捉到了日内更优买点。"
        else:
            verdict = f"对比买入持有 {code}（{bh_ret:+.2f}%），策略跑输 {excess:.2f} 个百分点——日内做T轮动未必跑赢一路持有，换手反而不划算。"
    else:
        verdict = "基准收益率缺失，无法对比买入持有。"
    return head + perf + verdict


def _cell(daily, d, col):
    sub = daily[daily["交易日期"].astype(str).str[:10] == str(d)]
    if sub.empty or col not in daily.columns:
        return None
    v = float(sub.iloc[0][col])
    return v if v == v else None


def _max_drawdown(nav):
    peak = -1e18
    mdd = 0.0
    for v in nav:
        if v > peak:
            peak = v
        if peak > 0:
            mdd = max(mdd, (peak - v) / peak * 100)
    return mdd


def _pf(v, dflt):
    try:
        f = float(v)
        return f if f == f else dflt
    except Exception:  # noqa: BLE001
        return dflt