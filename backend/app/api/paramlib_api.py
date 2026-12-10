"""寻参参数库 API 路由
把「回测历史」（跑出来的策略参数）与「寻优历史」（遗传寻优参数）两类已落库的参数，
按统一口径聚合为一座可检索、可筛选、可排序、可一键复用的「寻参参数库」。
统一判断标准：收益->越高越好（红涨绿跌底色）、回撤->越低越好、达标口径按来源标注，统一在前端渲染前先归一。
"""
from fastapi import APIRouter, Body, HTTPException

from .. import config, db

router = APIRouter(prefix="/api/paramlib", tags=["寻参参数库"])


def _js(s):
    import json
    if not s:
        return {}
    if isinstance(s, (dict, list)):
        return s
    try:
        return json.loads(s)
    except Exception:
        return {}


def _num(v):
    if v is None:
        return None
    try:
        return float(v)
    except Exception:
        return None


def _norm_bt_rec(r):
    """回测历史记录 → 统一参数库条目。r 为 duckdb 行 dict。"""
    import json
    rec = dict(r)
    params = _js(rec.pop("参数JSON", None))
    report = _js(rec.pop("报告JSON", None))
    facts = _js((params or {}).get("fact_cfg", {}))
    fc = _js(facts)
    factors = str(fc.get("factors") or (params or {}).get("factor_type") or "")
    weight = fc.get("weight")
    risk_scale = _js((params or {}).get("risk_scale", {}))
    risk_on = bool(risk_scale and any(risk_scale.get(k) not in (None, 0, "", False)
                                      for k in ("dd_floor", "dd_span", "vol_cap", "breakt_ma")))
    risk_desc = None
    if risk_on:
        parts = []
        if risk_scale.get("dd_floor") is not None and risk_scale.get("dd_span") is not None:
            parts.append(f"回撤{risk_scale['dd_floor']:.0%}起降仓·达{risk_scale['dd_span']:.0%}清仓")
        if risk_scale.get("vol_cap"):
            parts.append(f"波动上限{risk_scale['vol_cap']:.0%}")
        if risk_scale.get("breakt_ma"):
            parts.append(f"破{risk_scale['breakt_ma']}日线降仓至{risk_scale.get('breakt_floor', 0):.0%}")
        risk_desc = "；".join(parts)
    stops = []
    if (params or {}).get("stop_loss") and str(params.get("stop_loss")) != "0":
        stops.append("止损" + str(params.get("stop_loss")))
    if (params or {}).get("take_profit") and str(params.get("take_profit")) != "0":
        stops.append("止盈" + str(params.get("take_profit")))

    ann = _num(rec.get("年化收益率"))
    dd = _num(rec.get("最大回撤"))
    sharpe = _num(rec.get("夏普比率"))
    win = _num(rec.get("胜率"))
    trades = rec.get("交易次数")
    # 统一达标口径：以「年化收益率」分级着色（>=100 视为高收益、>=30 中、其余普通）；负收益列红
    if ann is not None:
        if ann >= 100:
            tag, cls = "高收益", "good"
        elif ann >= 30:
            tag, cls = "中收益", "mid"
        elif ann < 0:
            tag, cls = "亏损", "bad"
        else:
            tag, cls = "低收益", "low"
    else:
        tag, cls = "无数据", "muted"
    return {
        "id": rec.get("run_id"), "src": "bt", "name": rec.get("策略名称") or "未命名策略",
        "time": str(rec.get("运行时间") or ""), "pool": (params or {}).get("pool") or rec.get("股票池") or "",
        "topN": (params or {}).get("topN"), "freq": (params or {}).get("freq"),
        "factors": factors, "weight": weight, "risk_on": risk_on, "risk_desc": risk_desc,
        "stops": stops, "rebal": _js((params or {}).get("rebal_threshold", {})),
        "ann": ann, "dd": dd, "sharpe": sharpe, "win": win, "trades": trades,
        "tag": tag, "cls": cls, "params": params,
    }


def _norm_opt_rec(r):
    """寻优历史记录 → 统一参数库条目。"""
    rec = dict(r)
    preset = _js(rec.pop("完整预设JSON", None))
    best = _js(rec.pop("最优参数JSON", None))
    res4 = _js(rec.pop("四段结果JSON", None))
    # 可部署参数：取 GA 结果里的 deployParams（含 pool/fact_cfg/risk_scale/止盈止损等，
    # 与回测历史参数同构，供前端「装回画布」直接重建为可编辑策略）。列表查询不含该列，仅 detail 返回。
    deploy = dict(res4.get("deployParams")) if isinstance(res4, dict) and res4.get("deployParams") else None
    base = _js((preset or {}).get("baseParams", {}))
    space = _js((preset or {}).get("paramSpace", {}))
    pool = _js((preset or {}).get("factorPool", []))
    fw = _js((best or {}).get("factorWeight", {}))
    if isinstance(fw, dict) and fw:
        factors = " · ".join(f"{k} {v*100:.0f}%" for k, v in fw.items())
    else:
        factors = ""
    weight = None
    risk_on = bool((best or {}).get("riskScale"))
    risk_desc = "连续风控缩放" if risk_on else None
    stops = []
    if (best or {}).get("stopLoss"):
        stops.append("止损" + str(best.get("stopLoss")))
    if (best or {}).get("takeProfit"):
        stops.append("止盈" + str(best.get("takeProfit")))
    ann = _num((best or {}).get("ann"))
    dd = _num((best or {}).get("dd"))
    sharpe = _num((best or {}).get("sharpe"))
    if ann is not None:
        if ann >= 100:
            tag, cls = "高收益", "good"
        elif ann >= 30:
            tag, cls = "中收益", "mid"
        elif ann < 0:
            tag, cls = "亏损", "bad"
        else:
            tag, cls = "低收益", "low"
    else:
        tag, cls = "无数据", "muted"
    split = _js((preset or {}).get("split", {}))
    return {
        "id": rec.get("task_id"), "src": "opt", "name": rec.get("目标") or "遗传寻优",
        "time": str(rec.get("运行时间") or ""), "pool": base.get("pool") or base.get("benchmark") or "",
        "topN": (best or {}).get("topN", base.get("topN")), "freq": base.get("freq"),
        "factors": factors, "weight": weight, "risk_on": risk_on, "risk_desc": risk_desc,
        "stops": stops, "rebal": {},
        "ann": ann, "dd": dd, "sharpe": sharpe, "win": None, "trades": None,
        "tag": tag, "cls": cls,
        "params": {"preset": preset, "best": best, "factorPool": len(pool),
                   "split": split, "fitness": (best or {}).get("fitness"),
                   "deploy": deploy},
    }


def _load_bt(conn):
    try:
        rows = conn.execute(
            """
            SELECT run_id, 策略名称, 运行时间, 股票池, 因子类型, 阶段数,
                   年化收益率, 最大回撤, 夏普比率, 胜率, 交易次数,
                   参数JSON, 报告JSON
            FROM 回测历史
            """
        ).fetchall()
        cols = ["run_id", "策略名称", "运行时间", "股票池", "因子类型", "阶段数",
                "年化收益率", "最大回撤", "夏普比率", "胜率", "交易次数",
                "参数JSON", "报告JSON"]
    except Exception:
        return []
    return [_norm_bt_rec(dict(zip(cols, r))) for r in rows]


def _load_opt(conn):
    try:
        rows = conn.execute(
            """
            SELECT task_id, 运行时间, 目标, 最优参数JSON, 完整预设JSON
            FROM 寻优历史
            """
        ).fetchall()
        cols = ["task_id", "运行时间", "目标", "最优参数JSON", "完整预设JSON"]
    except Exception:
        return []
    return [_norm_opt_rec(dict(zip(cols, r))) for r in rows]


def _parse_time(t):
    s = str(t or "")
    for sep in ("T", " "):
        idx = s.find(sep)
        if idx > 0:
            return s[:idx].replace(".", "-")
    return s[:10]


@router.get("/list")
def list_params(src: str = "all", q: str = "", minAnn: float = None,
                maxDD: float = None, sort: str = "time", order: str = "desc",
                limit: int = 100, offset: int = 0):
    """统一聚合回测历史 + 寻优历史为一条参数库列表，支持检索/筛选/排序/分页。"""
    with db.dbc_write_lock:
        con = None
        try:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            items = []
            if src in ("all", "bt"):
                items += _load_bt(con)
            if src in ("all", "opt"):
                items += _load_opt(con)
        except Exception as e:
            return {"success": True, "items": [], "total": 0, "notice": str(e)[:200]}
        finally:
            if con:
                try:
                    con.close()
                except Exception:
                    pass

    # 过滤：来源、关键词、收益/回撤区间
    kw = (q or "").strip().lower()
    filtered = []
    for it in items:
        if src != "all" and it["src"] != src:
            continue
        if kw:
            hay = f"{it['name']} {it['id']} {it['pool']} {it['factors']} {it.get('freq') or ''}".lower()
            if kw not in hay:
                continue
        if minAnn is not None and (it["ann"] is None or it["ann"] < minAnn):
            continue
        if maxDD is not None and (it["dd"] is None or it["dd"] > maxDD):
            continue
        filtered.append(it)

    # 排序：time / ann / dd / trades
    rev = (order or "desc") != "asc"

    def _key(it):
        if sort == "ann":
            return it["ann"] if it["ann"] is not None else -1e9
        if sort == "dd":
            return it["dd"] if it["dd"] is not None else 1e9
        if sort == "trades":
            return it["trades"] if it["trades"] is not None else 0
        # time 默认
        return _parse_time(it["time"])
    filtered.sort(key=_key, reverse=rev if sort != "dd" else not rev)

    total = len(filtered)
    page = filtered[offset: offset + limit]
    return {"success": True, "items": page, "total": total,
            "limit": limit, "offset": offset, "src": src}


@router.get("/detail/{src}/{item_id}")
def detail(src: str, item_id: str):
    """取单个参数库条目完整详情（含可读参数 + 原始 JSON）。"""
    with db.dbc_write_lock:
        con = None
        try:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            col = "run_id" if src == "bt" else "task_id"
            table = "回测历史" if src == "bt" else "寻优历史"
            row = con.execute(
                f"SELECT * FROM {table} WHERE {col} = ?", [item_id],
            ).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="参数库条目不存在")
            cols = [d[0] for d in con.description]
            rec = dict(zip(cols, row))
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e)[:300])
        finally:
            if con:
                try:
                    con.close()
                except Exception:
                    pass
    norm = _norm_bt_rec(rec) if src == "bt" else _norm_opt_rec(rec)
    return {"success": True, "item": norm}