"""中央多源数据源策略层（Data Source Policy）v1

满足用户铁律：「每个数据至少要有两个数据来源；若 A 接口速度较慢/获取时长较长，
就用第二个数据源；每日更新前端可视化获取/清洗/入库。」

核心能力：
  1. 类目化源优先级策略  —— 每个数据类目定义「≥2 个候选源的有序链」，对齐用户指定：
       日K线/其他行情 : QMT relay → mootdx → pytdx
       资金流          : mootdx → pytdx
       其他            : 按历史记录判定（指数/复权/财务/列表/日历…）
  2. 可用性 + 延迟双判据选源 —— 探测各候选源 reachable + latency(ms)：
       · 主源可达且延迟 ≤ 速度阈值  → 用主源（优先级默认）
       · 主源不可达或延迟 > 阈值    → 切到下一个可达源（速度切换）
       · 全部不可达                → 返回无源 + 诚实「源断供」
  3. 源切换审计 —— 每次选源决策落库 bt_results.元数据.数据源切换审计
       （主键=审计ID，幂等 upsert，绝不重复），前端可视化「哪个源被用、为什么」。
  4. 诚实约束 —— 探测缓存按「是否曾有源可达」动态 TTL（可达 20s / 断供 10s）；
      只记录真实探测结果，绝不把「探测失败」伪装成「源可用」。

本层只做「选源决策 + 审计」，不替换各同步脚本既有写库逻辑；daily_pipeline 等
在 QMT 主源不可达时改为调用策略层选出可用的继补源做降级续更（见脚本接入处）。
"""
from __future__ import annotations

import os
import datetime as _dt
import json
import threading as _threading
import time
import uuid

import duckdb

from .. import config, db  # noqa: F401

# ======================================================================
# 类目化源优先级策略（唯一权威源定义，前端/流水线/审计共用）
# 每类目至少 2 个候选源；第一个为主源。source 键名即探测器标识。
# ======================================================================
SOURCE_POLICY = {
    # ---- 行情 ----
    "日K线": {
        "链": ["QMT relay", "mootdx", "pytdx"],          # 用户指定：QMT → mootdx → pytdx
        "说明": "回测主源。主源 QMT 不可达或慢 → mootdx，再 → pytdx 降级续更",
    },
    "指数K线": {
        "链": ["QMT relay", "mootdx", "baostock"],
        "说明": "大盘基准。QMT 不可达/慢 → mootdx → baostock",
    },
    "复权因子": {
        "链": ["QMT relay", "baostock"],
        "说明": "权威主源 QMT(xdxr) 必首；baostock 复核/兜底",
    },
    "5分钟K线": {
        "链": ["baostock", "mootdx"],
        "说明": "历史记录 baostock 唯一续供源；mootdx 作二级(分钟口径待核)",
    },
    "交易日历": {
        "链": ["akshare", "QMT relay", "baostock"],
        "说明": "akshare 交易历权威；QMT/baostock 复核",
    },
    # ---- 资金流 ----
    "资金流": {
        "链": ["mootdx", "pytdx"],                       # 用户指定：mootdx → pytdx
        "说明": "主力资金 L2。mootdx 优先，pytdx 逐笔口径继补",
    },
    "北向资金": {
        "链": ["akshare", "baostock"],
        "说明": "历史以东财(akshare)口径；baostock 兜底",
    },
    "融资融券": {
        "链": ["akshare", "baostock"],
        "说明": "历史以 akshare 口径；baostock 兜底",
    },
    # ---- 财务 / 基础 ----
    "财务": {
        "链": ["akshare", "baostock"],
        "说明": "财务季报以 akshare 为准；baostock 复核",
    },
    "股票列表": {
        "链": ["akshare", "baostock"],
        "说明": "全A列表以 akshare 为准；baostock 复核",
    },
}

# 速度切换阈值：主源探测延迟超过该值(ms) → 认为「慢」，改用下一个可达源。
# 用户语义「A接口速度较慢、获取时间较长就换第二个源」。可被云端负载/网络抖动触发。
SPEED_THRESH_MS = 2000

# 源探测缓存 TTL（对齐 data_defense lineage：可达 20s / 断供 10s，快的可达性变化更早反映）
_PROBE_TTL = 20.0
_PROBE_TTL_FAST = 10.0

_PROBE_CACHE = {}
_PROBE_TS = 0.0
_PROBE_LOCK = _threading.Lock()

# 审计表
_AUDIT_SCHEMA = "元数据"
_AUDIT_TABLE = f"{_AUDIT_SCHEMA}.数据源切换审计"

# ======================================================================
# 源探测器（真实可达性 + 延迟测量；统一超时，保证总探测时间有界）
# ======================================================================
_RELAY = os.environ.get("QMT_RELAY_URL", "http://127.0.0.1:8000")
_RELAY_TOKEN = os.environ.get("QMT_RELAY_TOKEN", "")
_RELAY_HEADERS = {"X-API-Token": _RELAY_TOKEN}


def _t_ms(t0):
    return int((time.time() - t0) * 1000)


def _probe_qmt():
    import urllib.request
    t0 = time.time()
    req = urllib.request.Request(f"{_RELAY}/api/health", headers=_RELAY_HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            d = json.load(r)
        ok = bool(d.get("success"))
    except Exception:
        ok = False
    return ok, _t_ms(t0)


def _probe_mootdx():
    from mootdx.quotes import Quotes
    t0 = time.time()
    ok = False
    try:
        q = Quotes.factory(market="std", timeout=3, bestip=False)
        df = q.quotes(symbol=["000001"])
        ok = df is not None and len(df) > 0
        try:
            q.close()
        except Exception:  # noqa: BLE001
            pass
    except Exception:
        ok = False
    return ok, _t_ms(t0)


def _probe_pytdx():
    from pytdx.config.hosts import hq_hosts
    from pytdx.hq import TdxHq_API
    t0 = time.time()
    api = TdxHq_API(auto_retry=False)
    ok = False
    try:
        for h in (hq_hosts or [])[:6]:
            try:
                if api.connect(h[1], h[2], time_out=2) and api.get_security_count(0):
                    ok = True
                    api.disconnect()
                    break
            except Exception:  # noqa: BLE001
                try:
                    api.disconnect()
                except Exception:  # noqa: BLE001
                    pass
    except Exception:
        ok = False
    finally:
        try:
            api.disconnect()
        except Exception:  # noqa: BLE001
            pass
    return ok, _t_ms(t0)


def _probe_baostock():
    import baostock as bs
    t0 = time.time()
    ok = False
    try:
        r = bs.login()
        if r.error_code == "0":
            ok = True
        try:
            bs.logout()
        except Exception:  # noqa: BLE001
            pass
    except Exception:
        ok = False
    return ok, _t_ms(t0)


def _probe_akshare():
    import akshare as ak
    t0 = time.time()
    ok = False
    try:
        df = ak.stock_info_a_code_name()  # 轻量探活
        ok = df is not None and len(df) > 0
    except Exception:
        ok = False
    return ok, _t_ms(t0)


_PROBERS = {
    "QMT relay": _probe_qmt,
    "mootdx": _probe_mootdx,
    "pytdx": _probe_pytdx,
    "baostock": _probe_baostock,
    "akshare": _probe_akshare,
}


def probe_source(name):
    """探测单个源 → (reachable, latency_ms)。探测失败如实返回不可达。"""
    fn = _PROBERS.get(name)
    if fn is None:
        return False, -1
    try:
        return fn()
    except Exception:  # noqa: BLE001
        return False, -1


def probe_all(force=False):
    """探测全部候选源，缓存 TTL。返回 {源: {reachable, latency_ms, note}}。

    IT-225-C④：各源探测彼此独立，改为并行执行（ThreadPoolExecutor），
    总耗时 = 最慢单源（~6s）而非串行累加（冷缓存曾达 13.5s）。
    这消除「后端重启/缓存清空后首次访问 source-policy 卡死超时」白屏，
    保证无人值守场景下前端「多源策略」Tab 冷启动也能在 15s 内出数。
    """
    from concurrent.futures import ThreadPoolExecutor
    global _PROBE_CACHE, _PROBE_TS
    now = time.time()
    with _PROBE_LOCK:
        if _PROBE_CACHE and not force:
            ext_reach = any(_PROBE_CACHE.get(k, {}).get("reachable")
                            for k in _PROBERS)
            ttl = _PROBE_TTL if ext_reach else _PROBE_TTL_FAST
            if now - _PROBE_TS < ttl:
                return _PROBE_CACHE
        names = list(_PROBERS.keys())
        with ThreadPoolExecutor(max_workers=len(names)) as ex:
            results = dict(zip(names, ex.map(probe_source, names)))
        res = {}
        for name in names:
            ok, lat = results[name]
            res[name] = {"reachable": ok, "latency_ms": lat,
                         "note": _note(name, ok)}
        res["effective"] = next((k for k in (
            "本地缓存", "QMT relay", "mootdx", "pytdx", "baostock", "akshare")
            if res.get(k, {}).get("reachable")), "无源")
        res["probe_time"] = _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _PROBE_CACHE = res
        _PROBE_TS = now
        return res


def _note(name, ok):
    if ok:
        return {"QMT relay": "日K/指数/复权/实时tick权威主源",
                "mootdx": "资金流/日K继补源",
                "pytdx": "L2资金流/补数继补源",
                "baostock": "独立复核/兜底源",
                "akshare": "财务/列表/宏观口径源"}.get(name, "")
    return "探测失败(如实标记不可达)"


# ======================================================================
# 选源决策：优先级默认 + 可用性/速度双判据切换
# ======================================================================
def select(category, prefer_speed=True, probe=None, force=False, commit=True):
    """为数据类目选出实际采用的源，返回决策详情并落审计。

    判据（按序）：
      1) 只有主源可达且延迟 ≤ 速度阈值 → 主源（优先级默认）
      2) 主源不可达 或 延迟 > 阈值 → 取优先级链上「第一个可达且延迟 ≤ 阈值」的源；
          若全慢但可达 → 取延迟最小的可达源（速度切换兜底）
      3) 链上全部不可达 → 无源（诚实「源断供」）
    """
    pol = SOURCE_POLICY.get(category)
    if not pol:
        return {"category": category, "ok": False,
                "error": f"未登记类目 {category}，请在 SOURCE_POLICY 补充"}
    chain = pol["链"]
    if probe is None:
        probe = probe_all(force=force)
    lat_by = {k: (probe.get(k) or {}).get("latency_ms", -1) for k in chain}
    reach = {k: (probe.get(k) or {}).get("reachable", False) for k in chain}

    chosen = None
    reason = "无源"
    for i, src in enumerate(chain):
        if not reach[src]:
            continue
        lat = lat_by[src]
        if i == 0:
            if lat >= 0 and lat <= SPEED_THRESH_MS:
                chosen, reason = src, "优先级默认(主源可达且延迟达标)"
            else:
                chosen, reason = src, "主源可达但延迟超阈值→降级到下一可达源(速度切换)"
        elif chosen is None:
            chosen, reason = src, "主源不可达→切到候选源(可用性切换)"
        # 若后续有可达且更快的源且当前选中源延迟超阈值 → 继续找更快
        if chosen is not None and lat >= 0 and lat < (lat_by.get(chosen) or 0) \
                and (lat_by.get(chosen) or 0) > SPEED_THRESH_MS:
            chosen, reason = src, "速度切换(取延迟最小可达源)"
    # 全不可达 → 无源
    if chosen is None:
        chosen, reason = "无源", "候选源全部不可达(数据处理中/对外源断供) → 诚实停更"

    audit = {
        "审计ID": str(uuid.uuid4()),
        "数据类目": category,
        "优先级链": " → ".join(chain),
        "采用源": chosen,
        "切换原因": reason,
        "各源延迟": json.dumps(lat_by, ensure_ascii=False),
        "速度阈值ms": SPEED_THRESH_MS,
        "触发": "自动",
        "更新时间": _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    if commit:
        _commit_audit(audit)
    audit["已审计落库"] = commit
    return {"category": category, "chain": chain, "chosen": chosen,
            "reason": reason, "latency": lat_by, "reachable": reach,
            "threshold_ms": SPEED_THRESH_MS, "probe_time": probe.get("probe_time"),
            "audit": audit}


# ======================================================================
# 审计落库（bt_results.元数据.数据源切换审计，幂等 upsert）
# ======================================================================
def _ensure_audit_table():
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {_AUDIT_TABLE} (
                  审计ID VARCHAR PRIMARY KEY,
                  数据类目 VARCHAR,
                  优先级链 VARCHAR,
                  采用源 VARCHAR,
                  切换原因 VARCHAR,
                  各源延迟 VARCHAR,
                  速度阈值ms INTEGER,
                  触发 VARCHAR,
                  更新时间 VARCHAR
                )""")
        finally:
            con.close()


def _commit_audit(audit):
    try:
        with db.dbc_write_lock:
            con = db.bt_conn()
            try:
                con.execute(f"DELETE FROM {_AUDIT_TABLE} WHERE 审计ID=?", [audit["审计ID"]])
                con.execute(
                    f"INSERT INTO {_AUDIT_TABLE} "
                    f"(审计ID,数据类目,优先级链,采用源,切换原因,各源延迟,速度阈值ms,触发,更新时间) "
                    f"VALUES (?,?,?,?,?,?,?,?,?)",
                    [audit["审计ID"], audit["数据类目"], audit["优先级链"],
                     audit["采用源"], audit["切换原因"], audit["各源延迟"],
                     audit["速度阈值ms"], audit["触发"], audit["更新时间"]])
            finally:
                con.close()
    except Exception as _e:  # noqa: BLE001
        # 审计失败不阻断选源决策，仅记录（诚实）
        audit["_audit_error"] = str(_e)


def list_audit(limit=20):
    """读取最近源切换审计（bt_results，不锁主库）。"""
    try:
        with db.dbc_write_lock:
            con = db.bt_conn()
            try:
                df = con.execute(
                    f"SELECT * FROM {_AUDIT_TABLE} "
                    f"ORDER BY 更新时间 DESC LIMIT {int(limit)}").fetchdf()
            finally:
                con.close()
        if df is None or len(df) == 0:
            return []
        return df.to_dict(orient="records")
    except Exception:
        return []


# ======================================================================
# 各源延迟历史（供前端「多源策略」Tab 画各源延迟趋势曲线 + 切换告警）
#   表：bt_results.元数据.数据源延迟历史  主键(探测时间, 源)，幂等 upsert
# ======================================================================
_HIST_SCHEMA = "元数据"
_HIST_TABLE = f"{_HIST_SCHEMA}.数据源延迟历史"


def _ensure_hist_table():
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {_HIST_TABLE} (
                  探测时间 VARCHAR, 源 VARCHAR, 可达 BOOLEAN,
                  延迟ms INTEGER, PRIMARY KEY(探测时间, 源))""")
        finally:
            con.close()


def record_probe_snapshot(probe=None, force=True, keep=400):
    """把当前各源可达/延迟快照追加进历史表（幂等：同一探测时间不重复写）。
    保留最近 keep 条，避免无限膨胀。返回写入条数或 0。"""
    if probe is None:
        probe = probe_all(force=force)
    ts = probe.get("probe_time")
    if not ts:
        return 0
    rows = [("".join(ts.split(":")[:2].__str__()),) if False else (ts, k,
            bool((probe.get(k) or {}).get("reachable")), int((probe.get(k) or {}).get("latency_ms", -1)))
            for k in _PROBERS]
    if not rows:
        return 0
    n = 0
    try:
        _ensure_hist_table()
        with db.dbc_write_lock:
            con = db.bt_conn()
            try:
                con.execute(f"DELETE FROM {_HIST_TABLE} WHERE 探测时间=?", [ts])
                con.executemany(
                    f"INSERT OR REPLACE INTO {_HIST_TABLE} (探测时间,源,可达,延迟ms) VALUES (?,?,?,?)",
                    rows)
                # 只保留最近 keep 个不同探测时间点（防重复探测无限膨胀）
                con.execute(f"""
                    DELETE FROM {_HIST_TABLE} WHERE 探测时间 IN (
                        SELECT 探测时间 FROM (
                            SELECT 探测时间, ROW_NUMBER() OVER (ORDER BY 探测时间 DESC) rn
                            FROM (SELECT DISTINCT 探测时间 FROM {_HIST_TABLE})
                        ) WHERE rn > {int(keep)})""")
                n = len(rows)
            finally:
                con.close()
    except Exception as _e:  # noqa: BLE001
        # 历史记录失败不阻断（诚实降级：趋势缺一点）
        _last_hist_error = str(_e)
    return n


_last_hist_error = None


def latency_history(points=60):
    """读取各源延迟历史，按时间升序，便于前端画趋势曲线。
    返回 {"points": [...], "sources": {...}, "alerts": [...]}。"""
    try:
        _ensure_hist_table()
        with db.dbc_write_lock:
            con = db.bt_conn()
            try:
                df = con.execute(
                    f"SELECT * FROM {_HIST_TABLE} "
                    f"ORDER BY 探测时间 LIMIT {int(points)}").fetchdf()
            finally:
                con.close()
    except Exception:
        df = None
    if df is None or len(df) == 0:
        return {"points": [], "sources": {}, "alerts": [], "note": "尚无历史（点「重新探测」或跑一次每日流水线后生成）"}
    times = sorted(df["探测时间"].unique().tolist())[-points:]
    timeset = set(times)
    df = df[df["探测时间"].isin(timeset)]
    sources = {}
    for _, r in df.iterrows():
        rows = sources.setdefault(r["源"], [])
        rows.append({"t": str(r["探测时间"]), "ms": int(r["延迟ms"]), "ok": bool(r["可达"])})
    for s in sources:
        sources[s].sort(key=lambda x: x["t"])
    # 切换告警：当前源不可达（最近一次探测 ok=false 且在主线数据源内）
    alerts = []
    for s, pts in sources.items():
        if not pts:
            continue
        last = pts[-1]
        if not last["ok"]:
            alerts.append({"源": s, "类型": "不可达", "时间": last["t"],
                           "msg": f"{s} 探测不到，采用源将切到下一可用数据源"})
    return {"points": times, "sources": sources, "alerts": alerts}


def overview(force=False, commit=True):
    """前端总览：策略 + 实时探测 + 各类目选源决策 + 最近审计 + (延迟历史曲线)。

    IT-225-C④：展示轮询（force=False）走 commit=False 纯内存决策，不再重复写审计——
    审计只在真实取数（daily_pipeline/各同步脚本 select(commit=True)）时落库，避免
    每次打开页面 10 类目 × 一次写库拖慢冷启动（曾致 3.8s+，超前端 15s 超时/白屏）。
    force=True（前端「重新探测」）仍落审计，保证手动探测留痕。
    """
    eff_commit = commit and bool(force)
    probe = probe_all(force=force)
    decisions = {}
    for cat in SOURCE_POLICY:
        decisions[cat] = select(cat, probe=probe, force=force, commit=eff_commit)
    # 把本次探测落一条延迟快照（以 probe_time 为键幂等，不产生重复）：
    #   force=True（前端「重新探测」）必然新增一个点；force=False 走缓存探测，
    #   但同探测时间会幂等覆盖，页面多次打开不胀表。keep=400 自动裁剪最老点。
    record_probe_snapshot(probe=probe, force=force, keep=400)
    hist = latency_history(points=60)
    return {
        "policy": SOURCE_POLICY,
        "probe": probe,
        "threshold_ms": SPEED_THRESH_MS,
        "decisions": decisions,
        "last_audit": list_audit(limit=10),
        "probe_time": probe.get("probe_time"),
        "history": hist,
    }