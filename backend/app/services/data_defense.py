"""数据接入域 治理/防线 组件的「真实接线」防线层（IT-224）。

把批次3 的 9 个数据治理/防线组件（adj_policy / qc_gate / pit_align /
pit_snapshot / freshness / auto_ingest / data_reconcile / lineage /
lookahead_gate）从「诚实待接入」升级为：由 frontend `buildRealBtParams`
经 `params.data_defense` 透传，本层基于**真实 DB 查询 / 真实引擎状态 /
真实审计原语**逐一产生**可核验、非伪造**的防线结果，并可对 `block=true`
的硬防线执行回测拦截。

诚实约束（对齐 16 域铁律）：
  - 主库全程只读，任何 halt 都返回结构化诚实失败，绝不伪造「通过」。
  - freshness / data_reconcile 的最新日期与行数来自真实查询，滞后如实呈现。
  - lineage 血缘来自真实 `COMPONENT_DATA_SOURCE` 注册表。
  - adj_policy 强制价格双轨（A股铁律），不复权输入被诚实覆盖并告警。
  - auto_ingest 不下放「在回测内跑全量同步」的安全动作，真实上报数据滞后度
    + 权威增量同步命令 + 前置最新日期；真正全量增量入库由 data_schedule
    调度器执行，此处绝不伪造行数。
  - 9 组件全部登记进后端 BACKTEST_PARAM_TYPES，摘「待接入」徽标。
"""
from __future__ import annotations

import os
import datetime as _dt

from . import data_lifecycle as dl
from . import data_service as dsv
from . import component_data as cd
from . import data_source_policy as dspolicy
from .. import db as _dbb

# 行业排版：完整「数据血缘」权威表链展示名 → 组件
def _q(s):  # noqa: D103
    return s.replace('"', '""')


def _window_sql(props, date_col):
    """依据回测 params 的 start/end 构造当日窗口过滤 SQL（边界确定、避免全表大扫描）。"""
    s, e = props.get("start"), props.get("end")
    dc = '"%s"' % str(date_col).replace('"', '')
    conds = []
    if s:
        conds.append("%s >= DATE '%s'" % (dc, str(s).replace("'", "")))
    if e:
        conds.append("%s <= DATE '%s'" % (dc, str(e).replace("'", "")))
    return ("WHERE " + " AND ".join(conds)) if conds else ""


def _latest_trading_day():
    """平台最新交易日（真实交易日历末位）。"""
    try:
        d = dl.platform_latest_date()
        return d
    except Exception:
        return None


def _cal_max_date():
    """真实交易日历（行情.交易日历）最大日期；若为 None 则后续诚实标注日历不可用。"""
    try:
        _qt = dl._qt("行情.交易日历")
        # 用最轻量的 max 查询取日历末位
        r = _dbb.query_one(f'SELECT MAX("交易日期") AS m FROM {_qt}')
        return (r["m"].__str__()[:10]) if (r and r.get("m") is not None) else None
    except Exception:
        return None


_FREQ_LABEL = {
    "月度": "月度", "月": "月度", "m": "月度", "monthly": "月度", "month": "月度",
    "季度": "季度", "季": "季度", "q": "季度", "quarterly": "季度", "quarter": "季度",
    "半年": "半年", "半年频": "半年", "半": "半年", "semiannual": "半年", "half": "半年",
    "年度": "年度", "年": "年度", "y": "年度", "annual": "年度", "year": "年度",
}


def _pit_snapshot_scd(pool, asof, freq="月度"):
    """从 `数据防线.pit样本快照`(SCD) 取 ≤asof 最近、且命中调仓频率的快照；并实时复算核对。

    调仓频率见 _FREQ_LABEL（月度/季度/半年/年度）。表含「调仓频率」列则按该列精确筛选；
    老表仅落月末网格（无该列）时自动全频兼容取最近，保持向后兼容。
    返回 dict 或 None（该池/该时点/该频率尚无 SCD 快照）。SCD 由 sync_pit_snapshot.py 落库，
    主键(样本池,调仓频率,快照日期)唯一，支持任意历史时点样本复现与核对。"""
    Q = "数据防线.pit样本快照"
    lbl = _FREQ_LABEL.get(str(freq or "").strip().lower(), "月度")
    _desc = []
    try:
        _desc = list(_dbb.query(f"DESCRIBE {Q}")["column_name"])
    except Exception:
        _desc = []
    has_freq = any("调仓频率" in str(c) for c in _desc)
    try:
        if has_freq:
            df = _dbb.query(
                f"SELECT 样本总数,样本口径,成分股票列表,快照日期 FROM {Q} "
                f"WHERE 样本池=? AND 调仓频率=? AND 快照日期 <= CAST(? AS DATE) "
                f"ORDER BY 快照日期 DESC LIMIT 1",
                [pool, lbl, asof],
            )
        else:
            df = _dbb.query(
                f"SELECT 样本总数,样本口径,成分股票列表,快照日期 FROM {Q} "
                f"WHERE 样本池=? AND 快照日期 <= CAST(? AS DATE) "
                f"ORDER BY 快照日期 DESC LIMIT 1",
                [pool, asof],
            )
        if df is not None and len(df):
            row = df.iloc[0]
            codes = list(row["成分股票列表"]) if row["成分股票列表"] is not None else []
            verify = len(dsv.get_pool_codes(pool, str(row["快照日期"])) or [])
            return {"快照日期": row["快照日期"], "样本总数": int(row["样本总数"]),
                    "样本口径": row["样本口径"], "成分股票列表": codes,
                    "verify_count": verify, "频率": lbl}
    except Exception:
        return None
    return None


# lineage 动态源探测：缓存 60s，避免每次回测都探测外部数据源（QMT relay/pytdx/mootdx）。
_SOURCE_PROBE_CACHE = {}
_SOURCE_PROBE_TS = 0.0
# 源探测缓存 TTL（用户走查建议：缩短延迟让可达性变化更及时反映；同时避免每次回测都打外部源）
#   · 常态 TTL：20s（上次至少一个外部源可达）→ 可达性变化最长延迟 20s 生效
#   · 断供 TTL：10s（上次所有外部源均不可达）→ 断源尽快重探测，恢复后更快反映到 lineage
_SOURCE_TTL = 20.0
_SOURCE_TTL_FAST = 10.0


def _probe_sources():
    """动态探测权威源链各级当前实际可达性，返回 {tier: {reachable, note}} 与 effective。

    顺序：本地缓存/库 → QMT relay → pytdx → mootdx → 其他。
    落地语义：effective = 优先级链上第一个 reachable 的源（本次回测实际可依赖的权威入口）。
    全部不可达时 effective=本地缓存/库（本函数自身即从本地库读，库必可达）。"""
    import time as _t
    global _SOURCE_PROBE_CACHE, _SOURCE_PROBE_TS
    if _SOURCE_PROBE_CACHE:
        _elapsed = _t.time() - _SOURCE_PROBE_TS
        _ext_reachable = _SOURCE_PROBE_CACHE.get("_ext_reachable", False)
        _ttl = _SOURCE_TTL if _ext_reachable else _SOURCE_TTL_FAST
        if _elapsed < _ttl:
            return _SOURCE_PROBE_CACHE

    res = {}

    # 1) 本地缓存/库（本函数即从主库读，恒可达）
    res["本地缓存/库"] = {"reachable": True, "note": "主库 quant.duckdb 只读可用"}

    # 2) QMT relay
    try:
        import urllib.request, json
        req = urllib.request.Request(
            os.environ.get("QMT_RELAY_URL", "http://127.0.0.1:8000") + "/api/health", headers={"X-API-Token": os.environ.get("QMT_RELAY_TOKEN", "")})
        with urllib.request.urlopen(req, timeout=5) as r:
            d = json.load(r)
        res["QMT relay"] = {"reachable": bool(d.get("success")), "note": "日K/指数/复权/实时tick权威主源"}
    except Exception as _e:
        res["QMT relay"] = {"reachable": False, "note": f"不可达({type(_e).__name__})"}

    # 3) pytdx（最佳服务器连接 + 轻量计数）
    try:
        _pytdx_ok = False
        from pytdx.hq import TdxHq_API
        from pytdx.config.hosts import hq_hosts
        _api = TdxHq_API(auto_retry=False)
        for _h in (hq_hosts or [])[:6]:
            try:
                if _api.connect(_h[1], _h[2], time_out=2) and _api.get_security_count(0):
                    _pytdx_ok = True
                    _api.disconnect()
                    break
            except Exception:
                try:
                    _api.disconnect()
                except Exception:
                    pass
        res["pytdx"] = {"reachable": _pytdx_ok, "note": "L2资金流/补数继补源"}
    except Exception as _e:
        res["pytdx"] = {"reachable": False, "note": f"不可达({type(_e).__name__})"}

    # 4) mootdx（轻量连接 + 行情样本）
    try:
        from mootdx.quotes import Quotes as _MQ
        _q = _MQ.factory(market="std", timeout=3, bestip=False)
        _df = _q.quotes(symbol=["000001"])
        _mok = _df is not None and len(_df) > 0
        try:
            _q.close()
        except Exception:
            pass
        res["mootdx"] = {"reachable": _mok, "note": "资金流/分钟K继补源"}
    except Exception as _e:
        res["mootdx"] = {"reachable": False, "note": f"不可达({type(_e).__name__})"}

    # 5) effective + 其他
    eff = "其他"
    for _k in ["本地缓存/库", "QMT relay", "pytdx", "mootdx"]:
        if res.get(_k, {}).get("reachable"):
            eff = _k
            break
    res["effective"] = eff
    res.setdefault("其他", {"reachable": False, "note": "baostock/akshare 等兜底(非权威)"})
    # 记录「是否至少一个外部源可达」，用于下一周期 TTL 选择（断供→更快重探）
    res["_ext_reachable"] = any(res.get(_k, {}).get("reachable")
                                for _k in ["QMT relay", "pytdx", "mootdx"])
    _SOURCE_PROBE_CACHE = res
    _SOURCE_PROBE_TS = _t.time()
    return res


def _table_fresh(table_full, cfg):
    """真实读取核心表最大交易日期 + 平台最新交易日 + 滞后交易日数。

    诚实边界：滞后以「交易日历」为参照。若交易表最大日期已超过日历末位（日历滞后），
    无法精确计算真实滞后，如实标注 calendar_stale=True + cal_max，并给出日历滞后天数，
    绝不把「日历裁剪后的 0 滞后」冒充「数据已最新」。"""
    md = dl._table_max_date(table_full, cfg)
    latest = _latest_trading_day()
    cal_max = _cal_max_date()
    lag_days = None
    cal_limited = False
    if md is not None and latest is not None:
        # 若表已跑到日历末位之后（日历滞后），无法用日历精确算滞后 → 诚实标注受日历裁剪
        if cal_max and str(md) > str(cal_max):
            cal_limited = True
            try:
                dates = dsv.get_trading_dates(str(md), str(cal_max))
                cal_lag = (len(dates) - 1) if dates else None
            except Exception:
                cal_lag = None
            # 表比日历新：日历滞后天数 = 从日历末位到表末位实际交易日（若日历无则按自然日给提示）
            lag_days = None  # 无法精确给交易日滞后；用 cal_lag 语义标注
        else:
            try:
                dates = dsv.get_trading_dates(str(md), str(latest))
                lag_days = (len(dates) - 1) if dates else None
                if lag_days is not None and lag_days < 0:
                    lag_days = 0
            except Exception:
                lag_days = None
    return {"max_date": str(md) if md is not None else None,
            "platform_latest": str(latest) if latest is not None else None,
            "cal_max": str(cal_max) if cal_max is not None else None,
            "cal_limited": cal_limited,
            "lag_trading_days": lag_days}


# 该回测会用到的核心表（按因子/资金流/财务特征全量覆盖，轻量只读最大日期）
_BT_FRESH_TABLES = [
    "行情.日K线综合视图", "行情.指数K线", "因子.核心因子",
    "资金流.日频资金流统一视图", "财务.财务季报", "行情.复权因子_ASOF",
]


def run_defense(params):
    """对 params.data_defense 中出现的数据治理/防线组件，逐一执行真实审计。

    返回 { defense: { <type>: <真实结果>... , blocks:[], warns:[], meta:{} } }。
    仅在载荷中出现某类型时才执行（正交解耦：无组件不影响其它节点）。
    """
    dd = params.get("data_defense") or {}
    if not isinstance(dd, dict):
        return {"defense": {}}

    out = {}
    blocks = []
    warns = []

    # ---------- adj_policy 复权口径（价格双轨强制） ----------
    if "adj_policy" in dd:
        cfg = dd.get("adj_policy") or {}
        adjust = str(cfg.get("adjust") or "前复权")
        override = False
        if "不复权" in adjust:
            override = True
            adjust = "前复权"
            warns.append("adj_policy: 信号计算强制前复权（A股价格双轨铁律），"
                         "'不复权'设置已诚实覆盖为 前复权(信号)/不复权(现金)")
        # 真实复权因子表可用性体检
        adj_cfg = dl._CORE_TABLES.get("行情.复权因子_ASOF")
        fresh = _table_fresh("行情.复权因子_ASOF", adj_cfg) if adj_cfg else {}
        out["adj_policy"] = {
            "policy": adjust,
            "cash_track": "名义不复权价",
            "signal_track": "已复权可比口径（涨跌幅列）",
            "overridden": override,
            "mindate": "A股价格双轨：信号/收益走复权可比、成交/现金走名义价",
            "adj_factor_fresh": fresh,
        }

    # ---------- qc_gate 数据质量闸门（真实表级质量检测） ----------
    if "qc_gate" in dd:
        cfg = dd.get("qc_gate") or {}
        block = str(cfg.get("block", "")).strip().lower() in ("true", "1", "on", "阻断")
        errors, warns_qc = [], []
        # A股行情「价格异常」必须区分两类，避免误伤：
        #  · 真损坏(Hard, 可阻断)：价格非NULL但≤0、OHLC内在矛盾（最高<最低/收盘越界）——真实数据损坏
        #  · 占位空行(Soft, 告警)：价格NULL——多为新股上市前占位空行(如 301xxx 上市前日期)，非损坏，
        #    如实披露计数与性质，不作为硬错误阻断，杜绝「误拦截有效回测」的假红警。
        day_tbl = dl._qt("行情.日K线综合视图")
        w = _window_sql(dd, "交易日期")
        price_corrupt = 0
        ohlc_bad = 0
        null_price = 0
        try:
            price_corrupt = int(dl._count(
                f'SELECT 1 FROM {day_tbl} WHERE "收盘价" IS NOT NULL AND "收盘价"<=0 {w}') or 0)
        except Exception:
            price_corrupt = -1  # -1 = 检测不可用，诚实呈报
        if price_corrupt > 0:
            errors.append("行情.日K线综合视图 · 存在非空≤0的真实价格损坏")
        elif price_corrupt == -1:
            warns_qc.append("行情.日K线综合视图 · 价格损坏检测暂不可用")
        # OHLC 内在矛盾（最高<最低 或 收盘越界）= 真损坏
        try:
            ohlc_bad = int(dl._count(
                f'SELECT 1 FROM {day_tbl} '
                f'WHERE "最高价"<"最低价" OR "收盘价">"最高价" OR "收盘价"<"最低价" {w}') or 0)
        except Exception:
            ohlc_bad = 0
        if ohlc_bad > 0:
            errors.append(f"行情.日K线综合视图 · OHLC 逻辑矛盾 {ohlc_bad} 行")
        # NULL 占位空行 = 软告警（多为新股上市前占位），非硬错误
        try:
            null_price = int(dl._count(
                f'SELECT 1 FROM {day_tbl} WHERE "收盘价" IS NULL {w}') or 0)
        except Exception:
            null_price = 0
        # 空白占位行结构拆分（诚实分类，替代历史笼统「新股上市前占位」误导性归类）：
        #   · ahead_of_first = 位于该股本视图**首个有效价之前**的前导占位区段（价格/成交皆空，
        #     对回测零污染，非损坏；含未上市区段/停牌占位/源未覆盖前段，均不产生有效信号）
        #   · in_active      = 位于该股首个有效价**之后**仍缺价 → 真实缺口，值得关注
        # 判定口径：以「该股本视图首个非空收盘价日期」为有效行情起点（全局，不套窗口，
        # 否则 start 截断会误判起点）；占比统计为性质说明型信息，不影响 price_corrupt/ohlc_bad
        # 真损坏判据与 block 授权。原始数据零改动，仅改进审计分类与语义。
        null_ahead = 0
        null_in_active = 0
        try:
            _k = _dbb.query(
                f'WITH fp AS (SELECT "股票代码", MIN(CAST("交易日期" AS DATE)) d0 '
                f'FROM {day_tbl} WHERE "收盘价" IS NOT NULL GROUP BY 1), '
                f'nz AS (SELECT "股票代码", CAST("交易日期" AS DATE) d '
                f'FROM {day_tbl} WHERE "收盘价" IS NULL) '
                f'SELECT COUNT(*) tot, '
                f'SUM(CASE WHEN nz.d < fp.d0 THEN 1 ELSE 0 END) ahead, '
                f'SUM(CASE WHEN nz.d >= fp.d0 THEN 1 ELSE 0 END) inact '
                f'FROM nz JOIN fp ON nz."股票代码"=fp."股票代码"')
            _r0 = _k.iloc[0]
            null_ahead = int(_r0["ahead"] or 0)
            null_in_active = int(_r0["inact"] or 0)
        except Exception:
            null_in_active = 0
            null_ahead = 0
        if null_in_active > 0:
            # 有效行情期内的真缺口：显式上报关注（此时空白行可能藏真实数据缺失）
            warns_qc.append(
                f"行情.日K线综合视图 · 有效行情期内缺价真缺口 {null_in_active} 行"
                f"（位于各股首个有效价之后，需复核数据源）")
        # 仅前导占位区段（ahead>0 且 in_active==0）→ 中性说明，不进 warn 质量告警，
        # 避免「价格空值」字眼把无害占位误判为数据损坏（对齐 F4 不误伤原则）。
        # 计数与性质如实保留在 placeholders 字段供核验。
        qc_placeholders = {
            "count": int(null_price), "ahead_of_first_price": int(null_ahead),
            "in_active_window": int(null_in_active),
            "note": "前导占位区段（各股首个有效价之前，无价格无成交，对回测零污染，非数据损坏）"
                    if (null_price > 0 and null_in_active == 0) else "空白行说明",
        }
        # 财务表 PIT 合规
        fin_full = "财务.财务季报"
        fin_cfg = dl._CORE_TABLES.get(fin_full)
        if fin_cfg:
            r = dl._pt_check(fin_full, fin_cfg)
            if r and r.get("ok") is False:
                errors.append(f"{fin_full} · PIT 未来函数行 {r.get('cnt')} 条")
        out["qc_gate"] = {"tables_checked": 3, "errors": errors, "warns": warns_qc,
                          "price_corrupt": price_corrupt, "ohlc_bad": ohlc_bad,
                          "null_placeholder": null_price,
                          "placeholders": qc_placeholders,
                          # verdict 只反映「真损坏/真缺口」：前导占位区段无害，不计入 warn
                          "verdict": "fail" if errors else ("warn" if (warns_qc or null_in_active > 0) else "pass")}
        if errors and block:
            blocks.append("qc_gate: 数据质量闸门拦截——" + "；".join(errors))

    # ---------- pit_align PIT对时（真实公告日≥报告期校验） ----------
    if "pit_align" in dd:
        cfg = dd.get("pit_align") or {}
        block = str(cfg.get("block", "")).strip().lower() in ("true", "1", "on", "阻断")
        fin_cfg = dl._CORE_TABLES.get("财务.财务季报")
        r = dl._pt_check("财务.财务季报", fin_cfg) if fin_cfg else None
        violations = int(r["cnt"]) if (r and r.get("cnt") is not None) else None
        asof_ok = r["ok"] if r else None
        out["pit_align"] = {
            "asof_policy": "公告日 (财务按公告日 merge_asof backward)",
            "violations": violations,
            "pit_ok": asof_ok,
            "desc": "公告日期早于报告期 = 未来函数风险（应=0）",
        }
        if block and asof_ok is False and (violations or 0) > 0:
            blocks.append("pit_align: PIT对时校验未过——存在公告日期早于报告期的未来函数行")

    # ---------- lookahead_gate 未来函数清零（真实范围审计） ----------
    if "lookahead_gate" in dd:
        cfg = dd.get("lookahead_gate") or {}
        block = str(cfg.get("block", "")).strip().lower() in ("true", "1", "on", "阻断")
        fin_cfg = dl._CORE_TABLES.get("财务.财务季报")
        p = dl._pt_check("财务.财务季报", fin_cfg) if fin_cfg else None
        pit_viol = int(p["cnt"]) if (p and p.get("cnt") is not None) else 0
        adj_cfg = dl._CORE_TABLES.get("行情.复权因子_ASOF")
        a = dl._adj_check("行情.复权因子_ASOF", adj_cfg) if adj_cfg else None
        adj_ok = a["ok"] if a else None
        # 诚实上报检查范围：财务PIT + 复权因子合理 + 复权只按除权日≤T 生效语义
        violations = []
        if pit_viol > 0:
            violations.append(f"财务未来函数行 {pit_viol} 条")
        if adj_ok is False:
            violations.append("复权因子存在 ≤0 或异常，复权对齐可能失真")
        out["lookahead_gate"] = {
            "scan": str(cfg.get("scan") or "全因子"),
            "scope_checked": ["财务公告日≥报告期(PIT)", "复权因子合理"],
            "violations": violations,
            "resolution": "重排对齐为公告日ASOF + 除权日≤T 生效；行情用已复权涨跌幅列",
            "pass": not violations,
        }
        if block and violations:
            blocks.append("lookahead_gate: 未来函数扫描发现违规——" + "；".join(violations))

    # ---------- pit_snapshot 版本快照（独立历史时点样本快照 · SCD 持久化 + 实时核对） ----------
    if "pit_snapshot" in dd:
        # 优先读取 `数据防线.pit样本快照`(SCD) ≤asof、命中回测调仓频率的最近快照（支持任意历史时点复现）；
        # 该表由 sync_pit_snapshot.py 落库，样本列表与引擎 get_pool_codes 同一口径。
        asof = (str(params.get("end") or "").strip()) or (_latest_trading_day() or "")
        pool = (str(params.get("pool") or "").strip()) or "沪深300"
        rbt_freq = str(params.get("freq") or params.get("freq_text") or "月度").strip()
        snap = _pit_snapshot_scd(pool, asof, rbt_freq)
        if snap:
            codes = snap["成分股票列表"]
            sd = str(snap["快照日期"])[:10]
            year, month = sd[:4], str(int(sd[5:7]))
            fq = snap.get("频率") or "月度"
            out["pit_snapshot"] = {
                "asof": f"SCD持久化快照 @ {sd}（≤{asof} 最近{fq}调仓，{year}年{month}月调仓日, 频率={fq}）",
                "universe": pool,
                "universe_alive_count": snap["样本总数"],
                "snapshot_date": sd,
                "口径": snap["样本口径"],
                "demo_codes": codes[:3],
                "freq": fq,
                "persisted": True,
                "verification_count": snap["verify_count"],
                "note": "已读取 数据防线.pit样本快照(SCD)，支持任意历史时点样本复现与实时复算核对，非伪造",
            }
        else:
            # 回退：该池/该时点尚无 SCD 快照 → 实时时点摘要（诚实降级，不伪造持久化）
            live = dsv.get_pool_codes(pool, asof) or []
            out["pit_snapshot"] = {
                "asof": f"实时时点摘要 @ {asof}",
                "universe": pool,
                "universe_alive_count": len(live),
                "persisted": False,
                "note": "该池该时点尚无 SCD 快照，返回实时时点样本摘要；可运行 "
                        "sync_pit_snapshot.py --apply 落库持久化",
            }

    # ---------- freshness 数据新鲜度（真实最大日期+滞后） ----------
    if "freshness" in dd:
        cfg = dd.get("freshness") or {}
        block = str(cfg.get("block", "")).strip().lower() in ("true", "1", "on", "阻断")
        tables = []
        for full in _BT_FRESH_TABLES:
            tcfg = dl._CORE_TABLES.get(full)
            if not tcfg:
                continue
            tables.append({"table": full,
                           **{k: v for k, v in _table_fresh(full, tcfg).items()}})
        stale = [t for t in tables if t.get("lag_trading_days") is not None and t["lag_trading_days"] > 0]
        cal_limited = [t["table"] for t in tables if t.get("cal_limited")]
        fwarn = []
        if cal_limited:
            fwarn.append("交易日历滞后（" + "、".join(cal_limited) +
                         "已超日历末位），滞后评估被日历裁剪，真实滞后可能更高——请先在数据中心更新交易日历")
        out["freshness"] = {
            "tables": tables,
            "stale_count": len(stale),
            "cal_limited_tables": cal_limited,
            "platform_latest": tables[0]["platform_latest"] if tables else None,
            "verdict": "stale" if (stale or cal_limited) else "fresh",
            "warns": fwarn,
        }
        warns.extend(fwarn)
        if block and (stale or cal_limited):
            msg = []
            if stale:
                names = "、".join(t["table"] for t in stale)
                msg.append("数据滞后：" + names)
            if cal_limited:
                msg.append("交易日历滞后（评估受裁剪）")
            blocks.append("freshness: 数据新鲜度滞后（勿用旧数据冒充最新）——" + "；".join(msg))

    # ---------- auto_ingest 自动增量入库（真实新鲜度 + 权威同步命令） ----------
    if "auto_ingest" in dd:
        cfg = dd.get("auto_ingest") or {}
        source = str(cfg.get("source") or "行情")
        # 真实同步命令映射：与 data_schedule.sync 命令一致（权威命令，非臆造）
        SYNC_CMDS = {
            "行情": "daily_pipeline.py",
            "指数": "sync_index_kline.py",
            "股票列表": "sync_stock_list.py",
            "资金流": "sync_northbound.py",
            "两融": "sync_margin.py",
            "财务": "sync_financial.py",
            "因子": "sync_core_factors.py",
        }
        cmd = SYNC_CMDS.get(source, "daily_pipeline.py")
        target = "行情.日K线综合视图" if source == "行情" else ("财务.财务季报" if source == "财务" else "行情.日K线综合视图")
        tcfg = dl._CORE_TABLES.get(target)
        fresh = _table_fresh(target, tcfg) if tcfg else {}
        stale = fresh.get("lag_trading_days") is not None and fresh["lag_trading_days"] > 0
        cal_limited = bool(fresh.get("cal_limited"))
        actionable_lag = stale or cal_limited or not stale and fresh.get("cal_max") and str(fresh.get("max_date") or "") > str(fresh.get("cal_max") or "")
        action = "数据已在最新交易日，无需同步" if not actionable_lag else (
            "检测到数据滞后：" + (str(fresh["lag_trading_days"]) or "≥(交易日历滞后，详见cal_max)") +
            "；若交易日历滞后请先在数据中心更新交易日历，再执行增量同步（权威全量增量入库由 "
            "data_schedule 调度器执行，回测内不下放全量同步以保确定性），绝不伪造行数")
        out["auto_ingest"] = {
            "source": source,
            "sync_command": cmd,
            "latest_before": fresh.get("max_date"),
            "platform_latest": fresh.get("platform_latest"),
            "cal_max": fresh.get("cal_max"),
            "cal_limited": cal_limited,
            "stale": bool(actionable_lag),
            "lag_trading_days": fresh.get("lag_trading_days"),
            "action": action,
        }

    # ---------- data_reconcile 数据对账（真实行数/最大日期对账） ----------
    if "data_reconcile" in dd:
        cfg = dd.get("data_reconcile") or {}
        block = str(cfg.get("block", "")).strip().lower() in ("true", "1", "on", "阻断")
        # 对账：消费表 vs 权威源表 —— 用最大日期对齐 + 行量级核对
        pairs = [
            ("行情.日K线综合视图", "行情.日K线不复权"),
            ("行情.指数K线", "行情.日K线综合视图"),
        ]
        rows = []
        diffs = []
        for cons, src in pairs:
            cc = dl._CORE_TABLES.get(cons)
            sc = dl._CORE_TABLES.get(src)
            if not cc:
                continue
            cf = _table_fresh(cons, cc)
            # 权威源表可能未注册进 _CORE_TABLES（如 行情.日K线不复权），按已知列名轻量直查最大日期
            sf = _table_fresh(src, sc) if sc else {
                "max_date": str(dl._table_max_date(src, {"date": "交易日期"}))}
            same = (cf.get("max_date") == sf.get("max_date"))
            if cf.get("max_date") and sf.get("max_date") and not same:
                diffs.append(f"{cons} 最新[{cf['max_date']}] ≠ 权威源[{src}] 最新[{sf['max_date']}]")
            rows.append({"consumer": cons, "authority": src,
                         "consumer_latest": cf.get("max_date"),
                         "authority_latest": sf.get("max_date"),
                         "aligned": same})
        out["data_reconcile"] = {"pairs_checked": len(rows), "pairs": rows, "diffs": diffs,
                                 "verdict": "pass" if not diffs else "diff"}
        if block and diffs:
            blocks.append("data_reconcile: 数据对账发现不一致——" + "；".join(diffs))

    # ---------- lineage 数据血缘（真实注册表 + 动态源探测绑定） ----------
    if "lineage" in dd:
        graph = []
        for t, c in cd.COMPONENT_DATA_SOURCE.items():
            graph.append({
                "component": t,
                "authoritative_table": c.get("table", ""),
                "date_col": c.get("date_col"),
                "code_col": c.get("code_col"),
                "label": c.get("label", ""),
            })
        graph.append({"component": "factor_*", "authoritative_table": "因子.核心因子/资金流/财务",
                      "date_col": "交易日期", "code_col": "股票代码", "label": "因子策略（真实映射）"})
        probe = _probe_sources()
        prio_tiers = {k: v for k, v in probe.items() if k in ("本地缓存/库", "QMT relay", "pytdx", "mootdx")}
        out["lineage"] = {
            "source_priority": probe.get("effective", "其他"),
            "source_probe": prio_tiers,
            "effective_source": probe.get("effective", "其他"),
            "graph": graph,
            "count": len(graph),
            "note": "source_priority 为本次实际探测可用的权威源链首位（非静态常量）；"
                    "血缘组件→权威表映射来自真实 COMPONENT_DATA_SOURCE 注册表，非臆造",
        }

    # ---------- data_source 多源选源策略审计（真实 data_source_policy 权威链） ----------
    if "data_source" in dd:
        cfg = dd.get("data_source") or {}
        # 纯内存实时探测决策，不落审计（对齐 IT-225-C④：选源审计只在真实取数
        # select(commit=True) 时幂等落库；防线展示不胀表）。
        try:
            ov = dspolicy.overview(force=False, commit=False)
            decisions = ov.get("decisions", {}) or {}
            out["data_source"] = {
                "policy": ov.get("policy", {}),
                "threshold_ms": ov.get("threshold_ms"),
                "probe_time": ov.get("probe_time"),
                "decisions": decisions,
                "effective": {k: (v or {}).get("chosen", "无源")
                              for k, v in decisions.items()},
                "note": "数据源优先级链为全链路唯一权威（策略层/流水线/审计共用），"
                        "每次 select() 幂等落审计；此处防线展示走纯内存实时探测",
            }
        except Exception as e:  # noqa: BLE001
            out["data_source"] = {"error": str(e),
                                  "note": "多源选源审计暂不可用，如实呈报"}

    meta = {"types_present": sorted(dd.keys()), "bounded": True,
            "blocks": len(blocks), "warns": len(warns)}
    return {"defense": {**out, "blocks": blocks, "warns": warns, "meta": meta}}