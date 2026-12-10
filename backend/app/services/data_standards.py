"""数据正常标准 · 四维体检（新鲜度 / 够量 / 回测区间 / 干净度）

背景：过去对「数据正常」只判断「能不能查到数据」（len>0 即正常），太粗。
本模块把「有真实数据源」的 REAL/CALC 组件的数据正常判定升级为四把尺子：

  1. 数据新鲜度   ：相对「平台当前最新数据日期」的滞后天数是否超出容忍窗口
                     （用相对滞后而非绝对距今天数，避免数据仓库整体更新节奏造成的误报）
  2. 数据够量     ：条数 / 覆盖股票数是否达到可用门槛
  3. 回测区间覆盖 ：最早数据能否覆盖回测要求的近 N 年
  4. 数据干净度   ：关键数值列空值率 / 越界比例是否过高（可选，按组件配置）

标准按「组件类别」内置默认阈值，并支持在可写结果库 bt_results.duckdb 中
持久化覆盖（即用户可调整），覆盖值优先于内置默认。
"""
import json
import math
import time
from datetime import datetime, date

import duckdb

from .. import config, db

# ============================================================
# 类别判定与默认标准
# ============================================================
# 平台当前最新数据日期：以最核心、最全、最新的「行情.日K线综合视图」最新日期为准，
# 代表「数据仓库当前更新到的时点」，作为新鲜度判定的相对基准。
PLATFORM_REF_TABLE = "行情.日K线综合视图"
PLATFORM_REF_DATE_COL = "交易日期"

# 组件类别 → 默认标准（fresh 用「相对平台参考的滞后天数」，单位天）
#   fresh_ok      ：滞后 ≤ 该值 → 正常
#   fresh_warn_hi ：滞后 > 该值 → 异常（已过期）；中间为警告（数据滞后）
#   min_rows      ：最低条数（None=不检查）
#   min_codes     ：最低覆盖股票数（None=不检查）
#   span_years    ：回测区间要求覆盖的年数（None=不检查）
CATEGORY_STANDARDS = {
    "行情":   {"fresh_ok": 90,  "fresh_warn_hi": 365, "min_rows": 100000, "min_codes": 1000, "span_years": 7},
    "指数":   {"fresh_ok": 90,  "fresh_warn_hi": 365, "min_rows": 1000,  "min_codes": 5,    "span_years": 7},
    "资金流": {"fresh_ok": 90,  "fresh_warn_hi": 365, "min_rows": 100000, "min_codes": 1000, "span_years": 7},
    "北向":   {"fresh_ok": 90,  "fresh_warn_hi": 365, "min_rows": 1000,  "min_codes": None, "span_years": 7},
    "财务":   {"fresh_ok": 180, "fresh_warn_hi": 365, "min_rows": 100,   "min_codes": 50,   "span_years": 7},
    "宏观":   {"fresh_ok": 120, "fresh_warn_hi": 365, "min_rows": 50,    "min_codes": None, "span_years": 7},
    "事件":   {"fresh_ok": 90,  "fresh_warn_hi": 365, "min_rows": 100,   "min_codes": 50,   "span_years": 7},
    "板块":   {"fresh_ok": None, "fresh_warn_hi": None, "min_rows": 50,  "min_codes": None, "span_years": None},
    "因子":   {"fresh_ok": 90,  "fresh_warn_hi": 365, "min_rows": 100000, "min_codes": 1000, "span_years": 7},
}

# 个别组件按实际数据量覆盖类别默认（type -> 标准字段覆盖）
TYPE_OVERRIDES = {
    # 业绩预告：公告类，量本就小，放宽门槛
    "perf6":   {"min_rows": 50, "min_codes": 50},
    # 涨停板：仅封板日数据，量少但属正常，放宽到 200 只
    "limitup": {"min_rows": 300, "min_codes": 200},
    # ETF：场内 ETF 数量数百只，单日行情，放宽
    "etf":     {"min_rows": 300, "min_codes": 100},
    # 汇率：货币对本身少，放宽
    "fx":      {"min_rows": 30, "min_codes": None},
    # 北向资金：单条时间序列，无股票覆盖维度
    "north":   {"min_rows": 1000, "min_codes": None},
    "northf":  {"min_rows": 1000, "min_codes": None},
    "northt":  {"min_rows": 1000, "min_codes": None},
    # 指数：本就 8 个指数
    "index":   {"min_rows": 1000, "min_codes": 5},
    "timing":  {"min_rows": 1000, "min_codes": 5},
    "macd":    {"min_rows": 1000, "min_codes": 5},
    "rsi":     {"min_rows": 1000, "min_codes": 5},
    "boll":    {"min_rows": 1000, "min_codes": 5},
    # 宏观个股维度的板块资金流：按行统计
    "industryflow": {"min_rows": 30, "min_codes": None},
    "sectfund":     {"min_rows": 30, "min_codes": None},
    "rotate":       {"min_rows": 30, "min_codes": None},
}

# 干净度检查（可选）：type -> [{col, min, max}]，col 缺失或越界比例超阈值即警告
# 仅对数值型关键列配置，避免对无统一数值列的表误报。
# 注意：日K线的「涨跌幅」存的是百分数（正常范围约 -20~+20，非 ±0.21 小数）。
CLEAN_CHECKS = {
    "data": [{"col": "收盘价", "min": 0, "max": None}, {"col": "涨跌幅", "min": -21, "max": 21}],
    "flow": [{"col": "主力净流入", "min": None, "max": None}],
    "margin": [{"col": "融资余额", "min": 0, "max": None}],
    "margint": [{"col": "融资余额", "min": 0, "max": None}],
    "north": [{"col": "净流入", "min": None, "max": None}],
}
# 干净度阈值：空值率 / 越界比例超过即警告
CLEAN_NULL_RATE = 0.30     # 空值率 > 30% 警告
CLEAN_OUTLIER_RATE = 0.05  # 越界比例 > 5% 警告


def _category(cfg):
    """根据数据源表名推断组件类别。"""
    tbl = (cfg.get("table") or "").replace(" ", "")
    # 宏观关键词优先：避免「采购经理指数/居民消费价格指数」等宏观表被下面的"指数"误判
    for kw in ("利率", "采购经理", "居民消费", "货币供应", "工业增加", "汇率", "宏观"):
        if kw in tbl:
            return "宏观"
    if "因子" in tbl:
        return "因子"
    if "财务" in tbl:
        return "财务"
    if "北向" in tbl:
        return "北向"
    if "板块" in tbl:
        return "板块"
    if "融资融券" in tbl:
        return "资金流"
    if "资金流" in tbl:
        return "资金流"
    if "指数" in tbl:
        return "指数"
    if "日K线" in tbl:
        return "行情"
    if "事件" in tbl:
        return "事件"
    if tbl.startswith("行情."):
        return "行情"
    return "行情"


def _merge_std(cat, type_key):
    """类别默认 + 类型覆盖 => 该组件的最终标准。"""
    std = _category_defaults(cat)
    if type_key in TYPE_OVERRIDES:
        std.update(TYPE_OVERRIDES[type_key])
    return std


# ============================================================
# 阈值持久化（bt_results.duckdb，可调）
# ============================================================
# 类别默认标准持久化在数据库中的 type_key 前缀。
# 目的：把「判断标准」本身也写进 bt_results.duckdb（而非只存在于代码），
# 前端可读取展示，且用户改过类别默认后后端判定即以库内值为准。
_DEF_PREFIX = "__DEFAULT__:"


def _ensure_table(con):
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 组件数据标准 (
            type_key   VARCHAR PRIMARY KEY,
            类别       VARCHAR,
            标准JSON   VARCHAR
        )
        """
    )


def _seed_defaults(con):
    """把内置类别默认标准持久化进 bt_results.duckdb（幂等：已存在不强写）。
    这样「判断标准」也写在数据库里，即使后续改代码也不覆盖已入库的默认值。"""
    for cat, std in CATEGORY_STANDARDS.items():
        key = _DEF_PREFIX + cat
        con.execute(
            "INSERT INTO 组件数据标准 (type_key, 类别, 标准JSON) VALUES (?, ?, ?) "
            "ON CONFLICT (type_key) DO NOTHING",
            [key, cat, json.dumps(std, ensure_ascii=False)],
        )
    con.commit()


def _bt_conn():
    con = db.bt_conn()
    _ensure_table(con)
    _seed_defaults(con)
    return con


# ============================================================
# 标准读取：缓存 + 只读连接（消除"每个组件开一次可写连接+写库"风暴）
# ============================================================
# 历史教训：过去 get_category_defaults/get_overrides 每次调用都会用可写连接
# bt_conn() 重新打开 bt_results.duckdb 并 _seed_defaults 执行写（DDL+INSERT+commit）。
# 而 get_all_standards()/evaluate() 又对每个组件各调一次 -> 77 个组件 = 77 次
# 写锁+新建可写连接+commit 的重复开销；并发请求（standards + categories + overview…）
# 抢同一把写锁做昂贵 fallback，导致接口间歇性挂起、整页 Promise.all 被拖死。
# 修复：读路径走"短期缓存 + 只读连接"，写路径才走写锁；只在启动/写时 seed。
_STD_READ_TTL = 5.0          # 标准数据读取缓存秒数
_stds_cache = {"v": None, "t": 0.0}


def _bt_try(func, attempts=3):
    """结果库读取重试（紧接写后读撞同进程文件锁/可见性滞后时退避重试）。"""
    last = None
    for i in range(attempts):
        try:
            return func()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(0.15 * (i + 1))
    raise last


def _read_all_standards():
    """一次性从结果库读出「类别默认 + 用户覆盖」两组标准，返回 (defaults, overrides)。"""
    def _do():
        # 读走可写连接（IT-247-E：同进程内统一 read_only=False 配置，禁止与写方混用
        # read_only=True/False，否则报 different configuration）。纳入写锁与写路径串行。
        with db.dbc_write_lock:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                rows = con.execute(
                    "SELECT type_key, 标准JSON FROM 组件数据标准"
                ).df().to_dict("records")
            finally:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass
        defaults, overrides = {}, {}
        for r in rows:
            try:
                parsed = json.loads(r["标准JSON"])
            except Exception:  # noqa: BLE001
                continue
            k = str(r["type_key"])
            if k.startswith(_DEF_PREFIX):
                defaults[k[len(_DEF_PREFIX):]] = parsed
            else:
                overrides[k] = parsed
        return defaults, overrides

    try:
        return _bt_try(_do)
    except Exception:  # noqa: BLE001
        return {}, {}


def _stds():
    """带 TTL 的标准缓存（默认+覆盖一起读一次）。"""
    now = time.time()
    if _stds_cache["v"] is None or (now - _stds_cache["t"]) > _STD_READ_TTL:
        d, o = _read_all_standards()
        _stds_cache["v"] = {"defaults": d, "overrides": o}
        _stds_cache["t"] = now
    return _stds_cache["v"]


def _invalidate_std_cache():
    _stds_cache["v"] = None
    _stds_cache["t"] = 0.0


def get_category_defaults():
    """读取持久化在数据库里的类别默认标准（__DEFAULT__:<类别> -> std）。"""
    try:
        return dict(_stds()["defaults"])
    except Exception:  # noqa: BLE001
        return {}


def _category_defaults(cat):
    """类别基准标准：优先数据库持久化的默认，否则回退内置常量。"""
    db_def = get_category_defaults().get(cat)
    if db_def:
        return dict(db_def)
    return dict(CATEGORY_STANDARDS.get(cat, CATEGORY_STANDARDS["行情"]))


def get_overrides():
    """读取用户对标准的覆盖（type -> 标准字段覆盖）；排除内置默认行。"""
    try:
        return dict(_stds()["overrides"])
    except Exception:  # noqa: BLE001
        return {}


def seed_standards():
    """启动/写路径时确保默认标准已持久化（幂等），并失效读取缓存。"""
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            _ensure_table(con)
            _seed_defaults(con)
        finally:
            con.close()
    _invalidate_std_cache()


def save_override(type_key, overrides):
    """保存/更新某组件的标准覆盖（UPSERT）。"""
    # 写标准覆盖，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
    with db.dbc_write_lock:
        cat = _category({"table": _table_of(type_key)})
        con = _bt_conn()
        try:
            con.execute(
                """
                INSERT INTO 组件数据标准 (type_key, 类别, 标准JSON) VALUES (?, ?, ?)
                ON CONFLICT (type_key) DO UPDATE SET 标准JSON = excluded.标准JSON
                """,
                [type_key, cat, json.dumps(overrides, ensure_ascii=False)],
            )
            con.commit()
            _invalidate_std_cache()
            return {"ok": True, "type_key": type_key, "overrides": overrides}
        finally:
            con.close()


def clear_override(type_key):
    """清除某组件的标准覆盖（恢复类别默认）。"""
    # 写标准覆盖，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
    with db.dbc_write_lock:
        con = _bt_conn()
        try:
            con.execute("DELETE FROM 组件数据标准 WHERE type_key = ?", [type_key])
            con.commit()
            _invalidate_std_cache()
            return {"ok": True, "type_key": type_key}
        finally:
            con.close()


_TABLE_CACHE = {}


def _table_of(type_key):
    """type -> 表名（懒加载 COMPONENT_DATA_SOURCE，避免循环依赖）。"""
    if type_key in _TABLE_CACHE:
        return _TABLE_CACHE[type_key]
    from . import component_data as cd
    cfg = cd.COMPONENT_DATA_SOURCE.get(type_key) or {}
    _TABLE_CACHE[type_key] = cfg.get("table", "")
    return _TABLE_CACHE[type_key]


def get_effective_standard(type_key):
    """获取某组件的最终生效标准（内置默认 + 用户覆盖）。"""
    cat = _category({"table": _table_of(type_key)})
    std = _category_defaults(cat)
    if type_key in TYPE_OVERRIDES:
        std.update(TYPE_OVERRIDES[type_key])
    user = get_overrides().get(type_key)
    if user:
        std.update(user)
    return {"type_key": type_key, "category": cat, "std": std}


_all_std = None


def get_all_standards():
    """返回全部（有真实数据源）组件的生效标准，前端用于展示/调整。"""
    # 一次取默认+覆盖（走缓存/只读），后续都在内存里拼，避免每个组件重复开库
    defaults = get_category_defaults()
    over = get_overrides()
    from . import component_data as cd
    out = {}
    for t, cfg in cd.COMPONENT_DATA_SOURCE.items():
        if cfg.get("kind") not in ("REAL", "CALC"):
            continue
        cat = _category(cfg)
        std = dict(defaults.get(cat, CATEGORY_STANDARDS.get(cat, CATEGORY_STANDARDS["行情"])))
        if t in TYPE_OVERRIDES:
            std.update(TYPE_OVERRIDES[t])
        if t in over:
            std.update(over[t])
        out[t] = {
            "type_key": t, "category": cat, "label": cfg.get("label", t),
            "std": std, "overridden": t in over,
        }
    return out


# ============================================================
# 平台参考最新日期（缓存）
# ============================================================
_platform_latest = None


def platform_latest_date():
    """平台当前最新数据日期（以行情综合视图为准，缓存）。"""
    global _platform_latest
    if _platform_latest is not None:
        return _platform_latest
    try:
        r = db.query_one(
            f'SELECT MAX(CAST("{PLATFORM_REF_DATE_COL}" AS VARCHAR)) AS mx '
            f"FROM {PLATFORM_REF_TABLE}"
        )
        _platform_latest = _parse_date((r or {}).get("mx"))
    except Exception:
        _platform_latest = date.today()
    return _platform_latest


def _parse_date(s):
    """把 'YYYY-MM-DD...' 解析为 date，失败返回 None。"""
    if not s:
        return None
    try:
        s = str(s)
        return date(int(s[:4]), int(s[5:7]), int(s[8:10]))
    except Exception:
        return None


# ============================================================
# 四维评估
# ============================================================
def _eval_fresh(cat, std, latest_d, platform_d):
    """新鲜度：返回 (status, msg)。latest_d 为组件最新日期。"""
    fok, fhi = std.get("fresh_ok"), std.get("fresh_warn_hi")
    if not latest_d or fok is None:
        return ("ok", "无日期列，不纳入新鲜度判定")
    lag = (platform_d - latest_d).days if platform_d and latest_d else 0
    if lag <= fok:
        return ("ok", f"数据新鲜 · 平台最新 {platform_d}，该组件 {latest_d}，滞后 {lag} 天")
    if lag <= fhi:
        return ("warn", f"数据滞后 · 平台最新 {platform_d}，该组件 {latest_d}，滞后 {lag} 天，建议尽快更新")
    return ("err", f"数据已过期 · 平台最新 {platform_d}，该组件 {latest_d}，已滞后 {lag} 天，当前数据不可信")


def _eval_volume(cat, std, summary, t):
    """够量：返回 (status, msg)。"""
    mr, mc = std.get("min_rows"), std.get("min_codes")
    if mr is None and mc is None:
        return ("ok", "未配置够量门槛")
    cnt = summary.get("count") or summary.get("rows") or 0
    codes = summary.get("stocks")
    msgs = []
    if mr is not None:
        if cnt < mr:
            return ("warn", f"数据量不足 · 仅 {cnt} 条，低于门槛 {mr} 条")
        msgs.append(f"{cnt} 条")
    if mc is not None:
        if codes is None or codes < mc:
            return ("warn", f"覆盖不足 · 仅 {codes} 只，低于门槛 {mc} 只")
        msgs.append(f"覆盖 {codes} 只")
    return ("ok", "数据量充足 · " + " · ".join(msgs))


def _eval_span(cat, std, earliest_d, today):
    """回测区间覆盖：返回 (status, msg)。"""
    sy = std.get("span_years")
    if sy is None or not earliest_d:
        return ("ok", "无日期列，不纳入区间判定")
    try:
        cutoff = date(today.year - sy, today.month, today.day)
    except Exception:
        cutoff = date(today.year - sy, 1, 1)
    if earliest_d <= cutoff:
        return ("ok", f"覆盖回测区间 · 最早 {earliest_d}（回测要求近 {sy} 年）")
    return ("warn", f"区间覆盖不足 · 最早 {earliest_d}，晚于回测要求近 {sy} 年的起点，无法拉长回测区间")


def _eval_clean(t, df, sample_cols):
    """干净度（可选）：返回 (status, msg)。"""
    checks = CLEAN_CHECKS.get(t)
    if not checks or df is None or len(df) == 0:
        return ("ok", "未配置干净度检查")
    all_warn = []
    for c in checks or []:
        col = c.get("col")
        if col not in df.columns:
            continue
        col_d = df[col]
        total = len(col_d)
        try:
            null_n = int(col_d.isna().sum())
        except Exception:
            null_n = 0
        if total and null_n / total > CLEAN_NULL_RATE:
            all_warn.append(f"列「{col}」空值率 {null_n / total:.0%} 过高")
        lo, hi = c.get("min"), c.get("max")
        if (lo is not None or hi is not None) and total:
            try:
                num = col_d.apply(lambda x: isinstance(x, (int, float)) and not pd_isna(x))
                vals = [float(x) for x, ok in zip(col_d, num) if ok and x is not None]
                bad = 0
                for v in vals:
                    if (lo is not None and v < lo) or (hi is not None and v > hi):
                        bad += 1
                if vals and bad / len(vals) > CLEAN_OUTLIER_RATE:
                    all_warn.append(f"列「{col}」越界值占比 {bad / len(vals):.0%} 过高")
            except Exception:
                pass
    if all_warn:
        return ("warn", "数据异常 · " + "；".join(all_warn))
    return ("ok", "数据干净 · 关键列无明显空值/越界")


def pd_isna(v):
    try:
        import pandas as pd
        return bool(pd.isna(v))
    except Exception:
        return v is None


_STATUS_WEIGHT = {"ok": 0, "warn": 1, "err": 2}

# ============================================================
# 每维优化建议（股民看得懂的话），供前端悬停提示
# ============================================================
_DIM_SUG = {
    "新鲜度": "该数据源滞后于平台最新数据，最新信号/择时/回测会滞后失真。建议尽快把数据更新到最新交易日，再参考结论。",
    "够量": "数据量或覆盖股票数不足，回测样本太少结论不可信。建议接入更全的历史行情或扩大股票池覆盖，再跑策略验证。",
    "回测区间": "数据起点太晚，拉不回真实的长周期表现。建议接入更早的历史数据，覆盖回测要求的近N年再对比。",
    "干净度": "关键列存在空值或异常值，会影响因子计算与回测准确性。建议清洗该列数据后再使用。",
    "数据连通": "数据连通异常：读不到该组件的真实数据，回测会停住。建议确认后端已启动、该组件实例已注册、数据源表存在且可查询。",
    "源码/实现": "组件实现存在报错或逻辑不完整，结果不可信。建议修复或补齐后端实现逻辑。",
    "端口注册": "组件未登记标准端口，无法拖入画布与其他模块连线。建议在端口注册表登记。",
    "是否进回测": "该组件未纳入回测参与清单，看不到它真实跑出的收益与风险。建议纳入回测清单。",
}


def suggestion_for(dim, status):
    """按维度+状态返回优化建议文案。"""
    if status in ("ok", "是"):
        return "该维度体检正常，数据可信，可直接用于回测与实盘决策。"
    return _DIM_SUG.get(dim, "建议按体检提示逐项排查并修复后再使用。")


def clean_agg(t, cfg):
    """轻量「干净度」聚合检查：不拉全表，仅对配置了检查的列跑聚合 SQL。

    与 _eval_clean 判定口径一致（空值率/越界率阈值相同），
    供概览接口在不加载全量的前提下给出与「检测真实数据」完全一致的干净度结论。
    返回 (status, msg)。
    """
    checks = CLEAN_CHECKS.get(t)
    table = (cfg or {}).get("table")
    if not checks or not table:
        return ("ok", "未配置干净度检查")
    warns = []
    for c in checks:
        col = c.get("col")
        lo, hi = c.get("min"), c.get("max")
        try:
            r = db.query_one(
                f'SELECT COUNT(*) total, SUM(CASE WHEN "{col}" IS NULL THEN 1 ELSE 0 END) n '
                f"FROM {table}"
            )
            total = int(r["total"]) if r else 0
            null_n = int(r["n"]) if r and r["n"] is not None else 0
            if total and null_n / total > CLEAN_NULL_RATE:
                warns.append(f"列「{col}」空值率 {null_n / total:.0%} 过高")
            if (lo is not None or hi is not None) and total:
                conds = []
                if lo is not None:
                    conds.append(f'"{col}" < {lo}')
                if hi is not None:
                    conds.append(f'"{col}" > {hi}')
                r2 = db.query_one(
                    f"SELECT COUNT(*) o FROM {table} WHERE " + " OR ".join(conds)
                )
                o = int(r2["o"]) if r2 else 0
                vals = total - null_n
                if vals and o / vals > CLEAN_OUTLIER_RATE:
                    warns.append(f"列「{col}」越界值占比 {o / vals:.0%} 过高")
        except Exception:  # noqa: BLE001
            continue
    if warns:
        return ("warn", "数据异常 · " + "；".join(warns))
    return ("ok", "数据干净 · 关键列无明显空值/越界")


def evaluate(t, cfg, df, summary, earliest_d, latest_d, clean=None):
    """对单个 REAL/CALC 组件做四维体检。

    参数：
      t         组件 type
      cfg       组件数据源配置
      df        已查出的数据（干净度无 clean 参数时用于 df 检查）
      summary   已有摘要（count/rows/stocks/date_range）
      earliest_d 最早日期(date)
      latest_d   最新日期(date)
      clean     (status,msg) 预先算好的干净度结论；为 None 时回退到 df 检查

    返回：
      {checks:[{dim,status,msg,sug}], overall}
    """
    cat = _category(cfg)
    std = _category_defaults(cat)
    if t in TYPE_OVERRIDES:
        std.update(TYPE_OVERRIDES[t])
    user = get_overrides().get(t)
    if user:
        std.update(user)

    plat = platform_latest_date()
    today = date.today()

    checks = []
    # 1 新鲜度
    st, msg = _eval_fresh(cat, std, latest_d, plat)
    checks.append({"dim": "新鲜度", "status": st, "msg": msg,
                   "sug": suggestion_for("新鲜度", st)})
    # 2 够量
    st, msg = _eval_volume(cat, std, summary, t)
    checks.append({"dim": "够量", "status": st, "msg": msg,
                   "sug": suggestion_for("够量", st)})
    # 3 回测区间
    st, msg = _eval_span(cat, std, earliest_d, today)
    checks.append({"dim": "回测区间", "status": st, "msg": msg,
                   "sug": suggestion_for("回测区间", st)})
    # 4 干净度：优先用外部算好的聚合结论（保证与概览/审计同标准）
    if clean is not None:
        st, msg = clean
    else:
        st, msg = _eval_clean(t, df, [])
    checks.append({"dim": "干净度", "status": st, "msg": msg,
                   "sug": suggestion_for("干净度", st)})

    overall = "ok"
    for c in checks:
        w = _STATUS_WEIGHT.get(c["status"], 0)
        if w > _STATUS_WEIGHT[overall]:
            overall = c["status"]
    return {"checks": checks, "overall": overall, "category": cat, "std": std}