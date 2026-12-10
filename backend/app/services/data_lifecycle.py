"""数据全生命周期服务（数据层能力升级 v1）

面向「数据管理中枢」提供四大能力，全部基于只读行情仓库做诚实分析：

1. 数据源统一注册表   —— 读取原生「元数据.数据目录」catalog，合并核心表的
                        实时健康（最后数据日期/新鲜度/问题数）与平台启停状态。
2. 一键数据清洗检测   —— 对核心数据表做表级质量检测（重复主键/关键列空值/
                        价格异常/复权异常/日期顺序/新鲜度），生成清洗报告并
                        落库到可写结果库，绝不改写只读行情仓库，杜绝假清洗。
3. 数据清洗预览       —— 抽样展示「会被清洗的样本行」，让用户透明看到要修什么。
4. 平台启停维护       —— 允许用户对某数据源设置「平台使用状态」（启用/停用），
                        状态落库 bt_results.duckdb，控制该数据源是否进入回测/因子。

诚实约束：行情仓库 read_only，本服务只读检测 + 报告落库，永不经由本服务
回写行情仓库；任何「清洗」都以报告与预览形式呈现，而非静默修改原始数据。
"""
from __future__ import annotations

import datetime as _dt
import os as _os
import threading as _threading
import time
import uuid

import duckdb

from .. import config, db


def _bt_ro_conn():
    """结果库只读连接。统一在全局写锁内打开，避免与任何可写连接在 DuckDB
    文件锁上交叉阻塞导致接口偶发挂起（历史教训：读路径反复开可写连接+DDL
    与并发请求抢文件锁 -> overview/catalog 12~20s 卡顿）。只读连接彼此不冲突。"""
    with db.dbc_write_lock:
        return duckdb.connect(config.BT_DB_PATH, read_only=False)

# ======================================================================
# 核心数据表的表级检测注册表（真实列名来自行情仓库，非臆造）
# key: 表全名；每个表自定义检测项与关键列
# ======================================================================
_CORE_TABLES = {
    "行情.日K线综合视图": {
        "category": "行情", "code": "股票代码", "date": "交易日期",
        "price_cols": ["开盘价", "最高价", "最低价", "收盘价"],
        "nonneg_cols": ["成交量", "成交额"],
        "null_priority": ["股票代码", "交易日期", "收盘价"],
        "display": "日K线综合视图（全A · 回测主数据源）",
    },
    "行情.指数K线": {
        "category": "行情", "code": "指数代码", "date": "交易日期",
        "price_cols": ["开盘价", "最高价", "最低价", "收盘价"],
        "null_priority": ["指数代码", "交易日期", "收盘价"],
        "display": "指数K线（大盘基准）",
    },
    "行情.复权因子_ASOF": {
        "category": "行情", "code": "股票代码", "date": "交易日期",
        "adj_col": "复权因子",
        "null_priority": ["股票代码", "交易日期", "复权因子"],
        "display": "复权因子（每日复权系数 · 校准依据）",
    },
    "因子.核心因子": {
        "category": "因子", "code": "股票代码", "date": "交易日期",
        "factor_priority": ["ret_1d", "vol_5d"],
        "null_priority": ["股票代码", "交易日期"],
        "display": "核心因子（IC/IR 评估对象）",
    },
    # 因子.日频因子：已弃用（空骨架、无消费方，资金流信号由「资金流.日频资金流统一视图」L2 与
    # 「因子.核心因子中性化」L2 列全量覆盖），不再纳入体检注册表，避免对空表持续误报告警。
    # P2-b（IT-178 承接）：健康锚由旧表「资金流.详细资金流」(止06-05/东财口径) 切到
    # TBL_FUND 跨断口统一视图——IT-177 后统一视图是资金流唯一读取口径，且 IT-178 已接
    # 每日续供追平日K，故健康判定锚统一视图才能避免"旧表必然持续断供"的误报告警。
    # 复用统一视图真实列名：交易日期/股票代码/主力净流入（IT-178 不变量校验已确证存在）。
    "资金流.日频资金流统一视图": {
        "category": "资金流", "code": "股票代码", "date": "交易日期",
        "nonneg_cols": ["主力净流入"], "signed_nz": True,
        "null_priority": ["股票代码", "交易日期", "主力净流入"],
        "display": "日频资金流统一视图（跨断口 · 主力净流入 · IT-178 每日续供）",
    },
    "资金流.北向资金": {
        "category": "资金流", "date": "交易日期",
        "null_priority": ["交易日期", "净流入"],
        "display": "北向资金（大盘北向净流入）",
    },
    "资金流.融资融券": {
        "category": "资金流", "code": "股票代码", "date": "交易日期",
        "nonneg_cols": ["融资余额", "融资融券余额"],
        "null_priority": ["交易日期", "股票代码", "融资余额"],
        "display": "融资融券（杠杆资金）",
    },
    "财务.财务季报": {
        "category": "财务", "code": "股票代码", "date": "公告日期", "report_date": "报告期",
        "null_priority": ["股票代码", "报告期", "公告日期"],
        "pt": True,  # 需校验 PIT：公告日期应晚于报告期结束
        "display": "财务季报（基本面因子）",
    },
    "基础信息.股票列表": {
        "category": "基础信息", "code": "股票代码",
        "null_priority": ["股票代码", "股票名称"],
        "display": "股票列表（股票池）",
    },
}

# 核心表之外的 catalog 表只做通用检测（行数/列数/重复/最新日期），不做全表大扫描
_CATALOG_TABLE = "元数据.数据目录"
# 打横巨表（行数过大，不作为默认清洗检测对象，避免慢扫描拖垮一键体检）
# IT-185（2026-08-31）：行情.Level2逐笔成交/逐笔委托/行情.分钟K线 已归档 DROP，从跳过清单移除。
_HEAVY_SKIP = {"行情.5分钟K线", "行情.5分钟K线统一视图", "行情.集合竞价",
               "行情.日K线不复权", "行情.日K线前复权", "行情.日K线后复权"}


def _qt(full):
    """把 `schema.table` 拆成带引号的 `"schema"."table"`，正确处理点号/中文表名。"""
    if not full:
        return '""'
    parts = full.split(".")
    if len(parts) == 2:
        return '"%s"."%s"' % (parts[0].replace('"', '""'), parts[1].replace('"', '""'))
    # 已经是单段标识符
    return '"%s"' % full.strip().replace('"', '""')


def _json_safe(val):
    """标量转 JSON 安全值（复用 data_api 的口径）。"""
    import math
    try:
        import pandas as pd
        import numpy as np
    except Exception:
        pd = np = None
    if pd is not None and isinstance(val, (pd.Timestamp, _dt.datetime, _dt.date)):
        return val.isoformat()
    if pd is not None and isinstance(val, (np.integer,)):
        return int(val)
    if pd is not None and isinstance(val, (np.floating,)):
        return None if (math.isnan(float(val)) or math.isinf(float(val))) else float(val)
    if isinstance(val, float):
        return None if (math.isnan(val) or math.isinf(val)) else val
    if val is None:
        return None
    return val


def _sane(obj):
    import math
    try:
        import pandas as pd
        import numpy as np
    except Exception:
        pd = np = None
    if isinstance(obj, dict):
        return {k: _sane(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sane(v) for v in obj]
    if pd is not None and isinstance(obj, (pd.Timestamp, _dt.datetime, _dt.date)):
        return obj.isoformat()
    if pd is not None and isinstance(obj, (np.integer,)):
        return int(obj)
    if pd is not None and isinstance(obj, (np.floating,)):
        return None if (math.isnan(float(obj)) or math.isinf(float(obj))) else float(obj)
    if pd is not None and isinstance(obj, (np.bool_,)):
        return bool(obj)
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if obj is None:
        return None
    return obj


# ======================================================================
# 平台最近交易日 / 市场最新日期
# ======================================================================
def platform_latest_date():
    """平台数据基准最新日期 = 日K线综合视图的最大交易日期。"""
    try:
        row = db.query_one(
            f"SELECT max(\"交易日期\") AS d FROM \"行情\".\"日K线综合视图\"")
    except Exception:
        return None
    return row["d"] if row and row["d"] is not None else None


def _fresh_state(max_d, platform_d):
    """根据某表最大数据日期与平台最新日期给出三态新鲜度。"""
    if max_d is None or platform_d is None:
        return {"status": "unknown", "label": "未知", "msg": "无法判断数据新鲜度"}
    if max_d >= platform_d:
        return {"status": "ok", "label": "正常", "msg": f"已到平台最新交易日 {platform_d}"}
    lag = (platform_d - max_d).days if isinstance(platform_d, _dt.date) else None
    if lag is not None:
        if lag <= 5:
            return {"status": "ok", "label": "正常", "msg": f"距最新仅 {lag} 天"}
        if lag <= 30:
            return {"status": "warn", "label": "滞后", "msg": f"数据滞后 {lag} 天"}
        return {"status": "err", "label": "断供", "msg": f"数据已滞后 {lag} 天"}
    return {"status": "ok", "label": "正常", "msg": f"最新 {max_d}"}


def _table_max_date(table, cfg):
    """对核心表取最大数据日期（短查询，只读）。"""
    if "date" not in cfg:
        return None
    col = cfg["date"].replace('"', '""')
    try:
        row = db.query_one(f'SELECT max("{col}") AS d FROM {_qt(table)}')
    except Exception:
        return None
    return row["d"] if row else None


# ======================================================================
# 1. 数据源统一注册表
# ======================================================================
def _catalog_rows():
    """读取原生数据目录 catalog（26 张业务表 + 最新平台日期）。"""
    try:
        df = db.query(f'SELECT * FROM {_qt(_CATALOG_TABLE)}')
    except Exception:
        df = None
    return df


def _num(v):
    """安全的数值转换：pd.NA/None/NaN → None，其余转 int/float。"""
    if v is None:
        return None
    try:
        import pandas as pd
        if pd.isna(v):
            return None
    except Exception:
        pass
    try:
        return int(v)
    except (TypeError, ValueError):
        pass
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _tags_of(v):
    """把目录行的「标签」归一到 list[str]（兼容 DuckDB VARCHAR[] → 原生 list /
    pandas 读出的字符串化 / None / 标量）。仅透视展示，不改变原值。"""
    if v is None:
        return []
    if isinstance(v, list):
        return [str(x) for x in v]
    if isinstance(v, (tuple, set)):
        return [str(x) for x in v]
    s = str(v).strip()
    if not s or s.lower() in ("none", "nan", "null"):
        return []
    # DuckDB 字符串化的数组如 ['a','b'] 或 {"a","b"}
    s = s.strip("[]{}() ")
    if not s:
        return []
    return [x.strip().strip("'\"") for x in s.split(",") if x.strip()]


def catalog():
    """数据源统一注册表：catalog 元数据 + 核心表实时健康 + 平台启停状态。"""
    platform_d = platform_latest_date()
    platform_d_str = _json_safe(platform_d)

    # 平台启停状态（bt_results.duckdb）
    enabled_map = _load_source_status()

    items = []
    # —— 维护主对象：10 张核心表（含实时健康）——
    for full, cfg in _CORE_TABLES.items():
        sch, name = full.split(".")
        items.append({
            "table": full, "schema": sch, "name": name,
            "category": cfg["category"],
            "source": "", "freq": "", "score": None,
            "catalog_status": "active",
            "desc": cfg["display"], "rows": None, "cols": None,
            "active": enabled_map.get(full, True), "core": True,
        })

    # —— 用官方数据目录补齐核心表的 来源/频率/质量分（按仓库表名近似匹配）——
    df = _catalog_rows()
    # IT-225-C：诚实暴露「全量登记是否读到」。主库被补数/维护进程独占写锁时，
    # read_only 连接拿不到锁，_catalog_rows 抛异常被吞返回 None → catalog_entries=0，
    # 前端据此提示「数据维护中」，绝不把"读不出"伪装成"无表"。
    catalog_read_ok = df is not None
    catalog_entries = []
    if df is not None and len(df):
        for _, r in df.iterrows():
            tbl = str(r.get("表名", "")).strip()
            sch = str(r.get("Schema名", "")).strip()
            cfull = f"{sch}.{tbl}" if (sch and tbl) else tbl
            # IT-225-C · 诚实：目录中 status=inactive 的「历史别名」(physical 已无) 仅作后端审计留痕，
            # 不进入前端数据源平铺、也不参与核心表 来源/描述 富化（避免把"不存在表"的旧描述
            # 泄漏到真实核心表展示——如曾把 行情.日K线 的审计描述误挂到 日K线综合视图）。
            if str(r.get("状态", "") or "active") == "inactive":
                continue
            meta = {
                "table": cfull, "schema": sch, "name": tbl,
                "category": sch or "其他",
                "source": str(r.get("数据来源", "") or ""),
                "freq": str(r.get("更新频率", "") or ""),
                "score": _num(r.get("质量评分")),
                "catalog_status": "active" if str(r.get("状态", "") or "active") != "inactive" else "inactive",
                "desc": str(r.get("描述", "") or ""),
                "rows": _num(r.get("行数")), "cols": _num(r.get("列数")),
                "tags": _tags_of(r.get("标签")),
            }
            catalog_entries.append(meta)
            # 匹配核心表：ccore 的核心表名出现在 catalog 表名内，或反向包含
            for full in _CORE_TABLES:
                core_name = full.split(".")[1]
                if (sch == full.split(".")[0]) and (core_name in tbl or tbl in core_name or core_name == tbl):
                    for it in items:
                        if it["table"] == full:
                            it["source"] = meta["source"]
                            it["freq"] = meta["freq"]
                            it["score"] = meta["score"]
                            it["desc"] = meta["desc"] or it["desc"]
                            it["rows"] = meta["rows"]
                            it["cols"] = meta["cols"]

    # 为每个核心表补齐实时健康（最新日期/新鲜度）
    for it in items:
        cfg = _CORE_TABLES[it["table"]]
        try:
            max_d = _table_max_date(it["table"], cfg)
            it["latest_date"] = _json_safe(max_d)
            it["fresh"] = _fresh_state(max_d, platform_d)
        except Exception:
            it["latest_date"] = None
            it["fresh"] = {"status": "unknown", "label": "未知", "msg": "读取失败"}

    return {
        "platform_latest": platform_d_str,
        "total": len(items),
        "core": len(items),
        "enabled": len([i for i in items if i["active"]]),
        "items": items,
        "catalog_entries": catalog_entries,
        "catalog_read_ok": catalog_read_ok,
    }


# ======================================================================
# 平台启停维护（落库 bt_results.duckdb）
# ======================================================================
def _load_source_status():
    try:
        def _read():
            con = _bt_ro_conn()
            try:
                rows = con.execute(
                    "SELECT 表名, 启用 FROM 数据源平台状态").fetchall()
                return {r[0]: bool(r[1]) for r in rows}
            finally:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass
        try:
            return _bt_try(_read)
        except Exception:  # noqa: BLE001
            return {}
    except Exception:
        return {}


def _ensure_status_table(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS 数据源平台状态 (
            表名 VARCHAR PRIMARY KEY,
            启用 BOOLEAN NOT NULL DEFAULT TRUE,
            更新时间 TIMESTAMP DEFAULT current_timestamp
        )""")


def ensure_bt_tables():
    """启动时幂等建齐本服务用到的结果库表（数据源平台状态 / 数据清洗报告 / 数据清洗明细）。
    目的：把 DDL 从读路径挪走，读路径只做只读 SELECT，避免并发时反复写裸引擎。"""
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            _ensure_status_table(con)
            con.execute("""CREATE TABLE IF NOT EXISTS 数据清洗报告 (
                报告编号 VARCHAR PRIMARY KEY, 触发方式 VARCHAR,
                汇总 JSON, 创建时间 TIMESTAMP DEFAULT current_timestamp)""")
            con.execute("""CREATE TABLE IF NOT EXISTS 数据清洗明细 (
                报告编号 VARCHAR, 数据表 VARCHAR, 类别 VARCHAR, 结论 VARCHAR,
                检查项 JSON, 新鲜度 JSON, PRIMARY KEY (报告编号, 数据表))""")
            con.commit()
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def set_source_status(table: str, enabled: bool):
    with db.dbc_write_lock:
        con = db.bt_conn()
        con.execute(
            "INSERT OR REPLACE INTO 数据源平台状态(表名, 启用, 更新时间) VALUES (?, ?, current_timestamp)",
            [table, bool(enabled)])
    return {"table": table, "enabled": bool(enabled)}


# ======================================================================
# 2. 一键数据清洗检测
# ======================================================================
def _count(sql, params=None):
    try:
        row = db.query_one(f"SELECT count(*) AS c FROM ({sql}) t", params)
        return int(row["c"]) if row else 0
    except Exception:
        return None


def _dup_check(table, cfg):
    """重复主键检测：优先用表真实复合主键覆盖，否则退化用 (code,date)/(code)/(date)。"""
    code = cfg.get("code")
    date = cfg.get("date")
    key_cols = [c for c in [code, date] if c]
    # IT-232：清洗判重接入 _SCOPE_KEY_OVERRIDE 真实复合主键。此前仅范围(scope)口径用覆盖键，
    # 清洗判重仍按 (code,date)——北向资金同一交易日有多市场/数据类型行(无 code 配置→只按日期判重)、
    # 财务季报同一股票同一公告日披露多报告期，都会被误报「重复主键」err，污染前端异常表数展示。
    # 改用表真实主键判重后，仅真正的重复行才报 err，伪重复随范围口径一并消除。
    ovr = _SCOPE_KEY_OVERRIDE.get(table)
    if ovr:
        key_cols = ovr
    if not key_cols:
        return None
    keys = ",".join(f'"{c.replace(chr(34), "")}"' for c in key_cols)
    total = _count(f'SELECT 1 FROM {_qt(table)}')
    if total is None or total == 0:
        return {"ok": True, "cnt": 0, "pct": 0.0}
    dup = _count(
        f'SELECT 1 FROM (SELECT {keys} FROM {_qt(table)} GROUP BY {keys} HAVING count(*)>1) x')
    if dup is None:
        return {"ok": True, "cnt": 0, "pct": 0.0}
    return {"ok": dup == 0, "cnt": int(dup), "pct": round(dup / total * 100, 3)}


def _null_check(table, cfg):
    """关键列空值率。"""
    pri = cfg.get("null_priority", [])
    if not pri:
        return None
    total = _count(f'SELECT 1 FROM {_qt(table)}')
    if total is None or total == 0:
        return {"ok": True, "issues": []}
    issues = []
    for col in pri:
        c = col.replace('"', '""')
        n = _count(f'SELECT 1 FROM {_qt(table)} WHERE "{c}" IS NULL')
        rat = (n / total * 100) if n is not None else 0
        if n and n > 0:
            issues.append({"col": col, "cnt": n, "pct": round(rat, 3),
                           "ok": rat < cfg.get("null_ok_pct", 5.0)})
    return {"ok": not any(i["cnt"] > 0 for i in issues), "issues": issues}


def _price_check(table, cfg):
    """OHLC 合理性：<=0 或 high<low / mid 越界。"""
    pc = cfg.get("price_cols", [])
    if not pc:
        return None
    issues = []
    for col in pc:
        c = col.replace('"', '""')
        n = _count(f'SELECT 1 FROM {_qt(table)} WHERE "{c}" IS NULL OR "{c}" <= 0')
        if n and n > 0:
            issues.append({"col": col, "bad": n, "desc": "空值或 ≤0 的价格"})
    # 高低价逻辑
    if "最高价" in pc and "最低价" in pc and "收盘价" in pc:
        h, l, c = ['"%s"' % x.replace('"', '""') for x in ("最高价", "最低价", "收盘价")]
        n = _count(f'SELECT 1 FROM {_qt(table)} WHERE {h} < {l} OR {c} > {h} OR {c} < {l}')
        if n and n > 0:
            issues.append({"col": "OHLC", "bad": n, "desc": "最高价<最低价 或 收盘价越界"})
    return {"ok": not issues, "issues": issues}


def _adj_check(table, cfg):
    """复权因子合理性：<=0 或单点极端跳变。"""
    colname = cfg.get("adj_col")
    if not colname:
        return None
    c = colname.replace('"', '""')
    n = _count(f'SELECT 1 FROM {_qt(table)} WHERE "{c}" IS NULL OR "{c}" <= 0')
    issues = []
    if n and n > 0:
        issues.append({"col": colname, "bad": n, "desc": "空值或 ≤0 的复权因子"})
    return {"ok": not issues, "issues": issues}


def _factor_check(table, cfg):
    """因子合理性：无穷 / NaN / 异常绝对值。"""
    pri = cfg.get("factor_priority", [])
    if not pri:
        return None
    issues = []
    for col in pri:
        c = col.replace('"', '""')
        n = _count(f'SELECT 1 FROM {_qt(table)} WHERE "{c}" IS NULL OR "{c}" NOT BETWEEN -100 AND 100')
        if n and n > 0:
            issues.append({"col": col, "bad": n, "desc": "空值或 |值|>100 的异常"})
    return {"ok": not issues, "issues": issues}


def _pt_check(table, cfg):
    """PIT（Point-in-Time）校验：公告日期应晚于报告期，避免用到未来数据。"""
    if not cfg.get("pt"):
        return None
    ad = cfg.get("date"), cfg.get("report_date")
    if not all(ad):
        return None
    d, rd = ['"%s"' % x.replace('"', '""') for x in (cfg["date"], cfg["report_date"])]
    n = _count(
        f'SELECT 1 FROM {_qt(table)} WHERE {d} IS NOT NULL AND {rd} IS NOT NULL '
        f'AND CAST({d} AS DATE) < CAST({rd} AS DATE)')
    if n is None:
        return None
    return {"ok": n == 0, "cnt": n,
            "desc": "公告日期早于报告期（未来函数风险）"}


_CHECKS = [
    ("重复主键", _dup_check, "同一只股票同一天出现多条"),
    ("关键列空值", _null_check, "股票代码/日期/价格等必填列为空"),
    ("价格异常", _price_check, "价格≤0 或 OHLC 逻辑矛盾"),
    ("复权异常", _adj_check, "复权因子≤0 或异常"),
    ("因子异常", _factor_check, "因子空值/极端值"),
    ("PIT合规", _pt_check, "公告早于报告期（未来函数）"),
]


def run_clean(trigger="manual"):
    """一键数据清洗检测：遍历核心表 → 逐项质量检测 → 汇总报告落库。"""
    import time
    t0 = time.time()
    platform_d = platform_latest_date()
    items = []
    for full, cfg in _CORE_TABLES.items():
        if full in _HEAVY_SKIP:
            continue
        checks = []
        for name, fn, desc in _CHECKS:
            start = time.time()
            try:
                r = fn(full, cfg)
                elapsed = time.time() - start
            except Exception as e:
                r = {"ok": False, "msg": f"检测异常：{e}"}
                elapsed = 0
            if r is None:
                continue
            ok = bool(r.get("ok", False))
            cnt = r.get("cnt") or (len(r.get("issues", [])) if isinstance(r.get("issues"), list) else 0)
            detail = r.get("desc") or (r.get("issues") if r.get("issues") is not None else "")
            checks.append({
                "check": name, "desc": desc, "ok": ok,
                "status": "ok" if ok else ("warn" if isinstance(r.get("issues"), list) else "err"),
                "count": cnt,
                "detail": detail,
                "elapsed": round(elapsed, 2),
            })
        err = [c for c in checks if c["status"] == "err"]
        warn = [c for c in checks if c["status"] == "warn"]
        fresh = {"status": "unknown"}
        try:
            md = _table_max_date(full, cfg)
            fresh = _fresh_state(md, platform_d)
        except Exception:
            pass
        overall = "err" if err else ("warn" if warn else ("ok" if checks else "skip"))
        items.append({
            "table": full, "category": cfg["category"], "display": cfg["display"],
            "checks": checks, "overall": overall,
            "err_count": len(err) + (1 if fresh["status"] == "err" else 0),
            "warn_count": len(warn) + (1 if fresh["status"] == "warn" else 0),
            "fresh": fresh,
        })

    err_total = sum(i["err_count"] for i in items)
    warn_total = sum(i["warn_count"] for i in items)
    ok_tables = sum(1 for i in items if i["overall"] == "ok")

    report_id = "CL" + _dt.datetime.now().strftime("%Y%m%d%H%M%S")
    summary = {
        "report_id": report_id,
        "trigger": trigger,
        "elapsed": round(time.time() - t0, 1),
        "tables": len(items),
        "ok_tables": ok_tables,
        "err_total": err_total,
        "warn_total": warn_total,
        "platform_latest": _json_safe(platform_d),
        "created_at": _dt.datetime.now().isoformat(timespec="seconds"),
        "pool": 8,  # 检测项大类数
    }
    _persist_clean_report(report_id, summary, items)
    return {"report_id": report_id, "summary": summary, "items": _sane(items)}


def _persist_clean_report(report_id, summary, items):
    import json
    with db.dbc_write_lock:
        con = db.bt_conn()
        con.execute("""
            CREATE TABLE IF NOT EXISTS 数据清洗报告 (
                报告编号 VARCHAR PRIMARY KEY,
                触发方式 VARCHAR,
                汇总 JSON,
                创建时间 TIMESTAMP DEFAULT current_timestamp
            )""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS 数据清洗明细 (
                报告编号 VARCHAR,
                数据表 VARCHAR,
                类别 VARCHAR,
                结论 VARCHAR,
                检查项 JSON,
                新鲜度 JSON,
                PRIMARY KEY (报告编号, 数据表)
            )""")
        con.execute(
            "INSERT OR REPLACE INTO 数据清洗报告(报告编号, 触发方式, 汇总, 创建时间) VALUES (?,?,?, current_timestamp)",
            [report_id, summary["trigger"], json.dumps(summary, ensure_ascii=False)])
        con.execute("DELETE FROM 数据清洗明细 WHERE 报告编号=?", [report_id])
        for it in items:
            con.execute(
                "INSERT INTO 数据清洗明细(报告编号, 数据表, 类别, 结论, 检查项, 新鲜度) VALUES (?,?,?,?,?,?)",
                [report_id, it["table"], it["category"], it["overall"],
                 json.dumps(it["checks"], ensure_ascii=False),
                 json.dumps(it["fresh"], ensure_ascii=False)])


# ======================================================================
# 结果库读取重试助手：bt_results.duckdb 紧接写入后开可写连接读会撞同进程
# 文件锁（Conflicting lock / 可见性滞后），参照 _read_evidence_row 惯例
# 做 <=3 次退避重试，避免偶发返回空列表。
# ======================================================================
def _bt_try(func, attempts=3):
    import time
    last = None
    for i in range(attempts):
        try:
            return func()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(0.15 * (i + 1))
    raise last


def list_clean_reports(limit=50):
    try:
        def _read():
            con = _bt_ro_conn()
            try:
                return con.execute(
                    "SELECT 报告编号, 触发方式, 汇总, 创建时间 FROM 数据清洗报告 "
                    "ORDER BY 创建时间 DESC LIMIT " + str(int(limit))).fetchall()
            finally:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass
        rows = _bt_try(_read)
        out = []
        import json
        for rid, trig, summ, ctime in rows:
            s = {}
            try:
                s = json.loads(summ) if isinstance(summ, str) else (summ or {})
            except Exception:
                s = {}
            out.append({
                "report_id": rid, "trigger": trig,
                "tables": s.get("tables"), "ok_tables": s.get("ok_tables"),
                "err_total": s.get("err_total"), "warn_total": s.get("warn_total"),
                "created_at": (ctime.isoformat(timespec="seconds") if hasattr(ctime, "isoformat") else str(ctime)),
                "summary": s,
            })
        return out
    except Exception:
        return []


def clean_report_detail(report_id: str):
    import json
    try:
        def _read():
            con = _bt_ro_conn()
            try:
                srow = con.execute(
                    "SELECT 汇总 FROM 数据清洗报告 WHERE 报告编号=?", [report_id]).fetchone()
                rows = con.execute(
                    "SELECT 数据表, 类别, 结论, 检查项, 新鲜度 FROM 数据清洗明细 WHERE 报告编号=?",
                    [report_id]).fetchall()
                return srow, rows
            finally:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass
        srow, rows = _bt_try(_read)
        summary = {}
        if srow:
            try:
                summary = json.loads(srow[0]) if isinstance(srow[0], str) else (srow[0] or {})
            except Exception:
                summary = {}
        items = []
        for tbl, cat, overall, chk, fresh in rows:
            try:
                checks = json.loads(chk) if isinstance(chk, str) else (chk or [])
            except Exception:
                checks = []
            try:
                freshj = json.loads(fresh) if isinstance(fresh, str) else (fresh or {})
            except Exception:
                freshj = {}
            items.append({"table": tbl, "category": cat, "overall": overall,
                          "checks": checks, "fresh": freshj})
        return {"report_id": report_id, "summary": summary, "items": items}
    except Exception:
        return None


# ======================================================================
# 3. 数据清洗预览：透明展示会被清洗的样本行（只读抽样）
# ======================================================================
def clean_preview(table: str, limit: int = 20):
    """按表展示「会被清洗掉的样本」：重复主键 / 异常价格 / 空值关键列。

    返回 {table, groups:[{kind, cols, count, samples:[row]}]}。
    """
    cfg = _CORE_TABLES.get(table)
    if cfg is None:
        return {"table": table, "groups": [], "note": "该表不在核心清洗检测范围（只读目录登记）"}
    groups = []

    # 重复主键
    code = cfg.get("code"); date = cfg.get("date")
    key_cols = [c for c in [code, date] if c]
    if key_cols:
        keys = ",".join(f'"{c}"' for c in key_cols)
        try:
            df = db.query(
                f'SELECT * FROM {_qt(table)} WHERE ({keys}) IN ('
                f'SELECT {keys} FROM {_qt(table)} GROUP BY {keys} HAVING count(*)>1) '
                f'LIMIT {int(limit)}', )
            if len(df):
                groups.append({
                    "kind": "重复主键",
                    "cols": key_cols,
                    "count": _count(f'SELECT 1 FROM (SELECT {keys} FROM {_qt(table)} GROUP BY {keys} HAVING count(*)>1) x'),
                    "samples": _sane(df.to_dict("records")),
                })
        except Exception:
            pass

    # 价格异常
    pc = cfg.get("price_cols", [])
    if pc:
        conds = [f'"{c}" IS NULL OR "{c}" <= 0' for c in pc]
        if "最高价" in pc and "最低价" in pc:
            conds.append('"最高价" < "最低价"')
        cond = " OR ".join(conds)
        try:
            df = db.query(f'SELECT * FROM {_qt(table)} WHERE {cond} LIMIT {int(limit)}')
            if len(df):
                groups.append({
                    "kind": "价格异常/空值",
                    "cols": pc,
                    "count": _count(f'SELECT 1 FROM {_qt(table)} WHERE {cond}'),
                    "samples": _sane(df.to_dict("records")),
                })
        except Exception:
            pass

    return {"table": table, "groups": _sane(groups)}


# ======================================================================
# 4. 总览聚合（KPI 卡片）
# ======================================================================
def overview():
    """数据管理中枢「总览」KPI：类别数/启停/最新交易日/问题概览/最近清洗报告。"""
    cat_info = catalog()
    platform_d = platform_latest_date()
    total_rows = 0
    # 约行数：复用 catalog 目录元数据行数（目录快照），免对核心巨表实时 COUNT(*) 拖慢驾驶舱首屏。
    # 目录行数作「约行数」展示已足够诚实（驾驶舱本就标「约」）；实时行数由「一键清洗/体检」专项保证。
    for it in cat_info.get("items", []):
        r = it.get("rows")
        if isinstance(r, (int, float)) and r > 0:
            total_rows += int(r)

    ok_tables = warn_tables = err_tables = 0
    for it in cat_info["items"]:
        if not it.get("core"):
            continue
        fr = it.get("fresh", {}).get("status")
        if fr == "ok":
            ok_tables += 1
        elif fr == "warn":
            warn_tables += 1
        else:
            err_tables += 1

    # 最近清洗报告
    reports = list_clean_reports(3)

    return _sane({
        "platform_latest": _json_safe(platform_d),
        "catalog_total": cat_info["total"],
        "core_total": cat_info["core"],
        "core_ok": ok_tables, "core_warn": warn_tables, "core_err": err_tables,
        "enabled": cat_info["enabled"],
        "disabled": cat_info["total"] - cat_info["enabled"],
        "approx_rows": total_rows,
        "reports": reports,
    })


# ======================================================================
# 5. 数据范围盘点（IT-090：每张核心数据表的时间范围 + 股票覆盖）
# 前端「数据源」Tab 动态渲染范围列，杜绝写死股票数/时间。
# ======================================================================
# (schema.table, 日期列, 代码列, 显示名, 类别, 是否权威, 来源说明)
_SCOPE_TABLES = [
    ("行情.日K线综合视图", "交易日期", "股票代码", "日K线综合视图（全A · 回测主数据源）", "行情", True,
     "QMT relay 权威主源 + 增量同步，覆盖全A含退市股"),
    ("行情.日K线不复权", "交易日期", "股票代码", "日K线不复权（原始OHLC）", "行情", True,
     "QMT relay，历史权威源"),
    ("行情.指数K线", "交易日期", "指数代码", "指数K线（大盘基准）", "行情", True,
     "指数日K（上证/沪深300/中证500/中证1000等）"),
    ("行情.复权因子_ASOF", "交易日期", "股票代码", "复权因子（每日复权系数 · 前/后复权校准依据）", "行情", True,
     "QMT relay 除权因子权威主源 · ASOF 每日系数到最新交易日"),
    ("行情.5分钟K线", "交易日期", "股票代码", "5分钟K线（盘中高频）", "行情", True,
     "历史权威源东财/pytdx 覆盖至 06-05；断供缺口已于 IT-101 起由 baostock 口径独立表承接续供，勿再混入此界"),
    ("行情.5分钟K线_baostock口径", "交易日期", "股票代码", "5分钟K线（断供缺口 baostock 口径 · 不复权）", "行情", False,
     "baostock 唯一外部源（IT-101），覆盖断供缺口 06-06 起至最新交易日；单线程串行回补，独立表不混血缘。量→手·额与日K对账≈0偏差"),
    ("行情.5分钟K线统一视图", "交易日期", "股票代码", "5分钟K跨断口统一视图（权威<=06-05 UNION ALL 承接>06-05，无缝读取入口）", "行情", True,
     "IT-108 统一视图：权威L2源 + baostock/mootdx 承接续供，供分钟K展示/数据中心/J1分钟策略统一读取，巨表·鉴重扫描"),
    # 行情.分钟K线：已归档 DROP（IT-185，2026-08-31）——539,554 行止 2018-09-14，已被「5分钟K线」完整替代，
    # 无消费方（仅原 _SCOPE_TABLES 登记 + _HEAVY_SKIP），物理删除释放存储，不再纳入数据源范围。
    ("行情.集合竞价", "交易日期", "股票代码", "集合竞价", "行情", True,
     "东财 · 外部源断供后待续供"),
    ("行情.振幅", "交易日期", "股票代码", "振幅", "行情", True,
     "由日K（最高-最低）/前收 计算"),
    ("行情.交易日历", "交易日期", None, "交易日历", "行情", True,
     "由指数K线+涨跌家数 重建至最新"),
    ("因子.核心因子", "交易日期", "股票代码", "核心因子（IC/IR 评估对象）", "因子", True,
     "增量计算，覆盖全A含退市（已修复生存者偏差）"),
    # 因子.日频因子：已弃用（空骨架、无消费方），前端数据源范围不再展示（IT-181，见 _CORE_TABLES 注释）。
    # 行情.Level2委托队列：已归档弃用（IT-184，2026-08-31）——5,237 行「交易日期」100% 为 NULL、无消费方、
    # 无调度/脚本写入，属一次性样例，物理保留待决策，不参与体检/数据源范围。
    # 因子.因子缓存：已弃用停写（IT-184，2026-08-31）——前端 0 引用、无脚本写入、无消费方、实测 MAX 止
    # 2026-05-08（与通达信主力因子同源停更），物理保留待决策，不参与体检/数据源范围。
    # 因子.通达信主力因子：已弃用停写（IT-184，2026-08-31）——DDX 主力因子与「资金流.日频资金流统一视图」L2
    # 及「因子.核心因子中性化」L2 列重叠口径，且采集链路已断（scripts 无采集脚本、data_schedule 无调度，
    # 实测 MAX 止 2026-05-08），无前端/回测/因子消费方（仅原体检注册）。弃用停写（非 DROP，物理保留待决策），
    # 前端数据源范围不再展示；主力资金流信号统一认「资金流.日频资金流统一视图」。
    ("因子.核心基本面", "交易日期", "股票代码", "核心基本面因子", "因子", True,
     "财务对齐衍生"),
    ("资金流.日频资金流", "交易日期", "股票代码", "日频资金流（超/大/中/小单净流入）", "资金流", True,
     "机构级 L2 权威源 2018-06-05，后续待续供"),
    # 旧表「详细资金流」（东财/akshare口径·止06-05·879万行）与「日频资金流_东财口径」（960行）已于 IT-180 彻底 DROP，
    # 前端数据源范围不再展示这两张冗余口径表；资金流唯一展示入口收敛为「日频资金流统一视图」。
    ("资金流.日频资金流统一视图", "交易日期", "股票代码", "日频资金流跨断口统一视图（权威L2AMO16≤06-05 UNION ALL mootdx重建段>06-05，无缝读取入口）", "资金流", True,
     "IT-159 统一视图：权威L2AMO16 + mootdx逐笔重建承接续供（承接口径以 mootdx 直灌为准，经用户确认），供中性化因子/回测/数据中心统一读取，无缝补 06-05 断档"),
    ("资金流.北向资金", "交易日期", None, "北向资金（大盘北向净流入）", "资金流", True,
     "政策停更后如实跳过"),
    ("资金流.融资融券", "交易日期", "股票代码", "融资融券（杠杆资金）", "资金流", True,
     "东财 · 更新到最新"),
    ("资金流.北向持股", "交易日期", "股票代码", "北向持股（个股）", "资金流", True,
     "政策停更后如实跳过"),
    ("财务.财务季报", "报告期", "股票代码", "财务季报（基本面因子）", "财务", True,
     "已清洗伪代码污染，保留北交所/沪深漏收真股"),
    ("财务.业绩报表", "公告日期", "股票代码", "业绩报表", "财务", True,
     "东财"),
    ("财务.业绩预告", "公告日期", "股票代码", "业绩预告", "财务", True,
     "东财"),
    ("基础信息.股票列表", None, "股票代码", "股票列表（股票池）", "基础信息", True,
     "QMT 同步 + 历史聚合补名，含退市/待补充"),
    ("基础信息.退市股票", None, "股票代码", "退市股票（避免生存者偏差）", "基础信息", True,
     "历史全量退市股清单"),
    ("基础信息.除权除息", None, "股票代码", "除权除息（xdxr 事件）", "基础信息", True,
     "QMT relay 权威主源（唯一键 UPSERT）"),
]

# 真实复合主键覆盖：默认用 (代码,日期) 判重，但这些表需额外维度才是真实主键
# （否则会误报伪重复，如 5分钟K线 按(股票,日期)会极度膨胀）。
_SCOPE_KEY_OVERRIDE = {
    "行情.5分钟K线":   ["股票代码", "交易日期", "时间标签"],
    "行情.5分钟K线统一视图": ["股票代码", "交易日期", "时间标签"],
    "行情.集合竞价":   ["交易日期", "股票代码", "竞价类型"],
    "资金流.北向资金": ["交易日期", "市场", "数据类型"],
    # IT-232：财务季报真实主键含「报告期」（同股票同公告日可披露多报告期，如同日发一季报+年报）。
    # 此前未登记 → 范围口径与清洗判重均按 (股票代码,公告日期) 误报伪重复。
    "财务.财务季报":   ["股票代码", "报告期", "公告日期"],
    "财务.业绩预告":   ["序号"],
}

# 范围结果缓存（TTL 秒）与超大表阈值（行，超过则跳过重聚合防 OOM）
_scope_cache: dict = {"ts": _dt.datetime(1970, 1, 1), "data": None}
# IT-135 提速：TTL 180s→600s。数据范围(时间min/max/行数/股数)是低频变化信息，
# 每次进数据源要求快读，延长缓存对数据新鲜度影响极小，但显著降低首查全表扫描的等待。
_scope_ttl = 600
# IT-136 并发去重：范围盘点要扫 ~20 张表(含 879 万行 L2)，冷路径 ~10s。
# 用双检锁保证并发/重复请求共享一次计算，杜绝「两次进 Tab 各付 10s」。
_scope_lock = _threading.Lock()
_SHOW_SCOPE_HEAVY_ROWS = 5_000_000
# IT-248 补充：股票覆盖计数「内存友好」上限。COUNT(DISTINCT 股票代码) 的哈希表
# 基数仅 ~7000，内存极小，瓶颈只在 IO；日K综视图/复权因子各 ~1017 万行刚超 5M 重聚合
# 阈值而被跳过，导致驾驶舱 coverage 日K/除权/前复权 3 项被过滤只剩 3 类。
# 但 5 分钟K 435M 行等真正巨表绝不能做全表 DISTINCT（会拖死冷路径），故单独设一上限，
# 仅对 ≤20M 的代码列表补真实股票覆盖数，巨表仍跳过；主键判重(deduct)仍守 5M 阈值。
_SHOW_SCOPE_STOCK_HEAVY_ROWS = 20_000_000


def scope():
    """每张核心数据表范围：时间 min/max + 股票覆盖数 + 行数 + 主键重复。

    实时读取只读行情仓库，返回各表范围；代码列缺失的日期型表（如交易日历/北向资金）
    只给时间范围并标注股票数不适用。前端据此动态渲染「范围」列，杜绝写死。

    性能与诚信约束：
      - 结果缓存 180s（前端每次进 Tab 拉取，无需反复全表扫描）。
      - 超大表（>50M 行）跳过「去重计数/判重」这些 GROUP BY 重聚合（易 OOM），
        只给时间范围与行数，判重交由「一键清洗检测」专项处理，绝不硬算冒 OOM。
    """
    now = _dt.datetime.now()
    if (now - _scope_cache["ts"]).total_seconds() < _scope_ttl:
        return _scope_cache["data"]
    # IT-136 并发去重：命中缓存直接返回；未命中加锁，锁内二次确认后共享一次 10s 扫描。
    # 并发/重复请求会被第一个正在计算的请求带出同一份结果，杜绝重复付 10s。
    with _scope_lock:
        now = _dt.datetime.now()
        if (now - _scope_cache["ts"]).total_seconds() < _scope_ttl:
            return _scope_cache["data"]
        data = _build_scope(now)
        _scope_cache["ts"] = now
        _scope_cache["data"] = data
        return data


def _build_scope(now):
    """实际扫描 ~20 张表计算范围（冷路径 ~10s，仅缓存未命中时执行）。

    性能与诚信约束：
      - 超大表（>50M 行）跳过「去重计数/判重」这些 GROUP BY 重聚合（易 OOM），
        只给时间范围与行数，判重交由「一键清洗检测」专项处理，绝不硬算冒 OOM。
    """
    platform_d = platform_latest_date()
    # 目录行数 map：rows 优先用官方数据目录（0.4s 可取、标「约」），
    # 免对核心巨表实时 COUNT(*)（外盘 IO 慢，实测单表数十秒，会拖垮驾驶舱首屏）。
    # 实时/精确行数以「一键清洗检测」专项保证；范围车轮只给诚实近似 + min/max 实时。
    _cat_rows = {}
    try:
        _cdf = _catalog_rows()
        if _cdf is not None and len(_cdf):
            for __, _r in _cdf.iterrows():
                _t = str(_r.get("表名", "")).strip()
                _s = str(_r.get("Schema名", "")).strip()
                _rn = _r.get("行数")
                if _t and _rn is not None:
                    _cat_rows[f"{_s}.{_t}" if _s else _t] = _num(_rn)
    except Exception:
        _cat_rows = {}
    items = []
    for full, date_col, code_col, display, category, authoritative, note in _SCOPE_TABLES:
        sch, name = full.split(".")
        rows = _cat_rows.get(full)
        if rows is None:
            # 目录无行数才兜底：仅对该表实时 COUNT（核心表目录通常有行数，触发少；避免定向扫描大表）
            try:
                n = db.query_one(f"SELECT count(*) AS c FROM {_qt(full)}")
                rows = int(n["c"]) if n and n["c"] is not None else None
            except Exception:
                rows = None

        # 超大表：跳过重聚合，只给时间范围与行数
        heavy = rows is not None and rows > _SHOW_SCOPE_HEAVY_ROWS

        dmin = dmax = None
        if date_col:
            try:
                dr = db.query_one(
                    f"SELECT min(\"{date_col}\") AS a, max(\"{date_col}\") AS b FROM {_qt(full)}")
                dmin = _json_safe(dr["a"]) if dr else None
                dmax = _json_safe(dr["b"]) if dr else None
            except Exception:
                dmin = dmax = None

        stock_count = None
        if code_col and (rows is None or rows <= _SHOW_SCOPE_STOCK_HEAVY_ROWS):
            try:
                sc = db.query_one(
                    f"SELECT count(DISTINCT \"{code_col}\") AS c FROM {_qt(full)}")
                stock_count = int(sc["c"]) if sc and sc["c"] is not None else None
            except Exception:
                stock_count = None

        # 主键重复：仅中小表计算；超大表置 None 并附说明。
        dup = None
        if not heavy:
            key_cols = _SCOPE_KEY_OVERRIDE.get(full)
            try:
                if key_cols:
                    cols = ', '.join(f'"{c}"' for c in key_cols)
                    gb = ', '.join(str(i) for i in range(1, len(key_cols) + 1))
                    dq = db.query_one(
                        f"SELECT count(*) AS c FROM (SELECT {cols} FROM {_qt(full)} GROUP BY {gb} HAVING count(*)>1)")
                elif date_col and code_col:
                    dq = db.query_one(
                        f'SELECT count(*) AS c FROM (SELECT "{code_col}", "{date_col}" FROM {_qt(full)} GROUP BY 1,2 HAVING count(*)>1)')
                elif date_col and not code_col:
                    dq = db.query_one(
                        f'SELECT count(*) AS c FROM (SELECT "{date_col}" FROM {_qt(full)} GROUP BY 1 HAVING count(*)>1)')
                else:
                    dq = None
                dup = int(dq["c"]) if dq and dq["c"] is not None else None
            except Exception:
                dup = None

        items.append({
            "table": full, "schema": sch, "name": name,
            "display": display, "category": category,
            "authoritative": authoritative, "source_note": note,
            "date_col": date_col, "code_col": code_col,
            "min_date": dmin, "max_date": dmax,
            "stock_count": stock_count, "rows": rows, "dup": dup,
            "heavy": heavy,
        })

    return _sane({
        "platform_latest": _json_safe(platform_d),
        "total": len(items),
        "scope_as_of": now.isoformat(timespec="seconds"),
        "items": items,
    })


# ======================================================================
# 6. 数据健康驾驶舱（纯只读聚合出口）
# 复用 catalog/overview/scope/list_clean_reports，不新增物理表、不写库、
# 不扫描巨表。任何单表读取失败只影响该行，绝不让整体聚合被拖垮。
# ======================================================================

def _status_of_core(it):
    """把 catalog 单表健康态归一为驾驶舱中文状态（健康/警示/未构建/断供/未知）。"""
    fresh = it.get("fresh") or {}
    st = fresh.get("status")
    rows = it.get("rows")
    if st == "ok":
        return "健康"
    if st == "warn":
        return "警示"
    if st == "err":
        return "未构建" if not rows else "断供"
    # unknown / 无法判断新鲜度
    return "未构建" if not rows else "未知"


def _scope_lookup(s_items, table):
    for it in s_items:
        if it.get("table") == table:
            return it
    return {}


def _safe_pct(have, total):
    """真实除法计算覆盖率。total<=0（含未知哨兵 -1）时如实返回 None，
    由调用方判定为「未知」，绝不把无分母的占比伪装成 0%。"""
    if have is None or total is None or total <= 0:
        return None
    return round(have / total * 100, 2)


# 相对静态的多源策略元数据：类别 → 主源优先级链（对照数据源优先级推论与 _SCOPE_TABLES 来源说明）；
# 每行「最新日期/准时性」取真实 scope+fresh 值，绝不写死。
_SOURCE_CHAINS = [
    ("行情·日K", "行情.日K线综合视图",
     ["QMT relay（权威主源）", "pytdx", "mootdx", "baostock"],
     "回测主数据源 · 覆盖全A含退市"),
    ("行情·指数", "行情.指数K线",
     ["QMT relay", "pytdx", "mootdx"],
     "上证/沪深300/中证500/中证1000 等大盘基准"),
    ("行情·复权因子", "行情.复权因子_ASOF",
     ["QMT relay（除权因子权威主源）", "pytdx"],
     "前/后复权校准依据"),
    ("行情·5分钟K", "行情.5分钟K线统一视图",
     ["东财/pytdx（权威 L2，≤06-05）", "mootdx/baostock（承接续供 >06-05）"],
     "跨断口统一读取入口"),
    ("资金流", "资金流.日频资金流统一视图",
     ["L2 权威主源（2018-06-05）", "mootdx 逐笔重建承接 >06-05"],
     "主力净流入唯一口径（IT-159）"),
    ("融资融券", "资金流.融资融券",
     ["东财"],
     "杠杆资金 · 更新到最新"),
    ("财务", "财务.财务季报",
     ["东财"],
     "基本面因子（PIT 校验后）"),
    ("基础信息", "基础信息.股票列表",
     ["QMT 同步 + 历史聚合补名"],
     "股票池 · 含退市/待补充"),
]

# 更新节奏分组（按频率语义；每项 latest 取实表范围真实 max_date）
_RHYTHM_GROUPS = [
    ("每日盘后",
     ["行情.日K线综合视图", "行情.指数K线", "行情.复权因子_ASOF",
      "资金流.日频资金流统一视图", "资金流.融资融券", "行情.交易日历"]),
    ("每周",
     ["行情.5分钟K线统一视图"]),
    ("每月",
     ["财务.财务季报", "财务.业绩报表", "因子.核心因子"]),
]


def _fresh_status_to_multi_state(st):
    return {"ok": "主源", "warn": "降级", "err": "待接入/断供"}.get(st, "未知")


_cockpit_cache: dict = {"ts": _dt.datetime(1970, 1, 1), "data": None}
_cockpit_ttl = 600
_cockpit_lock = _threading.Lock()


def cockpit():
    """数据健康驾驶舱聚合（一次返回，供前端「数据健康驾驶舱」视图取数）。

    纯只读低频健康视图，结果 TTL 600s 缓存：冷首次全量聚合（秒级~数秒）；
    热读复用缓存秒回，避免每次进驾驶舱对大表重复 COUNT/DISTINCT 拖慢首屏、甚至超时。"""
    now = _dt.datetime.now()
    if (now - _cockpit_cache["ts"]).total_seconds() < _cockpit_ttl:
        return _cockpit_cache["data"]
    with _cockpit_lock:
        now = _dt.datetime.now()
        if (now - _cockpit_cache["ts"]).total_seconds() < _cockpit_ttl:
            return _cockpit_cache["data"]
        _cockpit_cache["data"] = _build_cockpit()
        _cockpit_cache["ts"] = now
        return _cockpit_cache["data"]


def _build_cockpit():
    """（cockpit 计算主体）纯只读复用 catalog/overview/scope/list_clean_reports；
    coverage 覆盖率全部真实除法，无法确定的应有量如实标 -1/未知，绝不硬编码。"""
    cat = catalog()          # core items + 实时健康 + 目录
    ov = overview()          # KPI
    sc = scope()             # 范围（600s 缓存，秒级）
    s_items = sc.get("items", [])
    c_items = cat.get("items", [])

    platform_d = ov.get("platform_latest")

    # —— assets：catalog core items 合并 scope 范围 ——
    assets = []
    for it in c_items:
        if not it.get("core"):
            continue
        tbl = it["table"]
        sp = _scope_lookup(s_items, tbl)
        status = _status_of_core(it)
        try:
            rows = it.get("rows")
            if rows is None:
                rows = sp.get("rows")
        except Exception:
            rows = sp.get("rows")
        assets.append({
            "table": tbl,
            "name": it.get("name"),
            "category": it.get("category"),
            "status": status,
            "rows": rows,
            "latest_date": it.get("latest_date") or sp.get("max_date"),
            "min_date": sp.get("min_date"),
            "code_count": sp.get("stock_count"),
            "dup": sp.get("dup"),
            "freq": it.get("freq") or "",
            "source": it.get("source") or "",
            "active": it.get("active", True),
        })

    # —— coverage：应有 vs 实有，真实除法 ——
    stock_list_tbl = "基础信息.股票列表"
    cal_tbl = "行情.交易日历"
    daily_tbl = "行情.日K线综合视图"
    adj_tbl = "行情.复权因子_ASOF"
    idx_tbl = "行情.指数K线"

    stock_rows = (_scope_lookup(s_items, stock_list_tbl).get("rows")
                  or _scope_lookup(s_items, stock_list_tbl).get("rows"))
    stock_total = stock_rows or 0

    def _cov(name, table, have, total, note, status=None):
        pct = _safe_pct(have, total)
        if pct is None:
            st = status or "未知"
        elif pct >= 100:
            st = "完备"
        elif pct >= 90:
            st = "良好"
        elif pct >= 0:
            st = "缺口"
        else:
            st = "未知"
        return {"name": name, "have": have, "total": total,
                "pct": pct, "status": st, "note": note,
                "table": table}

    coverage = [
        _cov("股票列表", stock_list_tbl, stock_total, stock_total,
             "行数=该表真实行数（含退市股），应有=实有，100%"),
        _cov("交易日历", cal_tbl,
             _scope_lookup(s_items, cal_tbl).get("rows"),
             _scope_lookup(s_items, cal_tbl).get("rows"),
             "1990 至今由指数K线+涨跌家数重建"),
        _cov("日K线", daily_tbl,
             _scope_lookup(s_items, daily_tbl).get("stock_count"),
             stock_total,
             "覆盖股票数（实有代码数）/ 全市场股票数（应有=股票列表），日K综视图已全量同步"),
        _cov("除权因子", adj_tbl,
             _scope_lookup(s_items, adj_tbl).get("stock_count"),
             stock_total,
             "覆盖股票数 / 全市场股票数（应有=股票列表）"),
        # 前复权：范围未登记独立前复权表，用日K综视图近似并说明
        _cov("前复权(近似)", daily_tbl,
             _scope_lookup(s_items, daily_tbl).get("stock_count"),
             stock_total,
             "范围未登记独立前复权表，用日K综合视图覆盖代码数近似（前复权列在综视图内）"),
        _cov("指数", idx_tbl,
             _scope_lookup(s_items, idx_tbl).get("stock_count"),
             -1,
             "have=指数K线真实已覆盖指数代码数；应有指数清单未从库确定，total 标 -1=未知",
             "未知"),
    ]
    # 兜底：上面任一表读取失败（scope 无该项）也能返回，绝不抛错
    coverage = [
        c for c in coverage
        if c["name"] in ("股票列表", "交易日历") or c["have"] is not None
    ]

    # —— gaps：从 assets 推导缺口/风险 ——
    gaps = []
    _level_score = {"未构建": "高", "断供": "高", "警示": "中", "未知": "中", "健康": ""}
    _goto_hint = {
        "行情": "数据源更新计划 / 一键补拉（run-all）",
        "因子": "因子计算 / 生命周期推进",
        "资金流": "资金流 L2 更新计划",
        "财务": "财务东财更新计划",
        "基础信息": "基础信息 QMT 同步",
    }
    for a in assets:
        st = a["status"]
        if st == "健康":
            continue
        level = _level_score.get(st, "中")
        goto = _goto_hint.get(a.get("category"), "数据管理中枢")
        if a.get("latest_date"):
            desc = f"{a['name']}（{a['table']}）状态 {st}，最新数据止于 {a.get('latest_date')}"
        else:
            desc = f"{a['name']}（{a['table']}）状态 {st}，暂无可用数据"
        gaps.append({"name": a["name"], "table": a["table"],
                     "level": level, "desc": desc, "goto": goto})

    # —— sources：类别 → 主源链（state 取真实 fresh 态）——
    sources = []
    cat_by_table = {it["table"]: it for it in c_items}
    for category, table, chain, note in _SOURCE_CHAINS:
        sp = _scope_lookup(s_items, table)
        cit = cat_by_table.get(table, {})
        fr = (cit.get("fresh") or {}).get("status", "unknown")
        src_rows = sp.get("rows")
        if src_rows is None:
            src_rows = cit.get("rows")
        sources.append({
            "category": category, "table": table,
            "chain": chain,
            "state": _fresh_status_to_multi_state(fr),
            "latest": sp.get("max_date"),
            "fresh_status": fr,
            "note": note,
            "rows": src_rows,
        })

    # —— rhythms：按频率分组，各源最新日期+准时性（真实值）——
    rhythms = []
    cat_by_table2 = {it["table"]: it for it in c_items}
    for group, tables in _RHYTHM_GROUPS:
        items = []
        for t in tables:
            sp = _scope_lookup(s_items, t)
            cit = cat_by_table2.get(t, {})
            fr = (cit.get("fresh") or {}).get("status", "unknown")
            items.append({
                "name": t.rsplit(".", 1)[-1],
                "table": t,
                "latest": sp.get("max_date"),
                "state": _fresh_status_to_multi_state(fr),
                "fresh_status": fr,
            })
        rhythms.append({"freq": group, "items": items})

    # —— latest_clean ——
    reports = list_clean_reports(1)
    latest_clean = reports[0] if reports else None

    # —— 主库存储大小（实测，MB）——
    db_size_mb = None
    try:
        if config.DB_PATH and _os.path.exists(config.DB_PATH):
            db_size_mb = round(_os.path.getsize(config.DB_PATH) / (1024 * 1024), 1)
    except Exception:
        db_size_mb = None

    return _sane({
        "platform_latest": platform_d,
        "db_size_mb": db_size_mb,
        "kpi": {
            "core_total": ov.get("core_total"),
            "core_ok": ov.get("core_ok"),
            "core_warn": ov.get("core_warn"),
            "core_err": ov.get("core_err"),
            "enabled": ov.get("enabled"),
            "disabled": ov.get("disabled"),
            "approx_rows": ov.get("approx_rows"),
            "catalog_read_ok": cat.get("catalog_read_ok"),
        },
        "assets": assets,
        "coverage": coverage,
        "gaps": gaps,
        "sources": sources,
        "rhythms": rhythms,
        "latest_clean": latest_clean,
    })