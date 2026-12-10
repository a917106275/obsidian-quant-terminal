"""数据服务层
从 DuckDB 读取真实行情/指数/交易日历/股票池/因子/财务数据，
供回测引擎与 API 使用。所有查询都基于真实数据，绝不模拟。
"""
import time

import pandas as pd
from .. import config, db

# 数据源平台启停状态缓存（TTL 秒）。停用某数据源后，取数函数返回空数据，
# 使回测/因子计算真正不再以该源为取数来源（诚实性：开关必须真生效，不能只改展示）。
_SRC_STATUS_TTL = 5.0
_src_cache = {"m": {}, "t": 0.0}


def _source_disabled(table):
    """该数据源是否被平台停用（带 TTL 缓存，避免每次取数查库拖慢回测）。"""
    now = time.time()
    if now - _src_cache["t"] > _SRC_STATUS_TTL:
        try:
            from .data_lifecycle import _load_source_status
            _src_cache["m"] = _load_source_status()
        except Exception:  # noqa: BLE001 状态读失败时按启用处理，不影响取数主流程
            _src_cache["m"] = {}
        _src_cache["t"] = now
    return not _src_cache["m"].get(table, True)


def get_trading_dates(start=None, end=None):
    """获取 [start,end] 区间内的全部交易日（升序）。"""
    sql = f"SELECT 交易日期 FROM {config.TBL_CAL}"
    conds, params = [], []
    if start:
        conds.append("交易日期 >= ?")
        params.append(str(start))
    if end:
        conds.append("交易日期 <= ?")
        params.append(str(end))
    if conds:
        sql += " WHERE " + " AND ".join(conds)
    sql += " ORDER BY 交易日期"
    df = db.query(sql, params)
    return df["交易日期"].astype(str).tolist()


def get_daily(code, start=None, end=None, adjust="前复权"):
    """获取单只股票日K线。

    返回 DataFrame: [交易日期, 开盘, 最高, 最低, 收盘, 成交量, 成交额]
    """
    if _source_disabled("行情.日K线综合视图"):
        return pd.DataFrame()
    sql = f"""
        SELECT 交易日期, 开盘价 AS 开盘, 最高价 AS 最高,
               最低价 AS 最低, 收盘价 AS 收盘, 成交量, 成交额
        FROM {config.TBL_DAILY}
        WHERE 股票代码 = ?
    """
    params = [code]
    if start:
        sql += " AND 交易日期 >= ?"
        params.append(str(start))
    if end:
        sql += " AND 交易日期 <= ?"
        params.append(str(end))
    sql += " ORDER BY 交易日期"
    df = db.query(sql, params)
    return df


def get_daily_batch(codes, start=None, end=None):
    """批量获取多股票日K线（用于回测建仓/持仓估值）。

    返回 DataFrame: [股票代码, 交易日期, 开盘, 最高, 最低, 收盘]
    """
    if _source_disabled("行情.日K线综合视图"):
        return pd.DataFrame()
    if not codes:
        return pd.DataFrame()
    ph = ",".join(["?"] * len(codes))
    sql = f"""
        SELECT 股票代码, 交易日期, 开盘价 AS 开盘, 最高价 AS 最高,
               最低价 AS 最低, 收盘价 AS 收盘, 成交量, 成交额
        FROM {config.TBL_DAILY}
        WHERE 股票代码 IN ({ph})
    """
    params = list(codes)
    if start:
        sql += " AND 交易日期 >= ?"
        params.append(str(start))
    if end:
        sql += " AND 交易日期 <= ?"
        params.append(str(end))
    sql += " ORDER BY 交易日期, 股票代码"
    return db.query(sql, params)


def get_index_daily(code, start=None, end=None):
    """获取指数日线（用于基准对比）。code 为数据库内纯数字代码，如 000300。"""
    if _source_disabled("行情.指数K线"):
        return pd.DataFrame()
    sql = f"""
        SELECT 交易日期, 开盘价 AS 开盘, 最高价 AS 最高, 最低价 AS 最低,
               收盘价 AS 收盘, 成交额
        FROM {config.TBL_INDEX}
        WHERE 指数代码 = ?
    """
    params = [code]
    if start:
        sql += " AND 交易日期 >= ?"
        params.append(str(start))
    if end:
        sql += " AND 交易日期 <= ?"
        params.append(str(end))
    sql += " ORDER BY 交易日期"
    return db.query(sql, params)


# 名称缺失补全的辅助数据表（含 股票代码/股票名称，用于回填股票列表缺失的名称）
# 元组：(表名, 名称所在列名)。各表列名不同，逐个适配。
_NAME_FALLBACK_TABLES = [
    ("财务.业绩报表", "股票名称"),
    ("资金流.融资融券", "股票名称"),
    ("事件.股东人数", "股票名称"),
    ("事件.大宗交易", "股票名称"),
    ("事件.董监高持股变动明细", "名称"),
]


def get_stock_list():
    """获取全部股票基础信息（含行业、上市状态）。

    行情仓库「基础信息.股票列表」中部分股票（主要是创业板/次新股）的
    股票名称字段为 NULL。为了交易明细能展示真实股票名，这里从多个
    辅助数据表（业绩报表/融资融券/股东人数/大宗交易/董监高持股变动明细）聚合
    已知的 代码→名称 映射，对缺失名称进行回填；仍缺失的用代码兜底。
    """
    df = db.query(f"""
        SELECT 股票代码, 股票名称, 行业, 上市日期, 流通股本, 上市状态
        FROM {config.TBL_STOCK}
    """)
    if df.empty:
        return df
    # 找出名称缺失的行（NULL 或空串）
    name_col = df["股票名称"]
    missing_mask = name_col.isna() | name_col.astype(str).str.strip().eq("")
    if missing_mask.any():
        # 从辅助表聚合 代码→名称（去重取首个非空）
        try:
            uni = " UNION ALL ".join(
                f"SELECT CAST(股票代码 AS VARCHAR) AS 代码, {namecol} AS 名称 FROM {t} "
                f"WHERE {namecol} IS NOT NULL AND TRIM(CAST({namecol} AS VARCHAR)) <> ''"
                for t, namecol in _NAME_FALLBACK_TABLES
            )
            aux = db.query(f"""
                SELECT 代码, MIN(名称) AS 名称
                FROM ( {uni} )
                GROUP BY 代码
            """)
            if not aux.empty:
                fallback = dict(zip(aux["代码"].astype(str), aux["名称"]))
                missing_codes = df.loc[missing_mask, "股票代码"].astype(str)
                df["股票名称"] = df["股票名称"].astype(object)
                for i, c in missing_codes.items():
                    if not df.loc[i, "股票名称"] or str(df.loc[i, "股票名称"]).strip() == "":
                        df.at[i, "股票名称"] = fallback.get(c, df.loc[i, "股票代码"])
        except Exception:  # noqa: BLE001 补全失败不影响主体查询
            pass
    return df


def get_index_constituents(index_code):
    """获取某指数全部成分股代码。

    注意：数据库「行情.指数成分」表的指数代码字段为空，
    且品种代码字段为空，只有股票代码与非空股票名称。
    因此这里按名称去重取该表全部 A 股代码作为该指数成分近似。
    若需要精确成分，可后续用 akshare/申万成分表补充。
    """
    df = db.query(f"""
        SELECT DISTINCT 股票代码
        FROM {config.TBL_STOCK}
        WHERE 上市状态 = 1
    """)
    return df["股票代码"].tolist()


def _alive_universe(date=None):
    """取截至 date（含）最后一个交易日的在册股票（当时有交易记录）。

    比『始终用今日成分』更诚实的关键点：
      - 传入 date 时，按该时点取在册股，历史窗口会把『当时活着、后来退市』的股票计入，
        从而消除『成分冻结在最新时点』的幸存者偏差；date=None 才回退到最新在册。
    """
    if date:
        frag = f"交易日期 = (SELECT MAX(交易日期) FROM {config.TBL_DAILY} WHERE 交易日期 <= '{date}')"
    else:
        frag = f"交易日期 = (SELECT MAX(交易日期) FROM {config.TBL_DAILY})"
    df = db.query(f"SELECT DISTINCT 股票代码 FROM {config.TBL_DAILY} WHERE {frag}")
    return df["股票代码"].tolist() if df is not None and len(df) else []


# IT-200 · 指数成分名义数：完整度守卫阈值(<60%视为残缺期→回落时点在册全市场，杜绝前视/缺员扭曲)
_SCD_NOMINAL = {"000300": 300, "000905": 500, "000852": 1000,
                "000016": 50, "399001": 500, "399006": 100,
                "399005": 100, "399330": 100, "399441": 30}

def get_index_constituents_by_name(index_code, date=None):
    """按「指数成分历史SCD」返回某指数在某时点的真实成分（可选时点），消除前视偏差。

    数据源 `行情.指数成分历史SCD`(IT-200)：
      - 深市(399001/399005/399006/399330/399441)：国证CNI 2021-12~今 完整成分+纳入/剔除
      - 沪市(000016/000300/000905)：新浪真实历史(2005~2010)进出记录
    逻辑：
      - date 生效：纳入日期<=date 且 (剔除日期 IS NULL 或 剔除日期>date) 的在册成分
      - date=None：当前在册（剔除日期 IS NULL）
      - 完整度守卫：不足名义成分 60% 的残缺期视为无完整快照 → 返回 []，
        由上层回退「该时点在册全市场」，消除未来函数/幸存者偏差。
    """
    if not index_code:
        return []
    if date:
        cond = (f"纳入日期 <= '{date}' "
                f"AND (剔除日期 IS NULL OR 剔除日期 > '{date}')")
    else:
        cond = "剔除日期 IS NULL"
    df = db.query(
        f"SELECT DISTINCT 股票代码 FROM {config.TBL_INDEX_SCD} WHERE 指数代码=? AND {cond}",
        [index_code])
    codes = df["股票代码"].tolist() if df is not None and len(df) else []
    need = _SCD_NOMINAL.get(index_code)
    if need and len(codes) < 0.6 * need:
        return []   # 残缺期 → 交上层回退时点在册全市场
    return codes


def get_industry_by_date(code, date=None):
    """按「申万行业逐时点归属SCD」返回某股票在某时点的申万一级行业（消除前视偏差）。

    数据源 `行业.申万行业分类`(IT-205)：官方 swsresearch StockClassifyUse_stock.xls，
    主键(股票代码,生效日期,级别)，12905 行逐时点归属。逻辑：
      - date 生效：取 生效日期<=date 且为最新的 1 行（即该时点在册行业）
      - date=None：取 生效日期 且生效日期 为全表最新的 1 行（当前行业）
    返回 dict {申万代码,申万名称}；无记录返回 None（交上层按该股真实数据口径处理）。
    """
    if not code:
        return None
    sql = (
        f"SELECT 申万代码, 申万名称 FROM {config.TBL_SW_INDUSTRY} "
        f"WHERE 股票代码 = ? AND 级别 = 1"
    )
    params = [code]
    if date:
        sql += " AND 生效日期 <= ?"
        params.append(str(date))
    sql += " ORDER BY 生效日期 DESC LIMIT 1"
    df = db.query(sql, params)
    if df is not None and len(df):
        return {"申万代码": df.iloc[0]["申万代码"], "申万名称": df.iloc[0]["申万名称"]}
    return None


def get_pool_codes(pool_key, date=None):
    """根据股票池关键词返回该池的股票代码列表（可选按时点 date 取池）。

    支持：沪深300 / 中证500 / 中证1000 / 上证50 / 创业板 / 全市场 / 深证成指。
    策略：
      - 沪300/中证500/中证1000/上证50 → 用指数权重表精确成分（优先按时点，历史无快照则回退时点在册全市场）
      - 创业板 → 用 300/301 代码前缀；全市场 → 当日（或 date）有交易记录的全部股票
    诚实性说明：date 生效时按『该时点在册』取池，历史窗口不再被冻结在最新成分上，
    消除由『成分时点错误』导致的幸存者偏差虚高。
    """
    key = (pool_key or "").strip()
    if not key:
        key = "沪深300"

    # 精确指数成分池（按时点取；历史窗口无成分快照则落到时点在册全市场）
    index_codes = {
        "沪深300": "000300",
        "中证500": "000905",
        "中证1000": "000852",
        "上证50": "000016",
        "深证成指": "399001",
    }
    if key in index_codes:
        codes = get_index_constituents_by_name(index_codes[key], date)
        if codes:
            return codes
        return _alive_universe(date)

    # 中证800 = 沪深300 ∪ 中证500（数据源无 000906 权重表，用两池并集精确近似）
    if key == "中证800":
        a = get_index_constituents_by_name("000300", date)
        b = get_index_constituents_by_name("000905", date)
        merged = list(dict.fromkeys((a or []) + (b or [])))
        if merged:
            return merged
        return _alive_universe(date)

    # 创业板 / 创业板指：300/301 代码前缀（按时点在册）
    if key in ("创业板", "创业板指"):
        if date:
            frag = (f"交易日期 = (SELECT MAX(交易日期) FROM {config.TBL_DAILY} "
                    f"WHERE 交易日期 <= '{date}')")
        else:
            frag = f"交易日期 = (SELECT MAX(交易日期) FROM {config.TBL_DAILY})"
        df = db.query(f"""
            SELECT DISTINCT 股票代码 FROM {config.TBL_DAILY}
            WHERE (股票代码 LIKE '300%' OR 股票代码 LIKE '301%') AND {frag}
        """)
        return df["股票代码"].tolist() if df is not None and len(df) else []

    # 全市场及回退：当日（或 date）全部有交易记录的股票
    return _alive_universe(date)


def get_factors(code, start=None, end=None):
    """获取单只股票核心因子。"""
    sql = f"SELECT * FROM {config.TBL_FACTOR} WHERE 股票代码 = ?"
    params = [code]
    if start:
        sql += " AND 交易日期 >= ?"
        params.append(str(start))
    if end:
        sql += " AND 交易日期 <= ?"
        params.append(str(end))
    sql += " ORDER BY 交易日期"
    return db.query(sql, params)


def get_5min(code, start=None, end=None, limit=None):
    """获取单只股票 5分钟K线（IT-121 · 读跨断口统一视图）。

    返回 DataFrame: [交易日期, 时间标签, 开盘, 最高, 最低, 收盘, 成交量, 成交额]
    升序按 (交易日期, 时间标签)；limit>0 时只返回最近 limit 根（整段先按兴趣窗口过滤再 tail）。
    注意：统一视图内「涨跌幅」在分钟K行多为 NULL，涨停/跌停等 A股 规则判定依赖日K，
          分钟K仅用于精确买卖时点，不做日内价格带判定。
    """
    if _source_disabled(config.TBL_MINUTE):
        return pd.DataFrame()
    # IT-121：统一视图名「5分钟K线统一视图」以数字开头，DuckDB 裸标识符无法解析，
    # 需按 data_lifecycle 约定把库/表分别加双引号；常量本身保持无引号以便元数据比对。
    _cat, _, _tbl = config.TBL_MINUTE.partition(".")
    _src = f'"{_cat}"."{_tbl}"'
    sql = f"""
        SELECT 交易日期, 时间标签,
               开盘价 AS 开盘, 最高价 AS 最高, 最低价 AS 最低,
               收盘价 AS 收盘, 成交量, 成交额
        FROM {_src}
        WHERE 股票代码 = ?
    """
    params = [code]
    if start:
        sql += " AND 交易日期 >= ?"
        params.append(str(start))
    if end:
        sql += " AND 交易日期 <= ?"
        params.append(str(end))
    sql += " ORDER BY 交易日期, 时间标签"
    df = db.query(sql, params)
    if limit is not None and limit > 0 and len(df) > limit:
        df = df.tail(int(limit))
    return df


def get_fund_flow(code, start=None, end=None):
    """获取单只股票详细资金流。"""
    sql = f"""
        SELECT 交易日期, 主力净流入, 超大单净额, 大单净额, 中单净额, 小单净额,
               超大单主买额 AS 超大单买入额, 超大单主卖额 AS 超大单卖出额
        FROM {config.TBL_FUND}
        WHERE 股票代码 = ?
    """
    params = [code]
    if start:
        sql += " AND 交易日期 >= ?"
        params.append(str(start))
    if end:
        sql += " AND 交易日期 <= ?"
        params.append(str(end))
    sql += " ORDER BY 交易日期"
    return db.query(sql, params)


def get_financial(code, periods=8):
    """获取单只股票最近 N 期财务季报。"""
    return db.query(f"""
        SELECT 报告期, 公告日期, 营业收入, 营收同比, 净利润, 净利同比,
               扣非净利润, 净资产收益率, 毛利率, 净利率
        FROM {config.TBL_FIN}
        WHERE 股票代码 = ?
        ORDER BY 报告期 DESC
        LIMIT ?
    """, [code, periods])


def get_meta():
    """返回数据覆盖概览（供前端展示数据是否就绪）。"""
    pools = {}
    for p in ["沪深300", "中证500", "中证1000", "上证50", "创业板", "全市场"]:
        pools[p] = len(get_pool_codes(p))
    return {
        "daily": db.query_one(
            f"SELECT COUNT(*) AS n, MIN(交易日期) AS s, MAX(交易日期) AS e, COUNT(DISTINCT 股票代码) AS c FROM {config.TBL_DAILY}"
        ),
        "index": db.query_one(
            f"SELECT COUNT(*) AS n, MIN(交易日期) AS s, MAX(交易日期) AS e FROM {config.TBL_INDEX}"
        ),
        "factor": db.query_one(
            f"SELECT COUNT(*) AS n, MIN(交易日期) AS s, MAX(交易日期) AS e FROM {config.TBL_FACTOR}"
        ),
        "fundflow": db.query_one(
            f"SELECT COUNT(*) AS n, MIN(交易日期) AS s, MAX(交易日期) AS e FROM {config.TBL_FUND}"
        ),
        "financial": db.query_one(
            f"SELECT COUNT(*) AS n, MIN(报告期) AS s, MAX(报告期) AS e FROM {config.TBL_FIN}"
        ),
        "pools": pools,
    }