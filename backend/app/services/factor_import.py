"""因子源自动增量导入服务

自动扫描因子源目录（默认 data/factor_source）下的所有 *.parquet 文件，
识别出现（或新增）的因子列，做增量入库：
  1) 「因子.自定义因子」宽表：为新增因子列 ALTER TABLE 加列，并按 (股票代码,交易日期)
     与已有数据 merge 填充（已存在行 UPDAT、不存在行 INSERT），不做全表重建。
  2) 「生命周期.因子」表：注册新因子元数据（名称/类别/阶段/IC值/IR值/IC趋势/来源），
     供因子库前端自动展示。因子ID 用 `au_<列名>` 保证幂等（重复运行不产生重复）。

设计要点：
  - 只扫列名（pyarrow read_schema）判断是否含新因子，避免每次全量读大盘数据。
  - 已入库列 = 宽表「因子.自定义因子」现有列（去掉 股票代码/交易日期）。
  - 新因子列 = 所有 parquet 的列集合 - 非因子白名单 - 已入库列。
  - IC/IR/IC趋势 自动重算（逐日横截面 Spearman，因子 vs 次日收益），与 import_user_factors 同口径。
  - 前端进入因子库页自动调 pullFactorsBackend() 实时读库，新因子自动可见，无需手动添加。

对外接口：
  - run_import(sources=None)                    手动触发一次增量导入，返回报告
  - last_result()                               最近一次导入结果
  - start_scheduler()                            启动后台定时扫描线程（幂等）
"""
import json
import pathlib
import threading
import traceback
from datetime import datetime

import duckdb
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from .. import config, db

# 宽表固定列（非因子列）：股票代码 / 交易日期
_WIDE_KEY_COLS = ("股票代码", "交易日期")

# 因子ID 前缀：au = auto-import（与手动 cu* 区分）
_AUTO_ID_PREFIX = "au"

# 收敛为 app/db.dbc_write_lock 全局共享单例：因子自动导入写「因子.自定义因子」宽表
# 与「生命周期.因子」元数据，与 recipe_proof/agent_orchestrator 等写同一结果库的模块
# 共用一把锁，杜绝跨模块各自持锁导致的非全局串行化（"Conflict on update!" / "different configuration"）。
_lock = db.dbc_write_lock
_scheduler_started = False
_LAST = {"time": None, "report": None}


# ============================================================
# 基础工具
# ============================================================

def _norm_code(ts_code):
    """ts_code（如 000006.SZ）→ 6 位数字股票代码。"""
    s = str(ts_code)
    if "." in s:
        s = s.split(".")[0]
    return s.zfill(6)


def _find_close_source():
    """IT-222-C · close 补充源已统一到 DuckDB，不再依赖外部行情 parquet。

    旧实现：从因子源目录里挑选含 close 的 all_factors_combined.parquet。
    用户决策统一 DuckDB 后，该技术因子 parquet 已废除删除；close 统一改从
    DuckDB 主库「行情.日K线不复权」读取（见 _load_close_from_db）。
    保留本函数仅为兼容旧调用（返回 None，由调用方走 DB 兜底）。
    """
    return None


def _load_close_from_db(date_min=None):
    """从 DuckDB 主库「行情.日K线不复权」读 close，作为 IC 校验的次日收益来源。

    替代被废除的 all_factors_combined.parquet：L2/自定义因子源 parquet（l2_custom_factors）
    只有因子列 + ts_code/date 缺 close，compute_ic 依赖 close 计算次日收益。
    DuckDB 覆盖全市场且推进到最新交易日，与回测口径同构。
    返回 DataFrame(ts_code_norm, date, close)。
    """
    try:
        import duckdb as _ddb
        con = _ddb.connect(config.DB_PATH, read_only=True)
        try:
            params = []
            sql = (f'SELECT "股票代码", "交易日期", "收盘价" AS close '
                   f'FROM "行情"."日K线不复权"')
            if date_min:
                sql += ' WHERE "交易日期" >= ?'
                params.append(date_min)
            df = con.execute(sql, params).fetchdf()
            if df is None or df.empty:
                return None
            df["ts_code_norm"] = df["股票代码"].astype(str).str.zfill(6)
            df = df.rename(columns={"交易日期": "date"})
            return df[["ts_code_norm", "date", "close"]]
        finally:
            con.close()
    except Exception:  # noqa: BLE001
        return None


def _is_numeric_type(t):
    """判断 pyarrow 类型是否为数值型（float/double/int），排除 bool/string/timestamp 等。"""
    import pyarrow as pa
    try:
        if pa.types.is_boolean(t):
            return False
        if pa.types.is_string(t) or pa.types.is_large_string(t):
            return False
        if pa.types.is_timestamp(t) or pa.types.is_date(t) or pa.types.is_time(t):
            return False
        if pa.types.is_floating(t) or pa.types.is_integer(t):
            return True
        # 常见数值类型显式白名单
        return str(t) in ("double", "float", "int8", "int16", "int32", "int64",
                          "uint8", "uint16", "uint32", "uint64", "float16")
    except Exception:  # noqa: BLE001
        return True


def _spearman(a, b):
    """手工 Spearman 秩相关（避免依赖 scipy）。"""
    a = pd.Series(a.values, index=a.index)
    b = pd.Series(b.values, index=b.index)
    mask = a.notna() & b.notna()
    a, b = a[mask], b[mask]
    if len(a) < 20:
        return np.nan
    ra = a.rank(method="average").astype(float)
    rb = b.rank(method="average").astype(float)
    ra = ra - ra.mean()
    rb = rb - rb.mean()
    denom = float(np.sqrt((ra * ra).sum() * (rb * rb).sum()))
    if denom == 0:
        return np.nan
    return float((ra * rb).sum() / denom)


def _period_mean(series, end_date, days):
    """取某日期前 days 天（含）范围内的 IC 均值；不足则退化为全期均值。"""
    if end_date is None or series is None or len(series) == 0:
        return None
    win = series[series.index <= end_date]
    if len(win) == 0:
        return None
    cutoff = win.index.max() - pd.Timedelta(days=days)
    sub = win[win.index >= cutoff]
    if len(sub) < 5:
        return round(float(win.mean()), 4)
    return round(float(sub.mean()), 4)


def compute_ic(df, factor_cols):
    """逐日横截面 Spearman IC：因子值 与 次日收益 的秩相关。

    返回 {col: {mean, ir, trend:{m1,m3,all}}}，与 import_user_factors 同口径。
    """
    df = df.sort_values(["ts_code_norm", "date"])
    df["fwd_ret"] = df.groupby("ts_code_norm")["close"].transform(
        lambda s: s.shift(-1) / s - 1.0
    )
    dkey = df["date"].astype(str)
    ret = df["fwd_ret"]
    res = {}
    end_date = pd.to_datetime(df["date"].max())
    for col in factor_cols:
        if col not in df.columns:
            res[col] = {"mean": None, "ir": None, "trend": None}
            continue
        vals = (
            pd.DataFrame({"f": df[col], "r": ret, "d": dkey})
            .groupby("d")
            .apply(lambda g: _spearman(g["f"], g["r"]), include_groups=False)
        )
        clean = vals.dropna()
        if len(clean) == 0:
            res[col] = {"mean": None, "ir": None, "trend": None}
            continue
        mean = float(clean.mean())
        std = float(clean.std(ddof=0))
        ir = round(mean / std, 4) if std and std > 0 else None
        ts = clean.copy()
        try:
            ts.index = pd.to_datetime(ts.index)
        except Exception:  # noqa: BLE001
            ts = clean
        res[col] = {
            "mean": round(mean, 4),
            "ir": ir,
            "trend": {
                "m1": _period_mean(ts, end_date, 30),
                "m3": _period_mean(ts, end_date, 90),
                "all": round(mean, 4),
            },
        }
    return res


# ============================================================
# 已入库列 / 候选列检测
# ============================================================

def _wide_existing_cols(con):
    """宽表「因子.自定义因子」当前已有列集合（去掉 股票代码/交易日期）。"""
    try:
        cols = [r[1] for r in con.execute(
            f"PRAGMA table_info('{config.TBL_CUSTOM_FACTOR}')"
        ).fetchall()]
        return {c for c in cols if c not in _WIDE_KEY_COLS}
    except Exception:  # noqa: BLE001
        return set()


def _scan_parquet_schemas(sources, recursive=False):
    """扫描目录/文件，返回 [{path, cols:[...]}]。只读 schema，不加载数据。

    只保留数值类型（float/double/int）的列作为候选因子列，
    显式排除布尔/字符串/时间等非连续数值列（如 is_main、trade_date 等），
    避免把标记列误当成因子。

    recursive=True 时递归扫描子目录（如 year_cache/），用于 D9「提交验证」的
    数据源能力判定——部分历史因子（均线乖差/量价背离/反转组合等）的真实数据
    列存放在 year_cache/ 年度缓存中，若只扫根目录会误判为"无数据源"。
    注意：自动导入 run_import 保持根目录扫描（recursive=False），避免把
    year/is_main 等元数据列误注册成因子。
    """
    found = []
    if sources:
        for src in sources:
            p = pathlib.Path(src)
            if p.is_dir():
                for f in sorted(p.rglob("*.parquet") if recursive else p.glob("*.parquet")):
                    found.append(f)
            elif p.is_file() and p.suffix.lower() == ".parquet":
                found.append(p)
    else:
        base = pathlib.Path(config.FACTOR_SOURCE_DIR)
        if base.is_dir():
            found = sorted(base.rglob("*.parquet") if recursive else base.glob("*.parquet"))
    out = []
    for f in found:
        try:
            schema = pq.read_schema(str(f))
            cols = [
                schema.field(i).name
                for i in range(len(schema))
                if _is_numeric_type(schema.field(i).type)
            ]
            out.append({"path": str(f), "cols": cols})
        except Exception as e:  # noqa: BLE001
            print(f"[因子导入] 读取 schema 失败 {f}: {e}")
    return out


def _suggest_category(col):
    """按列名关键词启发式地给因子一个建议分类（供人工复核清单预填，非权威判定）。
    匹配到则给出建议；否则返回空字符串，由用户在前端勾选时自行选择。"""
    c = (col or "").lower()
    cues = [
        # 类别, 命中关键词
        ("动量", ["momentum", "mo", "roc", "rsi", "macd", "kdj", "psy", "_mt_", "mot"]),
        ("反转", ["reversal", "rev", "meanrever", "rsv"]),
        ("量价", ["volume", "amount", "volratio", "turnover", "obv", "va", "量", "换手"]),
        ("波动", ["volatility", "std", "sigma", "atr", "波", "波动"]),
        ("趋势均线", ["ma", "ema", "sma", "线", "乖离", "bias", "均线"]),
        ("成长", ["growth", "grow", "roe", "roa", "eps", "revenue", "profit", "净利", "营收"]),
        ("估值", ["pe", "pb", "ps", "pcf", "估值", "pe_", "pb_", "cfp"]),
        ("资金流", ["mm", "inflow", "outflow", "north", "北向", "资金", "flow", "主力"]),
    ]
    for cat, keys in cues:
        if any(k in c for k in keys):
            return cat
    return ""


def scan_candidates(sources=None):
    """Dry-run 候选因子扫描：识别因子源目录中「尚未入库」的新因子列，**不入库**。

    返回候选清单 [{列名, 名称, 建议分类, 来源文件, 是否已入库, IC值, IR值}]，
    供前端「因子导入复核」先展示给用户审核，人工确认后才真正入库。
    与 run_import 同口径：只扫 schema、非因子白名单过滤、排除 *_sig 衍生列。
    IT-070：读已入库列短锁，IC 预览重计算在锁外执行（不阻塞全站读）。
    """
    cand_report = {"时间": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "候选因子": [],
                   "已入库因子列数": 0, "error": None}
    # Phase 1：短锁读已入库列
    existing_cols = set()
    with _lock:
        con = None
        try:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
            existing_cols = set(_wide_existing_cols(con))
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            cand_report["error"] = str(e)[:500]
            return cand_report
        finally:
            if con:
                con.close()
    # Phase 2：无锁扫描 + IC 预览计算
    try:
        schemas = _scan_parquet_schemas(sources)
        cand = _candidate_factor_cols(schemas, existing_cols)
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        cand_report["error"] = str(e)[:500]
        return cand_report
    cand_report["已入库因子列数"] = len(existing_cols)
    cand_report["扫描parquet数"] = len(schemas)
    for col, path in cand.items():
        cname = config.CUSTOM_FACTORS.get(col, col)
        # 轻量 IC 预览：能读到含 close 的价值就提前算，给复核一个参考；（失败不阻塞列表）
        ic = ir = None
        try:
            df = _read_factor_df(path, col)
            if df is not None and col in df.columns and "close" in df.columns:
                st = compute_ic(df, [col]).get(col) or {}
                ic, ir = st.get("mean"), st.get("ir")
        except Exception:  # noqa: BLE001
            pass
        cand_report["候选因子"].append({
            "列名": col, "名称": cname,
            "建议分类": _suggest_category(col),
            "来源文件": path, "是否已入库": False,
            "IC值": ic, "IR值": ir,
        })
    # 补齐：已入库的因子列也附上（前端可看清哪些已经可用，避免重复导入）
    for col in sorted(existing_cols):
        cname = config.CUSTOM_FACTORS.get(col, col)
        cand_report["候选因子"].append({
            "列名": col, "名称": cname,
            "建议分类": _suggest_category(col),
            "来源文件": "", "是否已入库": True,
            "IC值": None, "IR值": None,
        })
    return cand_report


def confirm_import(cols):
    """确认入库：只对用户勾选确认的候选列跑增量导入（复用 _add_wide_col + IC 计算 + 元数据注册）。

    cols: 需要确认入库的列名 list。若为空则视为跳过本次（直接返回空结果）。
    返回与 run_import 相同的报告结构，但只含被确认的列。
    """
    if not cols:
        return {"时间": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "确认入库": 0, "新增因子": [], "跳过": [], "error": None, "msg": "未选择任何因子列"}
    nowt = datetime.now()
    imported = []
    skipped = []
    # Phase 1：短锁读已入库列
    existing_cols = set()
    with _lock:
        con = None
        try:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
            existing_cols = set(_wide_existing_cols(con))
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            return {"时间": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                    "确认入库": 0, "新增因子": [], "跳过": [],
                    "error": str(e)[:500]}
        finally:
            if con:
                con.close()
    # Phase 2：无锁扫描 + 读取 + 算 IC（不碰结果库）
    try:
        schemas = _scan_parquet_schemas(None)
        col2path = _candidate_factor_cols(schemas, existing_cols)
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"时间": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                "确认入库": 0, "新增因子": [], "跳过": [],
                "error": str(e)[:500]}
    prepared = []  # (col, df, ic_stat, path)
    for col in cols:
        col = str(col)
        if col in existing_cols:
            skipped.append({"列": col, "原因": "已入库，跳过"})
            continue
        path = col2path.get(col)
        try:
            df = _read_factor_df(path, col) if path else None
        except Exception:  # noqa: BLE001
            df = None
        if df is None or col not in (df.columns if df is not None else []):
            skipped.append({"列": col, "原因": "parquet 缺 ts_code/date/close 或该列，无法入库"})
            continue
        try:
            ic_map = compute_ic(df, [col])
        except Exception:  # noqa: BLE001
            ic_map = {}
        st = ic_map.get(col) or {}
        prepared.append((col, df, st, path))
    # Phase 3：短锁批量落库
    with _lock:
        con = None
        try:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
            _ensure_schemas(con)
            for col, df, st, path in prepared:
                _add_wide_col(con, col, df)
                cname = config.CUSTOM_FACTORS.get(col, col)
                fid = f"{_AUTO_ID_PREFIX}_{col}"
                ic_trend_json = json.dumps(st.get("trend") or {}, ensure_ascii=False)
                con.execute(
                    """
                    INSERT INTO 生命周期.因子
                    (因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, 更新时间, 创建时间)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (因子ID) DO UPDATE SET
                      名称=excluded.名称, 类别=excluded.类别, 阶段=excluded.阶段,
                      IC值=excluded.IC值, IR值=excluded.IR值, IC趋势JSON=excluded.IC趋势JSON,
                      关键词JSON=excluded.关键词JSON, 来源=excluded.来源, 更新时间=excluded.更新时间
                    """,
                    [fid, cname,
                     (_suggest_category(col) or "技术") or "技术",
                     "candidate", st.get("mean"), st.get("ir"),
                     ic_trend_json, '["技术","人工确认导入"]', "人工复核", nowt, nowt],
                )
                imported.append({
                    "列名": col, "名称": cname, "因子ID": fid,
                    "IC": st.get("mean"), "IR": st.get("ir"),
                    "来源文件": path,
                })
            con.commit()
            report = {
                "time": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                "确认入库": len(imported),
                "新增因子": imported,
                "跳过": skipped,
                "error": None,
            }
            _LAST["time"] = nowt
            _LAST["report"] = report
            return report
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            return {"时间": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                    "确认入库": 0, "新增因子": [], "跳过": [],
                    "error": str(e)[:500]}
        finally:
            if con:
                con.close()


def _candidate_factor_cols(schemas, already):
    """汇总所有 parquet 的候选因子列 = 列集合 - 非因子白名单 - 已入库列 - 排除后缀列。"""
    meta = set(config.FACTOR_META_COLS)
    suffixes = tuple(config.FACTOR_EXCLUDE_SUFFIXES)
    cand = {}
    for s in schemas:
        for c in s["cols"]:
            if c in meta or c in _WIDE_KEY_COLS:
                continue
            if c in already:
                continue
            if suffixes and c.lower().endswith(suffixes):
                continue  # 衍生/滞后列（如 *_sig）不作为独立因子
            cand.setdefault(c, s["path"])
    return cand  # {col: 首个含它的 parquet 路径}


# ============================================================
# 增量入库
# ============================================================

def _ensure_schemas(con):
    """确保生命周期.因子 表存在且含 IR/IC趋势列（幂等）。"""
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


def _read_factor_df(path, col):
    """读取含某因子的 parquet，返回带 ts_code_norm/date/close 的 DataFrame。"""
    df = pd.read_parquet(path)
    if "ts_code" not in df.columns or "date" not in df.columns:
        return None
    if "close" not in df.columns:
        return None
    df["ts_code_norm"] = df["ts_code"].map(_norm_code)
    return df


def _add_wide_col(con, col, df):
    """为宽表新增因子列并 merge 填充（已存在行 UPDATE、不存在行 INSERT）。"""
    out = pd.DataFrame({
        "股票代码": df["ts_code_norm"],
        "交易日期": df["date"].dt.date,
        "__v": df[col].astype("float64"),
    })
    tab = config.TBL_CUSTOM_FACTOR
    con.execute(f'ALTER TABLE {tab} ADD COLUMN IF NOT EXISTS "{col}" DOUBLE')
    con.register("_tmp_new", out)
    # 已存在行：按 (股票代码,交易日期) 更新
    con.execute(
        f"""
        UPDATE {tab} AS w
        SET "{col}" = t.__v
        FROM _tmp_new AS t
        WHERE w.股票代码 = t.股票代码 AND w.交易日期 = t.交易日期
        """
    )
    # 不存在行：插入（仅该因子列有值，其余因子列留空）
    con.execute(
        f"""
        INSERT INTO {tab} (股票代码, 交易日期, "{col}")
        SELECT t.股票代码, t.交易日期, t.__v
        FROM _tmp_new AS t
        WHERE NOT EXISTS (
            SELECT 1 FROM {tab} w
            WHERE w.股票代码 = t.股票代码 AND w.交易日期 = t.交易日期
        )
        """
    )
    con.unregister("_tmp_new")


def run_import(sources=None):
    """手动触发一次增量导入。返回报告：新增因子数、明细、跳过情况。

    性能铁律（IT-070）：重耗时的 parquet 读取与 compute_ic（逐日 Spearman）必须在全局
    dbc_write_lock 之外执行——compute_ic 只读文件/pandas，不碰结果库；若在持锁期间计算，
    每 10 分钟一次的定时导入会把锁占住数秒~数十秒，阻塞全站所有读 BT_DB 端点（策略/因子/
    浏览状态），表现为前端偶发"加载时间长"。故拆为 Phase1 短锁读已入库列 → Phase2 无锁
    扫描 + 算 IC → Phase3 短锁批量落库。落库输出与旧版完全一致。
    """
    nowt = datetime.now()
    imported = []
    skipped = []

    # Phase 1：短锁读取已入库因子列（只读元信息，快速释放）
    existing_cols = set()
    with _lock:
        con = None
        try:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
            _ensure_schemas(con)
            existing_cols = set(_wide_existing_cols(con))
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            return {"time": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                    "error": str(e)[:500]}
        finally:
            if con:
                con.close()

    # Phase 2：无锁扫描候选 + 读取 parquet + 重计算 IC（不碰结果库）
    try:
        schemas = _scan_parquet_schemas(sources)
        candidates = _candidate_factor_cols(schemas, existing_cols)
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"time": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                "error": str(e)[:500]}

    prepared = []  # (col, df, ic_stat, path)
    for col, path in candidates.items():
        try:
            df = _read_factor_df(path, col)
        except Exception:  # noqa: BLE001
            df = None
        if df is None:
            skipped.append({"列": col, "原因": "parquet 缺 ts_code/date/close"})
            continue
        try:
            ic_map = compute_ic(df, [col])
        except Exception:  # noqa: BLE001
            ic_map = {}
        st = ic_map.get(col) or {}
        prepared.append((col, df, st, path))

    # Phase 3：短锁批量落库
    with _lock:
        con = None
        try:
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            con.execute("CREATE SCHEMA IF NOT EXISTS 因子")
            _ensure_schemas(con)
            for col, df, st, path in prepared:
                _add_wide_col(con, col, df)
                # 中文名：优先内置映射，否则用列名（不臆造）
                cname = config.CUSTOM_FACTORS.get(col, col)
                fid = f"{_AUTO_ID_PREFIX}_{col}"
                ic_trend_json = json.dumps(st.get("trend") or {}, ensure_ascii=False)
                con.execute(
                    """
                    INSERT INTO 生命周期.因子
                    (因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, 更新时间, 创建时间)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (因子ID) DO UPDATE SET
                      名称=excluded.名称, 类别=excluded.类别, 阶段=excluded.阶段,
                      IC值=excluded.IC值, IR值=excluded.IR值, IC趋势JSON=excluded.IC趋势JSON,
                      关键词JSON=excluded.关键词JSON, 来源=excluded.来源, 更新时间=excluded.更新时间
                    """,
                    [fid, cname, "技术", "candidate", st.get("mean"), st.get("ir"),
                     ic_trend_json, '["技术","自动导入"]', "自动导入", nowt, nowt],
                )
                imported.append({
                    "列名": col, "名称": cname, "因子ID": fid,
                    "IC": st.get("mean"), "IR": st.get("ir"),
                    "来源文件": path,
                })
            con.commit()

            report = {
                "time": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                "扫描parquet数": len(schemas),
                "已入库因子列数": len(existing_cols),
                "检测到新因子": len(imported),
                "新增因子": imported,
                "跳过": skipped,
            }
            _LAST["time"] = nowt
            _LAST["report"] = report
            return report
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            return {"time": nowt.strftime("%Y-%m-%d %H:%M:%S"),
                    "error": str(e)[:500]}
        finally:
            if con:
                con.close()


def last_result():
    """最近一次导入结果。"""
    return _LAST


# ============================================================
# 定时自动扫描（后台线程，幂等）
# ============================================================

def _scheduler_loop():
    while True:
        try:
            r = run_import()
            if r.get("error"):
                print(f"[因子导入] 定时增量导入失败: {r['error']}")
            elif r.get("检测到新因子"):
                print(f"[因子导入] 定时扫描发现 {r['检测到新因子']} 个新因子，已自动入库 ✅")
        except Exception as e:  # noqa: BLE001
            print(f"[因子导入] 定时扫描异常: {e}")
        threading.Event().wait(int(config.FACTOR_IMPORT_INTERVAL))


def start_scheduler():
    """启动每 N 分钟自动扫描因子源目录的后台线程（幂等，仅一次）。"""
    global _scheduler_started
    if _scheduler_started:
        return
    _scheduler_started = True
    t = threading.Thread(target=_scheduler_loop, name="factor-import-scheduler", daemon=True)
    t.start()
    print(f"[因子导入] 已启动自动增量导入定时器（每 {config.FACTOR_IMPORT_INTERVAL} 秒扫描 {config.FACTOR_SOURCE_DIR}）")


if __name__ == "__main__":
    res = run_import()
    print(json.dumps(res, ensure_ascii=False, indent=2))