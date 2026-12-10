"""因子真实 IC 校验任务服务

D8 真实运行证明：把「候选→验证中」从模拟倒计时改为后端真实 IC 计算任务。
背景：之前前端「验证中」用 validatingStart 时间差线性推进到 180 秒的模拟进度条，
     完全没有调用真实 IC 计算——用户看到进度在动，但系统根本没在算，违反 D8 铁律。

本模块做了三件事：
1) 真实计算：触发后用后台线程读取因子的真实数据列，跑逐日横截面 Spearman IC，
   汇总 IR / IC趋势（近1月/近3月/全期），与 import_user_factors 同口径。
2) 阶段化真实进度：把计算拆成「读取行情 → 计算逐日IC → 汇总IR/趋势 → 写回结果」
   四个阶段，前端轮询 GET 拿到真实的 stage / progress，而非时间倒计时。
3) 结果回写 + 跨会话持久化：完成后把真实 IC/IR/IC趋势 写回 生命周期.因子，
   并记录本次验证用时（D8 历史用时参考）；任务状态持久化到 DB，刷新页面可恢复，
   不归零。

数据列定位（因子 → 数据列）：
  - 用户导入 cu* 因子：按中文名反查 config.CUSTOM_FACTORS（如 五日均线乖离→ma5_ratio）
  - 自动导入 au_* 因子：id 前缀 au_ 即数据列（如 au_s18a→s18a）
  - 预置 f* 因子：无独立数据列 → 如实提示"无数据源，无法自动验证"，绝不伪造进度
"""
import json
import threading
import time
import traceback
from datetime import datetime

import pandas as pd

from .. import config, db
from . import factor_import

# 任务状态机
_IDLE = "idle"
_RUNNING = "running"
_DONE = "done"
_ERROR = "error"

# 无数据源（预置因子）的返回态
_NODATA = "nodata"

# 内存任务表：fid -> {status, stage, progress, message, started, done_at, elapsed, result}
_TASKS = {}
_lock = threading.Lock()

# 四阶段真实进度划分（占 100%）
_STAGES = [
    ("load", "读取行情数据", 0.40),
    ("ic", "计算逐日 IC", 0.40),
    ("agg", "汇总 IR / IC 趋势", 0.15),
    ("write", "写回结果", 0.05),
]


# ==================== 数据列定位 ====================

_COL_INDEX_CACHE = {"t": 0.0, "idx": None}
_COL_INDEX_TTL = 60.0  # 秒：parquet schema 索引缓存有效期（因子源文件极少变动）


def _build_col_index(force=False):
    """扫描一次所有因子源 parquet 的 schema，构建 列名→首个行情文件 的能力索引。

    供 list_factors 批量判定 canValidate 复用，避免对每个因子都重复扫描 parquet
    （否则 48 个因子 = 48 次全量目录扫描，接口会明显变慢）。
    recursive=True：覆盖 year_cache/ 子目录，恢复均线乖差/量价背离等历史因子
    的真实数据源判定（否则误判为无数据源）。
    返回 {col: path}，失败返回 {}。
    IT-070：加模块级 TTL 缓存——factor_meta 会对 8090 个因子逐个调用本函数，
    若每次都全量 rglob 扫盘 + 读每个 parquet schema，单次接口会卡 4~23s 且占用
    全局写锁；缓存后全站共享同一份索引，60s 内不再重复扫盘。
    """
    now = time.time()
    if not force and _COL_INDEX_CACHE["idx"] is not None and (now - _COL_INDEX_CACHE["t"]) < _COL_INDEX_TTL:
        return _COL_INDEX_CACHE["idx"]
    try:
        schemas = factor_import._scan_parquet_schemas(None, recursive=True)
        idx = {}
        for s in schemas:
            for c in s["cols"]:
                idx.setdefault(c, s["path"])
        _COL_INDEX_CACHE["t"] = now
        _COL_INDEX_CACHE["idx"] = idx
        return idx
    except Exception:  # noqa: BLE001
        return {}


def _find_col_source(col, col_index=None):
    """在所有因子源 parquet 中查找含某列的行情文件路径。

    col_index 非空时直接查索引（避免重复扫描）；否则按需扫描（recursive=True
    覆盖 year_cache 子目录）。
    """
    if col_index is not None:
        return col_index.get(col)
    try:
        schemas = factor_import._scan_parquet_schemas(None, recursive=True)
        for s in schemas:
            if col in s["cols"]:
                return s["path"]
    except Exception:  # noqa: BLE001
        pass
    return None


def _factor_to_column(fid, name, col_index=None):
    """因子 → 数据列。返回 (col, src) 或 (None, reason)。"""
    if not fid:
        return None, "因子标识缺失，无法定位数据源"
    # 自动导入：id = au_<列名>
    if fid.startswith("au_"):
        col = fid[3:]
        src = _find_col_source(col, col_index)
        if src:
            return col, src
        return None, f"数据列 {col} 未在因子源目录中找到对应行情文件"
    # 用户导入：按中文名反查 CUSTOM_FACTORS（单一事实来源）
    if fid.startswith("cu"):
        nm = (name or "").strip().replace("因子", "")
        col = config.CUSTOM_FACTORS.get(nm)
        if col:
            src = _find_col_source(col, col_index)
            if src:
                return col, src
            return None, f"数据列 {col} 未在因子源目录中找到对应行情文件"
        # 反向：名称里含某因子中文名
        for cname, c in config.CUSTOM_FACTORS.items():
            if cname in (name or ""):
                src = _find_col_source(c, col_index)
                if src:
                    return c, src
        return None, f"因子「{name}」未匹配到内置数据列，无法自动验证 IC"
    # 预置因子：无数据列
    return None, "该因子为内置示例，无独立行情数据源，无法自动验证 IC（如需真实验证请使用导入的自定义因子）"


def factor_can_validate(fid, name, col_index=None):
    """判断因子是否有可自动验证 IC 的数据列（D9 门禁统一口径）。

    供前端校验「提交验证」准入：无独立数据源（预置因子/列缺失）直接返回 False，
    按钮置灰并说明原因，避免"点了又被打回"。
    """
    col, _ = _factor_to_column(fid, name, col_index)
    return bool(col)


# ==================== 任务管理 ====================

def _now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _elapsed_s(started):
    try:
        return round(time.time() - started, 1)
    except Exception:  # noqa: BLE001
        return 0.0


def _persist(fid, state):
    """把任务状态持久化到 DB（跨会话恢复用）。幂等建表。"""
    try:
        # 写因子验证状态，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
        with db.dbc_write_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                con.execute(
                    """
                    CREATE TABLE IF NOT EXISTS 生命周期.因子验证 (
                        因子ID      VARCHAR PRIMARY KEY,
                        状态        VARCHAR,
                        阶段        VARCHAR,
                        进度        DOUBLE,
                        消息        VARCHAR,
                        开始时间    TIMESTAMP,
                        完成时间    TIMESTAMP,
                        用时秒      DOUBLE,
                        结果JSON    VARCHAR,
                        更新时间    TIMESTAMP
                    )
                    """
                )
                con.execute(
                    """
                    INSERT INTO 生命周期.因子验证
                    (因子ID, 状态, 阶段, 进度, 消息, 开始时间, 完成时间, 用时秒, 结果JSON, 更新时间)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (因子ID) DO UPDATE SET
                      状态=excluded.状态, 阶段=excluded.阶段, 进度=excluded.进度,
                      消息=excluded.消息, 完成时间=excluded.完成时间, 用时秒=excluded.用时秒,
                      结果JSON=excluded.结果JSON, 更新时间=excluded.更新时间
                    """,
                    [
                        fid, state.get("status"), state.get("stage"),
                        state.get("progress"), state.get("message"),
                        state.get("started_dt"), state.get("done_dt"),
                        state.get("elapsed"), json.dumps(state.get("result"), ensure_ascii=False),
                        datetime.now(),
                    ],
                )
                con.commit()
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        pass


def _update(fid, **kw):
    with _lock:
        t = _TASKS.setdefault(fid, {"status": _IDLE})
        t.update(kw)
        t["updated"] = _now_str()
        _persist(fid, t)


def create_task(fid, name):
    """创建真实 IC 校验任务并启动后台线程。返回 {started, status} 或 {nodata/resume}。"""
    with _lock:
        existing = _TASKS.get(fid)
        if existing and existing.get("status") == _RUNNING:
            return {"status": "running", "started": False, "message": "该因子正在验证中，请稍候"}

    # 定位数据列（同步，快）
    col, src = _factor_to_column(fid, name)
    if not col:
        # 无数据源：记录成 nodata，供前端如实提示（不伪造进度）
        _update(fid, status=_NODATA, stage="nodata", progress=0.0,
                message="该因子无独立数据源，无法自动验证 IC", started=None, done_dt=None,
                elapsed=None, result=None)
        return {"status": _NODATA, "started": False, "message": "该因子无独立数据源，无法自动验证 IC"}

    started = time.time()
    _update(fid, status=_RUNNING, stage="load", progress=0.0,
            message="正在读取行情数据…", started_dt=datetime.now(),
            done_dt=None, elapsed=None, result=None, col=col, src=src)

    t = threading.Thread(target=_run, args=(fid, col, src, started), daemon=True)
    t.start()
    return {"status": "running", "started": True, "message": "已启动真实 IC 校验"}


def _load_factor_with_close(src, col):
    """读取含因子列的行情数据，并确保带上 close（次日收益计算必需）。

    缺陷背景：部分因子源文件（如 l2_custom_factors.parquet）只有因子列 + ts_code/date，
    没有 close；而 compute_ic 依赖 close 计算次日收益。若直接复用 _read_factor_df，
    会因缺 close 返回 None，导致真实 IC 校验必然失败（D8 真实运行证明硬伤）。

    IT-222-C 修复：因子源缺 close 时，不再依赖外部行情 parquet（all_factors_combined.parquet
    已废除），统一从 DuckDB 主库「行情.日K线不复权」按 ts_code+date 合并 close。
    """
    if not src:
        return None
    try:
        # 直接读 parquet（不可依赖 _read_factor_df：它因缺 close 会直接返回 None，
        # 从而绕过"补充 close"逻辑）。此处先取原始 DataFrame。
        df = pd.read_parquet(src)
        if df is None or df.empty:
            return None
        if "ts_code" not in df.columns or "date" not in df.columns:
            return None
        df["ts_code_norm"] = df["ts_code"].map(factor_import._norm_code)
        if col not in df.columns:
            return df
        if "close" in df.columns:
            return df
        # 缺 close：从 DuckDB 主库补充（统一 DuckDB，替代已废除的外部行情 parquet）
        cdf = factor_import._load_close_from_db()
        if cdf is not None and not cdf.empty:
            df = df.drop(columns=["ts_code"], errors="ignore").merge(
                cdf[["ts_code_norm", "date", "close"]],
                on=["ts_code_norm", "date"], how="left"
            )
        return df
    except Exception:  # noqa: BLE001
        return None


def _run(fid, col, src, started):
    """后台线程：按阶段执行真实 IC 计算，实时更新进度，完成后写回结果。"""
    try:
        # 阶段① 读取行情数据（0% → 40%）
        _update(fid, stage="load", progress=0.05, message=f"正在读取行情数据（{src}）…")
        df = _load_factor_with_close(src, col)
        if df is None or col not in df.columns:
            raise RuntimeError(f"行情文件缺少数据列 {col}，无法计算")
        if "close" not in df.columns:
            raise RuntimeError(f"行情文件缺少 close 列，且未找到可补充的行情源，无法计算次日收益")
        df = df.dropna(subset=[col])
        _update(fid, stage="load", progress=0.40,
                message=f"已读取 {len(df)} 行行情数据，开始计算逐日 IC…")

        # 阶段② 计算逐日 IC（40% → 80%）
        _update(fid, stage="ic", progress=0.45, message="正在计算全市场逐日横截面 IC…")
        ic_map = factor_import.compute_ic(df, [col])
        st = ic_map.get(col) or {}
        _update(fid, stage="ic", progress=0.80, message="逐日 IC 计算完成，汇总 IR 与趋势…")

        # 阶段③ 汇总 IR / IC 趋势（80% → 95%）
        _update(fid, stage="agg", progress=0.95, message="正在汇总 IR 与近1月/近3月趋势…")

        # 阶段④ 写回结果（95% → 100%）
        result = {
            "ic": st.get("mean"),
            "ir": st.get("ir"),
            "trend": st.get("trend") or {},
            "elapsed": _elapsed_s(started),
            "samples": len(df),
        }
        _write_result(fid, result)
        _update(fid, status=_DONE, stage="write", progress=1.0,
                message="IC 校验完成", started_dt=None, done_dt=datetime.now(),
                elapsed=result["elapsed"], result=result)
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        _update(fid, status=_ERROR, stage="error", progress=0.0,
                message=f"IC 校验失败：{str(e)[:200]}", started_dt=None,
                done_dt=datetime.now(), elapsed=_elapsed_s(started),
                result={"error": str(e)[:200]})


def _write_result(fid, result):
    """把真实 IC/IR/IC趋势 写回 生命周期.因子（权威口径）。"""
    try:
        # 写因子验证结果，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
        with db.dbc_write_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                con.execute(
                    """
                    UPDATE 生命周期.因子
                    SET IC值=?, IR值=?, IC趋势JSON=?, 更新时间=?
                    WHERE 因子ID=?
                    """,
                    [result.get("ic"), result.get("ir"),
                     json.dumps(result.get("trend") or {}, ensure_ascii=False),
                     datetime.now(), fid],
                )
                con.commit()
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        pass


def get_task(fid, name=""):
    """获取任务状态。内存优先；不在内存（跨会话/重启）则查 DB 恢复。"""
    with _lock:
        t = _TASKS.get(fid)
        if t:
            return _sanitize(t)
    # DB 恢复（跨会话）
    db = _load_persisted(fid)
    if db:
        # 补全无数据源/历史已完成信息
        if not db.get("result") and db.get("status") == _NODATA:
            col, _ = _factor_to_column(fid, name)
            if col:
                db["status"] = _IDLE
                db["message"] = "该因子可自动验证，点击「开始验证」触发真实 IC 校验"
        return db
    return {"status": _IDLE, "stage": "", "progress": 0.0, "message": "尚未开始验证",
            "result": None, "elapsed": None}


def _load_persisted(fid):
    """从 DB 读最近一次验证状态（跨会话恢复）。"""
    try:
        # 用可写连接读，纳入共享写锁避免与写方连接重叠
        with db.dbc_write_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                try:
                    row = con.execute(
                        "SELECT 状态, 阶段, 进度, 消息, 用时秒, 结果JSON FROM 生命周期.因子验证 WHERE 因子ID=?",
                        [fid],
                    ).fetchone()
                except Exception:  # noqa: BLE001
                    return None
                if not row:
                    return None
                result = {}
                try:
                    result = json.loads(row[5] or "{}")
                except Exception:  # noqa: BLE001
                    result = {}
                return {
                    "status": row[0], "stage": row[1] or "", "progress": row[2] or 0.0,
                    "message": row[3] or "", "elapsed": row[4], "result": result,
                }
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        return None


def _sanitize(t):
    r = dict(t)
    r.pop("started_dt", None)
    r.pop("done_dt", None)
    r.pop("col", None)
    r.pop("src", None)
    r.pop("updated", None)
    return r


# ==================== 批量 IC 校验（IT-066） ====================
# 目标：让因子库从「灰色待测」升级为「真实红黄绿」——对【有真实数据列】的因子
#       （au_* 自动导入 / cu* 用户导入）批量跑真实逐日横截面 IC/IR/趋势。
# 铁律：只校验有真实数据列的因子；公式为自然语言描述、无数据列的因子（如 FC* 算子展开
#       派生因子）如实标记「不可程序化校验」，绝不伪造 IC/IR。

_BATCH = {
    "status": _IDLE,          # idle/running/done/stopped/error
    "total": 0,               # 本次批量可校验因子总数
    "done": 0, "ok": 0, "fail": 0, "skip": 0,
    "current": "",            # 当前正在校验的因子名
    "progress": 0.0,          # 0~1
    "started": None, "done_at": None, "elapsed": None,
    "results": [],            # [{id,name,status,ic,ir,message}]
    "stop": False,
    "total_all": 0,           # 全库因子数（用于如实说明覆盖范围）
    "uncomputable": 0,        # 无数据列/不可程序化校验的因子数
    "message": "",
}
_batch_lock = threading.Lock()
_BATCH_TABLE = "生命周期.因子批量验证"


def _batch_persist():
    """批量任务状态持久化到 DB（跨会话恢复，D8 跨会话不归零）。"""
    try:
        with db.dbc_write_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                con.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {_BATCH_TABLE} (
                        id VARCHAR PRIMARY KEY,
                        状态 VARCHAR, 总数 INT, 完成 INT, 成功 INT, 失败 INT, 跳过 INT,
                        当前 VARCHAR, 进度 DOUBLE, 开始时间 TIMESTAMP, 完成时间 TIMESTAMP,
                        用时秒 DOUBLE, 结果JSON VARCHAR, 更新时间 TIMESTAMP,
                        全库数 INT, 不可算 INT, 消息 VARCHAR
                    )
                    """
                )
                con.execute(
                    f"""
                    INSERT INTO {_BATCH_TABLE}
                    (id, 状态, 总数, 完成, 成功, 失败, 跳过, 当前, 进度, 开始时间, 完成时间,
                     用时秒, 结果JSON, 更新时间, 全库数, 不可算, 消息)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT (id) DO UPDATE SET
                      状态=excluded.状态, 总数=excluded.总数, 完成=excluded.完成,
                      成功=excluded.成功, 失败=excluded.失败, 跳过=excluded.跳过,
                      当前=excluded.当前, 进度=excluded.进度, 完成时间=excluded.完成时间,
                      用时秒=excluded.用时秒, 结果JSON=excluded.结果JSON,
                      更新时间=excluded.更新时间, 全库数=excluded.全库数,
                      不可算=excluded.不可算, 消息=excluded.消息
                    """,
                    [
                        "batch", _BATCH.get("status"), _BATCH.get("total"),
                        _BATCH.get("done"), _BATCH.get("ok"), _BATCH.get("fail"),
                        _BATCH.get("skip"), _BATCH.get("current"), _BATCH.get("progress"),
                        _BATCH.get("started_dt"), _BATCH.get("done_dt"),
                        _BATCH.get("elapsed"),
                        json.dumps(_BATCH.get("results", []), ensure_ascii=False),
                        datetime.now(), _BATCH.get("total_all"),
                        _BATCH.get("uncomputable"), _BATCH.get("message"),
                    ],
                )
                con.commit()
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        pass


def _batch_load_persisted():
    """从 DB 恢复批量任务状态（跨会话/重启）。"""
    try:
        with db.dbc_write_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                try:
                    row = con.execute(
                        f"SELECT 状态,总数,完成,成功,失败,跳过,当前,进度,用时秒,结果JSON,全库数,不可算,消息 "
                        f"FROM {_BATCH_TABLE} WHERE id='batch'"
                    ).fetchone()
                except Exception:  # noqa: BLE001
                    return None
                if not row:
                    return None
                try:
                    results = json.loads(row[9] or "[]")
                except Exception:  # noqa: BLE001
                    results = []
                return {
                    "status": row[0], "total": row[1] or 0, "done": row[2] or 0,
                    "ok": row[3] or 0, "fail": row[4] or 0, "skip": row[5] or 0,
                    "current": row[6] or "", "progress": row[7] or 0.0,
                    "elapsed": row[8], "results": results,
                    "total_all": row[10] or 0, "uncomputable": row[11] or 0,
                    "message": row[12] or "",
                }
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        return None


def _list_all_factors():
    """从 DB 读取全库因子（id/name），供批量校验扫描候选。"""
    try:
        with db.dbc_write_lock:
            import duckdb
            con = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                try:
                    rows = con.execute(
                        "SELECT 因子ID, 名称 FROM 生命周期.因子 ORDER BY 因子ID"
                    ).fetchall()
                except Exception:  # noqa: BLE001
                    return []
                return [{"id": r[0], "name": r[1] or ""} for r in rows]
            finally:
                con.close()
    except Exception:  # noqa: BLE001
        return []


def create_batch():
    """启动批量 IC 校验：扫描全库，筛选有真实数据列的因子，后台线程串行执行。

    返回 {status, started, total, total_all, uncomputable, message}。
    无任何可校验因子时返回 nodata。
    """
    with _batch_lock:
        if _BATCH.get("status") == _RUNNING:
            return {"status": "running", "started": False,
                    "message": "批量校验正在运行中，请等待完成或先停止"}

    col_index = _build_col_index()
    factors = _list_all_factors()
    candidates = []
    uncomputable = 0
    for f in factors:
        col, src = _factor_to_column(f["id"], f["name"], col_index)
        if col and src:
            candidates.append({"id": f["id"], "name": f["name"], "col": col, "src": src})
        else:
            uncomputable += 1

    if not candidates:
        with _batch_lock:
            _BATCH.update({
                "status": _NODATA, "total": 0, "done": 0, "ok": 0, "fail": 0, "skip": 0,
                "current": "", "progress": 0.0, "started": None, "done_at": None,
                "elapsed": None, "results": [], "stop": False,
                "total_all": len(factors), "uncomputable": uncomputable,
                "message": "没有可自动校验的因子（全库因子均无独立数据列）",
            })
        _batch_persist()
        return {"status": _NODATA, "started": False, "total": 0,
                "total_all": len(factors), "uncomputable": uncomputable,
                "message": "没有可自动校验的因子"}

    started = time.time()
    with _batch_lock:
        _BATCH.update({
            "status": _RUNNING, "total": len(candidates), "done": 0, "ok": 0, "fail": 0,
            "skip": 0, "current": candidates[0]["name"], "progress": 0.0,
            "started": started, "started_dt": datetime.now(), "done_at": None,
            "done_dt": None, "elapsed": None, "results": [], "stop": False,
            "total_all": len(factors), "uncomputable": uncomputable,
            "message": f"正在批量校验 {len(candidates)} 个可计算因子…",
        })
    _batch_persist()

    t = threading.Thread(target=_batch_run, args=(candidates, started), daemon=True)
    t.start()
    return {"status": "running", "started": True, "total": len(candidates),
            "total_all": len(factors), "uncomputable": uncomputable,
            "message": f"已启动批量 IC 校验（{len(candidates)} 个可计算因子）"}


def _batch_run(candidates, started):
    """后台线程：串行对每个候选因子执行真实 IC 校验（复用单因子 _run），更新批量进度。"""
    total = len(candidates)
    try:
        for i, cand in enumerate(candidates):
            with _batch_lock:
                if _BATCH.get("stop"):
                    _BATCH.update({
                        "status": "stopped", "done_at": datetime.now(),
                        "done_dt": datetime.now(), "elapsed": _elapsed_s(started),
                        "message": f"已停止 · 完成 {_BATCH.get('done')}/{total}",
                    })
                    _batch_persist()
                    return
                _BATCH["current"] = cand["name"]
                _BATCH["progress"] = (i / total) if total else 0.0
                _BATCH["message"] = f"正在校验「{cand['name']}」（{i + 1}/{total}）…"
                _batch_persist()

            # 复用单因子真实校验（内部写回结果 + 更新 _TASKS[fid]）
            _run(cand["id"], cand["col"], cand["src"], time.time())

            with _lock:
                t = _TASKS.get(cand["id"]) or {}
            if t.get("status") == _DONE:
                result = t.get("result") or {}
                with _batch_lock:
                    _BATCH["ok"] += 1
                    _BATCH["results"].append({
                        "id": cand["id"], "name": cand["name"], "status": "ok",
                        "ic": result.get("ic"), "ir": result.get("ir"),
                        "trend": result.get("trend") or {},
                    })
            else:
                with _batch_lock:
                    _BATCH["fail"] += 1
                    _BATCH["results"].append({
                        "id": cand["id"], "name": cand["name"], "status": "fail",
                        "message": (t.get("message") or "校验失败")[:150],
                    })
            with _batch_lock:
                _BATCH["done"] += 1
                _BATCH["progress"] = (_BATCH["done"] / total) if total else 1.0
                _batch_persist()

        with _batch_lock:
            _BATCH.update({
                "status": _DONE, "done_at": datetime.now(), "done_dt": datetime.now(),
                "elapsed": _elapsed_s(started), "progress": 1.0,
                "current": "", "message": f"批量校验完成 · 成功 {_BATCH.get('ok')} / 失败 {_BATCH.get('fail')}",
            })
            _batch_persist()
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        with _batch_lock:
            _BATCH.update({
                "status": _ERROR, "done_at": datetime.now(), "done_dt": datetime.now(),
                "elapsed": _elapsed_s(started), "message": f"批量校验异常：{str(e)[:200]}",
            })
            _batch_persist()


def batch_status():
    """查询批量校验状态（内存优先，跨会话从 DB 恢复）。"""
    with _batch_lock:
        if _BATCH.get("status") != _IDLE:
            b = dict(_BATCH)
            b.pop("started_dt", None)
            b.pop("done_dt", None)
            b.pop("stop", None)
            return b
    db_state = _batch_load_persisted()
    if db_state:
        return db_state
    return {"status": _IDLE, "total": 0, "done": 0, "ok": 0, "fail": 0, "skip": 0,
            "current": "", "progress": 0.0, "elapsed": None, "results": [],
            "total_all": 0, "uncomputable": 0, "message": "尚未执行批量校验"}


def batch_stop():
    """请求停止批量校验（当前因子完成后停止，D8 用户可控）。"""
    with _batch_lock:
        if _BATCH.get("status") == _RUNNING:
            _BATCH["stop"] = True
            return {"status": "stopping", "message": "正在停止批量校验（当前因子完成后停止）"}
    return {"status": "idle", "message": "没有正在运行的批量校验"}