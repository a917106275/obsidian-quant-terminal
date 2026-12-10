"""数据库连接管理
行情主库（quant.duckdb）采用「按需短暂只读连接」策略：
  每次 query/query_one 打开 → 读 → 立即关闭。
理由（IT-080）：
  - DuckDB 是文件级锁：只要本进程常驻持有一个 master 连接，外部任何进程
    （如 daily_pipeline.py / qmt_kline_sync.py 等写库脚本）都无法以写模式打开
    master 库，导致「数据源更新计划」的自动/手动调度必然失败。
  - 改为按需开关后，master 读写锁被释放；且每次读到的都是最新落库数据，
    正好满足「数据源更新后前端立即可见」的需求。
  - 读连接是只读的，open/close 开销为毫秒级，可用 execute().df() 物化后即关。

结果库（bt_results.duckdb）走 bt_conn()（可写），由各写模块自行开关并纳管
于全局 dbc_write_lock，避免多模块并发写同一文件报 Conflict。
"""
import threading
import time

import duckdb

from . import config

# 结果库 bt_results.duckdb 全局单写锁：同一进程内所有写结果库的模块共用这一把锁，
# 防止多模块各自开可写连接并发写同一文件报 "Conflict on update!" / "different configuration"。
dbc_write_lock = threading.RLock()


def get_conn():
    """按需打开一个行情主库只读连接（调用方用完即关，不缓存常驻）。"""
    return duckdb.connect(config.DB_PATH, read_only=True)


def query(sql, params=None):
    """只读查询并返回物化 DataFrame（线程安全，用完即关连接）。"""
    con = get_conn()
    try:
        if params:
            return con.execute(sql, params).df()
        return con.execute(sql).df()
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass


def query_one(sql, params=None):
    """只读查询并返回首行（dict 或 None，线程安全，用完即关连接）。"""
    con = get_conn()
    try:
        cur = con.execute(sql, params) if params else con.execute(sql)
        cols = [d[0] for d in cur.description]
        row = cur.fetchone()
        if row is None:
            return None
        return dict(zip(cols, row))
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass


def bt_conn():
    """用于回测结果落库的连接（可写）。"""
    return duckdb.connect(config.BT_DB_PATH, read_only=False)


def discover_ev_columns(prefix="ev_", schema="因子", table="自定义因子"):
    """动态发现结果库已入库的遗传进化因子列（ev_*）。

    IT-127：进化因子经 factor_evolve.register_evolved 写入「因子.自定义因子」的
    ev_* 列，但不在静态 config.CUSTOM_FACTOR_COLS 里，横截面回测/GA寻优选不到——
    导致因子入库了却没法变现成策略超额。这里在每次消费前按 need 从结果库实时
    读取其列名，供 backtest/optimize 动态合并进因子池。

    返回 List[str]（列名，如 ["ev_6f18ba84"]）。失败/空返回空列表，绝不阻塞主线。
    铁律：只读查询，不新建表/不加列；结果库被进程长持锁时也无法在此独立打开，
    但运行时（同进程内）本函数与写方共享 dbc_write_lock 串行化，读的是最新落库。
    """
    try:
        with dbc_write_lock:
            con = bt_conn()
            try:
                rows = con.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = ? AND table_name = ? "
                    "AND column_name LIKE ? ORDER BY column_name",
                    [schema, table, prefix + "%"],
                ).fetchall()
                return [r[0] for r in rows] or []
            finally:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass
    except Exception:  # noqa: BLE001 结果库异常/无表不阻断
        return []


def discover_custom_factor_cols():
    """静态自定义因子列 + 动态已入库进化因子列，合并为本次消费的完整可读列清单。

    IT-127：供 backtest._load_pool_data / _factor_estimator、optimize FACTOR_POOL_MAP、
    factor_evolve basePool 统一调用，保证「进化因子入库即被横截面回测/寻优消费」，零新增端点。
    """
    static = list(getattr(config, "CUSTOM_FACTOR_COLS", []) or [])
    ev = discover_ev_columns()
    merged = list(static)
    for c in ev:
        if c not in merged:
            merged.append(c)
    return merged


def discover_ev_factor_map():
    """已入库进化因子：{ 列名: 列名 } 映射（回测/GA 用 ev_* 列名本身作为 factor_type）。

    IT-127：进化因子没有中文名映射（表达式为哈希列名），回测 table.get(ft.lower()) 直接
    校验的是数据列名本身，故选股因子直接传 ev_* 列名即可命中宽表列，无需额外中文名。
    返回 { "ev_xxx": "ev_xxx", ... }。
    """
    return {c: c for c in discover_ev_columns()}


_ALL_FACTOR_COLS_CACHE = None
_ALL_FACTOR_COLS_TS = 0.0


def discover_all_factor_cols(ttl=300.0):
    """IT-284：扫描宽表 `因子.自定义因子` 的**全部真实列**（排除主键元数据列）。

    背景：旧 `discover_custom_factor_cols()` 只返回 `config.CUSTOM_FACTOR_COLS`（写死的
    25 项）+ `ev_*`，而宽表实有 1225 列 → 约 1200 个因子列「入库却消费不到」，
    传 fc_* 给回测的 fact_cfg 会命中"未识别"分支（静默失效）。
    本函数只负责「发现」，**不负责加载**；加载侧由 `_load_pool_data(need_cols=...)`
    按需取列，避免无条件 SELECT 1225 列造成内存/IO 爆炸。

    带 TTL 缓存；任何异常返回空列表（等价不启用，引擎照常运行）。
    """
    global _ALL_FACTOR_COLS_CACHE, _ALL_FACTOR_COLS_TS
    _now = time.time()
    if _ALL_FACTOR_COLS_CACHE is not None and (_now - _ALL_FACTOR_COLS_TS) < ttl:
        return list(_ALL_FACTOR_COLS_CACHE)
    _out = []
    try:
        with dbc_write_lock:
            _con = bt_conn()
            try:
                _rows = _con.execute(
                    "select column_name from duckdb_columns() "
                    "where schema_name='因子' and table_name='自定义因子'"
                ).fetchall()
            finally:
                _con.close()
        _meta = {"股票代码", "交易日期"}
        _out = [str(r[0]) for r in _rows if str(r[0]) not in _meta]
    except Exception:  # noqa: BLE001 可写连接失败（如他进程持写锁）→ 回退只读连接
        try:
            _con2 = duckdb.connect(config.BT_DB_PATH, read_only=True)
            try:
                _rows2 = _con2.execute(
                    "select column_name from duckdb_columns() "
                    "where schema_name='因子' and table_name='自定义因子'"
                ).fetchall()
            finally:
                _con2.close()
            _meta = {"股票代码", "交易日期"}
            _out = [str(r[0]) for r in _rows2 if str(r[0]) not in _meta]
        except Exception:  # noqa: BLE001
            # 两次都失败：返回空且**不写缓存**（避免把偶发失败固化成 5 分钟空结果），下次调用重试
            return []
    _ALL_FACTOR_COLS_CACHE, _ALL_FACTOR_COLS_TS = _out, _now
    return list(_out)