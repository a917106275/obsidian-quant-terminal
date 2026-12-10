"""J-05 组件版本注册与版本锁服务。

背景：J-01 已为策略建不可变版本快照，但快照节点原只带 type+cfg 不锚定组件版本——
组件算法在后端升级后，重跑旧策略会静默改用新算法，导致「结果与保存时不一致又不自知」。

本模块提供：
1. 组件版本权威基线：读取 `模块管理.组件.版本`（当前版本），为每一条回填「初始基线」到
   `模块管理.组件版本历史`（组件type + 版本 = 复合主键，版本只增不减，可审计）。
2. 版本升版：`bump_component_version` 单调递增升版 + 写历史留痕 + 写流转记录审计。
3. 版本锁门：`validate_component_version_lock` 在回测引擎入口比对「策略节点锚定的组件版本(cmp_vers)」
   与「注册表当前版本」——组件已升级而策略声明旧版本时，默认返回锁定 issues（锁旧结果），
   仅当 `force_new_ver=true`（用户显式确认升级重算）才放行。铁律：绝不静默漂移。

落库：bt_results.duckdb 的「模块管理」schema。幂等建表 + 幂等种子，与 module_registry 共用全局单写锁。
"""
import functools
import uuid
from datetime import datetime

from .. import config, db


def _locked(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with db.dbc_write_lock:
            return fn(*args, **kwargs)
    return wrapper


def _connect(read_only=False):
    """打开结果库连接。与后端其它 bt_results 服务（db.py / lifecycle_service）统一用
    read_only=False：DuckDB 单进程内允许多个同配置连接，但混用 read_only=True/False 会报
    「different configuration」配置冲突。本服务读写均在后端进程内、由 _locked(dbc_write_lock)
    串行，故统一走可写连接；跨进程访问 bt_results 本就非生产常态，且锁门注册表读失败会
    fail-open 不阻断合法回测（见 validate_component_version_lock 注释）。"""
    import duckdb
    return duckdb.connect(config.BT_DB_PATH, read_only=read_only)


def _now():
    return datetime.now()


def _ver_tuple(v):
    """把 '1.2.0' 解析为 (1,2,0) 用于比较。非法/空回退 (0,)。"""
    s = str(v or "").strip() or "0"
    try:
        return tuple(int(x) for x in s.split(".") if x.strip())
    except Exception:  # noqa: BLE001
        return (0,)


def ver_less(a, b):
    """a 是否严格低于 b（语义化点分版本）。"""
    pa, pb = _ver_tuple(a), _ver_tuple(b)
    for i in range(max(len(pa), len(pb))):
        x = pa[i] if i < len(pa) else 0
        y = pb[i] if i < len(pb) else 0
        if x < y:
            return True
        if x > y:
            return False
    return False


def _ensure_history_table(con):
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.组件版本历史 (
            组件type VARCHAR,
            版本       VARCHAR,
            名称       VARCHAR,
            变更说明   VARCHAR,
            发布时间   TIMESTAMP,
            状态       VARCHAR,
            PRIMARY KEY (组件type, 版本)
        )
        """
    )


def _ensure_flow_records_table(con):
    # 复用 module_registry 已有流转记录表（不存在则建，存组件升版审计）
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 模块管理.流转记录 (
            记录ID VARCHAR PRIMARY KEY,
            对象ID VARCHAR,
            原状态 VARCHAR,
            新状态 VARCHAR,
            备注   VARCHAR,
            时间   TIMESTAMP
        )
        """
    )


@_locked
def ensure_component_baseline():
    """幂等：为 `模块管理.组件` 中每条组件，把其当前版本回填为「初始基线」历史记录。
    已存在 (组件type,版本) 的记录不重复插入。返回本轮核读数。设计为可多轮调用无副作用。"""
    con = None
    try:
        con = _connect()
        _ensure_history_table(con)
        rows = con.execute(
            "SELECT 组件type, 名称, 类别, 版本 FROM 模块管理.组件"
        ).fetchall()
        inserted = 0
        nowt = _now()
        for ctype, cname, cat, cur_ver in rows:
            ver = str(cur_ver or "1.0.0")
            exists = con.execute(
                "SELECT COUNT(*) FROM 模块管理.组件版本历史 WHERE 组件type=? AND 版本=?",
                [ctype, ver],
            ).fetchone()[0]
            if not exists:
                con.execute(
                    """
                    INSERT INTO 模块管理.组件版本历史
                    (组件type, 版本, 名称, 变更说明, 发布时间, 状态)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    [ctype, ver, cname or ctype, "初始基线（版本基线锁定入口）", nowt, "registered"],
                )
                inserted += 1
        con.commit()
        return {"success": True, "idempotent": True, "components": len(rows), "baseline_inserted": inserted}
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        if con:
            try:
                con.rollback()
            except Exception:  # noqa: BLE001
                pass
        return {"success": False, "error": str(e)}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def current_component_versions():
    """返回 {组件type: 当前版本}（来自 `模块管理.组件.版本`，权威源）。"""
    con = None
    try:
        con = _connect()  # 与后端 bt_results 统一 read_only=False，进程内同配置连接可共存
        rows = con.execute("SELECT 组件type, 版本 FROM 模块管理.组件").fetchall()
        return {t: str(v or "1.0.0") for t, v in rows}
    except Exception:  # noqa: BLE001
        return {}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def list_component_versions():
    """返回全量组件的当前版本 + 版本历史（审计）。组件版本历史按时间倒序。"""
    ensure_component_baseline()
    con = None
    try:
        con = _connect()
        comps = con.execute(
            "SELECT 组件type, 名称, 类别, 版本, 状态, 更新时间 FROM 模块管理.组件 ORDER BY 组件type"
        ).fetchall()
        items = [
            {
                "type": r[0], "name": r[1], "cat": r[2],
                "current_version": str(r[3] or "1.0.0"), "status": r[4],
                "updated_at": r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else "",
            }
            for r in comps
        ]
        history = con.execute(
            """
            SELECT 组件type, 版本, 名称, 变更说明, 发布时间, 状态
            FROM 模块管理.组件版本历史
            ORDER BY 组件type, 发布时间 DESC, 版本 DESC
            """
        ).fetchall()
        hrows = [
            {
                "type": r[0], "version": str(r[1]), "name": r[2],
                "note": r[3] or "",
                "published_at": r[4].strftime("%Y-%m-%d %H:%M:%S") if r[4] else "",
                "status": r[5] or "",
            }
            for r in history
        ]
        return {"success": True, "items": items, "history": hrows, "count": len(items)}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "error": str(e)}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def bump_component_version(ctype, new_version, note="", who="系统"):
    """J-05 组件升版：版本必须单调递增（> 当前版本），更新 `模块管理.组件.版本`，
    追加一条 `组件版本历史` 留痕，并写 `模块管理.流转记录` 审计。返回新当前版本。"""
    con = None
    try:
        con = _connect()
        _ensure_history_table(con)
        _ensure_flow_records_table(con)
        row = con.execute(
            "SELECT 名称, 版本 FROM 模块管理.组件 WHERE 组件type=?", [ctype]
        ).fetchone()
        if not row:
            return {"success": False, "error": f"组件不存在：{ctype}（请在组件注册表登记后再升版）"}
        cname, cur = row[0], str(row[1] or "1.0.0")
        if str(new_version).strip() in ("", cur):
            return {"success": False, "error": f"版本必须变更且高于当前版本 {cur}（现传入 {new_version}），不可同版本重复升版"}
        if not ver_less(cur, str(new_version)):
            return {"success": False, "error": f"新版本 {new_version} 必须高于当前版本 {cur}（版本只增不减，禁止回退/平级）"}
        nowt = _now()
        con.execute(
            "UPDATE 模块管理.组件 SET 版本=?, 更新时间=? WHERE 组件type=?",
            [str(new_version), nowt, ctype],
        )
        con.execute(
            """
            INSERT INTO 模块管理.组件版本历史 (组件type, 版本, 名称, 变更说明, 发布时间, 状态)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            [ctype, str(new_version), cname, note or f"组件升级至 v{new_version}", nowt, "upgraded"],
        )
        con.execute(
            """
            INSERT INTO 模块管理.流转记录 (记录ID, 对象ID, 原状态, 新状态, 备注, 时间)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            [str(uuid.uuid4()), ctype, f"v{cur}", f"v{new_version}", f"组件版本升级 note={note or ''}", nowt],
        )
        con.commit()
        return {"success": True, "type": ctype, "from_version": cur, "current_version": str(new_version)}
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        if con:
            try:
                con.rollback()
            except Exception:  # noqa: BLE001
                pass
        return {"success": False, "error": str(e)}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def validate_component_version_lock(params):
    """J-05 组件版本锁门（读 side，供回测引擎入口调用）。

    比对 params['cmp_vers']（策略节点锚定的组件版本，dict type→version）与注册表当前版本。
    组件已升级（声明旧版本 < 当前版本）且未传 force_new_ver=true → 返回锁定 issues（默认锁旧结果）。
    无 cmp_vers / 组件未注册 / 版本相等 → 不拦截（fail-open 仅用于无法断言漂移的情形，不误报）。

    若注册表读取失败（如结果库暂时锁死），回退 fail-open 返回空——只在能确证漂移时才阻断。
    """
    cmp_vers = params.get("cmp_vers")
    force = bool(params.get("force_new_ver"))
    if not isinstance(cmp_vers, dict) or not cmp_vers:
        return []
    try:
        currents = current_component_versions()
    except Exception:  # noqa: BLE001
        return []
    issues = []
    for t, used in cmp_vers.items():
        cur = currents.get(t)
        if not cur:
            continue  # 注册表无此组件类型，不误报
        if ver_less(str(used), str(cur)):
            if not force:
                issues.append(
                    f"组件「{t}」策略锚定旧版本 v{used}，当前已升级至 v{cur}。"
                    "默认锁定旧结果（结果与保存时一致、不漂移）；"
                    "如确认改用升级后的新算法重算，请传 force_new_ver=true 后再运行。"
                )
    return issues