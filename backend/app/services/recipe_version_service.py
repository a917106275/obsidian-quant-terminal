"""J-02 做法模板版本注册与版本锚点服务。

背景：J-05（IT-117）已为「组件」建版本基线+升版留痕+引擎版本锁门；R1.2（J-02）发现
「做法模板」（配方，整块拼装模板）同样需要版本锚点——策略快照应记录该策略用的每个
做法模板的版本号，使血缘可审计（"这套策略当初用的是哪版做法 vX"）。

与「组件」的区别（重要）：
- 组件升级会改变算法，旧策略重跑可能漂移 → 需引擎**硬锁门**（J-05 validate_component_version_lock）。
- 做法模板升级只改变「整块拼装的模板结构（nodeTypes/edges/默认参数）」；而拖入画布时
  实例已把 参数(cfg)+连线(edges) 深拷贝冻结进策略节点，做法模板再升版**不影响已落策略实例**。
  故做法版本锚点价值在【血缘可审计 + 软提示】，而非硬锁门——不要对已落策略做无意义阻断。

本模块提供：
1. 做法版本权威基线：读取 `模块管理.做法.版本`（当前版本），回填「初始基线」到
   `模块管理.做法版本历史`（做法ID + 版本 = 复合主键，版本只增不减，可审计）。
2. 版本升版：`bump_recipe_version` 单调递增升版 + 写历史留痕 + 写流转记录审计。
3. 软锁门：`validate_recipe_version_lock` 比对「策略节点锚定的做法版本(recipe_vers)」与
   「注册表当前版本」——做法已升级而策略声明旧版本时返回**软提示 issues**（仅血缘提示，
   不阻断运行，因为落块实例已冻结模板结构，做法升版不影响已落策略回测结果）。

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
    """打开结果库连接。与后端其它 bt_results 服务统一 read_only=False：
    DuckDB 单进程内允许多个同配置连接，混用 read_only=True/False 会报「different configuration」。
    本服务读写均在后端进程内、由 _locked(dbc_write_lock) 串行，统一走可写连接。"""
    import duckdb
    return duckdb.connect(config.BT_DB_PATH, read_only=read_only)


def _now():
    return datetime.now()


def _ver_tuple(v):
    s = str(v or "").strip() or "0"
    try:
        return tuple(int(x) for x in s.split(".") if x.strip())
    except Exception:  # noqa: BLE001
        return (0,)


def ver_less(a, b):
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
        CREATE TABLE IF NOT EXISTS 模块管理.做法版本历史 (
            做法ID     VARCHAR,
            版本       VARCHAR,
            模块ID     VARCHAR,
            做法族     VARCHAR,
            名称       VARCHAR,
            变更说明   VARCHAR,
            发布时间   TIMESTAMP,
            状态       VARCHAR,
            PRIMARY KEY (做法ID, 版本)
        )
        """
    )


def _ensure_schema(con):
    """幂等确保「做法」注册表含版本列并回填基线（J-02），不依赖调用方是否先触发过 init_schema。

    后端 `--no-reload` 常驻进程在启动时不会自动跑 module_registry.init_schema，
    若直接查 `模块管理.做法` 可能遇到「版本列不存在」→ 本服务每次入口先补一次（幂等、轻量）。"""
    from . import module_registry as mr
    mr.init_schema(con)


def _ensure_flow_records_table(con):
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
def ensure_recipe_baseline():
    """幂等：为 `模块管理.做法` 中每条做法，把其当前版本回填为「初始基线」历史记录。
    已存在 (做法ID,版本) 的记录不重复插入。可多轮调用无副作用。"""
    con = None
    try:
        con = _connect()
        _ensure_schema(con)
        _ensure_history_table(con)
        rows = con.execute(
            "SELECT 做法ID, 模块ID, 做法族, 名称, 版本 FROM 模块管理.做法"
        ).fetchall()
        inserted = 0
        nowt = _now()
        for rid, mid, fam, name, cur_ver in rows:
            ver = str(cur_ver or "1.0.0")
            exists = con.execute(
                "SELECT COUNT(*) FROM 模块管理.做法版本历史 WHERE 做法ID=? AND 版本=?",
                [rid, ver],
            ).fetchone()[0]
            if not exists:
                con.execute(
                    """
                    INSERT INTO 模块管理.做法版本历史
                    (做法ID, 版本, 模块ID, 做法族, 名称, 变更说明, 发布时间, 状态)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [rid, ver, mid, fam or "", name or rid, "初始基线（版本锚点基线入口）", nowt, "registered"],
                )
                inserted += 1
        con.commit()
        return {"success": True, "idempotent": True, "recipes": len(rows), "baseline_inserted": inserted}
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
def current_recipe_versions():
    """返回 {做法ID: 当前版本}（来自 `模块管理.做法.版本`，权威源）。"""
    con = None
    try:
        con = _connect()
        _ensure_schema(con)
        rows = con.execute("SELECT 做法ID, 版本 FROM 模块管理.做法").fetchall()
        return {r: str(v or "1.0.0") for r, v in rows}
    except Exception:  # noqa: BLE001
        return {}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def list_recipe_versions():
    """做法版本：当前版本 + 版本历史（审计）。历史按时间倒序。"""
    ensure_recipe_baseline()
    con = None
    try:
        con = _connect()
        _ensure_schema(con)
        recipes = con.execute(
            "SELECT 做法ID, 模块ID, 名称, 版本, 状态, 更新时间 FROM 模块管理.做法 ORDER BY 做法ID"
        ).fetchall()
        items = [
            {
                "recipeId": r[0], "moduleId": r[1], "name": r[2],
                "current_version": str(r[3] or "1.0.0"), "status": r[4],
                "updated_at": r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else "",
            }
            for r in recipes
        ]
        history = con.execute(
            """
            SELECT 做法ID, 版本, 模块ID, 做法族, 名称, 变更说明, 发布时间, 状态
            FROM 模块管理.做法版本历史
            ORDER BY 做法ID, 发布时间 DESC, 版本 DESC
            """
        ).fetchall()
        hrows = [
            {
                "recipeId": r[0], "version": str(r[1]), "moduleId": r[2], "fam": r[3] or "",
                "name": r[4], "note": r[5] or "",
                "published_at": r[6].strftime("%Y-%m-%d %H:%M:%S") if r[6] else "",
                "status": r[7] or "",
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
def bump_recipe_version(recipe_id, new_version, note="", who="系统"):
    """J-02 做法升版：版本必须单调递增（> 当前版本），更新 `模块管理.做法.版本`，
    追加 `做法版本历史` 留痕，写 `流转记录` 审计。返回新当前版本。"""
    con = None
    try:
        con = _connect()
        _ensure_schema(con)
        _ensure_history_table(con)
        _ensure_flow_records_table(con)
        row = con.execute(
            "SELECT 模块ID, 做法族, 名称, 版本 FROM 模块管理.做法 WHERE 做法ID=?",
            [recipe_id],
        ).fetchone()
        if not row:
            return {"success": False, "error": f"做法不存在：{recipe_id}（请在做法注册表登记后再升版）"}
        mid, fam, rname, cur = row[0], row[1], row[2], str(row[3] or "1.0.0")
        if str(new_version).strip() in ("", cur):
            return {"success": False, "error": f"版本必须变更且高于当前版本 {cur}（现传入 {new_version}），不可同版本重复升版"}
        if not ver_less(cur, str(new_version)):
            return {"success": False, "error": f"新版本 {new_version} 必须高于当前版本 {cur}（版本只增不减，禁止回退/平级）"}
        nowt = _now()
        con.execute(
            "UPDATE 模块管理.做法 SET 版本=?, 更新时间=? WHERE 做法ID=?",
            [str(new_version), nowt, recipe_id],
        )
        con.execute(
            """
            INSERT INTO 模块管理.做法版本历史 (做法ID, 版本, 模块ID, 做法族, 名称, 变更说明, 发布时间, 状态)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [recipe_id, str(new_version), mid, fam or "", rname or recipe_id,
             note or f"做法模板升级至 v{new_version}", nowt, "upgraded"],
        )
        con.execute(
            """
            INSERT INTO 模块管理.流转记录 (记录ID, 对象ID, 原状态, 新状态, 备注, 时间)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            [str(uuid.uuid4()), recipe_id, f"v{cur}", f"v{new_version}",
             f"做法模板版本升级 note={note or ''}", nowt],
        )
        con.commit()
        return {"success": True, "recipeId": recipe_id, "from_version": cur, "current_version": str(new_version)}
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


def validate_recipe_version_lock(params):
    """J-02 做法版本软锁门（读 side，供回测引擎入口调用）。

    比对 params['recipe_vers']（策略节点锚定的做法版本，dict recipeId→版本）与注册表当前版本。
    做法已升级（声明旧版本 < 当前版本）→ 返回「软提示」issues（血缘提示：此策略用的是做法旧版，
    但落块实例已冻结，不影响本次回测，故**不阻断运行**）。
    无 recipe_vers / 做法未注册 / 版本相等 → 不提示。做法ID格式为 `{模块ID}:做法:{族字母}:{编号}`。

    注意：与 J-05 组件硬锁门不同，做法软锁门**永不阻断**——只做血缘审计提示。落块实例已把
    做法模板的参数(cfg)+连线(edges)冻结进策略节点，做法模板升版不改已落策略的回测结果。
    """
    recipe_vers = params.get("recipe_vers")
    if not isinstance(recipe_vers, dict) or not recipe_vers:
        return []
    try:
        currents = current_recipe_versions()
    except Exception:  # noqa: BLE001
        return []
    hints = []
    for rid, used in recipe_vers.items():
        cur = currents.get(rid)
        if not cur:
            continue  # 注册表无此做法，不提示
        if ver_less(str(used), str(cur)):
            hints.append(
                f"做法模板「{rid}」策略锚定旧版 v{used}，现已升级至 v{cur}。"
                "（血缘提示：该做法的已落画布实例已冻结参数与连线，本次回测不受影响；"
                "如需核对做法模板最新结构，可在做法树中查看。）"
            )
    return hints