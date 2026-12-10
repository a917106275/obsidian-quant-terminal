"""组件体检中心 · 全体组件批量体检 + 报告存档

把「组件库」里全部组件逐个做一次体检（复用 component_data.query_component 的
七维体检：数据连通 / 源码实现 / 端口注册 / 新鲜度 / 够量 / 回测区间 / 干净度），
汇总成一份带编号的体检报告，落库到独立可写的结果库（bt_results.duckdb），支持：
  - 一键全体体检（手动）run_audit()
  - 历史报告列表 list_reports()
  - 单份报告详情 get_report()
  - 组件级对比最近两次 compare_latest()
  - 每 10 小时自动体检（由 main 启动时挂定时器调用）scheduled_audit()

表结构：
  - 组件体检报告（report_id 为主键，一单号一批次）
  - 组件体检明细（report_id + 组件type 联合主键，逐组件七维结果）
"""
import json
import uuid
import threading
from datetime import datetime

from .. import config, db
from . import component_data as cd

# 体检间隔：每 10 小时自动体检一次
AUDIT_INTERVAL_SECONDS = 10 * 3600

# 端口注册：沿用 availability_map 的覆盖判定（REAL/CALC/NONE/NODATA 均已注册）
def _registered(t, avail):
    return t in avail


# 体检维度标签（顺序固定，前端按此渲染七维清单）
#  数据连通 -> 源码实现 -> 端口注册 -> 数据四维（新鲜度/够量/回测区间/干净度）
# 数据连通：检查后端是否已注册该组件实例且连通正常（流程/风控/无源组件后端均已注册，视为正常）。
# 数据四维由 data_standards.evaluate() 统一产出，标准阈值持久化在 bt_results.duckdb 的「组件数据标准」表。
CHECK_DIMS = [
    ("数据连通", "back"),
    ("源码实现", "impl"),
    ("端口注册", "port"),
    ("新鲜度", "fresh"),
    ("够量", "volume"),
    ("回测区间", "span"),
    ("干净度", "clean"),
]


def _ensure_tables(con):
    """确保体检报告表存在（幂等）。"""
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 组件体检报告 (
            report_id   VARCHAR PRIMARY KEY,
            体检时间     TIMESTAMP,
            触发方式     VARCHAR,        -- manual / scheduled
            组件总数     INTEGER,
            正常数       INTEGER,
            警告数       INTEGER,
            异常数       INTEGER,
            耗时秒     DOUBLE,
            汇总JSON    VARCHAR          -- {kind统计, 问题组件列表}
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 组件体检明细 (
            report_id   VARCHAR,
            组件type   VARCHAR,
            组件名称     VARCHAR,
            分类         VARCHAR,
            kind         VARCHAR,        -- REAL/CALC/NONE/NODATA
            overall      VARCHAR,        -- ok/warn/err
            数据连通     VARCHAR,
            源码实现     VARCHAR,
            端口注册     VARCHAR,
            新鲜度       VARCHAR,
            够量         VARCHAR,
            回测区间     VARCHAR,
            干净度       VARCHAR,
            结论         VARCHAR,
            明细JSON    VARCHAR,         -- 完整七维 checks + source_code + summary + sample
            PRIMARY KEY (report_id, 组件type)
        )
        """
    )
    # 兼容旧表：彻底删除历史的「是否进回测」列（7 维里不再有该维度）；
    # 补数据四维列；全部幂等
    # 注意：PRAGMA table_info 返回行里列名在下标 1（下标 0 是 cid 序号），必须取 r[1] 才能拿到真实列名。
    try:
        cols = [r[1] for r in con.execute("PRAGMA table_info('组件体检明细')").fetchall()]
        if "是否进回测" in cols:
            con.execute("ALTER TABLE 组件体检明细 DROP COLUMN 是否进回测")
            cols = [r[1] for r in con.execute("PRAGMA table_info('组件体检明细')").fetchall()]
        for col in ("新鲜度", "够量", "回测区间", "干净度"):
            if col not in cols:
                con.execute(f"ALTER TABLE 组件体检明细 ADD COLUMN {col} VARCHAR")
        con.commit()
    except Exception:  # noqa: BLE001
        pass


def _conn():
    con = db.bt_conn()
    _ensure_tables(con)
    return con


def new_report_id(prefix="A"):
    """生成体检报告单号，如 A20260811_143015_ab12。"""
    return (
        prefix
        + datetime.now().strftime("%Y%m%d_%H%M%S_")
        + uuid.uuid4().hex[:4]
    )


def _overall_badge(overall):
    """overall -> 中文状态（ok=正常/warn=警告/err=异常）。"""
    return {"ok": "正常", "warn": "警告", "err": "异常"}.get(overall, "未知")


def _dim_summary(checks, dim_key):
    """从四维 checks 里取某一维的状态（ok/warn/err）。"""
    for c in checks or []:
        if c.get("dim") == dim_key:
            return c.get("status", "warn")
    return "warn"


def run_audit(trigger="manual", types=None):
    """对全体组件（或指定 types）逐个体检，汇总并落库，返回报告。

    types 不传则用后端 availability_map 的全量清单（160 个）。
    """
    avail = cd.availability_map()
    all_types = types or list(avail.keys())
    t0 = datetime.now()
    items = []
    ok_n = warn_n = err_n = 0
    for t in all_types:
        try:
            r = cd.query_component(t, limit=1)
        except Exception as e:  # noqa: BLE001
            r = {
                "type": t, "kind": "NODATA", "label": t, "source": "",
                "ok": False, "msg": str(e), "overall": "err",
                "verdict": f"体检异常：{e}", "checks": [
                    {"dim": "数据连通", "status": "err", "msg": f"体检过程报错：{e}"},
                    {"dim": "源码实现", "status": "warn", "msg": "已注册，但体检报错，需要排查"},
                ], "source_code": {}, "summary": {}, "sample": [],
            }
        checks = r.get("checks") or []
        status_map = {c.get("dim"): c.get("status", "warn") for c in checks}
        # 数据连通：是否已注册该组件实例且连通正常
        data = status_map.get("数据连通") or "warn"
        impl = status_map.get("源码实现") or status_map.get("源码/实现") or "warn"
        # 端口注册：可用性清单已覆盖即视为已在端口注册表登记，可接入画布连线
        port = "ok" if _registered(t, avail) else "err"
        # 数据四维：新鲜度/够量/回测区间/干净度 —— 由 data_standards.evaluate() 统一产出，
        # 标准阈值持久化在 bt_results.duckdb「组件数据标准」表（类别默认 + 用户覆盖）。
        # 对无真实数据源的组件（NONE/NODATA），后端本就不产数据四维，统一视为「不适用=正常」，
        # 避免把流程/风控/无源组件误判为数据异常。
        fresh = status_map.get("新鲜度", "ok")
        volume = status_map.get("够量", "ok")
        span = status_map.get("回测区间", "ok")
        clean = status_map.get("干净度", "ok")
        # 统一判定标准：七维全部参与惩罚——任一维异常→整组件异常；任一维警告→整组件警告；
        # 七维全正常→正常。不再使用 query_component 返回的整体 overall（数据四维为主），
        # 保证评估卡片/分类徽章/需要关注的组件/数据源单元格前后端同一判断口径、结果稳定。
        dims = [data, impl, port, fresh, volume, span, clean]
        overall = "err" if "err" in dims else ("warn" if "warn" in dims else "ok")
        item = {
            "type": t,
            "name": r.get("label") or t,
            "cat": "—",
            "kind": r.get("kind", "NODATA"),
            "overall": overall,
            "data": data,
            "impl": impl,
            "port": port,
            "fresh": fresh,
            "volume": volume,
            "span": span,
            "clean": clean,
            "verdict": r.get("verdict") or r.get("msg") or "",
            "detail": _slim(r),
        }
        if overall == "ok":
            ok_n += 1
        elif overall == "err":
            err_n += 1
        else:
            warn_n += 1
        items.append(item)
    elapsed = round((datetime.now() - t0).total_seconds(), 1)
    report_id = new_report_id()
    kind_stat = {}
    for it in items:
        kind_stat[it["kind"]] = kind_stat.get(it["kind"], 0) + 1
    problems = [it for it in items if it["overall"] in ("warn", "err")]
    summary = {
        "kind_stat": kind_stat,
        "problems": problems,
        "ok_count": ok_n, "warn_count": warn_n, "err_count": err_n,
        "total": len(items), "elapsed": elapsed, "trigger": trigger,
    }
    _persist(report_id, trigger, items, summary, elapsed)
    return {
        "report_id": report_id,
        "time": t0.strftime("%Y-%m-%d %H:%M:%S"),
        "trigger": trigger,
        "total": len(items), "ok_count": ok_n, "warn_count": warn_n, "err_count": err_n,
        "elapsed": elapsed, "kind_stat": kind_stat,
        "problems": problems, "items": items,
    }


def _slim(r):
    """精简单组件体检明细（去掉大样本，保留四维+数据概况）。"""
    return {
        "kind": r.get("kind"),
        "overall": r.get("overall"),
        "verdict": r.get("verdict"),
        "msg": r.get("msg"),
        "checks": r.get("checks"),
        "source_code": r.get("source_code"),
        "summary": r.get("summary"),
    }


def _persist(report_id, trigger, items, summary, elapsed):
    """落库体检报告 + 明细。"""
    # 写体检报告，纳入全局共享写锁（与因子进化/配方实证/回测落库等写同一结果库的模块串行化）
    with db.dbc_write_lock:
        con = _conn()
        try:
            con.execute(
                """
                INSERT INTO 组件体检报告
                (report_id, 体检时间, 触发方式, 组件总数, 正常数, 警告数, 异常数, 耗时秒, 汇总JSON)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    report_id, datetime.now(), trigger, len(items),
                    summary["ok_count"], summary["warn_count"], summary["err_count"],
                    elapsed, json.dumps(summary, ensure_ascii=False),
                ],
            )
            cat_map = _cat_map()
            for it in items:
                con.execute(
                    """
                    INSERT INTO 组件体检明细
                    (report_id, 组件type, 组件名称, 分类, kind, overall,
                     数据连通, 源码实现, 端口注册, 新鲜度, 够量, 回测区间, 干净度, 结论, 明细JSON)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        report_id, it["type"], it["name"],
                        cat_map.get(it["type"], "—"), it["kind"], it["overall"],
                        it["data"], it["impl"], it["port"],
                        it["fresh"], it["volume"], it["span"], it["clean"],
                        it["verdict"], json.dumps(it["detail"], ensure_ascii=False),
                    ],
                )
            con.commit()
        finally:
            con.close()


def _cat_map():
    """尽力推断组件分类（后端无前端 C_MODULES，用 kind 打底）。"""
    m = {}
    for t, cfg in cd.COMPONENT_DATA_SOURCE.items():
        m[t] = cfg.get("kind", "其他")
    for t in cd.FACTOR_TYPES:
        m[t] = "因子"
    for t in cd.NO_DATA_TYPES:
        m[t] = "无数据源"
    for t in cd.BACKTEST_PARAM_TYPES:
        m.setdefault(t, "流程/回测")
    return m


def list_reports(limit=50):
    """查询历史体检报告列表（不含逐组件明细）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            rows = con.execute(
                """
                SELECT report_id, 体检时间, 触发方式, 组件总数, 正常数, 警告数, 异常数, 耗时秒
                FROM 组件体检报告
                ORDER BY 体检时间 DESC
                LIMIT ?
                """,
                [limit],
            ).df()
            return {"count": len(rows), "records": rows.to_dict("records")}
        except Exception as e:  # noqa: BLE001
            return {"count": 0, "records": [], "error": str(e)}
        finally:
            con.close()


def get_report(report_id):
    """查询单份体检报告详情（含逐组件四维明细）。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            head = con.execute(
                "SELECT * FROM 组件体检报告 WHERE report_id = ?", [report_id],
            ).fetchone()
            if head is None:
                return None
            cols = [d[0] for d in con.description]
            rec = dict(zip(cols, head))
            try:
                rec["汇总JSON"] = json.loads(rec.get("汇总JSON") or "{}")
            except Exception:  # noqa: BLE001
                rec["汇总JSON"] = {}
            items = con.execute(
                "SELECT * FROM 组件体检明细 WHERE report_id = ? ORDER BY 组件type", [report_id],
            ).df().to_dict("records")
            for it in items:
                try:
                    it["明细JSON"] = json.loads(it.get("明细JSON") or "{}")
                except Exception:  # noqa: BLE001
                    it["明细JSON"] = {}
            rec["items"] = items
            return rec
        finally:
            con.close()


def compare_latest(n=2):
    """组件级对比最近 N 份报告：标记每组件状态是否变化及变化内容。"""
    # 用可写连接读，纳入共享写锁避免与写方连接重叠
    with db.dbc_write_lock:
        con = _conn()
        try:
            ids = con.execute(
                "SELECT report_id FROM 组件体检报告 ORDER BY 体检时间 DESC LIMIT ?", [n],
            ).df()["report_id"].tolist()
            if len(ids) < 2:
                return {"available": False, "reason": "历史报告不足 2 份，暂无法对比",
                        "reports": ids}
            a_id, b_id = ids[0], ids[1]  # a=最新, b=上次
            a = {r["组件type"]: r for r in con.execute(
                "SELECT 组件type, overall FROM 组件体检明细 WHERE report_id = ?", [a_id],
            ).df().to_dict("records")}
            b = {r["组件type"]: r for r in con.execute(
                "SELECT 组件type, overall FROM 组件体检明细 WHERE report_id = ?", [b_id],
            ).df().to_dict("records")}
            changes = []
            for t in set(a) | set(b):
                oa = a.get(t, {}).get("overall")
                ob = b.get(t, {}).get("overall")
                if oa != ob:
                    changes.append({
                        "type": t,
                        "from": _overall_badge(ob) if ob else "新增",
                        "to": _overall_badge(oa) if oa else "移除",
                        "from_overall": ob, "to_overall": oa,
                    })
            return {
                "available": True,
                "reports": {"latest": a_id, "previous": b_id},
                "change_count": len(changes),
                "changes": changes,
            }
        finally:
            con.close()


# ============================================================
# 定时自动体检（每 10 小时）+ 单例锁
# ============================================================
_audit_lock = threading.Lock()
_scheduler_started = False


def run_audit_guarded(trigger="scheduled", types=None):
    """带线程锁的体检，避免定时与手动并发重复跑。"""
    with _audit_lock:
        return run_audit(trigger=trigger, types=types)


def _scheduler_loop():
    """后台线程：每 10 小时自动体检一次。出错静默，避免拖垮服务。"""
    while True:
        try:
            run_audit_guarded(trigger="scheduled")
        except Exception as e:  # noqa: BLE001
            print(f"[组件体检] 定时自动体检失败: {e}")
        threading.Event().wait(AUDIT_INTERVAL_SECONDS)


def start_scheduler():
    """启动每 10 小时自动体检的后台线程（幂等，仅一次）。"""
    global _scheduler_started
    if _scheduler_started:
        return
    _scheduler_started = True
    t = threading.Thread(target=_scheduler_loop, name="component-audit-scheduler", daemon=True)
    t.start()
    print("[组件体检] 已启动每 10 小时自动体检定时器")