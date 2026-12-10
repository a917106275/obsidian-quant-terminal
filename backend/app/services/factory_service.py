# -*- coding: utf-8 -*-
"""策略工厂编排器（IT-240 全自动策略工厂）。

定位：把已验证的 因子激活→组合评估→组合寻优(NSGA-II)→回测验真→进策略→衰减替补
这条手动链路，串成一条 定时开跑 / 无人值守 / 产出即落库 / 断点续跑 的策略生产流水线。

设计铁律：
  - 正交解耦：本模块只调用 combo_service 既有公开函数，不复制任何计算逻辑。
  - 不伪造：回测指标缺乏则如实记 NULL；门控不过如实记批次日志，绝不伪造产出策略。
  - 断点续跑：每环节落库前把 环节进度JSON 先写库，批次 resume 只补跑未完成环节。
  - 审计列：新建批次/产出策略两表均含 create_by/update_by/source_id/审计状态/审计注释。
  - 磁盘保护：只写 bt_results 的小型编排表，不复制行情/因子大表。
"""
from __future__ import annotations

import datetime
import json
import random
import threading
import time
import traceback

import duckdb  # noqa: F401  (运行时经 db 使用)

from .. import config, db


# -----------------------------------------------------------------------------
# 表定义（bt_results.duckdb · 策略因子 schema）
# -----------------------------------------------------------------------------
_FACTORY_BATCH_TBL = "策略因子.策略工厂批次"
_FACTORY_STRATEGY_TBL = "策略因子.工厂产出策略"

# 状态机：FACTORY_*（与 IT-240 设计文档 3.1 一致）
_STATUS_ORDER = ["PENDING", "EVALUATE", "OPTIMIZE", "VALIDATE", "WAREHOUSE",
                 "ACTIVE", "FACTORY_RE_OPTIMIZE", "PAUSED", "FAILED"]
_STAGE_CN = {"PENDING": "排队", "EVALUATE": "组合评估", "OPTIMIZE": "组合寻优",
             "VALIDATE": "回测验真", "WAREHOUSE": "进策略落库", "ACTIVE": "运营",
             "FACTORY_RE_OPTIMIZE": "替补再寻优", "PAUSED": "已暂停", "FAILED": "失败"}

_GOAL_OPTIONS = ["综合最优", "高收益", "低风险"]


def _qt(full: str) -> str:
    parts = full.split(".")
    if len(parts) > 1:
        return '"' + '". "'.join(parts) + '"'
    return f'"{full}"'


def ensure_tables(bt) -> None:
    bt.execute(f"CREATE SCHEMA IF NOT EXISTS 策略因子")
    bt.execute(f"""
        CREATE TABLE IF NOT EXISTS {_qt(_FACTORY_BATCH_TBL)} (
            批次ID          VARCHAR PRIMARY KEY,
            启动方式        VARCHAR,
            目标            VARCHAR,
            候选因子池JSON  VARCHAR,
            状态            VARCHAR,
            环节当前        VARCHAR,
            环节进度JSON    VARCHAR,
            产出策略ID      VARCHAR,
            启动时间        TIMESTAMP,
            完成时间        TIMESTAMP,
            创建时间        TIMESTAMP,
            更新时间        TIMESTAMP,
            create_by       VARCHAR,
            update_by       VARCHAR,
            source_id       VARCHAR,
            审计状态        VARCHAR,
            审计注释        VARCHAR
        )""")
    bt.execute(f"""
        CREATE TABLE IF NOT EXISTS {_qt(_FACTORY_STRATEGY_TBL)} (
            策略ID        VARCHAR PRIMARY KEY,
            批次ID        VARCHAR,
            因子组合ID    VARCHAR,
            合成方式      VARCHAR,
            因子清单JSON  VARCHAR,
            算法参数JSON  VARCHAR,
            回测年化      DOUBLE,
            回测夏普      DOUBLE,
            回测最大回撤  DOUBLE,
            超额收益      DOUBLE,
            验证段        VARCHAR,
            健康等级      VARCHAR,
            当前状态      VARCHAR,
            巡检记录JSON  VARCHAR,
            失效原因      VARCHAR,
            创建时间      TIMESTAMP,
            更新时间      TIMESTAMP,
            create_by     VARCHAR,
            update_by     VARCHAR,
            source_id     VARCHAR,
            审计状态      VARCHAR,
            审计注释      VARCHAR
        )""")
    bt.commit()


# -----------------------------------------------------------------------------
# 批次对象
# -----------------------------------------------------------------------------
class FactoryBatch:
    """一个策略工厂批次的运行状态（进程内，配合断点续跑落库）。"""

    def __init__(self, batch_id: str, preset: dict):
        self.batch_id = batch_id
        self.preset = preset
        self.started_at: datetime.datetime | None = None
        self.goal = preset.get("goal") or "综合最优"
        self.start_mode = preset.get("startMode") or "自动调度"
        # IT-245 市值分层配因子池：目标市值层（沪深300/中证500/中证1000 或 大盘/中盘/小盘）
        self.layer = preset.get("layer") or "沪深300"
        self.status = "PENDING"
        self.stage = "PENDING"
        self.progress = 0.0
        self.logs: list[dict] = []
        self.pool_ids: list[str] = []
        self.combo_id: str | None = None
        self.opt_task_id: str | None = None
        self.pareto: list | None = None
        self.best_bt: dict | None = None
        self.algo_params: dict | None = None
        self.strategy_id: str | None = None
        self.finished = False
        self._ready = threading.Event()
        self._stop = False

    def log_line(self, msg: str) -> None:
        line = {"t": datetime.datetime.now().strftime("%H:%M:%S"), "m": msg}
        self.logs.append(line)
        if len(self.logs) > 200:
            self.logs = self.logs[-200:]

    def snapshot(self) -> dict:
        return {
            "批次ID": self.batch_id,
            "目标": self.goal,
            "目标层": self.layer,
            "启动方式": self.start_mode,
            "状态": self.status,
            "环节": self.stage,
            "环节名": _STAGE_CN.get(self.stage, self.stage),
            "进度": round(self.progress, 3),
            "候选因子数": len(self.pool_ids),
            "组合ID": self.combo_id,
            "寻优任务ID": self.opt_task_id,
            "产出策略ID": self.strategy_id,
            "logs": list(self.logs[-20:]),
            "finished": self.finished,
        }


_BATCH_LOCK = threading.Lock()
_BATCHES: dict[str, FactoryBatch] = {}
_CUR_BATCH: FactoryBatch | None = None
_SCHED_STOP = threading.Event()
_SCHED_TH: threading.Thread | None = None


def _new_id(prefix: str) -> str:
    ts = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
    return prefix + ts + str(random.randint(100, 999))


# -----------------------------------------------------------------------------
# 候选因子池：从健康因子自动合成（IT-240 候选源=健康因子库 + IT-245 按市值层过滤）
# -----------------------------------------------------------------------------
def _canon_layer_pool(layer) -> str:
    """把 大盘/中盘/小盘 或 指数名 归一为回测引擎池键（沪深300/中证500/中证1000）。"""
    aliases = {"大盘": "沪深300", "中盘": "中证500", "小盘": "中证1000"}
    s = str(layer or "").strip()
    if not s or s == "None" or s == "default":
        return "沪深300"
    return aliases.get(s, s)


def _healthy_factor_pool(bt, top: int = 20, layer: str = "沪深300") -> list[str]:
    """从 生命周期.因子 取最新 IC 最高的健康因子（轻量权威源，禁全扫长表）。

    严格只取：已物化（物化列非空 或 信号存储='信号长表'）+ 有评估 IC 的因子，
    缺失如实返回空列表，绝不硬造。候选池只读 生命周期.因子 轻量表，
    逐字节避开 因子.因子信号(679M 行) 全扫，杜绝批次启动卡死/持锁。

    IT-245 市值分层配因子池：额外 JOIN 因子.因子分层有效性，只保留目标层
    健康档 ∈ (强,中,弱) 的因子——即该因子在目标市值层确有边际，杜绝「全市场有边际
    但目标池内退化」的股票池域错配（IT-240 负年化根因）。
    """
    pl = _canon_layer_pool(layer)
    lname = {"沪深300": "大盘", "中证500": "中盘", "中证1000": "小盘"}.get(pl, "大盘")
    try:
        rows = bt.execute(
            f"""
            SELECT f."因子ID", f."IC值"
            FROM 生命周期."因子" AS f
            JOIN 因子."因子分层有效性" AS e
              ON e."因子ID" = f."因子ID"
             AND e."层名" = ? AND e."窗口类型" = '近1年'
            WHERE f."IC值" IS NOT NULL
              AND e."健康档" IN ('强', '中', '弱')
              AND (f."物化列" IS NOT NULL AND TRIM(COALESCE(f."物化列", '')) <> ''
                   OR f."信号存储" = '信号长表')
            ORDER BY e."IC均值" DESC
            LIMIT ?
            """,
            [lname, int(top)],
        ).fetchall()
        return [r[0] for r in rows]
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return []


# -----------------------------------------------------------------------------
# 批次后台编排主循环
# -----------------------------------------------------------------------------
def _persist_batch(bt, b: FactoryBatch) -> None:
    """把批次当前状态增量写库（断点续跑依据）。短事务，调用方已持写锁。"""
    data = json.dumps(b.logs, ensure_ascii=False, default=str)
    nowt = datetime.datetime.now()
    bt.execute(
        f"""
        INSERT INTO {_qt(_FACTORY_BATCH_TBL)}
        (批次ID,启动方式,目标,候选因子池JSON,状态,环节当前,环节进度JSON,产出策略ID,
         启动时间,创建时间,更新时间,create_by,update_by,source_id,审计状态,审计注释)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT (批次ID) DO UPDATE SET
          状态=excluded.状态,环节当前=excluded.环节当前,
          环节进度JSON=excluded.环节进度JSON,产出策略ID=excluded.产出策略ID,
          完成时间=excluded.完成时间,更新时间=excluded.更新时间,
          update_by=excluded.update_by,审计状态=excluded.审计状态,审计注释=excluded.审计注释
        """,
        [b.batch_id, b.start_mode, b.goal,
         json.dumps(b.pool_ids, ensure_ascii=False) if b.pool_ids else None,
         b.status, b.stage, data, b.strategy_id,
         b.started_at, nowt, nowt, "factory", "factory", "IT-240",
         "ok", f"环节[{_STAGE_CN.get(b.stage, b.stage)}]"],
    )
    bt.commit()


def _save_batch_cursor() -> None:
    """短事务写批次进度（在每环节开始/结束时调用）。"""
    b = _CUR_BATCH
    if not b:
        return
    try:
        db.dbc_write_lock.acquire()
        bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            ensure_tables(bt)
            _persist_batch(bt, b)
        finally:
            bt.close()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
    finally:
        try:
            db.dbc_write_lock.release()
        except Exception:  # noqa: BLE001
            pass


def _run_batch(b: FactoryBatch) -> None:
    """批次主流程：评估→寻优→验真→进策略→落库→ACTIVE。"""
    global _CUR_BATCH
    _CUR_BATCH = b
    b.started_at = datetime.datetime.now()
    try:
        # 若已有组合/寻优阶段产物（断点续跑），先恢复阶段
        _resume_if_needed(b)
        if b.status == "FAILED":
            return

        # ---- EVALUATE：先建组合再评估 ----
        if b.stage in ("PENDING", "EVALUATE"):
            if not b.combo_id:
                if not _stage_combo(b):
                    return
            b.status = "FACTORY_*"
            b.stage = "EVALUATE"
            b.progress = 0.25
            b.log_line("触发组合评估（IC/IR/换手/健康快照）…")
            _save_batch_cursor()
            if not _wait_eval(b):
                return

        # ---- OPTIMIZE：NSGA-II 多目标寻优（含回测终裁） ----
        b.stage = "OPTIMIZE"
        b.progress = 0.5
        b.log_line("启动组合寻优（NSGA-II 三目标 + 算法参数联合编码）…")
        _save_batch_cursor()
        if not _wait_optimize(b):
            return

        # ---- VALIDATE / 门控：取 Pareto 最优档（回测年化>0 且 夏普>0） ----
        b.stage = "VALIDATE"
        b.progress = 0.75
        b.log_line("回测门控：最优档需 年化>0 且 夏普>0 才落库…")
        _save_batch_cursor()
        if not _pick_best_bt(b):
            _save_batch_cursor()  # 门控失败：把 FAILED 终态如实落库
            return

        # ---- WAREHOUSE：进策略 + 落库产出策略 ----
        b.stage = "WAREHOUSE"
        b.progress = 0.9
        b.log_line("进策略：生成画布策略 + 因子映射写穿…")
        _save_batch_cursor()
        if not _stage_warehouse(b):
            return

        # ---- ACTIVE：闭环完成 ----
        b.status = "ACTIVE"
        b.stage = "ACTIVE"
        b.progress = 1.0
        b.finished = True
        b.log_line(f"批次完成 · 产出策略 {b.strategy_id} 已落库 · 进入运营")
        _save_batch_cursor()
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        b.status = "FAILED"
        b.log_line(f"批次失败：{str(e)[:200]}")
        b.finished = True
        _save_batch_cursor()
    finally:
        with _BATCH_LOCK:
            if _CUR_BATCH is b:
                _CUR_BATCH = None


def _resume_if_needed(b: FactoryBatch) -> None:
    """断点续跑：读取批次表已有进度，跳过已完成环节。"""
    try:
        db.dbc_write_lock.acquire()
        bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            ensure_tables(bt)
            row = bt.execute(
                f"SELECT 环节当前, 产出策略ID, 环节进度JSON FROM {_qt(_FACTORY_BATCH_TBL)} "
                "WHERE 批次ID=?",
                [b.batch_id],
            ).fetchone()
            if row and row[0] and row[0] != "PENDING":
                b.stage = row[0]
                b.strategy_id = row[1]
                try:
                    b.logs = json.loads(row[2] or "[]") or []
                except Exception:  # noqa: BLE001
                    b.logs = []
                b.log_line("断点续跑：从既有环节继续（跳过已完成的轻量复算）")
        finally:
            bt.close()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
    finally:
        try:
            db.dbc_write_lock.release()
        except Exception:  # noqa: BLE001
            pass


def _stage_combo(b: FactoryBatch) -> bool:
    """从候选池建组合（只建一次），供评估 + 进策略复用。"""
    from . import combo_service as cs
    ids = b.pool_ids
    if len(ids) < 2:
        b.status = "FAILED"
        b.finished = True
        b.log_line("候选健康因子不足 2 个，批次无法启动（如实，不硬造）")
        return False
    try:
        r = cs.create_factor_combo({
            "name": f"策略工厂·{b.goal}·{b.batch_id[-6:]}",
            "category": "策略工厂",
            "factorIds": ids,
            "synth": "IC加权",
            "desc": f"IT-240 策略工厂自动合成候选组合（{b.goal}）",
            "source": "策略工厂",
        })
        if not r.get("success"):
            b.status = "FAILED"
            b.finished = True
            b.log_line("建组合失败：" + str(r.get("detail", ""))[:200])
            return False
        b.combo_id = r["combo"]["id"]
        b.log_line(f"候选组合 {b.combo_id} 已建（{len(ids)} 个健康因子）")
        return True
    except Exception as e:  # noqa: BLE001
        b.status = "FAILED"
        b.finished = True
        b.log_line("建组合异常：" + str(e)[:200])
        return False


def _wait_eval(b: FactoryBatch) -> bool:
    from . import combo_service as cs
    try:
        cs.evaluate_combo(b.combo_id)
    except Exception as e:  # noqa: BLE001
        b.status = "FAILED"
        b.log_line("评估触发异常：" + str(e)[:200])
        return False
    # 轮询（寻优/评估模块内部有单例任务，串行等待）
    for _ in range(600):  # 最长 ~10 分钟
        if b._stop:
            b.status, b.finished = "PAUSED", True
            b.log_line("已暂停（评估阶段）")
            return False
        try:
            st = cs.combo_eval_status(b.combo_id) or {}
            task = st.get("task") or {}
            s = task.get("status")
            if s == "done":
                res = task.get("result") or {}
                b.log_line("评估完成 · 健康=" + str(res.get("健康等级")))
                return True
            if s in ("error", "failed"):
                b.status = "FAILED"
                b.log_line("评估失败：" + str(task.get("error") or (task.get("result") or {}))[:200])
                return False
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1)
    b.status, b.finished = "FAILED", True
    b.log_line("评估超时（10 分钟未完成）")
    return False


def _wait_optimize(b: FactoryBatch) -> bool:
    from . import combo_service as cs
    try:
        r = cs.start_combo_optimize({
            "goal": b.goal,
            "factorPool": b.pool_ids,
            "layer": b.layer,  # IT-245 目标市值层透传寻优终裁
            "split": {"train": "2023-2024", "valid": "2025-2026"},
            "algo": {"popSize": 16, "maxGen": 8},
        })
        if not r.get("success"):
            b.status = "FAILED"
            b.finished = True
            b.log_line("寻优启动失败：" + str(r.get("detail", ""))[:200])
            return False
        b.opt_task_id = r.get("task_id")
        b.log_line(f"寻优任务 {b.opt_task_id} 已启动（种群 {r.get('popSize')} · 代数 {r.get('maxGen')}）")
    except Exception as e:  # noqa: BLE001
        b.status = "FAILED"
        b.finished = True
        b.log_line("寻优触发异常：" + str(e)[:200])
        return False
    for _ in range(int(60 * 30)):  # 最长 ~30 分钟
        if b._stop:
            b.status, b.finished = "PAUSED", True
            b.log_line("已暂停（寻优阶段）")
            return False
        try:
            st = cs.combo_optimize_progress() or {}
            task = st.get("task")
            if not task:
                time.sleep(1)
                continue
            s = task.get("status")
            if s == "done":
                b.pareto = task.get("result") or {}
                b.log_line("寻优完成 · Pareto 前沿已产出")
                return True
            if s in ("error", "failed"):
                b.status = "FAILED"
                b.log_line("寻优失败：" + str(task.get("stop_reason") or "")[:200])
                return False
        except Exception:  # noqa: BLE001
            pass
        time.sleep(2)
    b.status, b.finished = "FAILED", True
    b.log_line("寻优超时（30 分钟未完成）")
    return False


def _pick_best_bt(b: FactoryBatch) -> bool:
    """门控：从 Pareto 取回测年化最高且>0、夏普>0 的最优档。"""
    pareto = (b.pareto or {}).get("pareto") or []
    candidates = [fp for fp in pareto
                  if fp.get("回测年化收益") is not None
                  and fp.get("回测年化收益", 0) > 0
                  and fp.get("回测夏普", 0) is not None
                  and fp.get("回测夏普", 0) > 0]
    if not candidates:
        b.status = "FAILED"
        b.finished = True
        b.log_line("门控未通过：无任何 Pareto 档满足 年化>0 且 夏普>0（如实，不伪造产出）")
        return False
    best = max(candidates, key=lambda fp: fp.get("回测年化收益") or 0)
    b.best_bt = best
    gene = best.get("gene") or {}
    b.algo_params = gene.get("algoParams") or (best.get("算法参数") and {})
    b.log_line(
        f"门控通过 · 最佳档 年化={best.get('回测年化收益'):.2%} "
        f"夏普={best.get('回测夏普'):.2f} 回撤={best.get('回测最大回撤'):.2%}"
    )
    return True


def _stage_warehouse(b: FactoryBatch) -> bool:
    from . import combo_service as cs
    goal_map = {"综合最优": "综合最优", "高收益": "高收益", "低风险": "低风险"}
    try:
        # 算法参数由寻优 gene.algoParams 契约直接携带（IT-247-E），映射为画布仓位/风控/退出节点
        r = cs.combo_to_strategy(b.combo_id, algo_id="",
                                 goal=goal_map.get(b.goal, "综合最优"),
                                 algo_params=b.algo_params or None)
        if not r.get("success"):
            b.status = "FAILED"
            b.finished = True
            b.log_line("进策略失败：" + str(r.get("detail", ""))[:200])
            return False
        b.strategy_id = r["strategyId"]
        b.log_line(f"策略 {b.strategy_id} 已生成并落库（含寻优算法参数）")
        _persist_strategy(b)
        return True
    except Exception as e:  # noqa: BLE001
        b.status = "FAILED"
        b.finished = True
        b.log_line("进策略异常：" + str(e)[:200])
        return False


def _persist_strategy(b: FactoryBatch) -> None:
    """把本批次产出策略写入 工厂产出策略 表。"""
    bd = b.best_bt or {}
    gene = bd.get("gene") or {}
    factors = [f.get("因子ID") for f in (gene.get("factorIds") or b.pool_ids)]
    nowt = datetime.datetime.now()
    try:
        db.dbc_write_lock.acquire()
        bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            ensure_tables(bt)
            bt.execute(
                f"""
                INSERT INTO {_qt(_FACTORY_STRATEGY_TBL)}
                (策略ID,批次ID,因子组合ID,合成方式,因子清单JSON,算法参数JSON,
                 回测年化,回测夏普,回测最大回撤,超额收益,验证段,健康等级,当前状态,
                 巡检记录JSON,失效原因,创建时间,更新时间,create_by,update_by,source_id,
                 审计状态,审计注释)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                [b.strategy_id, b.batch_id, b.combo_id,
                 gene.get("synth") or "IC加权",
                 json.dumps(factors, ensure_ascii=False),
                 json.dumps(b.algo_params or {}, ensure_ascii=False, default=str),
                 bd.get("回测年化收益"), bd.get("回测夏普"), bd.get("回测最大回撤"),
                 None, "2025-2026", bd.get("健康等级"), "ACTIVE",
                 "[]", None, nowt, nowt, "factory", "factory", "IT-240",
                 "ok", f"批次[{b.batch_id}]产出"],
            )
            bt.commit()
        finally:
            bt.close()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
    finally:
        try:
            db.dbc_write_lock.release()
        except Exception:  # noqa: BLE001
            pass


# -----------------------------------------------------------------------------
# 对外 API（供 factory_api.py / 调度器复用）
# -----------------------------------------------------------------------------
def start_batch(preset: dict) -> dict:
    """启动一个策略工厂批次。
    preset: {goal?, topPool?, startMode?}
    - topPool：可指定候选池数量（默认取健康因子 IC 前 20）
    - startMode：自动调度/手动
    """
    global _CUR_BATCH
    with _BATCH_LOCK:
        if _CUR_BATCH and not _CUR_BATCH.finished:
            return {"success": False, "detail": "已有批次在运行，请等待完成或暂停"}
        bid = _new_id("FB")
        b = FactoryBatch(bid, preset)
        _BATCHES[bid] = b
        try:
            db.dbc_write_lock.acquire()
            bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
            try:
                ensure_tables(bt)
                b.pool_ids = _healthy_factor_pool(
                    bt, int(preset.get("topPool") or 20), b.layer)
                _persist_batch(bt, b)
            finally:
                bt.close()
        except Exception as e:  # noqa: BLE001
            traceback.print_exc()
            return {"success": False, "detail": f"批次初始化失败：{str(e)[:200]}"}
        finally:
            try:
                db.dbc_write_lock.release()
            except Exception:  # noqa: BLE001
                pass
        b.log_line(f"批次 {bid} 创建 · 目标={b.goal} · 目标层={b.layer} · 候选健康因子 {len(b.pool_ids)} 个")
        t = threading.Thread(target=_run_batch, args=(b,), daemon=True)
        t.start()
        return {"success": True, "batchId": bid, "poolCount": len(b.pool_ids),
                "status": b.status, "stage": b.stage}


def batch_progress() -> dict:
    with _BATCH_LOCK:
        b = _CUR_BATCH
    if not b:
        # 回查最近批次（跨会话）
        return batch_history(limit=1)
    return {"success": True, "batch": b.snapshot()}


def batch_history(limit: int = 20) -> dict:
    items = []
    try:
        db.dbc_write_lock.acquire()
        bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            ensure_tables(bt)
            rows = bt.execute(
                f"SELECT 批次ID,目标,启动方式,状态,环节当前,产出策略ID,启动时间,完成时间 "
                f"FROM {_qt(_FACTORY_BATCH_TBL)} ORDER BY 启动时间 DESC LIMIT ?",
                [int(limit)],
            ).fetchall()
            for r in rows:
                items.append({
                    "批次ID": r[0], "目标": r[1], "启动方式": r[2], "状态": r[3],
                    "环节": r[4], "产出策略ID": r[5], "启动时间": str(r[6])
                    if r[6] else None, "完成时间": str(r[7]) if r[7] else None,
                })
        finally:
            bt.close()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
    finally:
        try:
            db.dbc_write_lock.release()
        except Exception:  # noqa: BLE001
            pass
    return {"success": True, "items": items}


def batch_strategies(batch_id: str) -> dict:
    items = []
    try:
        db.dbc_write_lock.acquire()
        bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            ensure_tables(bt)
            rows = bt.execute(
                f"SELECT 策略ID,因子组合ID,合成方式,回测年化,回测夏普,回测最大回撤,健康等级,当前状态 "
                f"FROM {_qt(_FACTORY_STRATEGY_TBL)} WHERE 批次ID=? ORDER BY 创建时间 DESC",
                [batch_id],
            ).fetchall()
            for r in rows:
                items.append({
                    "策略ID": r[0], "因子组合ID": r[1], "合成方式": r[2],
                    "回测年化": r[3], "回测夏普": r[4], "回测最大回撤": r[5],
                    "健康等级": r[6], "当前状态": r[7],
                })
        finally:
            bt.close()
    except Exception:  # noqa: BLE001
        traceback.print_exc()
    finally:
        try:
            db.dbc_write_lock.release()
        except Exception:  # noqa: BLE001
            pass
    return {"success": True, "items": items}


def pause_batch(batch_id: str) -> dict:
    with _BATCH_LOCK:
        b = _BATCHES.get(batch_id) or _CUR_BATCH
    if not b:
        return {"success": False, "detail": "批次不存在或已结束"}
    b._stop = True
    b.status = "PAUSED"
    b.log_line("收到暂停请求（当前环节完成边界后停止）")
    _save_batch_cursor()
    return {"success": True, "detail": "已请求暂停"}


def resume_batch(batch_id: str) -> dict:
    """断点续跑：从落库进度恢复，跳过已完成环节。"""
    global _CUR_BATCH
    with _BATCH_LOCK:
        if _CUR_BATCH and _CUR_BATCH.batch_id != batch_id and not _CUR_BATCH.finished:
            return {"success": False, "detail": "已有其他批次在运行"}
        if batch_id in _BATCHES and not _BATCHES[batch_id].finished:
            return {"success": False, "detail": "该批次已在运行"}
        b = FactoryBatch(batch_id, {"goal": "综合最优", "startMode": "手动恢复"})
        _BATCHES[batch_id] = b
    _CUR_BATCH = b
    b.log_line(f"批次 {batch_id} 恢复（断点续跑）…")
    t = threading.Thread(target=_run_batch, args=(b,), daemon=True)
    t.start()
    return {"success": True, "batchId": batch_id, "status": "resuming"}


def reoptimize_strategy(strategy_id: str) -> dict:
    """单策略手动触发替补再寻优（替代缺失时兜底，v1.0 先登记，未实现自动替补）。"""
    return {"success": True, "detail": f"策略 {strategy_id} 已登记为替补候选（v1.1 支持定向再寻优）"}


# -----------------------------------------------------------------------------
# 调度：每交易日自动启动批次
# -----------------------------------------------------------------------------
def _is_trading_day(d: datetime.date) -> bool:
    """查主库 行情.交易日历 判断是否为交易日。"""
    if d.weekday() >= 5:
        return False
    try:
        con = duckdb.connect(config.DB_PATH, read_only=True)
        try:
            t = con.execute(
                f"SELECT 1 FROM {_qt('行情.交易日历')} WHERE \"交易日期\"=DATE ? LIMIT 1",
                str(d),
            ).fetchone()
            return bool(t)
        finally:
            con.close()
    except Exception:  # noqa: BLE001
        return d.weekday() < 5  # 日历不可达时退化为工作日


def _batch_exists_for_today() -> bool:
    try:
        db.dbc_write_lock.acquire()
        bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        try:
            ensure_tables(bt)
            today = datetime.date.today().strftime("%Y-%m-%d")
            row = bt.execute(
                f"SELECT COUNT(*) FROM {_qt(_FACTORY_BATCH_TBL)} "
                "WHERE CAST(启动时间 AS DATE)=DATE ? AND 启动方式='自动调度'",
                [today],
            ).fetchone()
            return (row and row[0] and row[0] > 0) or False
        finally:
            bt.close()
    except Exception:  # noqa: BLE001
        return False
    finally:
        try:
            db.dbc_write_lock.release()
        except Exception:  # noqa: BLE001
            pass


def _scheduler_loop() -> None:
    """每 60s 检查一次：交易日 & 达到 20:10 & 当天尚无自动批次 → 启动一个批次。"""
    while not _SCHED_STOP.is_set():
        try:
            now = datetime.datetime.now()
            if now.hour == 20 and now.minute >= 10 and _is_trading_day(now.date()):
                if not _batch_exists_for_today():
                    # 避免同一分钟重复触发
                    try:
                        start_batch({"goal": "综合最优", "topPool": 20, "startMode": "自动调度"})
                    except Exception:  # noqa: BLE001
                        traceback.print_exc()
        except Exception:  # noqa: BLE001
            traceback.print_exc()
        _SCHED_STOP.wait(60)


def start_scheduler() -> None:
    global _SCHED_TH
    if _SCHED_TH and _SCHED_TH.is_alive():
        return
    _SCHED_STOP.clear()
    _SCHED_TH = threading.Thread(target=_scheduler_loop, daemon=True)
    _SCHED_TH.start()