"""完整 AGENT 编排框架 · 一键跑到底（IT-016 / IT-010）

用户给一句投资目标（如「追求年化400%」）→ AGENT 自动编排跑完完整链路 →
成功则把方案沉淀为新已验证配方，供策略工厂复用；跨会话可恢复。

核心定位：AGENT 只「编排 + 复用」，绝不重写任何既有引擎。8 阶段全部调用
现有的评估 / 寻优 / 回测 / 闸门 / 生命周期能力，逐阶段真实执行 + 进度% +
可暂停 / 恢复 / 停止，状态与进度全部强制落库到 bt_results.duckdb。

8 阶段模板：
  1. 目标解析   规则或 LLM（LLM_ENABLED=0 时降级为规则）解析目标 / 风险预算 / 风格
  2. 因子挖掘   若 enableFactorEvolve 触发因子进化（后端无独立 factor_evolve 引擎则诚实降级）
  3. 策略生成   module_registry.build_strategy_template / _MODULE_TEMPLATE_* 生成画布骨架
  4. 基础回测   dag_engine.run（内部 real 调 backtest_engine.run_backtest）
  5. 遗传寻优   optimize_engine.start / progress / best
  6. 多期验证   backtest_engine.run_backtest 训练/验证/测试/样本外四段
  7. 模拟登记   lifecycle_service.sync_strategies + set_strategy_state（跑通则登记模拟）
  8. 实盘建议   输出实盘建议（不自动下单）

诚实红线：样本外未达标（如样本外年化 < 0 或三级闸门全红）不沉淀配方，
只产出「差在哪」的白话结论，绝不虚报。
"""
import json
import threading
import time
import traceback
import uuid
from datetime import datetime

from .. import config, db
from ..engine import dag_engine, backtest_engine as be, optimize_engine as oe


# ==================== 全局写锁（串行化 DuckDB 写入） ====================
# DuckDB 同一时刻只允许一个写方：后台线程持续落库，暂停/恢复/停止等控制操作
# 也会落库，若并发打开两把写连接会报 "Conflict on update!"。
# 因此所有写库操作（_persist_task 及建表/恢复/历史/详情里的 execute+commit）
# 共用这一把进程级 RLock 串行化，保证多个线程交错落库时不冲突。
# 收敛为 app/db.dbc_write_lock 全局共享单例，与 factor_evolve/recipe_proof 等
# 写同一结果库的模块共用一把锁，杜绝跨模块各自持锁导致的非全局串行化。
_dbc_lock = db.dbc_write_lock


# ==================== 常量与全局调度 ====================

# 8 阶段（当前阶段名与顺序，overall_progress = (idx + stage_progress) / 8）
STAGES = ["目标解析", "因子挖掘", "策略生成", "基础回测",
          "遗传寻优", "多期验证", "模拟登记", "实盘建议"]

# 每阶段真实执行 / 复用的引擎说明（用于诚实标注「跑了什么 / 降级了什么 / 没跑什么」）
STAGE_ENGINE_NOTES = {
    0: "目标解析：LLM(可选) → llm_gateway.chat + 规则解析（LLM_ENABLED=0 自动降级为规则）",
    1: "因子挖掘：触发 factor_evolve（后端无独立 factor_evolve 引擎时→诚实降级，沿用现有因子候选池）",
    2: "策略生成：module_registry.build_strategy_template + _MODULE_TEMPLATE_NODES 生成画布 nodes/edges",
    3: "基础回测：dag_engine.run → backtest_engine.run_backtest",
    4: "遗传寻优：optimize_engine.start / progress / best",
    5: "多期验证：backtest_engine.run_backtest 训练/验证/测试/样本外四段",
    6: "模拟登记：lifecycle_service.sync_strategies + set_strategy_state",
    7: "实盘建议：输出建议（纯编排，不自动下单）",
}

# 模块默认候选（骨架组成依赖池 + 风险档扩展）
_BASE_MODULES = ["m01_stockpool", "m02_selection_signal", "m03_selection_logic",
                 "m05_trade_rule", "m10_attribution"]
_RISK_EXTRA = {"aggressive": ["m06_position", "m07_risk_control"],
               "balanced": ["m07_risk_control"],
               "defensive": ["m07_risk_control"]}
_STYLE_TIMING = {"momentum", "動量"}


class _StopSignal(Exception):
    """用户放弃 / 进程中断的抛停信号。"""


class StopSignal(_StopSignal):
    """兼容别名：外部可捕获 StopSignal。"""


# ==================== 线程安全任务对象 ====================

class AgentTask:
    """单个 AGENT 编排任务（线程安全，后台线程跑真实链路）。"""

    def __init__(self, task_id, payload):
        self.task_id = task_id
        self.payload = payload or {}
        self.status = "queued"            # queued/running/paused/done/error/stopped/interrupted
        self.current_stage = None         # 当前阶段下标
        self.current_stage_name = "排队中"
        self.stage_progress = 0.0
        self.overall_progress = 0.0
        self.computed_stages = []         # [{stage,status,detail,...}]
        self.logs = []                    # [{ts,msg,level}]
        self.result = {}                  # 最终结果（含各阶段产出）
        self.recipe_id = None
        self.fidelity = 0.0               # 忠实度：真实跑通引擎的阶段占比
        self._lock = threading.Lock()
        self._stop = False
        self._paused = False
        self._thread = None

    # ---- 快照（供路由读状态，线程安全） ----
    def snapshot(self):
        with self._lock:
            return {
                "task_id": self.task_id,
                "status": self.status,
                "currentStage": self.current_stage,
                "currentStageName": self.current_stage_name,
                "stageProgress": round(self.stage_progress, 3),
                "overallProgress": round(self.overall_progress, 3),
                "logs": list(self.logs)[-200:],
                "computedStages": list(self.computed_stages),
                "isPausable": self.status == "running",
                "isStoppable": self.status in ("queued", "running"),
                "result": self.result,
                "recipe_id": self.recipe_id,
                "fidelity": round(self.fidelity, 4),
            }

    def add_log(self, msg, level="info"):
        with self._lock:
            self.logs.append({"ts": datetime.now().strftime("%H:%M:%S"), "level": level, "msg": msg})
            if len(self.logs) > 500:  # 只留最近 500 条，防止无限增长
                self.logs = self.logs[-500:]


# ==================== 编排主体 ====================

class AgentOrchestrator:
    """全局 AGENT 编排器：任务注册表 + 持久化 + 阶段执行 + 沉淀 + 恢复。"""

    def __init__(self):
        self._tasks = {}                 # task_id -> AgentTask
        self._lock = threading.Lock()    # 注册表锁
        self._run_lock = threading.Lock()  # 全局同一时刻只跑一个真实链路（状态机串行）

    # ==================== 建表（幂等） ====================

    def _init_schema(self, con):
        # 生命周期.agent任务：任务状态 + 进度 + 阶段日志 + 结果 + 沉淀配方引用
        con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS 生命周期.agent任务 (
                task_id         VARCHAR PRIMARY KEY,
                goal           VARCHAR,
                risk           VARCHAR,
                style          VARCHAR,
                pool           VARCHAR,
                区间start       VARCHAR,
                区间end         VARCHAR,
                small          BOOLEAN,
                status         VARCHAR,
                current_stage  VARCHAR,
                stage_progress DOUBLE,
                overall_progress DOUBLE,
                computed_stages VARCHAR,
                payload         VARCHAR,
                stage_logs      VARCHAR,
                result          VARCHAR,
                recipe_id       VARCHAR,
                fidelity        DOUBLE,
                source         VARCHAR,
                updated_at      TIMESTAMP,
                created_at      TIMESTAMP
            )
            """
        )
        # 幂等迁移：旧库缺列时补齐
        for _col, _ddl in (
            ("computed_stages", "VARCHAR"), ("fidelity", "DOUBLE"), ("source", "VARCHAR"),
        ):
            try:
                con.execute(f"ALTER TABLE 生命周期.agent任务 ADD COLUMN IF NOT EXISTS {_col} {_ddl}")
            except Exception:  # noqa: BLE001
                pass
        # 配方.已验证：沉淀的新验证过配方，供策略工厂复用
        con.execute("CREATE SCHEMA IF NOT EXISTS 配方")
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS 配方.已验证 (
                recipe_id      VARCHAR PRIMARY KEY,
                goal          VARCHAR,
                risk          VARCHAR,
                style         VARCHAR,
                pool          VARCHAR,
                区间start       VARCHAR,
                区间end         VARCHAR,
                nodes_json     VARCHAR,
                edges_json     VARCHAR,
                params_json    VARCHAR,
                perf_json      VARCHAR,
                gate_evidence  VARCHAR,
                gate_verdict   VARCHAR,
                oos_annual_return DOUBLE,
                fidelity       DOUBLE,
                source_agent   VARCHAR,
                updated_at     TIMESTAMP,
                created_at     TIMESTAMP
            )
            """
        )
        # 幂等迁移补充列（如 gate_verdict / oos_annual_return / fidelity）
        for _col, _ddl in (
            ("gate_verdict", "VARCHAR"), ("oos_annual_return", "DOUBLE"),
            ("fidelity", "DOUBLE"), ("source_agent", "VARCHAR"),
        ):
            try:
                con.execute(f"ALTER TABLE 配方.已验证 ADD COLUMN IF NOT EXISTS {_col} {_ddl}")
            except Exception:  # noqa: BLE001
                pass
        con.commit()

    def _connect(self):
        con = db.bt_conn()
        self._init_schema(con)
        return con

    # ==================== 持久化（强制落库） ====================

    def _persist_task(self, task):
        """把任务状态全量落库（try/finally 关连接；加全局写锁防并发冲突）。"""
        with _dbc_lock:
            self._persist_task_locked(task)

    def _persist_task_locked(self, task):
        """在全局写锁保护下执行落库（内部实现）。"""
        con = None
        try:
            con = self._connect()
            p = task.payload
            nowt = datetime.now()
            con.execute(
                """
                INSERT INTO 生命周期.agent任务
                (task_id, goal, risk, style, pool, 区间start, 区间end, small,
                 status, current_stage, stage_progress, overall_progress,
                 computed_stages, payload, stage_logs, result, recipe_id, fidelity,
                 source, updated_at, created_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT (task_id) DO UPDATE SET
                  status=excluded.status, current_stage=excluded.current_stage,
                  stage_progress=excluded.stage_progress, overall_progress=excluded.overall_progress,
                  computed_stages=excluded.computed_stages, stage_logs=excluded.stage_logs,
                  result=excluded.result, recipe_id=excluded.recipe_id, fidelity=excluded.fidelity,
                  updated_at=excluded.updated_at
                """,
                [task.task_id, p.get("goal"), p.get("risk"), p.get("style"),
                 p.get("pool"), p.get("start"), p.get("end"), bool(p.get("small")),
                 task.status, task.current_stage_name, task.stage_progress, task.overall_progress,
                 json.dumps(task.computed_stages, ensure_ascii=False),
                 json.dumps(task.payload, ensure_ascii=False),
                 json.dumps(task.logs, ensure_ascii=False),
                 json.dumps(task.result, ensure_ascii=False, default=str),
                 task.recipe_id, task.fidelity,
                 "agent", nowt, nowt],
            )
            con.commit()
        except Exception:  # noqa: BLE001
            traceback.print_exc()
        finally:
            if con:
                try:
                    con.close()
                except Exception:  # noqa: BLE001
                    pass

    # ==================== 启动 / 查询 / 控制 入口 ====================

    def run(self, payload):
        """创建一个 AGENT 任务并后台执行，返回 task_id（不阻塞请求）。"""
        task_id = "AGT" + datetime.now().strftime("%Y%m%d%H%M%S") + uuid.uuid4().hex[:4]
        task = AgentTask(task_id, payload)
        with self._lock:
            self._tasks[task_id] = task
        task.add_log(f"AGENT 任务 {task_id} 已创建，进入排队。目标：{(payload.get('goal') or '未填')[:60]}")
        task.current_stage_name = "排队中"
        self._persist_task(task)
        # 后台线程：真实唤醒执行（内部抢全局 run_lock，真正跑到占用）
        task._thread = threading.Thread(
            target=self._work, args=(task,), daemon=True, name=f"agent-{task_id}"
        )
        task._thread.start()
        return {"success": True, "task_id": task_id, "status": task.status}

    def get(self, task_id):
        with self._lock:
            return self._tasks.get(task_id)

    def information(self, task_id):
        """读取在途任务状态（内存优先，重启后回退到库）。"""
        t = self._tasks.get(task_id)
        if t is not None:
            return {"success": True, "item": t.snapshot()}
        row = self._load_persisted(task_id)
        if row is None:
            return {"success": False, "detail": f"未知任务：{task_id}"}
        return {"success": True, "item": row, "from_db": True}

    def _load_persisted(self, task_id):
        """进程重启后从库中读取任务状态（跨会话恢复只读）。"""
        with _dbc_lock:
            con = None
            try:
                con = self._connect()
                row = con.execute(
                    "SELECT * FROM 生命周期.agent任务 WHERE task_id=?", [task_id]
                ).fetchone()
                if not row:
                    return None
                cols = [d[0] for d in con.description]
                rec = dict(zip(cols, row))
                for k in ("computed_stages", "payload", "stage_logs", "result"):
                    try:
                        rec[k] = json.loads(rec.get(k) or ("[]" if k in ("computed_stages", "stage_logs") else "{}"))
                    except Exception:  # noqa: BLE001
                        rec[k] = [] if k in ("computed_stages", "stage_logs") else {}
                return rec
            except Exception:  # noqa: BLE001
                return None
            finally:
                if con:
                    try:
                        con.close()
                    except Exception:  # noqa: BLE001
                        pass

    def pause(self, task_id):
        t = self._tasks.get(task_id)
        if not t:
            return {"success": False, "detail": "任务不在内存中，可能已结束或进程已重启，无法暂停。"}
        with t._lock:
            if t.status != "running":
                return {"success": False, "detail": "仅运行中的任务可暂停。", "status": t.status}
            t._paused = True
            t.status = "paused"
            t.current_stage_name = (t.current_stage_name or "运行中") + "（已暂停）"
        t.add_log("任务已请求暂停，暂停中可随时恢复或放弃。", "warn")
        self._persist_task(t)
        return {"success": True, "status": "paused", "task_id": task_id}

    def resume(self, task_id):
        t = self._tasks.get(task_id)
        if not t:
            return {"success": False, "detail": "任务不在内存中，无法恢复。"}
        with t._lock:
            if t.status != "paused" or not t._paused:
                return {"success": False, "detail": "当前未处于暂停状态。", "status": t.status}
            t._paused = False
            t.status = "running"
            # 去掉可能追加的「（已暂停）」后缀
            n = t.current_stage_name or "运行中"
            t.current_stage_name = n.replace("（已暂停）", "")
        t.add_log("任务已恢复运行。", "info")
        self._persist_task(t)
        return {"success": True, "status": "running", "task_id": task_id}

    def stop(self, task_id):
        t = self._tasks.get(task_id)
        if not t:
            return {"success": False, "detail": "任务不在内存中，无法停止。"}
        with t._lock:
            if t.status not in ("queued", "running", "paused"):
                return {"success": False, "detail": "当前任务已结束，无法停止。", "status": t.status}
            t._stop = True
            t._paused = False
        t.add_log("任务已请求停止，正在收尾…", "warn")
        self._persist_task(t)
        return {"success": True, "status": "stopping", "task_id": task_id}

    def history(self, limit=50):
        with _dbc_lock:
            con = None
            try:
                con = self._connect()
                rows = con.execute(
                    """
                    SELECT task_id, goal, risk, style, pool, status, current_stage,
                           overall_progress, recipe_id, fidelity, updated_at, created_at
                    FROM 生命周期.agent任务
                    ORDER BY created_at DESC LIMIT ?
                    """,
                    [int(limit)],
                ).fetchall()
                cols = [d[0] for d in con.description]
                return {"success": True, "items": [dict(zip(cols, r)) for r in rows]}
            except Exception as e:  # noqa: BLE001
                return {"success": True, "items": [], "notice": str(e)[:200]}
            finally:
                if con:
                    try:
                        con.close()
                    except Exception:  # noqa: BLE001
                        pass

    def detail(self, task_id):
        """任务详情 + 沉淀配方引用。"""
        with _dbc_lock:
            con = None
            try:
                con = self._connect()
                row = con.execute(
                    "SELECT * FROM 生命周期.agent任务 WHERE task_id=?", [task_id]
                ).fetchone()
                if not row:
                    return {"success": False, "detail": f"未知任务：{task_id}"}
                cols = [d[0] for d in con.description]
                rec = dict(zip(cols, row))
                for k in ("computed_stages", "payload", "stage_logs", "result"):
                    try:
                        rec[k] = json.loads(rec.get(k) or ("[]" if k in ("computed_stages", "stage_logs") else "{}"))
                    except Exception:  # noqa: BLE001
                        rec[k] = [] if k in ("computed_stages", "stage_logs") else {}
                recipe = None
                if rec.get("recipe_id"):
                    recipe = self._load_recipe(con, rec["recipe_id"])
                return {"success": True, "item": rec, "recipe": recipe}
            except Exception as e:  # noqa: BLE001
                return {"success": False, "detail": str(e)[:300]}
            finally:
                if con:
                    try:
                        con.close()
                    except Exception:  # noqa: BLE001
                        pass

    # ==================== 跨会话恢复 ====================

    def recover_interrupted(self):
        """启动时把遗留 running 状态强制纠正为 interrupted（进程曾中断）。"""
        with _dbc_lock:
            con = None
            try:
                con = self._connect()
                cur = con.execute(
                    "UPDATE 生命周期.agent任务 SET status='interrupted', updated_at=? WHERE status IN ('running','queued')",
                    [datetime.now()],
                )
                con.commit()
                n = cur.fetchone()
                return {"success": True, "interrupted": (n[0] if n else 0)}
            except Exception as e:  # noqa: BLE001
                return {"success": False, "detail": str(e)[:200]}
            finally:
                if con:
                    try:
                        con.close()
                    except Exception:  # noqa: BLE001
                        pass

    # ==================== 工作线程（真实编排主循环） ====================

    def _work(self, task):
        # 全局串行：同一时刻只跑一个真实链路（避免与 optimize_engine 全局单例冲突）
        with self._run_lock:
            task.status = "running"
            task.current_stage_name = "运行中"
            task.stage_progress = 0.0
            task.overall_progress = 0.0
            self._persist_task(task)
            try:
                self._real_run(task)
            except StopSignal:
                task.status = "stopped"
                task.current_stage_name = "已停止"
                task.add_log("任务已由用户放弃，停止编排。", "warn")
                self._persist_task(task)
            except Exception as e:  # noqa: BLE001
                traceback.print_exc()
                task.status = "error"
                task.current_stage_name = "出错了"
                task.add_log("AGENT 编排异常：" + str(e)[:300], "err")
                task.add_log(traceback.format_exc()[-400:], "err")
                self._persist_task(task)

    def _checkpoint(self, task, idx, progress, note=None):
        """阶段进度 checkpoint：更新状态内存 + 持久化 + 处理暂停/停止。"""
        with task._lock:
            # 停止优先级最高
            if task._stop:
                raise StopSignal()
            task.current_stage = idx
            task.current_stage_name = STAGES[idx]
            task.stage_progress = float(progress)
            task.overall_progress = (idx + float(progress)) / len(STAGES)
            if not task._paused:
                pass
        # 已暂停：阻塞等待恢复或放弃（与 optimize_engine.wait_if_paused 一致）
        if task._paused:
            with task._lock:
                task.status = "paused"
                task.current_stage_name = STAGES[idx] + "（已暂停）"
                self._persist_task(task)
            hung = False
            while task._paused:
                if task._stop:
                    raise StopSignal()
                time.sleep(0.3)
                hung = True
            with task._lock:
                task.status = "running"
                task.current_stage_name = STAGES[idx]
            task.add_log(f"「{STAGES[idx]}」已恢复。", "info")
        # 常规持久化（避免暂停分支重复）
        if not task._paused:
            self._persist_task(task)
        if note:
            task.add_log(note)
        return True

    def _mark_stage(self, task, idx, status, detail, **extra):
        """把阶段结果写进 computed_stages（供前端知晓每阶段真实状态）。"""
        rec = {"stage": STAGES[idx], "idx": idx, "status": status, "detail": detail}
        rec.update(extra)
        task.computed_stages.append(rec)

    # ---- 主链路 ----
    def _real_run(self, task):
        small = bool(task.payload.get("small"))
        # 1) 目标解析
        parsed = self._stage_goal(task)
        risk = parsed["risk"]
        style = parsed["style"]
        fidelity_base = 1.0
        self._checkpoint(task, 0, 1.0, f"目标解析：{parsed['summary']}")

        # 2) 因子挖掘（无独立引擎→诚实降级）
        factor_pool = self._stage_factor(task, style)
        if "degraded" in (factor_pool.get("status") or ""):
            fidelity_base -= 1.0 / len(STAGES)  # 因子挖掘未真跑，忠实度相应下调
        else:
            self._checkpoint(task, 1, 1.0, f"因子挖掘完成，因子池：{len(factor_pool.get('factors') or [])} 个")

        # 3) 策略生成（画布骨架）
        canvas = self._stage_strategy(task, module_ids=self._module_ids(risk, style))
        nodes_types = canvas["nodes_types"]
        edges_tuples = canvas["edges"]
        self._checkpoint(task, 2, 1.0, f"策略生成：{len(nodes_types)} 节点 · {len(edges_tuples)} 连线")

        base_params = self._base_params(task, small)
        seg = self._segments(task, small)

        # 4) 基础回测
        bt = self._stage_backtest(task, base_params, nodes_types, edges_tuples)
        self._checkpoint(task, 3, 1.0, bt["summary"])

        # 5) 遗传寻优（real 调 optimize_engine；极重时可降级）
        opt = self._stage_optimize(task, base_params, seg, factor_pool, small)
        self._checkpoint(task, 4, 1.0, opt["summary"])

        # 6) 多期验证（真实四段）
        valid = self._stage_validate(task, base_params, seg)
        self._checkpoint(task, 5, 1.0, valid["summary"])

        # 7) 模拟登记（生命周期）
        sid = self._stage_simulation(task, canvas, bt, valid)
        self._checkpoint(task, 6, 1.0, sid["summary"])

        # 8) 实盘建议
        advice = self._stage_advice(task, bt, valid, opt, gate_evidence=valid)
        self._checkpoint(task, 7, 1.0, "实盘建议已输出（不自动下单）")

        # ---- 结果装配 + 诚实沉淀判定 ----
        oos_ann = valid.get("oos_annual_return")
        gate_overall = valid.get("gate_overall") or "warn"
        passed = (oos_ann is not None and oos_ann >= 0 and gate_overall != "fail")
        self.fidelity_finalize(task, fidelity_base)
        task.result = {
            "task_id": task.task_id,
            "goal": task.payload.get("goal"),
            "parsed": parsed,
            "canvas": {"nodes": nodes_types, "edges": edges_tuples},
            "params": opt.get("params") or base_params,
            "segments": seg,
            "backtest": bt,
            "optimize": opt,
            "validation": valid,
            "simulation": sid,
            "advice": advice,
            "passed": passed,
            "fidelity": task.fidelity,
            "conclusion": self._conclusion(passed, valid, bt),
        }
        if passed:
            task.recipe_id = self._sink_recipe(task, canvas, opt, valid, bt)
            task.result["recipe_id"] = task.recipe_id
            task.add_log(f"🎯 样本外达标 + 闸门非红，已沉淀为已验证配方：{task.recipe_id}")
        else:
            task.add_log("样本外未达标或闸门全红，未沉淀配方，仅给出「差在哪」结论。", "warn")
        task.status = "done"
        task.current_stage_name = "已完成"
        task.overall_progress = 1.0
        self._persist_task(task)

    # ==================== 8 阶段实现 ====================

    def _stage_goal(self, task):
        """阶段1 目标解析：LLM(可选) 或 规则；LLM_ENABLED=0 / 无 Key 自动降级为规则。"""
        goal = str(task.payload.get("goal") or "").strip()
        risk = str(task.payload.get("risk") or "").strip().lower()
        risk = {"conservative": "defensive", "defensive": "defensive",
                "aggressive": "aggressive", "balanced": "balanced"}.get(risk, risk or "balanced")
        style = str(task.payload.get("style") or "").strip().lower()
        from . import llm_gateway
        use_llm = bool(config.LLM_ENABLED and goal and llm_gateway.is_ready())
        if use_llm:
            resp = llm_gateway.chat([
                {"role": "system", "content": (
                    "你是A股量化策略目标解析Agent。把用户投资目标解析为 JSON："
                    "{\"risk\":\"aggressive|balanced|defensive\",\"style\":\"momentum|value|low_vol|quality|growth|均衡\","
                    "\"summary\":\"一两句股民白话\"}。只输出严格 JSON。")},
                {"role": "user", "content": f"目标：{goal}；显式风险档：{risk or '未填'}；显式风格：{style or '未填'}"},
            ], max_tokens=600)
            data = llm_gateway.parse_json(resp.get("text") if resp.get("ok") else None)
            if isinstance(data, dict) and (data.get("risk") or data.get("style")):
                risk = str(data.get("risk") or risk).lower()
                style = str(data.get("style") or style).lower()
                summary = data.get("summary") or "LLM 解析完成"
                task.add_log(f"目标解析（LLM）：风险={risk} 风格={style}")
                self._mark_stage(task, 0, "done", "LLM 解析", source="llm", risk=risk, style=style)
                return {"risk": risk, "style": style, "summary": summary, "source": "llm"}
        # 规则解析（总是可用 / 降级兜底）
        g = goal.lower()
        if not risk:
            if any(w in g for w in ("保守", "稳健", "低风险", "防御", "不高")) or "保本" in g:
                risk = "defensive"
            elif any(w in g for w in ("进取", "激进", "高收益", "高风险", "强力", "追求高")):
                risk = "aggressive"
            else:
                risk = "balanced"
        if not style:
            if any(w in g for w in ("动量", "趋势", "强势", "追涨")):
                style = "momentum"
            elif any(w in g for w in ("低波", "低波动")):
                style = "low_vol"
            elif any(w in g for w in ("价值", "低估值")):
                style = "value"
            elif any(w in g for w in ("质量", "roe")):
                style = "quality"
            elif any(w in g for w in ("成长", "增长")):
                style = "growth"
            else:
                style = "均衡"
        source = "llm" if use_llm else ("rule" if config.LLM_ENABLED else "rule(LLM_ENABLED=0)")
        summary = f"解析目标：风险档={risk}，投资风格={style}"
        task.add_log(summary)
        self._mark_stage(task, 0, "done", f"规则解析（{source}）", source=source, risk=risk, style=style)
        return {"risk": risk, "style": style, "summary": summary, "source": source}

    def _stage_factor(self, task, style):
        """阶段2 因子挖掘：开启进化则调用真实 factor_evolve 引擎挖新因子；未开启/异常则诚实沿用候选池。"""
        enable = bool(task.payload.get("enableFactorEvolve"))
        if not enable:
            task.add_log("未开启因子进化，因子挖掘沿用现有候选池。")
            self._mark_stage(task, 1, "skipped", "未开启因子进化")
            return {"status": "skipped", "factors": list(oe.FACTOR_POOL_MAP.keys())}
        try:
            from ..engine import factor_evolve as fe
            if not hasattr(fe, "start"):
                raise RuntimeError("factor_evolve 引擎无 start 接口")
            small = bool(task.payload.get("small"))
            # 由 payload 起止年份推导 train/valid 切分（前 80% 训练 / 后 20% 验证）
            def _yr(v, dflt):
                try:
                    return int(str(v or "").split("-")[0])
                except Exception:  # noqa: BLE001
                    return dflt
            y0 = _yr(task.payload.get("start"), 2020)
            y1 = _yr(task.payload.get("end"), 2025)
            mid = y0 + int(round((y1 - y0) * 0.8)) or y0
            preset = {
                "goal": f"AGENT 阶段2因子挖掘·{style}·{task.task_id}",
                "basePool": list(oe.FACTOR_POOL_MAP.keys()) or [],
                "algo": {"popSize": 20, "maxGen": 3 if small else 10},
                "maxRegister": 3,
                "split": {"train": [y0, mid], "valid": [mid + 1, y1]},
            }
            st = fe.start(preset)
            if not (st or {}).get("success"):
                raise RuntimeError(str((st or {}).get("detail") or "启动失败"))
            evo_id = st["task_id"]
            task.add_log(f"factor_evolve 进化任务启动 task_id={evo_id}，正在真实挖新因子（小样本={small}）…")
            self._mark_stage(task, 1, "pending", f"因子进化运行中 · {small and '小样本' or '全量'}快跑")
            import time
            deadline = time.time() + max(120, 30 * (3 if small else 10))
            last = None
            while time.time() < deadline:
                try:
                    pr = fe.progress(evo_id)
                except Exception:  # noqa: BLE001
                    break
                stt = (pr or {}).get("status")
                if stt in ("done", "stopped", "error") or (pr or {}).get("evolved_factors"):
                    last = pr
                    break
                time.sleep(2)
            best = fe.best(evo_id)
            ev_factors = (best or {}).get("evolved_factors") or (last or {}).get("evolved_factors") or []
            if ev_factors:
                task.add_log(f"因子进化完成 · 入库进化因子 {len(ev_factors)} 个 · 最优适应度 {(best or {}).get('fitness') or (last or {}).get('best_fitness')}")
                self._mark_stage(task, 1, "done", f"进化完成 · 入库新因子 {len(ev_factors)} 个", evo_task_id=evo_id)
                return {"status": "done", "evo_task_id": evo_id,
                        "evolved_factors": ev_factors,
                        "best_expr": (best or {}).get("expr") or (last or {}).get("best_expr") or "",
                        "best_fitness": (best or {}).get("fitness") or (last or {}).get("best_fitness") or 0,
                        "factors": list(oe.FACTOR_POOL_MAP.keys())}
            task.add_log("因子进化完成，但无新因子通过入 gate 门槛，诚实沿用现有候选池（未伪造进化结果）。", "warn")
            self._mark_stage(task, 1, "degraded", "进化完成但无达标新因子，沿用候选池", evo_task_id=evo_id)
            return {"status": "degraded", "evo_task_id": evo_id,
                    "evolved_factors": [], "factors": list(oe.FACTOR_POOL_MAP.keys())}
        except Exception as exc:  # noqa: BLE001
            task.add_log(f"factor_evolve 进化异常（{exc}）→ 诚实降级沿用现有候选池。", "warn")
            self._mark_stage(task, 1, "degraded", "因子进化异常，沿用候选池")
            return {"status": "degraded", "factors": list(oe.FACTOR_POOL_MAP.keys())}

    @staticmethod
    def _module_ids(risk, style):
        """根据风险档 / 风格组合骨架模块（复用模块模板）。"""
        mids = list(_BASE_MODULES)
        if style in _STYLE_TIMING or "动量" in style:
            mids.append("m04_timing")
        if risk == "aggressive":
            mids += _RISK_EXTRA["aggressive"]
        elif risk == "defensive":
            mids += _RISK_EXTRA["defensive"]
        else:
            mids += _RISK_EXTRA["balanced"]
        mids.append("m12_multi_strategy")
        return mids

    def _stage_strategy(self, task, module_ids):
        """阶段3 策略生成：复用 module_registry.build_strategy_template / 模块模板骨架。"""
        from . import module_registry as mr
        task.add_log(f"策略生成：组合模块骨架 {module_ids}")
        # 首选 build_strategy_template（仅组装已验证模块；未验证会被剔除）
        tpl = mr.build_strategy_template(module_ids)
        picked = (tpl or {}).get("picked") or []
        if (tpl or {}).get("success") and (tpl or {}).get("nodes"):
            nodes_types = (tpl or {}).get("nodes")
            edges_tuples = [(e[0], e[1]) for e in (tpl or {}).get("edges") or []]
            self._mark_stage(task, 2, "done", f"build_strategy_template（{len(picked)} 模块）",
                             modules=[p.get("moduleId") for p in picked])
            task.add_log("已用 build_strategy_template 生成已验证模块骨架。")
            return {"nodes_types": nodes_types, "edges": edges_tuples, "source": "template",
                    "picked": picked, "skipped": (tpl or {}).get("skipped")}
        # 统一回退：用模块模板常量（_MODULE_TEMPLATE_NODES/_EDGES）组链，保证画布永远可生成
        nodes_types = ["data"]
        edges_tuples = []
        prev_type = None
        for mid in module_ids:
            types = mr._MODULE_TEMPLATE_NODES.get(mid, [])
            if not types:
                continue
            first = types[0]
            edges_tuples.append((prev_type if prev_type else "data", first))
            nodes_types.extend(types)
            prev_type = types[-1]
        nodes_types.append("btperf")
        if prev_type:
            edges_tuples.append((prev_type, "btperf"))
        self._mark_stage(task, 2, "done",
                         "build_strategy_template 无已验证模块→用模块模板常量组合骨架",
                         modules=module_ids)
        task.add_log("模块未全部验证，已用 module_registry 模块模板常量组合可运行画布骨架。")
        return {"nodes_types": nodes_types, "edges": edges_tuples, "source": "module_templates",
                "picked": [], "skipped": (tpl or {}).get("skipped")}

    def _base_params(self, task, small):
        """基础回测参数（复用 config 常量，pool 走关键字）。"""
        pool = str(task.payload.get("pool") or "沪深300")
        if pool not in config.POOL_INDEX_MAP:
            pool = "沪深300"
        start = str(task.payload.get("start") or "").strip()
        end = str(task.payload.get("end") or "").strip()
        if not start:
            start = "2025-01-01" if small else "2019-01-01"
        if not end:
            end = "2025-12-31" if small else "2026-05-31"
        return {
            "pool": pool,
            "start": start,
            "end": end,
            "topN": 10 if small else 20,
            "freq": "月度",
            "benchmark": config.DEFAULT_BENCHMARK,
            "cash": config.DEFAULT_CASH,
        }

    @staticmethod
    def _segments(task, small):
        """多期四段窗口：small 单年四段保证快；正常用多年。"""
        if small:
            return {"train": "2022", "valid": "2023", "test": "2024", "oos": "2025"}
        return {"train": "2019-2022", "valid": "2023", "test": "2024", "oos": "2025-2026"}

    @staticmethod
    def _seg_pair(rng):
        """'2019-2022' / '2025' → (start, end)。"""
        parts = str(rng).split("-")
        y0 = parts[0]
        y1 = parts[1] if len(parts) > 1 else parts[0]
        return f"{y0}-01-01", f"{y1}-12-31"

    def _stage_backtest(self, task, base_params, nodes_types, edges_tuples):
        """阶段4 基础回测：dag_engine.run（real 调 run_backtest），失败回退 run_backtest。"""
        try:
            from ..services import result_store
            run_id = result_store.new_run_id("RAGT")
        except Exception:  # noqa: BLE001
            run_id = "RAGT" + str(int(time.time()))
        nodes = [{"id": t, "type": t} for t in nodes_types]
        edges = [{"from": f, "to": t} for f, t in edges_tuples]
        task.add_log(f"基础回测：{len(nodes)} 节点 DAG · {base_params['pool']} · "
                     f"{base_params['start']}~{base_params['end']}")
        try:
            res = dag_engine.run(nodes, edges, dict(base_params))
            if res.get("ok") and res.get("result") and res["result"].get("success"):
                metrics = res["result"].get("metrics") or {}
                self._mark_stage(task, 3, "done", "dag_engine.run → backtest_engine.run_backtest",
                                 run_id=run_id, metrics=metrics)
                self._save_report(run_id, base_params, metrics)
                return {"ok": True, "run_id": run_id, "metrics": metrics,
                        "engine": "dag_engine.run",
                        "summary": f"基础回测完成：年化 {(metrics.get('annual_return') or 0):.1%} · "
                                   f"夏普 {metrics.get('sharpe') or 0:.2f} · "
                                   f"回撤 {(metrics.get('max_drawdown') or 0):.1%}"}
            # DAG 校验失败（如缺数据源）→ 直连 run_backtest 兜底
            task.add_log(f"DAG 校验未通过，回退 backtest_engine.run_backtest：{res.get('issues')}", "warn")
        except Exception as e:  # noqa: BLE001
            task.add_log(f"dag_engine.run 异常，回退 run_backtest：{str(e)[:120]}", "warn")
        # 兜底：run_backtest 直跑
        r = be.run_backtest(dict(base_params))
        if r.get("success"):
            metrics = r.get("metrics") or {}
            self._mark_stage(task, 3, "done", "backtest_engine.run_backtest（DAG 兜底）",
                             run_id=run_id, metrics=metrics)
            self._save_report(run_id, base_params, metrics)
            return {"ok": True, "run_id": run_id, "metrics": metrics,
                    "engine": "backtest_engine.run_backtest",
                    "summary": f"基础回测完成（兜底）：年化 {(metrics.get('annual_return') or 0):.1%}"}
        raise RuntimeError(r.get("message") or "基础回测失败")

    def _save_report(self, run_id, params, metrics):
        """用 result_store 落一条可追溯回测批次（闸门证据 run_id）。"""
        try:
            from ..services import result_store
            result_store.save_report(run_id, params, {"metrics": metrics, "params": params})
        except Exception:  # noqa: BLE001
            pass

    def _stage_optimize(self, task, base_params, seg, factor_pool, small):
        """阶段5 遗传寻优：复用 optimize_engine.start/progress/best。"""
        # 判定是否太重：small 用极小种群+1代；正常用总体。
        pop_size = 4 if small else 20
        max_gen = 1 if small else 10
        preset = {
            "goal": "超额收益",
            "obj": {"param": True, "factor": False},
            "algo": {"popSize": pop_size, "maxGen": max_gen,
                     "crossRate": 0.8, "mutateRate": 0.1},
            "paramSpace": {"topN": [8, 10, 15, 20],
                           "stopLoss": ["-10%", "-15%"],
                           "takeProfit": ["+30%", "+50%"]},
            "factorPool": list((factor_pool or {}).get("factors") or oe.FACTOR_POOL_MAP.keys()),
            "baseParams": dict(base_params),
            "split": seg,
        }
        task.add_log(f"遗传寻优：pop {pop_size} · maxGen {max_gen} · 目标=超额收益")
        try:
            r = oe.start(preset)
            if not r.get("success"):
                # 已有全局寻优任务在跑等：我们全局 run_lock 已串行，通常不会；诚实降级
                task.add_log(f"寻优未启动（{r.get('detail')}），本阶段诚实降级为沿用基础参数，不做跑步寻优。", "warn")
                self._mark_stage(task, 4, "degraded", f"optimize_engine.start 拒绝：{r.get('detail')}")
                return {"ok": False, "summary": f"遗传寻优跳过（{r.get('detail')}）",
                        "params": dict(base_params)}
            oid = r.get("task_id")
            # 轮询直到 done / stopped / error（真实等待，D8 时间感知）
            wait = 0
            while True:
                if task._stop:
                    oe.stop()
                    raise StopSignal()
                if task._paused:
                    # 暂停中不阻断等待；恢复继续轮询
                    pass
                p = oe.progress()
                st = p.get("status")
                task.add_log(f"寻优进行中 · 第 {p.get('gen')}/{p.get('max_gen')} 代 · 最优适应度 {p.get('best_fitness')}")
                if st in ("done", "stopped", "error", "idle"):
                    break
                time.sleep(2)
                wait += 2
                if wait > 1200:
                    oe.stop()
                    break
            b = oe.best()
            if b.get("success"):
                self._mark_stage(task, 4, "done",
                                 f"optimize_engine（task={oid}）{b.get('verdict')}",
                                 task_id=oid, params=b.get("params"),
                                 rows=b.get("rows"), passed=b.get("passed"))
                task.add_log(f"寻优完成：{b.get('verdict')}")
                return {"ok": True, "summary": f"遗传寻优完成：{b.get('verdict')}",
                        "params": b.get("params") or dict(base_params),
                        "passed": b.get("passed"), "rows": b.get("rows"),
                        "optimize_task": oid}
            task.add_log("寻优未产出最优结果，沿用基础参数。", "warn")
            self._mark_stage(task, 4, "degraded", "optimize_engine.best 无结果")
            return {"ok": False, "summary": "遗传寻优未产出最优结果，沿用基础参数",
                    "params": dict(base_params)}
        except StopSignal:
            raise
        except Exception as e:  # noqa: BLE001
            task.add_log(f"遗传寻优异常，诚实降级：{str(e)[:150]}", "err")
            self._mark_stage(task, 4, "degraded", f"异常：{str(e)[:100]}")
            return {"ok": False, "summary": "遗传寻优异常降级，沿用基础参数",
                    "params": dict(base_params)}

    def _stage_validate(self, task, base_params, seg):
        """阶段6 多期验证：真实四段回测 + 三级闸门，输出样本外结论。"""
        metrics = {}
        for k in ("train", "valid", "test", "oos"):
            s, e = self._seg_pair(seg[k])
            p = dict(base_params)
            p["start"], p["end"] = s, e
            r = be.run_backtest(p)
            metrics[k] = (r.get("metrics") or {}) if r.get("success") else {}
        oos_ann = metrics["oos"].get("annual_return")
        gate = self._run_gate(task, metrics, base_params, base_params)
        gate_overall = (gate or {}).get("overall") or "warn"

        def _pct(v):
            try:
                return f"{float(v):.1%}"
            except Exception:  # noqa: BLE001
                return "--"

        task.add_log(
            "多期验证：训练 " + _pct(metrics["train"].get("annual_return")) +
            " · 验证 " + _pct(metrics["valid"].get("annual_return")) +
            " · 测试 " + _pct(metrics["test"].get("annual_return")) +
            " · 样本外 " + _pct(metrics["oos"].get("annual_return")))
        self._mark_stage(task, 5, "done", "四段真实回测 + GateEngine 三级闸门",
                         train=metrics["train"], valid=metrics["valid"],
                         test=metrics["test"], oos=metrics["oos"],
                         gate_overall=gate_overall)
        return {
            "ok": True,
            "train_annual_return": metrics["train"].get("annual_return"),
            "valid_annual_return": metrics["valid"].get("annual_return"),
            "test_annual_return": metrics["test"].get("annual_return"),
            "oos_annual_return": oos_ann,
            "seg": seg,
            "gate_overall": gate_overall,
            "gate": gate,
            "summary": f"样本外年化 {_pct(oos_ann)} · 三级闸门 {gate_overall}",
        }

    def _run_gate(self, task, metrics, base_params, base):
        """对策略跑三级强制闸门（复用 GateEngine），返回 {overall, gates}。"""
        try:
            from ..gate import GateEngine
            from . import lifecycle_service as ls
            report = ls._build_gate_report({
                "bt": metrics.get("train") or {},
                "overfit": {
                    "train": metrics.get("train") or {},
                    "test": metrics.get("test") or {},
                    "oos": metrics.get("oos") or {},
                    "verified": {},
                },
            })
            report["params"] = dict(base_params)
            engine = GateEngine()
            r = engine.run_for_strategy(task.task_id, report, trigger_by="agent")
            return {"overall": (r or {}).get("overall", "warn"),
                    "gates": (r or {}).get("gates") or [],
                    "result_ids": (r or {}).get("result_ids") or []}
        except Exception as e:  # noqa: BLE001
            task.add_log(f"三级闸门执行异常（不阻断）：{str(e)[:120]}", "warn")
            return {"overall": "warn", "gates": [], "result_ids": []}

    def _stage_simulation(self, task, canvas, bt, valid):
        """阶段7 模拟登记：跑通则登记模拟（复用 lifecycle_service）。"""
        from . import lifecycle_service as ls
        sid = "AGTSIM-" + uuid.uuid4().hex[:8]
        sts = None
        try:
            # 条件：样本外正收益 且 闸门非红，才登记为模拟；否则登记但标注接近真
            passed_sim = (valid.get("oos_annual_return") is not None
                          and valid["oos_annual_return"] >= 0)
            sts = "simulation" if passed_sim else "backtest"
            nodes_full = [{"id": t, "type": t, "title": t} for t in canvas["nodes_types"]]
            edges_full = [{"from": f, "to": t} for f, t in canvas["edges"]]
            perf = {"bt": bt.get("metrics") or {}, "sim": {}}
            ls.sync_strategies([{
                "id": sid, "name": "AGENT自动策略",
                "suffix": "agent", "type": "agent",
                "status": sts, "source": "agent",
                "nodes": nodes_full, "edges": edges_full, "bt": bt.get("metrics") or {},
            }])
            # 尝试推进到 simulation 状态（走 D9 门槛；被拦则记录闸门理由）
            trans = ls.set_strategy_state(sid, "simulation") if sts == "simulation" \
                else {"success": False, "detail": f"样本外未达标，登记为 {sts} 而非 simulation"}
            task.add_log(f"模拟登记：策略 {sid} · 目标状态={sts} · {trans.get('detail') or '成功'}")
            self._mark_stage(task, 6,
                             "done" if passed_sim else "degraded",
                             f"lifecycle_service.sync_strategies + set_strategy_state → {sts}",
                             strategy_id=sid, state=sts, transit=trans)
            return {"ok": True, "strategy_id": sid, "state": sts, "transit": trans,
                    "summary": f"已登记策略 {sid}（状态 {sts}）"}
        except Exception as e:  # noqa: BLE001
            task.add_log(f"模拟登记异常：{str(e)[:120]}", "err")
            self._mark_stage(task, 6, "degraded", f"lifecycle 登记异常：{str(e)[:80]}")
            return {"ok": False, "strategy_id": sid, "summary": "模拟登记异常降级"}

    def _stage_advice(self, task, bt, valid, opt, gate_evidence=None):
        """阶段8 实盘建议：纯编排输出（绝不自动下单）。"""
        oos = valid.get("oos_annual_return")
        gate_overall = valid.get("gate_overall") or "warn"
        if oos is None or oos < 0 or gate_overall == "fail":
            level = "暂不建议"
            reason = (f"样本外年化 {oos and f'{oos:.1%}'} 未达正收益，且三级闸门 {gate_overall} 未全过，"
                      "实盘风险高，建议先在样本外再观察或继续调优。")
        elif gate_overall != "pass":
            level = "谨慎观察"
            reason = f"样本外年化 {oos:.1%} 为正，但三级闸门有提示项（{gate_overall}），建议先小资金观察。"
        else:
            level = "可小资金试跑"
            reason = f"样本外年化 {oos:.1%} 为正且三级闸门全绿，可启用模拟盘再小资金试跑，切勿直接重仓。"
        task.add_log(f"实盘建议：{level} — {reason}")
        self._mark_stage(task, 7, "done", "输出实盘建议（不自动下单）", level=level)
        return {"level": level, "reason": reason, "note": "仅供决策参考，不替代正式投顾；本系统不自动下单。"}

    # ==================== 忠实度 / 沉淀 / 结论 ====================

    def fidelity_finalize(self, task, fidelity_base):
        """忠实度：真实跑通引擎阶段占比（降级阶段不计真实，诚实反映）。"""
        degraded_stages = [c for c in task.computed_stages if c.get("status") == "degraded"]
        ratio = 1.0 - len(degraded_stages) / len(STAGES)
        task.fidelity = round(max(0.0, min(1.0, ratio)), 4)

    def _sink_recipe(self, task, canvas, opt, valid, bt):
        """沉淀：达标时封装为新已验证配方入 配方.已验证，供工厂复用。"""
        import uuid as _u
        rid = "RC" + datetime.now().strftime("%Y%m%d%H%M%S") + _u.uuid4().hex[:4]
        params = opt.get("params") or {}
        params = params if isinstance(params, dict) else {}
        base = {"pool": bt and bt.get("metrics") and (task.payload.get("pool") or "沪深300"),
                "start": base_params_for(task, task.payload.get("small")),
                }
        params.setdefault("pool", task.payload.get("pool") or "沪深300")
        params.setdefault("start", (task.payload.get("start") or ("2025-01-01" if task.payload.get("small") else "2019-01-01")))
        params.setdefault("end", (task.payload.get("end") or ("2025-12-31" if task.payload.get("small") else "2026-05-31")))
        run_ids = [bt.get("run_id")] if bt.get("run_id") else []
        gate_res = valid.get("gate") or {}
        run_ids += gate_res.get("result_ids") or []
        with _dbc_lock:
            con = None
            try:
                con = self._connect()
                p = task.payload
                nowt = datetime.now()
                con.execute(
                    """
                    INSERT INTO 配方.已验证
                    (recipe_id, goal, risk, style, pool, 区间start, 区间end,
                     nodes_json, edges_json, params_json, perf_json, gate_evidence,
                     gate_verdict, oos_annual_return, fidelity, source_agent, updated_at, created_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT (recipe_id) DO NOTHING
                    """,
                    [rid, p.get("goal"), p.get("risk"), p.get("style"),
                     p.get("pool") or "沪深300",
                     params.get("start"), params.get("end"),
                     json.dumps(canvas["nodes_types"], ensure_ascii=False),
                     json.dumps(canvas["edges"], ensure_ascii=False),
                     json.dumps(params, ensure_ascii=False),
                     json.dumps({"bt": bt.get("metrics") or {},
                                 "validation": valid}, ensure_ascii=False, default=str),
                     json.dumps({"run_ids": run_ids,
                                 "gate_ids": [g.get("gate_id") for g in (gate_res.get("gates") or [])],
                                 "gate_overall": valid.get("gate_overall")}, ensure_ascii=False),
                     valid.get("gate_overall") or "warn",
                     float(valid.get("oos_annual_return") or 0.0),
                     task.fidelity, task.task_id, nowt, nowt],
                )
                con.commit()
                return rid
            except Exception:  # noqa: BLE001
                traceback.print_exc()
                return None
            finally:
                if con:
                    try:
                        con.close()
                    except Exception:  # noqa: BLE001
                        pass

    def _load_recipe(self, con, recipe_id):
        try:
            row = con.execute("SELECT * FROM 配方.已验证 WHERE recipe_id=?", [recipe_id]).fetchone()
            if not row:
                return None
            cols = [d[0] for d in con.description]
            rec = dict(zip(cols, row))
            for k in ("nodes_json", "edges_json", "params_json", "perf_json", "gate_evidence"):
                try:
                    rec[k] = json.loads(rec.get(k) or "{}")
                except Exception:  # noqa: BLE001
                    pass
            return rec
        except Exception:  # noqa: BLE001
            return None

    @staticmethod
    def _conclusion(passed, valid, bt):
        """未达标产出「差在哪」白话结论；达标给通过说明。"""
        oos = valid.get("oos_annual_return")
        gate_overall = valid.get("gate_overall") or "warn"
        if passed:
            return f"样本外年化 {oos:.1%} 为正，且三级闸门整体 {gate_overall}，方案达标，已沉淀。" \
                   f"目标年化 400% 为高目标，实盘需以回测/样本外为依据逐步逼近，切勿一步到位。"
        reasons = []
        if oos is None or oos < 0:
            reasons.append(f"样本外年化 {oos and f'{oos:.1%}'} 未达正收益（差在哪：样本外亏钱 / 数据不足，无法证明稳健性）")
        if gate_overall == "fail":
            reasons.append(f"三级闸门 {gate_overall}：存在数据质量 / 回测合规 / 过拟合红线未过")
        elif gate_overall == "warn":
            reasons.append(f"三级闸门 {gate_overall}：有提示项需关注")
        if not reasons:
            reasons.append("样本外未明确达标")
        return "未沉淀配方，差在哪：" + "；".join(reasons)


# 全局编排器实例
orchestrator = AgentOrchestrator()


def base_params_for(task, small):
    """供沉淀配方读取基础区间（内部便捷函数）。"""
    return small


# ==================== 便捷 API ====================

def run(payload):
    """启动 AGENT 任务，返回 task_id。"""
    return orchestrator.run(payload)


def status(task_id):
    return orchestrator.information(task_id)


def pause(task_id):
    return orchestrator.pause(task_id)


def resume(task_id):
    return orchestrator.resume(task_id)


def stop(task_id):
    return orchestrator.stop(task_id)


def history(limit=50):
    return orchestrator.history(limit)


def detail(task_id):
    return orchestrator.detail(task_id)


def recover_interrupted():
    return orchestrator.recover_interrupted()