"""GateEngine 统一调度器 · 三级强制质量闸门引擎（IT-009 核心）

读 gate_config 决定跑哪组闸门，并做执行编排：
  - 三级通用闸门（数据质量 data_qc / 回测合规 backtest_comply / 过拟合 overfit）串行执行
  - 模块专属闸门（m01..m12）按策略画布节点中实际出现的模块并发执行
  - 策略级总闸（strategy_total）汇总
应用短路规则：任一闸门 fail 即整体 fail（越级用户可不看其余）。
汇总 verdict（fail > warn > pass）+ 写 gate_result / gate_check 留痕。

原则：引擎是"裁判"，只做判定 / 拦截 / 留痕，不碰业务计算。
复用既有能力：组件体检 / 数据四维标准 / 回测合规审查(17铁律) / 蒙特卡洛过拟合评估。
"""
import hashlib
import json
import traceback
from concurrent.futures import ThreadPoolExecutor

from . import store
from .. import db
from .checkers.data_qc import DataQCChecker
from .checkers.backtest_comply import BacktestComplyChecker
from .checkers.overfit import OverfitChecker
from .checkers.module_checkers import get_module_checker

# 三级通用闸门（对任何对象都串行执行，顺序固定：数据 → 合规 → 过拟合）
GENERAL_GATES = [
    ("data_qc", DataQCChecker),
    ("backtest_comply", BacktestComplyChecker),
    ("overfit", OverfitChecker),
]

# 画布组件 type → IT009 模块闸门 gate_id 的映射（策略按节点实际出现的模块跑专属闸门）
# 与 services/module_registry.CAT_MODULE_MAP 同源口径，保证模块注册表与策略闸门一致。
# 未列出的组件类型不参与模块闸门（视为通用闸门已覆盖）。
MODULE_BY_TYPE = {
    # ---- m01 股票池（数据接入 / 另类数据） ----
    "data": "m01_stockpool", "index": "m01_stockpool", "fin": "m01_stockpool",
    "flow": "m01_stockpool", "perf6": "m01_stockpool", "macro6": "m01_stockpool",
    "lhb": "m01_stockpool", "north": "m01_stockpool", "margin": "m01_stockpool",
    "block": "m01_stockpool", "holder": "m01_stockpool", "insider": "m01_stockpool",
    "unlock": "m01_stockpool", "limitup": "m01_stockpool", "etf": "m01_stockpool",
    "industryflow": "m01_stockpool", "sectfund": "m01_stockpool", "newsevent": "m01_stockpool", "guba": "m01_stockpool", "report": "m01_stockpool",
    "supchain": "m01_stockpool", "policy": "m01_stockpool", "pledge": "m01_stockpool",
    # ---- m02 选股信号（因子研究 / 因子策略 / 技术指标 / 机器学习 / AI） ----
    "factor_correlation": "m02_selection_signal", "factor_merge": "m02_selection_signal",
    "factor_analysis": "m02_selection_signal", "factor_result": "m02_selection_signal",
    "kdj": "m02_selection_signal", "cci": "m02_selection_signal", "obv": "m02_selection_signal",
    "atr": "m02_selection_signal", "bias": "m02_selection_signal", "pricevol": "m02_selection_signal",
    "gap": "m02_selection_signal", "mabull": "m02_selection_signal",
    "factor": "m02_selection_signal", "momentum": "m02_selection_signal", "value": "m02_selection_signal",
    "quality": "m02_selection_signal", "vol": "m02_selection_signal", "div": "m02_selection_signal",
    "growth": "m02_selection_signal", "profit": "m02_selection_signal", "size9": "m02_selection_signal",
    "turn9": "m02_selection_signal", "northf": "m02_selection_signal", "reversal": "m02_selection_signal",
    "rv9": "m02_selection_signal", "idvol": "m02_selection_signal", "downvol": "m02_selection_signal",
    "volskew": "m02_selection_signal", "mom12": "m02_selection_signal", "resmom": "m02_selection_signal",
    "high52": "m02_selection_signal", "indmom": "m02_selection_signal", "momvol": "m02_selection_signal",
    "activeflow": "m02_selection_signal", "bigorder": "m02_selection_signal", "mfi9": "m02_selection_signal",
    "flowmom": "m02_selection_signal", "loadsupply": "m02_selection_signal", "illiq": "m02_selection_signal",
    "skewret": "m02_selection_signal", "kurt9": "m02_selection_signal", "maxret": "m02_selection_signal",
    "cashflow": "m02_selection_signal", "accrual": "m02_selection_signal",
    "linreg": "m02_selection_signal", "logreg": "m02_selection_signal", "ridge": "m02_selection_signal",
    "randomforest": "m02_selection_signal", "xgb": "m02_selection_signal", "lgb": "m02_selection_signal",
    "nn": "m02_selection_signal", "lstm": "m02_selection_signal", "kmeans": "m02_selection_signal",
    "decisiontree": "m02_selection_signal", "featimp": "m02_selection_signal", "anomaly": "m02_selection_signal",
    "aidecide": "m02_selection_signal", "llmgen": "m02_selection_signal", "nlback": "m02_selection_signal",
    "finread": "m02_selection_signal", "featfind": "m02_selection_signal", "semisel": "m02_selection_signal",
    # ---- m03 选股逻辑（选股模块 / 信号输出） ----
    "select": "m03_selection_logic", "cond": "m03_selection_logic", "constituent": "m03_selection_logic",
    "lig": "m03_selection_logic", "limit": "m03_selection_logic", "leader": "m03_selection_logic",
    "breakout": "m03_selection_logic", "pattern": "m03_selection_logic", "mcap9": "m03_selection_logic",
    "daboard": "m03_selection_logic",
    "output": "m03_selection_logic", "merge": "m03_selection_logic", "weight": "m03_selection_logic",
    "fusion": "m03_selection_logic", "grade": "m03_selection_logic",
    # ---- m04 择时过滤（择时模块 / 宏观与行业） ----
    "timing": "m04_timing", "macd": "m04_timing", "rsi": "m04_timing", "boll": "m04_timing",
    "sentiment": "m04_timing", "rotate": "m04_timing", "northt": "m04_timing",
    "senti": "m04_timing",  # IT-229：市场宽度择时归属于 m04 择时（真实涨跌家数宽度）
    "margint": "m04_timing", "volumet": "m04_timing",
    "intrate": "m04_timing", "pmi": "m04_timing", "cpi": "m04_timing", "m2": "m04_timing",
    "indpros": "m04_timing", "fx": "m04_timing",
    # ---- m05 买卖规则（交易执行） ----
    "exec": "m05_trade_rule", "algo": "m05_trade_rule", "slippage": "m05_trade_rule",
    "split": "m05_trade_rule", "condorder": "m05_trade_rule", "t1": "m05_trade_rule",
    "callauction": "m05_trade_rule", "priceband": "m05_trade_rule",
    # ---- m06 仓位（组合优化） ----
    "position": "m06_position", "maxsharpe": "m06_position", "minvar": "m06_position",
    "indneuter": "m06_position", "riskbudget": "m06_position", "idxenh": "m06_position",
    "longshort": "m06_position", "voltarget": "m06_position", "bl": "m06_position",
    # ---- m07 风控保护（风控模块） ----
    "risk": "m07_risk_control", "maxdd": "m07_risk_control", "poscap": "m07_risk_control",
    "concentrate": "m07_risk_control", "stockstop": "m07_risk_control", "blackswan": "m07_risk_control",
    "var": "m07_risk_control", "stresstest": "m07_risk_control", "limitrisk": "m07_risk_control",
    "liqrisk": "m07_risk_control", "leverage": "m07_risk_control",
    # ---- m08 预处理（特征工程） ----
    "norm": "m08_preprocess", "winsor": "m08_preprocess", "neutral": "m08_preprocess",
    "orth": "m08_preprocess", "rolling": "m08_preprocess", "missing": "m08_preprocess",
    "lag": "m08_preprocess", "bucket": "m08_preprocess", "ic_test": "m08_preprocess",
    "slice": "m08_preprocess", "group": "m08_preprocess",
    # ---- m09 换手成本 ----
    "turnover": "m09_turnover_cost", "cost": "m09_turnover_cost", "fee": "m09_turnover_cost",
    # ---- m10 绩效归因（回测验证 / 归因） ----
    "btparam": "m10_attribution", "datasplit": "m10_attribution", "bteng": "m10_attribution",
    "btperf": "m10_attribution", "bench": "m10_attribution",
    "attribution": "m10_attribution", "analyze": "m10_attribution",
    # ---- m11 数据治理 ----
    "datagov": "m11_data_governance",
    # ---- m12 多策略配置（运行调度 / 多策略） ----
    "sched": "m12_multi_strategy", "live": "m12_multi_strategy", "holding": "m12_multi_strategy",
    "account": "m12_multi_strategy", "notify": "m12_multi_strategy", "rebal": "m12_multi_strategy",
    "runmon": "m12_multi_strategy",
    "portfolio": "m12_multi_strategy", "multi": "m12_multi_strategy",
}

# 判定优先级：fail > warn > pass
_VERDICT_RANK = {"pass": 0, "warn": 1, "fail": 2}


def _worst(verdicts):
    """取一组合闸门判定中最差的一个。"""
    if not verdicts:
        return "pass"
    return max(verdicts, key=lambda v: _VERDICT_RANK.get(v, 0))


def _run_one(checker, target_type, target_id, gate_config):
    """执行单个 checker，带异常兜底（异常不中断整组，记为 warn 并留痕）。"""
    try:
        return checker.check(target_type, target_id, gate_config)
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {
            "gate_id": getattr(checker, "gate_id", "unknown"),
            "verdict": "warn",
            "summary": f"该闸门执行异常，请重试或联系维护：{str(e)[:200]}",
            "checks": [{
                "check_id": "exec_error", "passed": False,
                "message": f"闸门执行异常：{str(e)[:200]}", "severity": "warn",
                "checker_ver": getattr(checker, "checker_ver", "1.0"),
            }],
            "report_ref": "",
            "run_key": "",
        }


class GateEngine:
    """统一闸门调度器。"""

    def __init__(self):
        self._data_qc = DataQCChecker()
        self._bt_comply = BacktestComplyChecker()
        self._overfit = OverfitChecker()

    # ==================== 对外入口 ====================

    def run_for_strategy(self, sid, report=None, trigger_by="manual", nodes=None):
        """对策略跑完整三级闸门 + 命中模块专属闸门 + 策略级总闸。

        report: 策略回测/寻优报告 dict（含 metrics / train/test/oos / comply / overfit 等）。
        nodes:  策略画布节点数组（用于推导命中哪些模块专属闸门）。
        返回 { overall, gates: [{gate_id, verdict, summary, checks}], result_ids }
        """
        report = report or {}
        # 前端验证只传 id 时，自动从生命周期库加载真实回测结果与参数，
        # 保证 backtest_comply 能读到佣金/滑点/基准等真实约束（否则永远误判 fail）。
        if not report:
            report = self._load_strategy_report(sid)
        elif not report.get("params"):
            # report 非空但缺回测参数（如生命周期拦截传入的 _build_gate_report），
            # 自动补真实回测参数，避免"已真实回测仍误判未计成本/未指定基准"。
            auto = self._load_strategy_report(sid)
            if auto.get("params"):
                report["params"] = auto["params"]
        if nodes is None:
            nodes = self._load_strategy_nodes(sid)

        # 1) 命中模块专属闸门（并发）
        module_gate_ids = self._module_gate_ids(nodes)
        module_results = self._run_parallel(
            module_gate_ids, sid, report, "strategy"
        )

        # 2) 三级通用闸门（串行）
        general_results = self._run_general(sid, report, "strategy")

        # 3) 策略级总闸（汇总上面所有闸门判定）
        total_result = self._run_strategy_total(sid, general_results + module_results, report)

        gates = general_results + module_results + ([total_result] if total_result else [])
        overall = _worst([g["verdict"] for g in gates])

        # 落库留痕
        result_ids = self._persist("strategy", sid, gates, trigger_by, report)
        return {
            "overall": overall,
            "gates": gates,
            "result_ids": result_ids,
        }

    def run_for_factor(self, fid, report=None, trigger_by="manual"):
        """对因子跑数据质量闸门（IC/样本量等由生命周期 D9 权威判定，不在此重复）。"""
        report = report or {}
        results = self._run_general(fid, report, "factor", general=["data_qc"])
        overall = _worst([g["verdict"] for g in results])
        result_ids = self._persist("factor", fid, results, trigger_by, report)
        return {"overall": overall, "gates": results, "result_ids": result_ids}

    def run_for_module(self, module_id, target_type="module", target_id=None, report=None, trigger_by="manual"):
        """对单个模块跑专属闸门（供模块管理页单独验证）。"""
        report = report or {}
        target_id = target_id or module_id
        checker = get_module_checker(module_id)
        if not checker:
            return {"overall": "warn", "gates": [], "result_ids": [], "detail": f"未知模块闸门：{module_id}"}
        gate_config = {"report": report}
        res = _run_one(checker, target_type, target_id, gate_config)
        result_ids = self._persist(target_type, target_id, [res], trigger_by, report)
        return {"overall": res["verdict"], "gates": [res], "result_ids": result_ids}

    # ==================== 内部编排 ====================

    def _run_general(self, target_id, report, target_type, general=None):
        """串行执行三级通用闸门。general 可指定子集（默认全部）。"""
        ids = general or [g[0] for g in GENERAL_GATES]
        results = []
        for gate_id, cls in GENERAL_GATES:
            if gate_id not in ids:
                continue
            checker = {"data_qc": self._data_qc, "backtest_comply": self._bt_comply,
                       "overfit": self._overfit}.get(gate_id)
            if checker is None:
                continue
            gate_config = {"report": report}
            # 回测合规需要参数（佣金/滑点/T+1 等约束），从 report 提取
            if gate_id == "backtest_comply":
                gate_config["params"] = (report.get("params") or {}) or (report.get("bt") or {}).get("params") or {}
            results.append(_run_one(checker, target_type, target_id, gate_config))
        return results

    def _module_gate_ids(self, nodes):
        """从策略画布节点推导命中的模块闸门集合。"""
        ids = []
        seen = set()
        for n in (nodes or []):
            t = (n or {}).get("type")
            mid = MODULE_BY_TYPE.get(t)
            if mid and mid not in seen:
                seen.add(mid)
                ids.append(mid)
        return sorted(ids)

    def _run_parallel(self, module_gate_ids, target_id, report, target_type):
        """并发执行模块专属闸门。"""
        if not module_gate_ids:
            return []
        results = []
        with ThreadPoolExecutor(max_workers=min(len(module_gate_ids), 4)) as ex:
            futures = []
            for mid in module_gate_ids:
                checker = get_module_checker(mid)
                if checker is None:
                    continue
                gate_config = {"report": report}
                futures.append(ex.submit(_run_one, checker, target_type, target_id, gate_config))
            for f in futures:
                try:
                    results.append(f.result())
                except Exception:  # noqa: BLE001
                    traceback.print_exc()
        return [r for r in results if r]

    def _run_strategy_total(self, sid, gate_results, report):
        """策略级总闸：汇总前面所有闸门的判定，产出总结论。"""
        checker = get_module_checker("strategy_total")
        if checker is None:
            return None
        # 把各闸门的 verdict/summary 汇总成一个"策略总闸"输入
        summary_items = []
        worst = "pass"
        for g in gate_results:
            v = g.get("verdict", "pass")
            summary_items.append(f"{g.get('gate_id')}={v}")
            if _VERDICT_RANK.get(v, 0) > _VERDICT_RANK.get(worst, 0):
                worst = v
        gate_config = {
            "report": report,
            "aggregate": {
                "worst": worst,
                "gate_summary": summary_items,
            },
        }
        res = _run_one(checker, "strategy", sid, gate_config)
        # 总闸判定与整体一致：若任一子闸 fail，总闸必 fail
        if worst == "fail":
            failed = [g.get("gate_id") for g in gate_results if g.get("verdict") == "fail"]
            res["verdict"] = "fail"
            res["summary"] = "策略有闸门未通过（" + "、".join(failed) + "），未达验收标准，不能进入下一阶段"
        elif worst == "warn":
            res["summary"] = "策略整体通过，但有提示项需关注：" + res["summary"]
        return res

    # ==================== 持久化 ====================

    def _persist(self, target_type, target_id, gates, trigger_by, report):
        """落库留痕。run_key 追加输入快照 hash：输入变化（如补上真实回测参数）
        时视为新一次验证，避免同 run_key 幂等丢弃导致状态永远停留在旧结果。"""
        result_ids = []
        snap = json.dumps(report or {}, ensure_ascii=False, sort_keys=True, default=str)
        snap_hash = hashlib.md5(snap.encode("utf-8")).hexdigest()[:12]
        for g in gates:
            rk = g.get("run_key") or ""
            if rk:
                rk = f"{rk}:{snap_hash}"
            r = store.save_result(
                target_type=target_type,
                target_id=target_id,
                gate_id=g.get("gate_id"),
                verdict=g.get("verdict", "warn"),
                summary=g.get("summary", ""),
                checks=g.get("checks") or [],
                report_ref=g.get("report_ref") or (report or {}).get("run_id") or "",
                trigger_by=trigger_by,
                run_key=rk,
                checks_snapshot=report or {},
            )
            if r.get("success"):
                result_ids.append(r.get("result_id"))
        return result_ids

    # ==================== 数据源接入 ====================

    def _load_strategy_nodes(self, sid):
        """从生命周期库读取策略画布节点（用于推导命中的模块闸门）。"""
        try:
            from ..services import lifecycle_service as ls
            # 用可写连接读，纳入全局共享写锁避免与并发写方连接重叠
            with db.dbc_write_lock:
                con = ls._connect() if hasattr(ls, "_connect") else None
                if con is None:
                    return []
                try:
                    con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                    row = con.execute(
                        "SELECT 节点JSON FROM 生命周期.策略 WHERE 策略ID=?", [sid]
                    ).fetchone()
                    if row and row[0]:
                        return json.loads(row[0])
                    return []
                finally:
                    con.close()
        except Exception:  # noqa: BLE001
            return []

    def _load_strategy_report(self, sid):
        """从生命周期库加载策略真实回测结果与参数，构建闸门 report。

        数据来源：
          - 生命周期.策略.表现JSON.bt → 回测结果（metrics）
          - 生命周期.回测任务.参数JSON   → 回测参数（佣金/滑点/基准/T+1 等真实约束）
        供 backtest_comply 读取真实成本/基准证据，避免"已真实回测仍误判未计成本"。
        """
        report = {}
        try:
            from ..services import lifecycle_service as ls
            # 用可写连接读，纳入全局共享写锁避免与并发写方连接重叠
            with db.dbc_write_lock:
                con = ls._connect()
                try:
                    con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
                    row = con.execute(
                        "SELECT 表现JSON FROM 生命周期.策略 WHERE 策略ID=?", [sid]
                    ).fetchone()
                    if row and row[0]:
                        perf = json.loads(row[0])
                        bt = perf.get("bt") or {}
                        if bt:
                            report["metrics"] = bt
                            report["bt"] = bt
                    prow = con.execute(
                        "SELECT 参数JSON FROM 生命周期.回测任务 WHERE 策略ID=? "
                        "ORDER BY 更新时间 DESC LIMIT 1", [sid]
                    ).fetchone()
                    if prow and prow[0]:
                        report["params"] = json.loads(prow[0])
                finally:
                    con.close()
        except Exception:  # noqa: BLE001
            pass
        return report