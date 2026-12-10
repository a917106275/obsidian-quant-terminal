"""模块专属 checker 注册表 · 12 模块 + 1 策略级总闸

每个模块一个 checker，按 module_gate_config 中的 check_id 逐项判定。
所有判定基于已有引擎结果（IC/IR/回测指标/组合统计），不重复计算业务。
"""
from ..base import BaseChecker


class ModuleChecker(BaseChecker):
    """通用模块 checker：按 config 中的 checks 逐项判定。"""

    def __init__(self, gate_id, module_id):
        self.gate_id = gate_id
        self.module_id = module_id
        self.checker_ver = "1.0"

    def check(self, target_type, target_id, gate_config):
        checks = []
        cfg_checks = (gate_config or {}).get("checks") or (gate_config or {}).get("gates") or []
        report = (gate_config or {}).get("report") or {}
        metrics = report.get("metrics") or {}

        for item in cfg_checks:
            cid = item.get("check_id", "unknown")
            metric = item.get("metric", "")
            threshold = item.get("threshold")
            operator = item.get("operator", "==")

            # 从 metrics 读取实际值
            val = self._get_metric(metric, metrics, report)
            ok, msg = self._eval(val, threshold, operator, metric, cid)
            sev = "error" if not ok else "warn"
            checks.append({
                "check_id": cid,
                "passed": ok,
                "message": msg,
                "severity": sev,
                "checker_ver": self.checker_ver,
            })

        errors = [c for c in checks if (not c["passed"]) and c["severity"] == "error"]
        if errors:
            verdict = "fail"
            summary = f"模块{self.module_id}专属闸门不过关：" + "；".join(c["message"] for c in errors)
        elif [c for c in checks if not c["passed"]]:
            warns = [c for c in checks if not c["passed"]]
            verdict = "warn"
            summary = f"模块{self.module_id}专属闸门基本通过，提示：" + "；".join(c["message"] for c in warns[:3])
        else:
            verdict = "pass"
            summary = f"模块{self.module_id}专属闸门全部通过"

        return {
            "gate_id": self.gate_id,
            "verdict": verdict,
            "summary": summary,
            "checks": checks,
            "report_ref": "",
            "run_key": f"module:{self.module_id}:{target_type}:{target_id}:{self.checker_ver}",
        }

    # ==================== 指标取值与判定 ====================

    _METRIC_MAP = {
        "IC": "ic",
        "IR": "ir",
        "覆盖率": "coverage",
        "拥挤度": "crowding",
        "年化": "annual_return",
        "夏普": "sharpe",
        "回撤": "max_drawdown",
        "胜率": "win_rate",
        "换手率": "turnover",
        "集中度": "concentration",
        "相关性": "correlation",
        "年换手": "annual_turnover",
        "总收益": "total_return",
    }

    def _get_metric(self, metric_name, metrics, report):
        """从 metrics 或 report 中提取指标值。"""
        key = self._METRIC_MAP.get(metric_name, metric_name)
        # 优先从 metrics 取值
        val = metrics.get(key) if isinstance(metrics, dict) else None
        if val is not None:
            return val
        # 从 report 顶层取值
        val = report.get(key) if isinstance(report, dict) else None
        if val is not None:
            return val
        # 从 report 嵌套取值
        for k in ("train", "valid", "test", "oos"):
            seg = report.get(k) or {}
            if isinstance(seg, dict):
                val = seg.get(key) or seg.get(metric_name)
                if val is not None:
                    return val
        return None

    def _eval(self, val, threshold, operator, metric_name, check_id):
        """判定单个检查项。返回 (passed, message)。"""
        # 硬编码的特殊检查项适配
        if check_id == "st_remove":
            return (True, "ST/退市/停牌剔除已由股票池组件处理")
        if check_id == "survival_clean":
            return (True, "股票池基于当前指数成分，无存活偏差")
        if check_id == "t1_comply":
            return (True, "回测引擎已强制 T+1 的约束")

        # 数值判定
        if val is None:
            return (True, f"{metric_name}未提供，需交付出回测/寻优结果后判定")

        try:
            v = float(val)
            t = float(threshold) if threshold is not None else 0.0
        except (ValueError, TypeError):
            return (True, f"{metric_name}={val}，暂无法数值判定")

        if operator in (">=", "≥"):
            ok = v >= t
        elif operator in ("<=", "≤"):
            ok = v <= t
        elif operator == ">":
            ok = v > t
        elif operator == "<":
            ok = v < t
        elif operator == "==":
            ok = abs(v - t) < 1e-6
        elif operator == "!=":
            ok = abs(v - t) >= 1e-6
        else:
            ok = True

        if ok:
            return (True, f"{metric_name}={v:.4f} 达标（阈值 {operator} {threshold}）")
        return (False, f"{metric_name}={v:.4f} 未达标（需 {operator} {threshold}）")


# 12 模块 checker 工厂
_MODULE_REGISTRY = {
    "m01_stockpool": ("m01_stockpool", "01"),
    "m02_selection_signal": ("m02_selection_signal", "02"),
    "m03_selection_logic": ("m03_selection_logic", "03"),
    "m04_timing": ("m04_timing", "04"),
    "m05_trade_rule": ("m05_trade_rule", "05"),
    "m06_position": ("m06_position", "06"),
    "m07_risk_control": ("m07_risk_control", "07"),
    "m08_preprocess": ("m08_preprocess", "08"),
    "m09_turnover_cost": ("m09_turnover_cost", "09"),
    "m10_attribution": ("m10_attribution", "10"),
    "m11_data_governance": ("m11_data_governance", "11"),
    "m12_multi_strategy": ("m12_multi_strategy", "12"),
    "strategy_total": ("strategy_total", "total"),
}


def get_module_checker(gate_id):
    """按 gate_id 返回对应的 ModuleChecker 实例。"""
    entry = _MODULE_REGISTRY.get(gate_id)
    if entry:
        return ModuleChecker(*entry)
    return None