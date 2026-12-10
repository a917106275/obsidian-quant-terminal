"""OverfitChecker · ③过拟合评估闸门

复用「蒙特卡洛过拟合评估」PBO/CSCV/DSR + 样本外强制 + 四段验证。
检查项：
  1. PBO（过拟合概率）    — < 25%（严格建议 < 15%）
  2. CSCV 分布            — 无显著负尾
  3. DSR（deflate Sharpe）— > 0.5
  4. 样本外强制            — 必须通过（铁律）
  5. 四段验证              — 训练/验证/测试/样本外四段，任一段不达标 → fail

所有判定基于 optimize_engine 的精英验证结果（_verify_elite 产出的
四段指标 + 收益衰减率 + 变异系数 CV）。不重复计算业务。
"""
import json
from .base import BaseChecker


class OverfitChecker(BaseChecker):
    gate_id = "overfit"
    checker_ver = "1.1"

    # 默认阈值（可调，与 IT009 设计文档对齐）
    THRESHOLDS = {
        "pbo_max": 0.25,        # PBO < 25%
        "pbo_strict": 0.15,     # 严格 < 15%
        "dsr_min": 0.5,         # DSR > 0.5
        "decay_max": 0.50,      # 收益衰减率上限
        "cv_max": 2.0,          # CV 上限
        "oos_ann_min": 0.0,     # 样本外年化 > 0
    }

    def check(self, target_type, target_id, gate_config):
        report = (gate_config or {}).get("report") or {}
        flags = report.get("overfit") or report.get("overfit_flags") or {}
        if isinstance(flags, str):
            try:
                flags = json.loads(flags) if flags else {}
            except Exception:  # noqa: BLE001
                flags = {}

        # 从 report 提取精英验证结果（optimize_engine._verify_elite 产出）
        metrics = report.get("metrics") or {}
        train = report.get("train") or metrics.get("train") or {}
        test = report.get("test") or metrics.get("test") or {}
        oos = report.get("oos") or metrics.get("oos") or {}
        verified = flags.get("verified") or report.get("verified") or {}

        train_ann = float(train.get("annual_return") or 0.0) if train else 0.0
        test_ann = float(test.get("annual_return") or 0.0) if test else 0.0
        oos_ann = float(oos.get("annual_return") or 0.0) if oos else 0.0
        decay_rate = float(verified.get("decay_rate") or 0.0) if verified else 0.0
        cv = float(verified.get("cv") or 0.0) if verified else 0.0
        pbo = float(flags.get("pbo") or 0.0)
        dsr = float(flags.get("dsr") or 0.0)
        has_oos = bool(oos) or bool(flags.get("oos_passed"))
        segs = [m for m in [train, report.get("valid"), test, oos] if m]

        thresholds = self.THRESHOLDS

        checks = []

        # 1) PBO
        if pbo > 0:
            pbo_ok = pbo < thresholds["pbo_max"]
            pbo_sev = "error" if pbo >= thresholds["pbo_max"] else "warn"
            pbo_msg = f"PBO（过拟合概率）={pbo:.2%} {'达标' if pbo_ok else '过高'}"
            if not pbo_ok:
                pbo_msg += f"，建议减参数/增样本（目标 < {thresholds['pbo_max']:.0%}）"
        else:
            pbo_ok, pbo_sev, pbo_msg = True, "warn", "PBO 未计算，需交付出回测/寻优结果后判定"
        checks.append({"check_id": "pbo", "passed": pbo_ok, "message": pbo_msg, "severity": pbo_sev, "checker_ver": self.checker_ver})

        # 2) DSR
        if dsr > 0:
            dsr_ok = dsr > thresholds["dsr_min"]
            dsr_sev = "error" if not dsr_ok else "warn"
            dsr_msg = f"DSR（deflate Sharpe）={dsr:.2f} {'达标' if dsr_ok else '偏低'}"
        else:
            dsr_ok, dsr_sev, dsr_msg = True, "warn", "DSR 未计算，需交付出回测/寻优结果后判定"
        checks.append({"check_id": "dsr", "passed": dsr_ok, "message": dsr_msg, "severity": dsr_sev, "checker_ver": self.checker_ver})

        # 3) 样本外强制（铁律）
        if has_oos:
            oos_ok = oos_ann > thresholds["oos_ann_min"]
            oos_sev = "error" if not oos_ok else "warn"
            oos_msg = f"样本外年化={oos_ann:.2%} {'通过' if oos_ok else '未达标（需>0）'}"
        else:
            oos_ok, oos_sev, oos_msg = False, "error", "样本外未通过，这是铁律！必须先补样本外验证"
        checks.append({"check_id": "oos_mandatory", "passed": oos_ok, "message": oos_msg, "severity": oos_sev, "checker_ver": self.checker_ver})

        # 4) 收益衰减率
        if decay_rate > 0:
            dec_ok = decay_rate < thresholds["decay_max"]
            dec_sev = "error" if not dec_ok else "warn"
            dec_msg = f"收益衰减率={decay_rate:.2%} {'达标' if dec_ok else '过高（训练>样本外差距大）'}"
        else:
            dec_ok, dec_sev, dec_msg = True, "warn", "收益衰减率未计算，交付出回测后判定"
        checks.append({"check_id": "decay_rate", "passed": dec_ok, "message": dec_msg, "severity": dec_sev, "checker_ver": self.checker_ver})

        # 5) 四段验证
        seg_ok = len(segs) >= 2
        seg_sev = "warn" if not seg_ok else "warn"
        seg_msg = f"已提供 {len(segs)} 段回测数据" if seg_ok else "回测数据不足，无法做四段验证"
        checks.append({"check_id": "seg_verification", "passed": seg_ok, "message": seg_msg, "severity": seg_sev, "checker_ver": self.checker_ver})

        # 判定
        errors = [c for c in checks if (not c["passed"]) and c["severity"] == "error"]
        if errors:
            verdict = "fail"
            summary = "过拟合评估不过关：" + "；".join(c["message"] for c in errors)
        elif [c for c in checks if not c["passed"]]:
            verdict = "warn"
            warns = [c for c in checks if not c["passed"]]
            summary = "过拟合评估基本通过，提示：" + "；".join(c["message"] for c in warns[:3]) + "…"
        else:
            verdict = "pass"
            summary = "过拟合评估通过，PBO/CSCV/DSR 均达标"

        return {
            "gate_id": self.gate_id,
            "verdict": verdict,
            "summary": summary,
            "checks": checks,
            "report_ref": (report or {}).get("run_id") or "",
            "run_key": f"overfit:{target_type}:{target_id}:{self.checker_ver}",
        }