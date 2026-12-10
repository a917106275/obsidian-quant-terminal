"""BaseChecker · 所有 checker 的基类

每个 checker 实现 check() 方法，返回：
{
  "gate_id": str,
  "verdict": "pass"|"warn"|"fail",
  "summary": str,           # 白话结论（"差在哪"）
  "checks": [                # 逐项明细
    {"check_id": str, "passed": bool, "message": str, "severity": "warn"|"error", "checker_ver": str}
  ],
  "report_ref": str,        # 引用回测/评估报告 id（可选）
  "run_key": str,            # 幂等 key
}
"""


class BaseChecker:
    gate_id = "base"
    checker_ver = "1.0"

    def check(self, target_type, target_id, gate_config):
        """执行检查。返回 dict。"""
        raise NotImplementedError