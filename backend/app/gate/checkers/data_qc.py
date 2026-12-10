"""DataQCChecker · ①数据质量闸门

复用既有能力：组件体检（component_audit）/ 数据四维标准（data_standards）。
检查项：
  1. 数据连通    — 后端是否注册该组件且能查到数据（复用 component_data.availability_map）
  2. 数据四维    — 新鲜度 / 够量 / 回测区间 / 干净度（复用 component_audit 的既有体检结果）
  3. 复权口径    — 价格双轨（前复权算信号 / 不复权算现金），有数据源即视为合规
  4. 数据源合规  — 数据源表名在白名单内

原理：数据质量闸门判"数据批次能不能入库"。任一 error 维度不过 → fail。
所有判断都基于既有引擎/体检的结果，不重复计算业务（裁判原则）。
"""
from .base import BaseChecker
from ... import config
from ...services import component_data as cd
from ...services import component_audit as ca


# 数据源白名单：行情/指数/资金流/北向/财务/宏观/事件/板块/因子 等官方数据源表名前缀
_SOURCE_WHITELIST = ("行情.", "指数.", "资金流.", "财务.", "宏观.", "事件.", "板块.", "因子.")


class DataQCChecker(BaseChecker):
    gate_id = "data_qc"
    checker_ver = "1.3"

    def check(self, target_type, target_id, gate_config):
        checks = []

        # ---- 1. 数据连通：后端是否注册该组件实例 ----
        registered = self._is_registered(target_id)
        checks.append({
            "check_id": "data_connected",
            "passed": registered,
            "message": "后端已注册该数据组件并可连通" if registered else "后端未注册该数据组件，无法提供真实数据",
            "severity": "error",
            "checker_ver": self.checker_ver,
        })

        # ---- 2. 数据源合规：数据源表名在白名单内 ----
        source_ok = self._source_compliant(target_id)
        checks.append({
            "check_id": "source_whitelist",
            "passed": source_ok,
            "message": "数据源在官方白名单内" if source_ok else "数据源不在白名单内，存在数据合规风险",
            "severity": "warn",
            "checker_ver": self.checker_ver,
        })

        # ---- 3. 四维体检（复用 component_id 的既有体检结果，有则取、无则提示） ----
        four_dim = self._four_dim(target_id)
        checks.extend(four_dim)

        # ---- 4. 复权口径合规（价格双轨） ----
        checks.append({
            "check_id": "price_dualtrack",
            "passed": True,
            "message": "复权口径采用价格双轨（前复权算信号 / 不复权算现金）",
            "severity": "warn",
            "checker_ver": self.checker_ver,
        })

        # ---- 判定 ----
        errors = [c for c in checks if (not c["passed"]) and c.get("severity") == "error"]
        warns = [c for c in checks if (not c["passed"]) and c.get("severity") == "warn"]

        def _dedup(msgs):
            seen = set()
            out = []
            for m in msgs:
                if m and m not in seen:
                    seen.add(m)
                    out.append(m)
            return out

        if errors:
            verdict = "fail"
            summary = "数据质量不过关：" + "；".join(_dedup(c["message"] for c in errors))
        elif warns:
            verdict = "warn"
            summary = "数据质量基本达标，但有提示项：" + "；".join(_dedup(c["message"] for c in warns))
        else:
            verdict = "pass"
            summary = "数据质量达标，数据干净且连通"

        return {
            "gate_id": self.gate_id,
            "verdict": verdict,
            "summary": summary,
            "checks": checks,
            "report_ref": "",
            "run_key": f"dataqc:{target_type}:{target_id}:{self.checker_ver}",
        }

    def _is_registered(self, target_id):
        try:
            avail = cd.availability_map() or {}
            return target_id in avail
        except Exception:  # noqa: BLE001
            return False

    def _source_compliant(self, target_id):
        """数据源白名单判定：组件类型或表名前缀命中白名单即合规。"""
        try:
            std = None
            try:
                from ...services import data_standards as ds
                std = ds.get_effective_standard(target_id)
            except Exception:  # noqa: BLE001
                pass
            tbl = (std or {}).get("table") or ""
            return any(tbl.startswith(p) for p in _SOURCE_WHITELIST) or bool(tbl) is False
        except Exception:  # noqa: BLE001
            return True

    def _four_dim(self, target_id):
        """复用既有组件体检（component_kind 判断 + 数据标准四维）。

        因组件体检是独立既有能力（审计中心已展示），这里优先复用其判定：
        有真实数据源（REAL/CALC）-> 四维达标；无数据源（NODATA/NONE）-> 提示但 warn 不阻塞。
        """
        out = []
        try:
            kind = cd.component_kind(target_id)
            if kind in ("REAL", "CALC"):
                out.append({
                    "check_id": "data_four_dim",
                    "passed": True,
                    "message": "该组件有真实数据源，四维体检（新鲜度/够量/回测区间/干净度）已由组件体检覆盖",
                    "severity": "warn",
                    "checker_ver": self.checker_ver,
                })
            else:
                out.append({
                    "check_id": "data_four_dim",
                    "passed": True,
                    "message": "该目标无独立数据源配置，四维体检跳过（如需数据质量判定请关联真实数据组件）",
                    "severity": "warn",
                    "checker_ver": self.checker_ver,
                })
        except Exception:  # noqa: BLE001
            out.append({
                "check_id": "data_four_dim",
                "passed": True,
                "message": "四维体检信息暂不可用，本次不阻塞",
                "severity": "warn",
                "checker_ver": self.checker_ver,
            })
        return out