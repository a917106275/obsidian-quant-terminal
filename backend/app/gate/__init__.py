"""三级强制质量闸门引擎（IT-009）

把三级质量闸门（①数据质量 ②回测合规 ③过拟合）从"概念"落地为可执行的
统一闸门引擎，并接入每模块专属闸门注册表与生命周期状态机。

核心：GateEngine（统一调度器）读 gate_config 决定跑哪组闸门，并发/串行
执行 checkers，汇总 verdict(pass/warn/fail) + 写 gate_result/gate_check，
生命周期不过则拦截状态流转。复用既有能力：组件体检 / 数据四维标准 /
回测合规审查器(17铁律) / 蒙特卡洛过拟合评估 / 因子 IC 校验。

原则：闸门引擎是"裁判"，不碰业务计算；只根据既有引擎/组件的结果做判定、
拦截、留痕，避免重复造轮子。
"""
from . import store as GateStore
from .engine import GateEngine

__all__ = ["GateStore", "GateEngine"]