"""模块闸门配置加载器 · 读取 config/module_gates/{module_id}.json

12 模块专属配置 + 3 通用闸门 + 1 策略级总闸，按 gate_id 加载。
"""
import json
import os
import pathlib

# 配置文件目录（相对于本文件）
_CONFIG_DIR = pathlib.Path(__file__).resolve().parent / "module_gates"


def _load_json(name):
    path = _CONFIG_DIR / name
    if not path.exists():
        return None
    with open(path, encoding="utf-8") as f:
        try:
            return json.load(f)
        except json.JSONDecodeError:
            return None


def load_gate_config(gate_id):
    """按 gate_id 加载配置文件。通用闸门和专属闸门都在此查找。"""
    return _load_json(f"{gate_id}.json")


def load_all_module_configs():
    """加载全部 12 模块专属闸门配置。"""
    configs = {}
    for fname in os.listdir(_CONFIG_DIR):
        if fname.endswith(".json"):
            cfg = _load_json(fname)
            if cfg and cfg.get("module_id"):
                configs[cfg["module_id"]] = cfg
    return configs


def get_configured_gate_ids():
    """返回所有已配置的 gate_id 清单（含三级通用闸门 + 模块专属 + 策略级总闸）。"""
    # 三级通用闸门（硬编码在引擎中，始终可用）
    ids = ["data_qc", "backtest_comply", "overfit"]
    for fname in os.listdir(_CONFIG_DIR):
        if fname.endswith(".json"):
            ids.append(fname.replace(".json", ""))
    return ids