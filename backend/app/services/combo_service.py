#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""因子组合 → 算法组合 → 组合寻优 → 进策略 · 服务层（IT-234-C 组合域）
============================================================================
承接《因子组合与寻优链路重设计_v1.0.md》实体设计与后端拆解。
单一积木：组合实体独立建表、独立计算、独立落表，互不污染；IC/IR 评估口径
复用 factor_import._spearman 与 factor_eval 的窗口定义（近1月35d/近3月100d/近1年380d），
绝不另立口径。

四大能力：
  1. 因子组合包 CRUD（方向自动=历史IC符号，IC加权权重，健康档由组合评估产出）
  2. 算法组合包 CRUD + 内置行业标准模板（择时/仓位/风控/退出一套打法）
  3. 组合评估：合成综合分 → 多窗口 IC/IR/换手/衰减/拥挤度 → 快照留痕 + 健康档
  4. 组合寻优：GA 在候选因子池 × 候选算法包空间搜索，Pareto 三档（激进/均衡/稳健）
  5. 进策略：最优组合 → 画布节点（factor 合成 + 算法节点）→ 策略落库 + 映射写穿

A股铁律：T+1/涨跌停/不做空由回测引擎承担；本层仅做纯评估信号，不产生交易、
不伪造收益；无数据如实留空，绝不造数。所有写库持 db.dbc_write_lock。
"""
from __future__ import annotations

import json
import random
import threading
import time
import traceback
from datetime import datetime, timedelta

import duckdb
import numpy as np
import pandas as pd

from .. import config, db
from .factor_import import _spearman
from . import lifecycle_service as ls

# ---------------- 窗口定义（与 factor_eval 完全一致） ----------------
_M1_WIN = 35
_M3_WIN = 100
_M6_WIN = 200
_Y1_WIN = 380
_M12_WIN = 380
_MIN_CROSS = 20

_HEALTH_RULES = [
    ("健康", "绿", "IC≥0.03 且 IR≥0.15", "保持，可继续消费"),
    ("关注", "黄", "IC≥0.02 且 IR≥0.10", "观察，警惕走弱"),
    ("衰减", "橙", "IC≥0 且 IR≥0", "触发再寻优候选"),
    ("失效", "红", "IC<0 或 IR<0 或覆盖不足", "建议拆分重配"),
]


def _now():
    return datetime.now()


def _qt(full: str) -> str:
    sch, name = full.split(".")
    return f'"{sch}"."{name}"'


# ============================================================
# 幂等建表（4 张：因子组合 / 算法组合 / 组合评估快照 / 组合寻优任务）
# ============================================================
_COMBO_DDL = [
    # 因子组合包主表
    """
    CREATE TABLE IF NOT EXISTS 策略因子.因子组合 (
        组合ID VARCHAR PRIMARY KEY,
        组合名称 VARCHAR NOT NULL,
        类别 VARCHAR,
        因子清单JSON VARCHAR,
        合成方式 VARCHAR,
        白话说明 VARCHAR,
        健康等级 VARCHAR,
        建议动作 VARCHAR,
        来源 VARCHAR,
        状态 VARCHAR,
        创建时间 TIMESTAMP,
        更新时间 TIMESTAMP,
        create_by VARCHAR,
        update_by VARCHAR,
        数据版本 VARCHAR,
        is_deleted BOOLEAN DEFAULT FALSE,
        delete_time TIMESTAMP,
        delete_by VARCHAR
    )
    """,
    # 算法组合包主表
    """
    CREATE TABLE IF NOT EXISTS 策略因子.算法组合 (
        算法组合ID VARCHAR PRIMARY KEY,
        组合名称 VARCHAR NOT NULL,
        类别 VARCHAR,
        算法配置JSON VARCHAR,
        白话说明 VARCHAR,
        内置模板 VARCHAR,
        创建时间 TIMESTAMP,
        更新时间 TIMESTAMP,
        create_by VARCHAR,
        update_by VARCHAR,
        数据版本 VARCHAR,
        is_deleted BOOLEAN DEFAULT FALSE,
        delete_time TIMESTAMP,
        delete_by VARCHAR
    )
    """,
    # 组合评估快照（联合主键：组合ID + 快照时间）
    """
    CREATE TABLE IF NOT EXISTS 策略因子.组合评估快照 (
        组合ID VARCHAR NOT NULL,
        快照时间 TIMESTAMP NOT NULL,
        IC值 DOUBLE, IR值 DOUBLE,
        近1月IC DOUBLE, 近3月IC DOUBLE, 近1年IC DOUBLE,
        近1月IR DOUBLE, 近3月IR DOUBLE, 近1年IR DOUBLE,
        换手率月均 DOUBLE, 衰减斜率 DOUBLE, 拥挤度 DOUBLE,
        样本量 BIGINT, 数据覆盖度 DOUBLE,
        健康等级 VARCHAR, 建议动作 VARCHAR,
        评估JSON VARCHAR,
        回测年化收益 DOUBLE,
        回测夏普 DOUBLE,
        回测最大回撤 DOUBLE,
        创建时间 TIMESTAMP,
        create_by VARCHAR,
        PRIMARY KEY (组合ID, 快照时间)
    )
    """,
    # 组合寻优任务历史
    """
    CREATE TABLE IF NOT EXISTS 策略因子.组合寻优任务 (
        任务ID VARCHAR PRIMARY KEY,
        目标 VARCHAR,
        组合空间JSON VARCHAR,
        最优组合JSON VARCHAR,
        最优算法JSON VARCHAR,
        四段结果JSON VARCHAR,
        三档解JSON VARCHAR,
        状态 VARCHAR,
        运行时间 TIMESTAMP,
        创建时间 TIMESTAMP,
        create_by VARCHAR,
        update_by VARCHAR,
        数据版本 VARCHAR
    )
    """,
    # IT-236 衰减监控表：组合健康度跌破阈值 → 自动触发再寻优
    """
    CREATE TABLE IF NOT EXISTS 策略因子.组合衰减监控 (
        监控ID VARCHAR PRIMARY KEY,
        组合ID VARCHAR NOT NULL,
        巡检时间 TIMESTAMP NOT NULL,
        上次健康等级 VARCHAR,
        当前健康等级 VARCHAR,
        上次IC DOUBLE,
        当前IC DOUBLE,
        IC变化率 DOUBLE,
        衰减斜率 DOUBLE,
        触发动作 VARCHAR,
        关联寻优任务ID VARCHAR,
        创建时间 TIMESTAMP
    )
    """,
    # IT-247-E 算法参数模板：行业标准打法固化，可复制改参存新包
    """
    CREATE TABLE IF NOT EXISTS 策略因子.算法参数模板 (
        模板ID VARCHAR PRIMARY KEY,
        模板名称 VARCHAR NOT NULL,
        风险等级 VARCHAR,
        参数配置JSON VARCHAR,
        适用场景 VARCHAR,
        白话说明 VARCHAR,
        创建时间 TIMESTAMP,
        更新时间 TIMESTAMP,
        create_by VARCHAR,
        update_by VARCHAR,
        数据版本 VARCHAR,
        is_deleted BOOLEAN DEFAULT FALSE,
        delete_time TIMESTAMP,
        delete_by VARCHAR
    )
    """,
]


# 四张组合表的全量期望列（幂等补列基准，主键列除外——主键不可 ALTER）。
# 用途：旧版本建的表可能缺后续迭代新增列（如 create_by/update_by/数据版本/参数空间JSON），
# CREATE TABLE IF NOT EXISTS 不会改旧表结构，故由 ensure_combo_tables 逐列幂等补齐。
_COMBO_FULL_COLS: dict[str, list[tuple[str, str]]] = {
    "策略因子.因子组合": [
        ("组合名称", "VARCHAR"), ("类别", "VARCHAR"), ("因子清单JSON", "VARCHAR"),
        ("合成方式", "VARCHAR"), ("白话说明", "VARCHAR"), ("健康等级", "VARCHAR"),
        ("建议动作", "VARCHAR"), ("来源", "VARCHAR"), ("状态", "VARCHAR"),
        ("创建时间", "TIMESTAMP"), ("更新时间", "TIMESTAMP"), ("create_by", "VARCHAR"),
        ("update_by", "VARCHAR"), ("数据版本", "VARCHAR"),
        ("is_deleted", "BOOLEAN DEFAULT FALSE"), ("delete_time", "TIMESTAMP"), ("delete_by", "VARCHAR"),
    ],
    "策略因子.算法组合": [
        ("组合名称", "VARCHAR"), ("类别", "VARCHAR"), ("算法配置JSON", "VARCHAR"),
        ("白话说明", "VARCHAR"), ("内置模板", "VARCHAR"),
        ("创建时间", "TIMESTAMP"), ("更新时间", "TIMESTAMP"), ("create_by", "VARCHAR"),
        ("update_by", "VARCHAR"), ("数据版本", "VARCHAR"),
        ("is_deleted", "BOOLEAN DEFAULT FALSE"), ("delete_time", "TIMESTAMP"), ("delete_by", "VARCHAR"),
    ],
    "策略因子.组合评估快照": [
        ("IC值", "DOUBLE"), ("IR值", "DOUBLE"),
        ("近1月IC", "DOUBLE"), ("近3月IC", "DOUBLE"), ("近1年IC", "DOUBLE"),
        ("近1月IR", "DOUBLE"), ("近3月IR", "DOUBLE"), ("近1年IR", "DOUBLE"),
        ("换手率月均", "DOUBLE"), ("衰减斜率", "DOUBLE"), ("拥挤度", "DOUBLE"),
        ("样本量", "BIGINT"), ("数据覆盖度", "DOUBLE"),
        ("健康等级", "VARCHAR"), ("建议动作", "VARCHAR"), ("评估JSON", "VARCHAR"),
        ("回测年化收益", "DOUBLE"), ("回测夏普", "DOUBLE"), ("回测最大回撤", "DOUBLE"),
        ("创建时间", "TIMESTAMP"), ("create_by", "VARCHAR"),
    ],
    "策略因子.组合寻优任务": [
        ("目标", "VARCHAR"), ("组合空间JSON", "VARCHAR"), ("最优组合JSON", "VARCHAR"),
        ("最优算法JSON", "VARCHAR"), ("四段结果JSON", "VARCHAR"), ("三档解JSON", "VARCHAR"),
        ("状态", "VARCHAR"), ("运行时间", "TIMESTAMP"), ("创建时间", "TIMESTAMP"),
        ("create_by", "VARCHAR"), ("update_by", "VARCHAR"), ("数据版本", "VARCHAR"),
        ("参数空间JSON", "VARCHAR"),
        ("is_deleted", "BOOLEAN DEFAULT FALSE"), ("delete_time", "TIMESTAMP"), ("delete_by", "VARCHAR"),
    ],
}


def ensure_combo_tables(bt) -> None:
    """幂等建表（不重复建、不丢数据）+ 全列幂等补齐（旧表缺列自动 ALTER 补上）。"""
    bt.execute("CREATE SCHEMA IF NOT EXISTS 策略因子")
    for ddl in _COMBO_DDL:
        bt.execute(ddl)
    for tbl, cols in _COMBO_FULL_COLS.items():
        for col, typ in cols:
            try:
                bt.execute(f"ALTER TABLE {_qt(tbl)} ADD COLUMN IF NOT EXISTS \"{col}\" {typ}")
            except Exception:  # noqa: BLE001 旧版DuckDB不支持IF NOT EXISTS时降级
                try:
                    exist = {r[0] for r in bt.execute(f"DESCRIBE {_qt(tbl)}").fetchall()}
                    if col not in exist:
                        bt.execute(f"ALTER TABLE {_qt(tbl)} ADD COLUMN \"{col}\" {typ}")
                except Exception:  # noqa: BLE001
                    pass


# ============================================================
# 内置算法组合模板（行业标准打法，可复制改参存新包）
# ============================================================
def _algo_templates():
    return [
        {
            "算法组合ID": "AGT0001",
            "组合名称": "稳健进攻",
            "类别": "综合",
            "算法配置JSON": json.dumps({
                "timing": {"type": "macd", "fast": 12, "slow": 26, "signal": 9},
                "position": {"type": "target_vol", "vol_target": 0.15, "max_pos": 0.33},
                "risk": {"type": "drawdown", "max_dd": 0.15},
                "exit": {"type": "t1_next_day", "stop": -0.08, "take": 0.20},
            }, ensure_ascii=False),
            "白话说明": "MACD金叉进场 + 目标波动率控仓 + 回撤15%防线 + 隔日T+1交易，攻守兼备的打法。",
            "内置模板": "稳健进攻",
        },
        {
            "算法组合ID": "AGT0002",
            "组合名称": "趋势跟随",
            "类别": "择时",
            "算法配置JSON": json.dumps({
                "timing": {"type": "ma", "fast": 20, "slow": 60},
                "position": {"type": "fixed", "pos": 0.33},
                "risk": {"type": "trailing", "trail": 0.12},
                "exit": {"type": "t1_next_day", "stop": -0.10, "take": 0.30},
            }, ensure_ascii=False),
            "白话说明": "均线多头排列进场 + 固定仓位 + 移动止损跟涨，吃趋势的主升段。",
            "内置模板": "趋势跟随",
        },
        {
            "算法组合ID": "AGT0003",
            "组合名称": "防守反击",
            "类别": "交易",
            "算法配置JSON": json.dumps({
                "timing": {"type": "boll", "period": 20, "std": 2},
                "position": {"type": "low_vol", "vol_target": 0.10, "max_pos": 0.25},
                "risk": {"type": "drawdown", "max_dd": 0.10},
                "exit": {"type": "t1_next_day", "stop": -0.05, "take": 0.15},
            }, ensure_ascii=False),
            "白话说明": "布林下轨反弹进场 + 低波动控仓 + 严控回撤，防守为先的打法。",
            "内置模板": "防守反击",
        },
        {
            "算法组合ID": "AGT0004",
            "组合名称": "红利长持",
            "类别": "仓位",
            "算法配置JSON": json.dumps({
                "timing": {"type": "none"},
                "position": {"type": "equal", "pos": 0.20},
                "risk": {"type": "none"},
                "exit": {"type": "periodic", "rebalance": "monthly"},
            }, ensure_ascii=False),
            "白话说明": "不择时 + 等权分散 + 月度调仓，赚长期持有与再平衡的钱。",
            "内置模板": "红利长持",
        },
        {
            "算法组合ID": "AGT0005",
            "组合名称": "主力共振",
            "类别": "综合",
            "算法配置JSON": json.dumps({
                "timing": {"type": "rsi", "period": 14, "overSold": 30, "overBought": 70},
                "position": {"type": "batch", "base": 0.2, "add": 0.13},
                "risk": {"type": "drawdown", "max_dd": 0.20},
                "exit": {"type": "t1_next_day", "stop": -0.07, "take": 0.25},
            }, ensure_ascii=False),
            "白话说明": "RSI超卖区进场 + 分批建仓 + 回撤控制，跟资金共振的进攻打法。",
            "内置模板": "主力共振",
        },
    ]


def seed_algorithm_templates(bt) -> dict:
    """内置算法模板幂等落库（组合ID冲突则更新内容）。"""
    n = 0
    for t in _algo_templates():
        aid = t["算法组合ID"]
        row = bt.execute(
            "SELECT 算法组合ID FROM 策略因子.算法组合 WHERE 算法组合ID=?", [aid]
        ).fetchone()
        nowt = _now()
        if row:
            bt.execute(
                """
                UPDATE 策略因子.算法组合 SET 组合名称=?, 类别=?, 算法配置JSON=?,
                  白话说明=?, 更新时间=? WHERE 算法组合ID=?
                """,
                [t["组合名称"], t["类别"], t["算法配置JSON"], t["白话说明"], nowt, aid],
            )
        else:
            bt.execute(
                """
                INSERT INTO 策略因子.算法组合
                (算法组合ID,组合名称,类别,算法配置JSON,白话说明,内置模板,创建时间,更新时间)
                VALUES (?,?,?,?,?,?,?,?)
                """,
                [aid, t["组合名称"], t["类别"], t["算法配置JSON"], t["白话说明"],
                 t["内置模板"], nowt, nowt],
            )
        n += 1
    return {"success": True, "seeded": n}


# ============================================================
# IT-247-E 算法参数模板（行业标准打法，可复制改参存新包）
# ============================================================
def _algo_param_templates():
    return [
        {
            "模板ID": "APT0001",
            "模板名称": "稳健月度",
            "风险等级": "稳健",
            "参数配置JSON": json.dumps({
                "topN": 20, "stop_loss": 0.08, "take_profit": 0.20,
                "rebalance": "monthly", "position": "equal",
                "holdingPeriod": 20, "trailingStop": 0.0, "rebalanceThreshold": 0.05,
            }, ensure_ascii=False),
            "适用场景": "中线",
            "白话说明": "每月调一次仓，等权持有20只，亏8%止损、赚20%止盈，普通投资者最稳妥的起步打法。",
        },
        {
            "模板ID": "APT0002",
            "模板名称": "进攻周频",
            "风险等级": "激进",
            "参数配置JSON": json.dumps({
                "topN": 10, "stop_loss": 0.05, "take_profit": 0.15,
                "rebalance": "weekly", "position": "risk_parity",
                "holdingPeriod": 10, "trailingStop": 0.10, "rebalanceThreshold": 0.05,
            }, ensure_ascii=False),
            "适用场景": "短线",
            "白话说明": "每周调仓，风险平价持有10只，止损更紧（5%），配合移动止损锁利，进攻性强。",
        },
        {
            "模板ID": "APT0003",
            "模板名称": "防守季度",
            "风险等级": "保守",
            "参数配置JSON": json.dumps({
                "topN": 30, "stop_loss": 0.10, "take_profit": 0.30,
                "rebalance": "quarterly", "position": "min_var",
                "holdingPeriod": 60, "trailingStop": 0.0, "rebalanceThreshold": 0.08,
            }, ensure_ascii=False),
            "适用场景": "长线",
            "白话说明": "每季度调仓，最小方差分散30只，止损放宽到10%、止盈30%，吃长线价值回归。",
        },
    ]


def seed_algo_param_templates(bt) -> dict:
    """幂等种子：算法参数模板（UPSERT，不重复）。"""
    n = 0
    for t in _algo_param_templates():
        tid = t["模板ID"]
        row = bt.execute(
            "SELECT 模板ID FROM 策略因子.算法参数模板 WHERE 模板ID=?", [tid]
        ).fetchone()
        nowt = _now()
        if row:
            bt.execute(
                """
                UPDATE 策略因子.算法参数模板 SET 模板名称=?, 风险等级=?, 参数配置JSON=?,
                  适用场景=?, 白话说明=?, 更新时间=? WHERE 模板ID=?
                """,
                [t["模板名称"], t["风险等级"], t["参数配置JSON"],
                 t["适用场景"], t["白话说明"], nowt, tid],
            )
        else:
            bt.execute(
                """
                INSERT INTO 策略因子.算法参数模板
                (模板ID,模板名称,风险等级,参数配置JSON,适用场景,白话说明,创建时间,更新时间)
                VALUES (?,?,?,?,?,?,?,?)
                """,
                [tid, t["模板名称"], t["风险等级"], t["参数配置JSON"],
                 t["适用场景"], t["白话说明"], nowt, nowt],
            )
        n += 1
    return {"success": True, "seeded": n}


def list_algo_param_templates(q: str = "", risk: str = "") -> dict:
    """算法参数模板列表（前端寻优页"参考打法"）。"""
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            seed_algo_param_templates(bt)
            conds, vals = ["is_deleted = FALSE"], []
            if q:
                conds.append("(模板名称 LIKE ? OR 白话说明 LIKE ?)")
                vals += [f"%{q}%", f"%{q}%"]
            if risk:
                conds.append("风险等级 = ?")
                vals.append(risk)
            rows = bt.execute(
                f"SELECT 模板ID,模板名称,风险等级,参数配置JSON,适用场景,白话说明,创建时间 "
                f"FROM 策略因子.算法参数模板 WHERE {' AND '.join(conds)} ORDER BY 创建时间 DESC",
                vals,
            ).fetchall()
            items = []
            for r in rows:
                cfg = {}
                try:
                    cfg = json.loads(r[3] or "{}")
                except Exception:  # noqa: BLE001
                    cfg = {}
                items.append({
                    "id": r[0], "name": r[1], "risk": r[2],
                    "config": cfg, "scene": r[4], "desc": r[5],
                    "createdAt": str(r[6]) if r[6] else None,
                })
            return {"success": True, "templates": items, "total": len(items)}
        finally:
            bt.close()


def _new_id(prefix: str) -> str:
    return f"{prefix}{datetime.now().strftime('%Y%m%d%H%M%S')}{random.randint(100, 999)}"


def _conn_write():
    return duckdb.connect(config.BT_DB_PATH, read_only=False)


# ============================================================
# 因子组合 CRUD
# ============================================================
def _factor_row_to_combo(r, col_index=None):
    d = dict(zip(col_index, r)) if col_index else dict(r)
    out = {
        "id": d["组合ID"],
        "name": d["组合名称"],
        "category": d["类别"],
        "factors": [],
        "synth": d["合成方式"],
        "desc": d["白话说明"],
        "health": d["健康等级"],
        "action": d["建议动作"],
        "source": d["来源"],
        "status": d["状态"],
        "createdAt": str(d["创建时间"]) if d["创建时间"] else None,
        "updatedAt": str(d["更新时间"]) if d["更新时间"] else None,
    }
    try:
        out["factors"] = json.loads(d["因子清单JSON"] or "[]")
    except Exception:  # noqa: BLE001
        out["factors"] = []
    return out


def _resolve_factor_refs(bt, fids: list[str]) -> list[dict]:
    """按因子ID回查 生命周期.因子：物化列/信号存储/IC/IR/健康档。

    物化列语义统一（IT-234-C 修正）：
      - 宽表列名（如 fc_FC3657）→ 主库 因子.自定义因子 列；
      - '@long:因子ID' → 结果库 因子.因子信号 长表；
      - 物化列为空但 信号存储='信号长表' 的存量因子 → 视为 @long:因子ID 长表可用（口径一致）。
    缺物化列且无长表的因子如实标注不可合成。
    """
    if not fids:
        return []
    rows = bt.execute(
        "SELECT 因子ID, 名称, 物化列, IC值, IR值, 健康等级, 信号存储 FROM 生命周期.因子 "
        "WHERE 因子ID IN (SELECT UNNEST(?))",
        [list(fids)],
    ).fetchall()
    by = {r[0]: r for r in rows}
    out = []
    for fid in fids:
        r = by.get(fid)
        if not r:
            out.append({"因子ID": fid, "名称": fid, "物化列": None, "IC值": None,
                        "IR值": None, "健康等级": None, "可用": False,
                        "说明": "生命周期.因子 无登记，无法合成"})
            continue
        col, sig_store = r[2], r[6]
        if col and str(col).strip():
            usable, note = True, None
        elif sig_store == "信号长表":
            col, usable, note = f"@long:{fid}", True, "长表信号可用（物化列兼容补全）"
        else:
            usable, note = False, "无物化列，先激活再合成"
        out.append({
            "因子ID": fid, "名称": r[1], "物化列": col,
            "IC值": r[3], "IR值": r[4], "健康等级": r[5],
            "可用": usable, "说明": note,
        })
    return out


def _auto_weights(refs: list[dict]) -> list[dict]:
    """方向自动（IC符号）+ IC加权权重（|IC|归一化）。无IC因子权重=0（如实，不凭空加权）。"""
    ics = [abs(r.get("IC值") or 0) for r in refs if r.get("可用") and r.get("IC值") is not None]
    tot = sum(ics) or 0.0
    out = []
    for r in refs:
        ic = r.get("IC值")
        if r.get("可用") and ic is not None and tot > 0:
            out.append({**r, "方向": 1 if ic >= 0 else -1,
                        "权重": round(abs(ic) / tot, 4)})
        else:
            out.append({**r, "方向": None, "权重": 0.0})
    return out


_SYNTH_METHODS = ("IC加权", "等权", "风险平价", "最小方差")


def _compute_synth_weights(refs: list[dict], method: str = "IC加权",
                           panels: dict | None = None) -> list[dict]:
    """按合成方式计算因子权重 + 方向。

    支持 4 种行业标准合成方式：
      - IC加权：权重 ∝ |IC|（信号越准权重越大）
      - 等权：1/N（民主投票，不偏袒）
      - 风险平价：权重 ∝ 1/波动率（波动越大权重越小，风险贡献均衡）
      - 最小方差：权重 ∝ 协方差逆矩阵·1（组合波动率最小）

    方向统一由 IC 符号决定（A股诚实口径，窗口 IC 负则翻向）。
    无 IC 的因子在 IC 加权下权重=0，其他方式下按中性方向处理。
    """
    usable = [r for r in refs if r.get("可用")]
    if not usable:
        return [{**r, "方向": None, "权重": 0.0} for r in refs]

    # 方向：IC 符号（无 IC 默认 +1）
    signs = {}
    for r in usable:
        ic = r.get("IC值")
        signs[r["因子ID"]] = -1 if (ic is not None and ic < 0) else 1

    ids = [r["因子ID"] for r in usable]
    n = len(ids)

    if method == "等权":
        w = {fid: 1.0 / n for fid in ids}
    elif method == "风险平价":
        if panels and len(panels) >= 2:
            w = _risk_parity_weights(panels, ids)
        else:
            # 面板不足时退化为 IC 加权
            ics = [abs(r.get("IC值") or 0.01) for r in usable]
            tot = sum(ics) or 1.0
            w = {fid: abs(ic) / tot for fid, ic in zip(ids, ics)}
    elif method == "最小方差":
        if panels and len(panels) >= 2:
            w = _min_var_weights(panels, ids)
        else:
            ics = [abs(r.get("IC值") or 0.01) for r in usable]
            tot = sum(ics) or 1.0
            w = {fid: abs(ic) / tot for fid, ic in zip(ids, ics)}
    else:  # IC加权（默认）
        ics = [abs(r.get("IC值") or 0) for r in usable]
        tot = sum(ics) or 0.0
        if tot > 0:
            w = {fid: abs(ic) / tot for fid, ic in zip(ids, ics)}
        else:
            # 全无 IC 退化为等权
            w = {fid: 1.0 / n for fid in ids}

    # 归一化保险
    tot_w = sum(w.values()) or 1.0
    w = {fid: max(0.0, v / tot_w) for fid, v in w.items()}

    out = []
    for r in refs:
        fid = r["因子ID"]
        if r.get("可用") and fid in w:
            out.append({**r, "方向": signs.get(fid, 1), "权重": round(w[fid], 4)})
        else:
            out.append({**r, "方向": None, "权重": 0.0})
    return out


def _risk_parity_weights(panels: dict, ids: list[str]) -> dict:
    """风险平价：权重 ∝ 1/波动率（各因子风险贡献均衡）。

    用因子信号的横截面标准差作为波动率代理，取近 60 日均值。
    波动率越大 → 权重越小，使每个因子对组合的风险贡献大致相等。
    """
    vols = {}
    for fid in ids:
        if fid not in panels:
            vols[fid] = 1.0
            continue
        p = panels[fid]
        if p is None or p.empty or fid not in p.columns:
            vols[fid] = 1.0
            continue
        # 近 60 日横截面标准差均值
        recent = p.tail(2520)  # 约 60 交易日 × 42 股票/日上限
        daily_std = recent[fid].std(ddof=0)
        vols[fid] = float(daily_std) if daily_std and daily_std > 1e-8 else 1.0
    # 权重 ∝ 1/波动率
    inv = {fid: 1.0 / v for fid, v in vols.items()}
    tot = sum(inv.values()) or 1.0
    return {fid: v / tot for fid, v in inv.items()}


def _min_var_weights(panels: dict, ids: list[str]) -> dict:
    """最小方差：权重 ∝ 协方差逆矩阵 · 1（组合波动率最小）。

    用因子信号矩阵的协方差矩阵，解析解 w ∝ Σ^-1 · 1。
    加正则项保证可逆（Ledoit-Wolf 风格简化）。
    """
    # 构建信号矩阵（对齐日期+股票后取列）
    dfs = []
    for fid in ids:
        if fid not in panels or panels[fid] is None or panels[fid].empty:
            continue
        p = panels[fid][["股票代码", "交易日期", fid]].copy()
        dfs.append(p)
    if len(dfs) < 2:
        return {fid: 1.0 / len(ids) for fid in ids}

    m = dfs[0]
    for df in dfs[1:]:
        m = m.merge(df, on=["股票代码", "交易日期"], how="inner")
    avail_ids = [fid for fid in ids if fid in m.columns]
    if len(avail_ids) < 2:
        return {fid: 1.0 / len(ids) for fid in ids}

    # 协方差矩阵
    sig = m[avail_ids].dropna()
    if len(sig) < 10:
        return {fid: 1.0 / len(ids) for fid in ids}
    cov = sig.cov().values
    # 正则项（对角加 0.01 * 平均对角元，保证可逆）
    reg = 0.01 * np.mean(np.diag(cov))
    cov_reg = cov + reg * np.eye(len(avail_ids))
    try:
        inv_cov = np.linalg.inv(cov_reg)
    except np.linalg.LinAlgError:
        return {fid: 1.0 / len(ids) for fid in ids}
    ones = np.ones(len(avail_ids))
    w_raw = inv_cov @ ones
    # 只取正权重（做空无意义，A 股不做空）
    w_raw = np.maximum(w_raw, 0)
    tot = w_raw.sum()
    if tot < 1e-10:
        return {fid: 1.0 / len(ids) for fid in ids}
    w = {fid: float(w_raw[i]) for i, fid in enumerate(avail_ids)}
    # 补齐缺失的
    for fid in ids:
        if fid not in w:
            w[fid] = 0.0
    return w


def create_factor_combo(payload: dict) -> dict:
    """创建/更新因子组合。payload: {id?, name, category?, factorIds:[], synth?, desc?, source?, manualWeights?}
    方向/权重由后端按合成方式自动定（A股诚实口径，绝不手拍）。
    synth 支持：IC加权/等权/风险平价/最小方差
    manualWeights 可选：用户手动微调的权重 {因子ID: w}，设置后覆盖自动权重。"""
    fids = payload.get("factorIds") or []
    if not fids:
        return {"success": False, "detail": "至少选择 1 个因子"}
    if len(fids) > 50:
        return {"success": False, "detail": "单组合最多 50 个因子"}
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            refs = _resolve_factor_refs(bt, fids)
            usable = [r for r in refs if r.get("可用")]
            if not usable:
                return {"success": False, "detail": "所选因子均无物化列（未激活），请先激活因子"}
            synth = payload.get("synth") or "IC加权"
            if synth not in _SYNTH_METHODS:
                synth = "IC加权"
            # 风险平价/最小方差需要面板数据，创建时先用 IC 加权占位（评估时自动重算）
            if synth in ("风险平价", "最小方差"):
                weighted = _compute_synth_weights(refs, "IC加权")
            else:
                weighted = _compute_synth_weights(refs, synth)
            # 手动权重覆盖
            manual = payload.get("manualWeights")
            if manual and isinstance(manual, dict):
                tot_mw = sum(abs(v) for v in manual.values()) or 1.0
                for w in weighted:
                    fid = w["因子ID"]
                    if fid in manual:
                        w["权重"] = round(abs(manual[fid]) / tot_mw, 4)
                        w["来源"] = "手动微调"
            cid = payload.get("id") or _new_id("FG")
            nowt = _now()
            name = payload.get("name") or f"组合{cid[-6:]}"
            cat = payload.get("category") or "综合"
            desc = payload.get("desc") or ""
            source = payload.get("source") or "手动"
            row = bt.execute(
                "SELECT 组合ID FROM 策略因子.因子组合 WHERE 组合ID=?", [cid]
            ).fetchone()
            if row:
                bt.execute(
                    """
                    UPDATE 策略因子.因子组合 SET 组合名称=?, 类别=?, 因子清单JSON=?,
                      合成方式=?, 白话说明=?, 来源=?, 更新时间=?
                    WHERE 组合ID=?
                    """,
                    [name, cat, json.dumps(weighted, ensure_ascii=False), synth, desc,
                     source, nowt, cid],
                )
            else:
                bt.execute(
                    """
                    INSERT INTO 策略因子.因子组合
                    (组合ID,组合名称,类别,因子清单JSON,合成方式,白话说明,健康等级,建议动作,
                     来源,状态,创建时间,更新时间)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    [cid, name, cat, json.dumps(weighted, ensure_ascii=False), synth, desc,
                     None, None, source, "草稿", nowt, nowt],
                )
            bt.commit()
            n_usable = len(usable)
            n_noic = sum(1 for r in weighted if r.get("可用") and r.get("IC值") is None)
            return {
                "success": True, "combo": {"id": cid, "name": name, "factors": weighted},
                "usable": n_usable, "noIc": n_noic,
                "detail": f"组合已保存（{n_usable} 个因子可合成；{n_noic} 个未评估因子权重=0，先跑评估再重算权重）",
            }
        finally:
            bt.close()


def list_factor_combos(q: str = "", cat: str = "", health: str = "",
                       sort: str = "time", limit: int = 200) -> dict:
    """组合库列表（搜索/筛选/排序，含最新评估摘要）。"""
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            sql = ("SELECT 组合ID,组合名称,类别,因子清单JSON,合成方式,白话说明,健康等级,"
                   "建议动作,来源,状态,创建时间,更新时间 FROM 策略因子.因子组合 "
                   "WHERE is_deleted=FALSE OR is_deleted IS NULL")
            vals = []
            if q:
                sql += " AND (组合名称 LIKE ? OR 类别 LIKE ? OR 白话说明 LIKE ?)"
                like = f"%{q}%"
                vals += [like, like, like]
            if cat:
                sql += " AND 类别=?"
                vals.append(cat)
            if health:
                sql += " AND 健康等级=?"
                vals.append(health)
            if sort == "ic":
                sql += " ORDER BY 健康等级 NULLS LAST, 更新时间 DESC"
            elif sort == "time":
                sql += " ORDER BY 更新时间 DESC"
            else:
                sql += " ORDER BY 更新时间 DESC"
            sql += f" LIMIT {int(limit)}"
            rows = bt.execute(sql, vals).fetchall()
            cols = [d[0] for d in bt.description]
            items = [_factor_row_to_combo(r, cols) for r in rows]
            for it in items:
                latest = bt.execute(
                    "SELECT IC值,IR值,近1月IC,近3月IC,近1年IC,健康等级,建议动作,快照时间 "
                    "FROM 策略因子.组合评估快照 WHERE 组合ID=? ORDER BY 快照时间 DESC LIMIT 1",
                    [it["id"]],
                ).fetchone()
                if latest:
                    it["eval"] = {
                        "ic": latest[0], "ir": latest[1], "m1Ic": latest[2],
                        "m3Ic": latest[3], "y1Ic": latest[4], "health": latest[5],
                        "action": latest[6], "at": str(latest[7]),
                    }
            return {"success": True, "items": items, "total": len(items)}
        finally:
            bt.close()


def get_factor_combo(cid: str) -> dict:
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            row = bt.execute(
                "SELECT 组合ID,组合名称,类别,因子清单JSON,合成方式,白话说明,健康等级,"
                "建议动作,来源,状态,创建时间,更新时间 FROM 策略因子.因子组合 "
                "WHERE 组合ID=? AND (is_deleted=FALSE OR is_deleted IS NULL)",
                [cid],
            ).fetchone()
            if not row:
                return {"success": False, "detail": "组合不存在"}
            cols = [d[0] for d in bt.description]
            combo = _factor_row_to_combo(row, cols)
            snaps = bt.execute(
                "SELECT 快照时间,IC值,IR值,近1月IC,近3月IC,近1年IC,换手率月均,衰减斜率,"
                "拥挤度,样本量,数据覆盖度,健康等级,建议动作 FROM 策略因子.组合评估快照 "
                "WHERE 组合ID=? ORDER BY 快照时间 DESC LIMIT 30",
                [cid],
            ).fetchall()
            combo["snapshots"] = [
                {"at": str(s[0]), "ic": s[1], "ir": s[2], "m1Ic": s[3], "m3Ic": s[4],
                 "y1Ic": s[5], "turnover": s[6], "decay": s[7], "crowding": s[8],
                 "nSample": s[9], "coverage": s[10], "health": s[11], "action": s[12]}
                for s in snaps
            ]
            return {"success": True, "combo": combo}
        finally:
            bt.close()


def soft_delete_factor_combo(cid: str) -> dict:
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            nowt = _now()
            bt.execute(
                "UPDATE 策略因子.因子组合 SET is_deleted=TRUE, delete_time=?, delete_by='黑曜石Agent' "
                "WHERE 组合ID=?",
                [nowt, cid],
            )
            bt.commit()
            return {"success": True}
        finally:
            bt.close()


# ============================================================
# 算法组合 CRUD
# ============================================================
def list_algorithm_combos(q: str = "", cat: str = "") -> dict:
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            seed_algorithm_templates(bt)
            sql = ("SELECT 算法组合ID,组合名称,类别,算法配置JSON,白话说明,内置模板,"
                   "创建时间,更新时间 FROM 策略因子.算法组合 "
                   "WHERE is_deleted=FALSE OR is_deleted IS NULL")
            vals = []
            if q:
                sql += " AND (组合名称 LIKE ? OR 白话说明 LIKE ?)"
                like = f"%{q}%"
                vals += [like, like]
            if cat:
                sql += " AND 类别=?"
                vals.append(cat)
            sql += " ORDER BY 内置模板, 更新时间 DESC"
            rows = bt.execute(sql, vals).fetchall()
            cols = [d[0] for d in bt.description]
            items = []
            for r in rows:
                d = dict(zip(cols, r))
                cfg = {}
                try:
                    cfg = json.loads(d["算法配置JSON"] or "{}")
                except Exception:  # noqa: BLE001
                    cfg = {}
                items.append({
                    "id": d["算法组合ID"], "name": d["组合名称"], "category": d["类别"],
                    "config": cfg, "desc": d["白话说明"], "builtin": d["内置模板"],
                    "createdAt": str(d["创建时间"]) if d["创建时间"] else None,
                    "updatedAt": str(d["更新时间"]) if d["更新时间"] else None,
                })
            return {"success": True, "items": items}
        finally:
            bt.close()


def create_algorithm_combo(payload: dict) -> dict:
    """创建/更新算法组合。payload: {id?, name, category?, config:{timing,position,risk,exit}, desc?}"""
    cfg = payload.get("config") or {}
    name = payload.get("name") or ""
    if not name:
        return {"success": False, "detail": "请填写算法组合名称"}
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            aid = payload.get("id") or _new_id("AG")
            nowt = _now()
            cat = payload.get("category") or "自定义"
            desc = payload.get("desc") or ""
            row = bt.execute(
                "SELECT 算法组合ID FROM 策略因子.算法组合 WHERE 算法组合ID=?", [aid]
            ).fetchone()
            if row:
                bt.execute(
                    """
                    UPDATE 策略因子.算法组合 SET 组合名称=?, 类别=?, 算法配置JSON=?,
                      白话说明=?, 更新时间=? WHERE 算法组合ID=?
                    """,
                    [name, cat, json.dumps(cfg, ensure_ascii=False), desc, nowt, aid],
                )
            else:
                bt.execute(
                    """
                    INSERT INTO 策略因子.算法组合
                    (算法组合ID,组合名称,类别,算法配置JSON,白话说明,内置模板,创建时间,更新时间)
                    VALUES (?,?,?,?,?,?,?,?)
                    """,
                    [aid, name, cat, json.dumps(cfg, ensure_ascii=False), desc, None, nowt, nowt],
                )
            bt.commit()
            return {"success": True, "id": aid, "name": name}
        finally:
            bt.close()


def soft_delete_algorithm_combo(aid: str) -> dict:
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            nowt = _now()
            bt.execute(
                "UPDATE 策略因子.算法组合 SET is_deleted=TRUE, delete_time=?, delete_by='黑曜石Agent' "
                "WHERE 算法组合ID=?",
                [nowt, aid],
            )
            bt.commit()
            return {"success": True}
        finally:
            bt.close()


# ============================================================
# 组合信号合成 + 组合评估（口径对齐 factor_eval）
# ============================================================
def _load_signal(bt, con, combo, end_date, window_days):
    """载入组合各因子近窗口列 → 逐日截面秩标准化 → 方向×权重合成综合分。

    返回 DataFrame（股票代码,交易日期,综合分,次日收益）；无可用因子的组合返回 None。
    """
    factors = combo.get("factors") or []
    usable = [f for f in factors if f.get("可用")]
    if not usable:
        return None
    since = (end_date - timedelta(days=window_days)).isoformat()
    cols = []
    for f in usable:
        col = f["物化列"]
        try:
            if col and str(col).startswith("@long:"):
                # 长表信号（结果库 因子.因子信号）：按 因子ID 读，主键唯一、审计列齐全
                fid = str(col)[len("@long:"):]
                df = bt.execute(
                    f"SELECT 股票代码, 交易日期, 信号值 AS f "
                    f"FROM {_qt('因子.因子信号')} "
                    f"WHERE \"因子ID\" = ? AND 交易日期 >= DATE '{since}' AND 信号值 IS NOT NULL",
                    [fid],
                ).df()
            else:
                df = bt.execute(
                    f'SELECT 股票代码, 交易日期, "{col}" AS f '
                    f"FROM {_qt('因子.自定义因子')} "
                    f"WHERE 交易日期 >= DATE '{since}' AND \"{col}\" IS NOT NULL",
                ).df()
        except Exception:  # noqa: BLE001
            continue
        if df is None or df.empty:
            continue
        df = df.astype({"股票代码": str})
        df = df.dropna(subset=["f"])
        # 横截面秩标准化（pct rank 中心化，保证跨因子可比）
        df["rk"] = df.groupby("交易日期")["f"].rank(pct=True) - 0.5
        df["rk"] = df["rk"].astype(float)
        df = df[["股票代码", "交易日期", "rk"]].rename(columns={"rk": f["因子ID"]})
        cols.append(df)
    if not cols:
        return None
    m = cols[0]
    for df in cols[1:]:
        m = m.merge(df, on=["股票代码", "交易日期"], how="outer")
    m["交易日期"] = pd.to_datetime(m["交易日期"])
    # 方向×权重合成
    m["score"] = 0.0
    n_terms = 0
    for f in usable:
        fid = f["因子ID"]
        if fid not in m.columns:
            continue
        if not f.get("方向") or not f.get("权重"):
            continue
        m["score"] = m["score"] + (float(f["方向"]) * float(f["权重"]) * m[fid])
        n_terms += 1
    if n_terms == 0:
        return None
    m = m.dropna(subset=["score"])
    # 合并次日收益（主库核心因子）
    core = con.execute(
        f"SELECT 股票代码, 交易日期, ret_1d FROM {_qt('因子.核心因子')} "
        f"WHERE 交易日期 >= DATE '{since}'",
    ).df()
    if core is None or core.empty:
        return None
    core = core.astype({"股票代码": str})
    core["交易日期"] = pd.to_datetime(core["交易日期"])
    core = core.sort_values(["股票代码", "交易日期"])
    core["fwd_ret"] = core.groupby("股票代码")["ret_1d"].shift(-1)
    core = core.drop(columns=["ret_1d"])
    m = m.merge(core, on=["股票代码", "交易日期"], how="left")
    return m


# ============================================================
# GA 面板缓存（性能：同窗口段信号只加载一次，杜绝逐代全量重读）
# ============================================================
def _load_factor_panel(bt, factor, since):
    """单个因子近窗口信号面板（秩标准化，跨因子可比）。失败/空返回 None。"""
    col = factor.get("物化列")
    fid = factor["因子ID"]
    try:
        if col and str(col).startswith("@long:"):
            fid_long = str(col)[len("@long:"):]
            df = bt.execute(
                f"SELECT 股票代码, 交易日期, 信号值 AS f "
                f"FROM {_qt('因子.因子信号')} "
                f"WHERE \"因子ID\" = ? AND 交易日期 >= DATE '{since}' AND 信号值 IS NOT NULL",
                [fid_long],
            ).df()
        else:
            df = bt.execute(
                f'SELECT 股票代码, 交易日期, "{col}" AS f '
                f"FROM {_qt('因子.自定义因子')} "
                f"WHERE 交易日期 >= DATE '{since}' AND \"{col}\" IS NOT NULL",
            ).df()
    except Exception:  # noqa: BLE001
        return None
    if df is None or df.empty:
        return None
    df = df.astype({"股票代码": str})
    df = df.dropna(subset=["f"])
    df["rk"] = df.groupby("交易日期")["f"].rank(pct=True) - 0.5
    df["rk"] = df["rk"].astype(float)
    return df[["股票代码", "交易日期", "rk"]].rename(columns={"rk": fid})


def _load_core_panel(con, since):
    """主库核心因子近窗口面板（次日收益），供组合 IC 评估。失败/空返回 None。"""
    try:
        core = con.execute(
            f"SELECT 股票代码, 交易日期, ret_1d FROM {_qt('因子.核心因子')} "
            f"WHERE 交易日期 >= DATE '{since}'",
        ).df()
    except Exception:  # noqa: BLE001
        return None
    if core is None or core.empty:
        return None
    core = core.astype({"股票代码": str})
    core["交易日期"] = pd.to_datetime(core["交易日期"])
    core = core.sort_values(["股票代码", "交易日期"])
    core["fwd_ret"] = core.groupby("股票代码")["ret_1d"].shift(-1)
    return core.drop(columns=["ret_1d"])


def _compose_score(panels, core, factors, signs, weights=None):
    """合并面板 → 方向×权重合成综合分 → 并入次日收益。返回 DataFrame。

    weights: {因子ID: 权重} 字典，None 时退化为均权（1/N）。
    """
    ids = list(panels.keys())
    m = panels[ids[0]]
    for fid in ids[1:]:
        m = m.merge(panels[fid], on=["股票代码", "交易日期"], how="outer")
    m["交易日期"] = pd.to_datetime(m["交易日期"])
    m["score"] = 0.0
    if weights is None:
        w = {fid: 1.0 / len(ids) for fid in ids}
    else:
        w = weights
    for fid in ids:
        if fid in m.columns and fid in w:
            m["score"] = m["score"] + (float(signs.get(fid, 1)) * float(w.get(fid, 0)) * m[fid])
    m = m.dropna(subset=["score"])
    m = m.merge(core, on=["股票代码", "交易日期"], how="left")
    return m


def _evaluate_combo_panels(bt, con, combo, end_date=None, cache=None, auto_dir=True,
                           synth=None):
    """组合评估（GA 专用）：面板缓存 + 方向自适应（auto_dir）+ 多合成方式。

    方向自适应：先用 +1 方向合成，逐日 IC 均值为负则整体翻向再评；
    方向由窗口数据自动决定（A股诚实口径，绝不手拍）。
    synth: 合成方式（IC加权/等权/风险平价/最小方差），None=用组合自带的权重。
    评估口径与 _evaluate_combo_impl 完全一致（窗口/覆盖/拥挤/换手/衰减）。
    """
    ed = pd.Timestamp(end_date) if end_date else pd.Timestamp(_now().date())
    since = (ed - timedelta(days=_Y1_WIN)).isoformat()
    usable = [f for f in (combo.get("factors") or []) if f.get("可用")]
    if not usable:
        return {"可评估": False, "原因": "组合无可用因子"}
    panels = {}
    for f in usable:
        fid = f["因子ID"]
        key = ("f", fid, since)
        if cache is not None and key in cache:
            p = cache[key]
        else:
            p = _load_factor_panel(bt, f, since)
            if cache is not None:
                cache[key] = p
        if p is not None:
            panels[fid] = p
    if not panels:
        return {"可评估": False, "原因": "窗口内无可用信号（因子未激活或数据不足）"}
    core_key = ("core", since)
    if cache is not None and core_key in cache:
        core = cache[core_key]
    else:
        core = _load_core_panel(con, since)
        if cache is not None:
            cache[core_key] = core
    if core is None or core.empty:
        return {"可评估": False, "原因": "主库核心因子窗口内无数据"}
    # 计算合成权重（支持多合成方式）
    if synth and synth in _SYNTH_METHODS:
        weighted = _compute_synth_weights(usable, synth, panels)
        w_map = {f["因子ID"]: f.get("权重") or 0 for f in weighted}
    else:
        w_map = None
    signs = {fid: 1 for fid in panels}
    m = _compose_score(panels, core, usable, signs, weights=w_map)
    if m is None or m.empty or m["fwd_ret"].notna().sum() < _MIN_CROSS:
        return {"可评估": False, "原因": f"有效样本不足（<{_MIN_CROSS} 只·日）"}
    day_ics = _daily_ics(m)
    if auto_dir:
        ic_vals = [v for _, (v, _) in day_ics.items() if v is not None and not pd.isna(v)]
        if ic_vals and float(np.mean(ic_vals)) < 0:
            signs = {fid: -1 for fid in panels}
            m = _compose_score(panels, core, usable, signs, weights=w_map)
            day_ics = _daily_ics(m)
    m1_ic, m1_ir = _window_metrics(day_ics, ed, _M1_WIN)
    m3_ic, m3_ir = _window_metrics(day_ics, ed, _M3_WIN)
    y1_ic, y1_ir = _window_metrics(day_ics, ed, _Y1_WIN)
    slope = _decay_slope(day_ics, ed, _M6_WIN)
    turn = _turnover_monthly_avg(m, ed, _M12_WIN)
    n_mkt_days = int(core["交易日期"].nunique())
    n_sig_days = len(m[pd.to_datetime(m["交易日期"]) > (ed - timedelta(days=_M3_WIN))]["交易日期"].unique()) if not m.empty else 0
    cov = round(n_sig_days / n_mkt_days, 4) if n_mkt_days else None
    crowd_vals = [v for _, (_, v) in day_ics.items() if v is not None and not pd.isna(v)]
    crowd = round(float(np.mean(crowd_vals)), 4) if crowd_vals else None
    n_sample = int(m["fwd_ret"].notna().sum())
    ic_main, ir_main = m3_ic, m3_ir
    if ic_main is None:
        ic_main, ir_main = y1_ic, y1_ir
    level, action = _classify_combo(m3_ic, m3_ir, m1_ic, cov)
    eval_json = {
        "ic": ic_main, "ir": ir_main,
        "m1_ic": m1_ic, "m3_ic": m3_ic, "y1_ic": y1_ic,
        "m1_ir": m1_ir, "m3_ir": m3_ir, "y1_ir": y1_ir,
        "turnover_monthly_avg": turn, "decay_slope": slope, "crowding": crowd,
        "n_sample": n_sample, "coverage": cov,
        "health": level, "action": action,
        "auto_dir": signs,
        "window_note": "自然日窗口：近1月=35d / 近3月=100d / 近1年=380d；拥挤度=暴露集中度|z|>2占比均值；"
                       "换手月均=逐日截面排名变化率日均×21（代理口径）；方向=窗口IC符号自适应",
    }
    return {
        "可评估": True,
        "IC值": ic_main, "IR值": ir_main,
        "近1月IC": m1_ic, "近3月IC": m3_ic, "近1年IC": y1_ic,
        "近1月IR": m1_ir, "近3月IR": m3_ir, "近1年IR": y1_ir,
        "换手率月均": turn, "衰减斜率": slope, "拥挤度": crowd,
        "样本量": n_sample, "数据覆盖度": cov,
        "健康等级": level, "建议动作": action,
        "方向": signs,
        "评估JSON": json.dumps(eval_json, ensure_ascii=False, default=str),
    }


def _daily_ics(m):
    """逐日截面 Spearman IC + 拥挤度代理（|z|>2 占比），对齐 factor_eval._daily_ic。"""
    res = {}
    for d, g in m.groupby("交易日期", sort=True):
        ic = _spearman(g["score"], g["fwd_ret"]) if g["fwd_ret"].notna().sum() >= _MIN_CROSS else np.nan
        z = g["score"]
        sd = z.std(ddof=0)
        z = (z - z.mean()) / sd if sd and sd > 0 else z * np.nan
        crowd = float((z.abs() > 2).mean()) if len(z) else np.nan
        res[d] = (ic, crowd)
    return res


def _window_metrics(day_ics, end_date, days):
    cut = pd.Timestamp(end_date) - pd.Timedelta(days=days)
    ics = [v for d, (v, _) in day_ics.items() if v is not None and not pd.isna(v)
           and pd.Timestamp(d) > cut]
    if not ics:
        return None, None
    a = np.asarray(ics, dtype=float)
    mean = float(a.mean())
    std = float(a.std(ddof=0))
    ir = mean / std if std and std > 0 else None
    return round(mean, 4), round(ir, 4) if ir is not None else None


def _decay_slope(day_ics, end_date, days):
    cut = pd.Timestamp(end_date) - pd.Timedelta(days=days)
    pts = [(pd.Timestamp(d), v) for d, (v, _) in day_ics.items()
           if v is not None and not pd.isna(v) and pd.Timestamp(d) > cut]
    if len(pts) < 20:
        return None
    x = np.arange(len(pts), dtype=float)
    y = np.asarray([v for _, v in pts], dtype=float)
    try:
        return round(float(np.polyfit(x, y, 1)[0]), 5)
    except Exception:  # noqa: BLE001
        return None


def _turnover_monthly_avg(m, end_date, days):
    cut = pd.Timestamp(end_date) - pd.Timedelta(days=days)
    sub = m[pd.to_datetime(m["交易日期"]) > cut].copy()
    if sub.empty:
        return None
    sub = sub.dropna(subset=["score"])
    if len(sub) < 100:
        return None
    sub["r"] = sub.groupby("交易日期")["score"].rank(pct=True)
    sub = sub.sort_values(["股票代码", "交易日期"])
    sub["prev_r"] = sub.groupby("股票代码")["r"].shift(1)
    chg = (sub["r"] - sub["prev_r"]).abs().mean()
    if pd.isna(chg):
        return None
    return round(float(chg) * 21, 4)


def _classify_combo(ic_m3, ir_m3, ic_m1, cov):
    if cov is not None and cov < 0.02:
        return "失效", _HEALTH_RULES[3][3] + f"（样本覆盖仅 {cov:.2%}，无可靠样本）"
    if ic_m3 is None or ir_m3 is None:
        return "失效", "近3月无有效IC样本，无法判定（建议拆分重配）"
    if ic_m3 >= 0.03 and ir_m3 >= 0.15:
        level, action = "健康", _HEALTH_RULES[0][3]
    elif ic_m3 >= 0.02 and ir_m3 >= 0.10:
        level, action = "关注", _HEALTH_RULES[1][3]
    elif ic_m3 >= 0 and ir_m3 >= 0:
        level, action = "衰减", _HEALTH_RULES[2][3]
    else:
        return "失效", _HEALTH_RULES[3][3]
    tip = None
    if ic_m1 is not None and (ic_m3 - ic_m1) >= 0.02:
        drop = {"健康": "关注", "关注": "衰减", "衰减": "衰减"}.get(level, level)
        if drop != level:
            tip = f"近1月IC({ic_m1})较近3月({ic_m3})下滑≥0.02，降档观察"
            level = drop
    return level, action + (f"｜{tip}" if tip else "")


def _evaluate_combo_impl(bt, con, combo, end_date=None):
    """组合评估核心（同步计算，供线程与寻优复用）。返回评估档案 dict。"""
    ed = pd.Timestamp(end_date) if end_date else pd.Timestamp(_now().date())
    m = _load_signal(bt, con, combo, ed, _Y1_WIN)
    if m is None or m.empty or m["fwd_ret"].notna().sum() < _MIN_CROSS:
        return {"可评估": False, "原因": "组合无可用因子或有效样本不足",
                "评估JSON": json.dumps({"note": "组合无可用因子或有效样本不足"}, ensure_ascii=False)}
    day_ics = _daily_ics(m)
    m1_ic, m1_ir = _window_metrics(day_ics, ed, _M1_WIN)
    m3_ic, m3_ir = _window_metrics(day_ics, ed, _M3_WIN)
    y1_ic, y1_ir = _window_metrics(day_ics, ed, _Y1_WIN)
    slope = _decay_slope(day_ics, ed, _M6_WIN)
    turn = _turnover_monthly_avg(m, ed, _M12_WIN)
    # 近3月覆盖度 + 拥挤度（宽表走结果库）
    since3 = (ed - timedelta(days=_M3_WIN)).isoformat()
    n_ev = bt.execute(
        f'SELECT COUNT(*) FROM {_qt("因子.自定义因子")} WHERE 交易日期 >= DATE \'{since3}\' '
        f"AND \"{m['score'].name if False else 'score'}\" IS NULL"
    ).fetchone()[0] if False else None
    # 覆盖度用合成信号的样本天数代理（主库核心因子近3月天数）
    n_mkt_days = con.execute(
        f"SELECT COUNT(DISTINCT 交易日期) FROM {_qt('因子.核心因子')} "
        f"WHERE 交易日期 >= DATE '{since3}'"
    ).fetchone()[0]
    n_sig_days = len(m[pd.to_datetime(m["交易日期"]) > (ed - timedelta(days=_M3_WIN))]["交易日期"].unique()) if not m.empty else 0
    cov = round(n_sig_days / n_mkt_days, 4) if n_mkt_days else None
    crowd_vals = [v for _, (_, v) in day_ics.items() if v is not None and not pd.isna(v)]
    crowd = round(float(np.mean(crowd_vals)), 4) if crowd_vals else None
    n_sample = int(m["fwd_ret"].notna().sum())
    ic_main, ir_main = m3_ic, m3_ir
    if ic_main is None:
        ic_main, ir_main = y1_ic, y1_ir
    level, action = _classify_combo(m3_ic, m3_ir, m1_ic, cov)
    eval_json = {
        "ic": ic_main, "ir": ir_main,
        "m1_ic": m1_ic, "m3_ic": m3_ic, "y1_ic": y1_ic,
        "m1_ir": m1_ir, "m3_ir": m3_ir, "y1_ir": y1_ir,
        "turnover_monthly_avg": turn, "decay_slope": slope, "crowding": crowd,
        "n_sample": n_sample, "coverage": cov,
        "health": level, "action": action,
        "window_note": "自然日窗口：近1月=35d / 近3月=100d / 近1年=380d；拥挤度=暴露集中度|z|>2占比均值；"
                       "换手月均=逐日截面排名变化率日均×21（代理口径）",
    }
    return {
        "可评估": True,
        "IC值": ic_main, "IR值": ir_main,
        "近1月IC": m1_ic, "近3月IC": m3_ic, "近1年IC": y1_ic,
        "近1月IR": m1_ir, "近3月IR": m3_ir, "近1年IR": y1_ir,
        "换手率月均": turn, "衰减斜率": slope, "拥挤度": crowd,
        "样本量": n_sample, "数据覆盖度": cov,
        "健康等级": level, "建议动作": action,
        "评估JSON": json.dumps(eval_json, ensure_ascii=False, default=str),
    }


class ComboEvalTask:
    """组合评估任务（后台线程，D8 进度可见）。"""

    def __init__(self, cid: str):
        self.cid = cid
        self.status = "running"
        self.stage = "正在合成组合信号…"
        self.progress = 0.0
        self.result = None
        self.error = None
        self.started = _now()
        self.finished = None
        self._lock = threading.Lock()

    def snapshot(self):
        with self._lock:
            return {
                "comboId": self.cid, "status": self.status, "stage": self.stage,
                "progress": round(self.progress, 3),
                "started": str(self.started),
                "finished": str(self.finished) if self.finished else None,
                "result": self.result, "error": self.error,
            }


_EVAL_TASKS: dict[str, ComboEvalTask] = {}
_EVAL_TASKS_LOCK = threading.Lock()


def evaluate_combo(cid: str) -> dict:
    """触发组合评估（幂等：同组合已有 running 任务则返回进度）。"""
    with _EVAL_TASKS_LOCK:
        if cid in _EVAL_TASKS and _EVAL_TASKS[cid].status == "running":
            return {"success": True, "task": _EVAL_TASKS[cid].snapshot(), "already": True}
        task = ComboEvalTask(cid)
        _EVAL_TASKS[cid] = task
    t = threading.Thread(target=_run_combo_eval, args=(task,), daemon=True)
    t.start()
    return {"success": True, "task": task.snapshot()}


def combo_eval_status(cid: str) -> dict:
    with _EVAL_TASKS_LOCK:
        task = _EVAL_TASKS.get(cid)
    if not task:
        # 无进行中任务：回查最新快照（跨会话）
        with db.dbc_write_lock:
            bt = _conn_write()
            try:
                ensure_combo_tables(bt)
                latest = bt.execute(
                    "SELECT 快照时间,IC值,IR值,健康等级,建议动作 FROM 策略因子.组合评估快照 "
                    "WHERE 组合ID=? ORDER BY 快照时间 DESC LIMIT 1",
                    [cid],
                ).fetchone()
            finally:
                bt.close()
        if latest:
            return {"success": True, "task": {
                "comboId": cid, "status": "done", "stage": "已完成",
                "progress": 1.0, "started": str(latest[0]), "finished": str(latest[0]),
                "result": {"IC值": latest[1], "IR值": latest[2],
                           "健康等级": latest[3], "建议动作": latest[4]},
            }}
        return {"success": True, "task": None}
    return {"success": True, "task": task.snapshot()}


def _run_combo_eval(task: ComboEvalTask):
    bt = None
    con = None
    try:
        task.stage = "正在读取组合配置…"
        bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        con = duckdb.connect(config.DB_PATH, read_only=True)
        ensure_combo_tables(bt)
        combo = get_factor_combo(task.cid).get("combo")
        if not combo:
            task.status = "error"
            task.error = "组合不存在"
            return
        task.stage = "正在合成组合信号并计算多窗口 IC/IR…"
        task.progress = 0.3
        r = _evaluate_combo_impl(bt, con, combo)
        if not r.get("可评估"):
            task.status = "error"
            task.error = r.get("原因")
            # 无数据也留痕快照
            nowt = _now()
            bt.execute(
                """
                INSERT INTO 策略因子.组合评估快照
                (组合ID,快照时间,IC值,IR值,近1月IC,近3月IC,近1年IC,近1月IR,近3月IR,近1年IR,
                 换手率月均,衰减斜率,拥挤度,样本量,数据覆盖度,健康等级,建议动作,评估JSON,创建时间)
                VALUES (?,?,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,
                        '失效',?,?,?)
                """,
                [task.cid, nowt, r.get("评估JSON") or "{}", nowt],
            )
            bt.commit()
            return
        task.progress = 0.8
        nowt = _now()
        bt.execute(
            """
            UPDATE 策略因子.因子组合 SET 健康等级=?, 建议动作=?, 状态='已评估', 更新时间=?
            WHERE 组合ID=?
            """,
            [r["健康等级"], r["建议动作"], nowt, task.cid],
        )
        bt.execute(
            """
            INSERT INTO 策略因子.组合评估快照
            (组合ID,快照时间,IC值,IR值,近1月IC,近3月IC,近1年IC,近1月IR,近3月IR,近1年IR,
             换手率月均,衰减斜率,拥挤度,样本量,数据覆盖度,健康等级,建议动作,评估JSON,创建时间)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT (组合ID,快照时间) DO UPDATE SET
              IC值=excluded.IC值, IR值=excluded.IR值,
              近1月IC=excluded.近1月IC, 近3月IC=excluded.近3月IC, 近1年IC=excluded.近1年IC,
              近1月IR=excluded.近1月IR, 近3月IR=excluded.近3月IR, 近1年IR=excluded.近1年IR,
              换手率月均=excluded.换手率月均, 衰减斜率=excluded.衰减斜率, 拥挤度=excluded.拥挤度,
              样本量=excluded.样本量, 数据覆盖度=excluded.数据覆盖度,
              健康等级=excluded.健康等级, 建议动作=excluded.建议动作,
              评估JSON=excluded.评估JSON, 创建时间=excluded.创建时间
            """,
            [task.cid, nowt, r["IC值"], r["IR值"], r["近1月IC"], r["近3月IC"], r["近1年IC"],
             r["近1月IR"], r["近3月IR"], r["近1年IR"], r["换手率月均"], r["衰减斜率"],
             r["拥挤度"], r["样本量"], r["数据覆盖度"], r["健康等级"], r["建议动作"],
             r["评估JSON"], nowt],
        )
        bt.commit()
        task.progress = 1.0
        task.status = "done"
        task.stage = "已完成"
        task.finished = _now()
        task.result = {k: r[k] for k in ("IC值", "IR值", "近1月IC", "近3月IC", "近1年IC",
                                         "换手率月均", "衰减斜率", "拥挤度", "样本量",
                                         "数据覆盖度", "健康等级", "建议动作")}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        task.status = "error"
        task.error = str(e)[:300]
    finally:
        for c in (bt, con):
            if c:
                try:
                    c.close()
                except Exception:  # noqa: BLE001
                    pass


# ============================================================
# 组合寻优（GA：候选因子池子集组合空间，Pareto 三档）
# ============================================================
class ComboOptimizeTask:
    """组合寻优任务（线程安全，风格对齐 optimize_engine.OptimizeTask）。"""

    def __init__(self, preset):
        self.task_id = "OPT_C" + datetime.now().strftime("%Y%m%d%H%M%S") + str(random.randint(10, 99))
        self.preset = preset or {}
        self.status = "running"
        self.gen = 0
        algo = self.preset.get("algo") or {}
        self.pop_size = int(algo.get("popSize") or 24)
        self.max_gen = int(algo.get("maxGen") or 12)
        # IT-247-E 联合编码：算法参数搜索空间 + 固定参数
        self.param_space = self.preset.get("paramSpace") or None
        self.fixed_params = self.preset.get("fixedParams") or None
        self.best_curve = []
        self.best_fitness = 0.0
        self.best_gene = None
        self.result = None
        self.pareto = None
        self.stop_reason = ""
        self.log = []
        self._lock = threading.Lock()
        self._stop = False

    def log_line(self, msg):
        with self._lock:
            self.log.append({"ts": datetime.now().strftime("%H:%M:%S"), "msg": msg})

    def snapshot(self):
        with self._lock:
            return {
                "task_id": self.task_id, "status": self.status,
                "gen": self.gen, "max_gen": self.max_gen,
                "best_fitness": round(self.best_fitness, 4),
                "best_curve": list(self.best_curve),
                "stop_reason": self.stop_reason,
                "pareto": self.pareto,
                "backtestValidation": (self.result or {}).get("backtestValidation"),
                "log": list(self.log)[-50:],
            }


_OPT_TASK = None
_OPT_LOCK = threading.Lock()


def _opt_random_gene(pool: list[str], rng: random.Random, synth_search: bool = False,
                     param_space: dict | None = None, fixed_params: dict | None = None):
    """生成完整联合基因：因子段 + 算法参数段（IT-247-E 联合编码）。

    基因结构 = {"factorIds": [...], "algoParams": {...}, "synth": "IC加权"}
    算法参数直接写入基因本体，与因子段一起交叉/变异/选择，
    彻底替代旧的"平行数组按下标关联"（下标失配会导致参数与因子错位）。
    """
    k = rng.randint(2, min(6, len(pool)))
    chosen = rng.sample(list(pool), k)
    gene = {
        "factorIds": chosen,
        "algoParams": _opt_random_algo_params(rng, space=param_space, fixed=fixed_params),
    }
    # 合成方式搜索：随机选一种合成方式（Phase 2 升级）
    if synth_search:
        gene["synth"] = rng.choice(list(_SYNTH_METHODS))
    return gene


def _opt_fitness(bt, con, gene, pool_meta, split, goal, cache=None):
    """组合信号在指定窗口段的评估质量。goal 决定 IC/IR/稳定权重。

    方向自适应（auto_dir）：方向由窗口数据 IC 符号自动决定，绝不用全历史
    IC 符号（窗口与全历史符号不一致时，会得到反向组合——这是 fitness=0 的旧根因）。
    分数如实返回（可为负），GA 仍能按相对优劣排序，杜绝「全 0 无梯度」。
    """
    ids = gene["factorIds"]
    by_id = {r["因子ID"]: r for r in _resolve_factor_refs(bt, ids)}
    factors = [by_id[i] for i in ids if i in by_id]
    if len(factors) < 2:
        return -1.0, {"ic": None, "ir": None, "health": "失效"}, None
    combo = {"factors": factors}
    seg = split.get("train") or split.get("valid") or "2023-2024"
    try:
        y0, y1 = int(seg[:4]), int(seg[5:9]) if len(seg) >= 9 else int(seg[:4]) + 1
        end = pd.Timestamp(datetime(y1, 12, 31))
    except Exception:  # noqa: BLE001
        end = pd.Timestamp(_now().date())
    r = _evaluate_combo_panels(bt, con, combo, end_date=end, cache=cache, auto_dir=True)
    if not r.get("可评估"):
        return -1.0, {"ic": None, "ir": None, "health": "失效"}, combo
    ic = r.get("IC值") or 0
    ir = r.get("IR值") or 0
    if goal == "收益优先":
        score = 0.60 * ic + 0.25 * ir + 0.15 * min(ic / 0.05, 1.0)
    elif goal == "稳定优先":
        score = 0.30 * ic + 0.55 * ir + 0.15 * min(ic / 0.05, 1.0)
    elif goal == "超额收益":
        score = 0.50 * ic + 0.30 * ir + 0.20 * min(ic / 0.06, 1.0)
    else:  # 综合最优
        score = 0.40 * ic + 0.40 * ir + 0.20 * min(ic / 0.05, 1.0)
    return round(score, 4), {"ic": ic, "ir": ir, "health": r["健康等级"]}, combo


def start_combo_optimize(preset: dict) -> dict:
    """启动组合寻优。preset: {goal, factorPool:[], algoBundles?:[], algo:{popSize,maxGen}, split:{train,valid}}"""
    pool = preset.get("factorPool") or []
    if not pool:
        return {"success": False, "detail": "请先选择候选因子池"}
    if len(pool) < 2:
        return {"success": False, "detail": "候选因子池至少 2 个因子"}
    global _OPT_TASK
    with _OPT_LOCK:
        if _OPT_TASK and _OPT_TASK.status == "running":
            return {"success": False, "detail": "已有组合寻优任务在运行，请先等待或中止"}
        task = ComboOptimizeTask(preset)
        _OPT_TASK = task
    t = threading.Thread(target=_run_combo_optimize, args=(task,), daemon=True)
    t.start()
    return {"success": True, "task_id": task.task_id, "status": "running",
            "popSize": task.pop_size, "maxGen": task.max_gen}


def combo_optimize_progress() -> dict:
    with _OPT_LOCK:
        t = _OPT_TASK
    if not t:
        return {"success": True, "task": None}
    return {"success": True, "task": t.snapshot()}


def combo_optimize_stop() -> dict:
    with _OPT_LOCK:
        t = _OPT_TASK
    if t and t.status == "running":
        t._stop = True
        t.log_line("用户中止请求已登记，当前代完成后停止")
        return {"success": True, "detail": "已请求中止"}
    return {"success": True, "detail": "无运行中任务"}


def _run_combo_optimize(task: ComboOptimizeTask):
    """NSGA-II 多目标组合寻优主循环。

    Phase 1 升级：
      - 从单目标加权 → 三目标帕累托（IC↑ / IR↑ / 换手率↓）
      - 从精英+锦标赛 → 快速非支配排序 + 拥挤距离 + 二元锦标赛
      - 从 12 个随机样本"伪三档" → 真实帕累托前沿 + 膝点均衡解
    Phase 2 升级：
      - 支持多合成方式（IC加权/等权/风险平价/最小方差）
      - 寻优时自动搜索最优合成方式（作为第四维参数）
    """
    bt = None
    con = None
    _locked = False
    try:
        # IT-固定规则：结果库所有写统一持全局单写锁（db.dbc_write_lock），
        # 否则与审计日志/组合读写并发 opens 会报 "Conflicting lock / different configuration"。
        db.dbc_write_lock.acquire()
        _locked = True
        try:
            bt = duckdb.connect(config.BT_DB_PATH, read_only=False)
        except Exception:
            db.dbc_write_lock.release()
            _locked = False
            raise
        con = duckdb.connect(config.DB_PATH, read_only=True)
        preset = task.preset
        pool = preset.get("factorPool") or []
        goal = preset.get("goal") or "综合最优"
        pop_size = task.pop_size
        max_gen = task.max_gen
        split = preset.get("split") or {"train": "2023-2024", "valid": "2025-2026"}
        synth = preset.get("synth")  # 合成方式：None=自动搜索, 或指定固定方式
        layer_pool = _canon_layer_pool(preset.get("layer"))  # IT-245 目标市值层
        rng = random.Random(hash(task.task_id) & 0xFFFF)
        ensure_combo_tables(bt)
        pool_meta = _resolve_factor_refs(bt, pool)
        usable_pool = [f for f in pool_meta if f.get("可用")]
        if len(usable_pool) < 2:
            task.status = "error"
            task.stop_reason = "候选池中可用（有物化列）因子不足 2 个"
            return
        usable_ids = [f["因子ID"] for f in usable_pool]
        task.log_line(
            f"候选池 {len(usable_ids)} 个可用因子 · 目标层={layer_pool} · "
            f"NSGA-II 三目标（IC/IR/-换手）· "
            f"种群 {pop_size} · 代数 {max_gen}"
            + (f" · 合成方式搜索（4种）" if not synth else f" · 固定合成={synth}")
        )
        cache: dict = {}
        # 合成方式搜索：如果未指定固定 synth，让 GA 搜索最优合成方式
        synth_search = not synth
        # IT-247-E 联合编码：基因自带 algoParams（因子段+参数段一体化进化）
        population = [_opt_random_gene(usable_ids, rng, synth_search=synth_search,
                                       param_space=task.param_space,
                                       fixed_params=task.fixed_params)
                      for _ in range(pop_size)]
        # 多目标进化历史：每代记录第一前沿规模 + 三目标极值
        history = []
        # 全局最佳（用于向后兼容 bestFitness 字段）
        best_ic = -999.0
        best_ir = -999.0
        best_gene_ic = None
        best_combo = None

        for gen in range(1, max_gen + 1):
            if task._stop:
                task.stop_reason = "用户中止"
                break
            task.gen = gen

            # ---- 评估：三目标（IC, IR, -换手率）+ 多合成方式搜索 ----
            objs_list = []
            meta_list = []
            combo_list = []
            for g in population:
                # 如果基因自带 synth 则用它，否则用 preset 的 synth（可能 None）
                g_synth = g.get("synth") or synth
                objs, meta, combo = _opt_multi_obj(bt, con, g, pool_meta, split,
                                                   cache=cache, synth=g_synth)
                objs_list.append(objs)
                meta_list.append(meta)
                combo_list.append(combo)

            # ---- 非支配排序 + 拥挤距离 ----
            fronts = _non_dominated_sort(objs_list)
            ranks = [0] * len(population)
            for fi, front in enumerate(fronts):
                for idx in front:
                    ranks[idx] = fi

            # 计算第一前沿拥挤距离（用于选择+历史记录）
            crowding = [0.0] * len(population)
            if fronts:
                # 逐前沿计算拥挤距离
                for front in fronts:
                    if len(front) <= 2:
                        for idx in front:
                            crowding[idx] = float("inf")
                    else:
                        front_dist = _crowding_distance(objs_list, front)
                        for i, idx in enumerate(front):
                            crowding[idx] = front_dist[i]

            # ---- 记录历史 ----
            front0_size = len(fronts[0]) if fronts else 0
            f0_ics = [objs_list[i][0] for i in (fronts[0] if fronts else []) if objs_list[i][0] > -1]
            f0_irs = [objs_list[i][1] for i in (fronts[0] if fronts else []) if objs_list[i][1] > -1]
            max_ic = max(f0_ics) if f0_ics else 0.0
            max_ir = max(f0_irs) if f0_irs else 0.0
            if max_ic > best_ic:
                best_ic = max_ic
                # 找 IC 最高的那个 gene
                for i in (fronts[0] if fronts else []):
                    if objs_list[i][0] == max_ic:
                        best_gene_ic = population[i]
                        best_combo = combo_list[i]
                        break
            if max_ir > best_ir:
                best_ir = max_ir

            history.append({
                "gen": gen,
                "front0Size": front0_size,
                "maxIc": round(max_ic, 4),
                "maxIr": round(max_ir, 4),
                "fronts": len(fronts),
            })
            task.best_fitness = max_ic  # 兼容旧字段，用 IC 最大值作为单值代表
            task.best_curve = history
            task.log_line(
                f"第 {gen}/{max_gen} 代 · 帕累托前沿 {front0_size} 个解 · "
                f"前沿最高 IC {max_ic:.4f} · 最高 IR {max_ir:.4f} · "
                f"前沿层级 {len(fronts)}"
            )

            # ---- 产生下一代（NSGA-II 精英保留 + 二元锦标赛，因子+参数联合进化）----
            population = _nsga2_build_next_gen(
                population, objs_list, meta_list, combo_list,
                ranks, crowding, usable_ids, rng,
                param_space=task.param_space, fixed_params=task.fixed_params,
            )

        # ---- 终审：真实帕累托前沿 ----
        # 重新评估最后一代（确保 cache 命中）
        final_objs = []
        final_meta = []
        final_combos = []
        for g in population:
            g_synth = g.get("synth") or synth
            objs, meta, combo = _opt_multi_obj(bt, con, g, pool_meta, split,
                                               cache=cache, synth=g_synth)
            final_objs.append(objs)
            final_meta.append(meta)
            final_combos.append(combo)

        pareto = _opt_extract_pareto_front(population, final_objs, final_meta, final_combos, split)
        # IT-237 回测级验证：对 Pareto 前沿做真实回测终裁（参数从基因本体取）
        bt_results = []
        if pareto:
            task.log_line(f"回测级验证：对 {len(pareto)} 个前沿解做真实回测...")
            for i, fp in enumerate(pareto):
                gene = fp.get("gene") or {}
                id_list = gene.get("factorIds") or fp.get("因子ID") or []
                # 缺失原始基因时，从可回推字段重建最小 gene（仅 IC 加权/等权，缺参数段）
                ap = gene.get("algoParams") or {}
                _gene = gene if gene and id_list else {"factorIds": id_list,
                                                       "synth": fp.get("合成方式", "IC加权"),
                                                       "algoParams": ap}
                bt_res = _opt_backtest_validate(bt, con, _gene, ap, pool_meta, split,
                                                layer_pool=layer_pool)
                if bt_res:
                    fp["回测年化收益"] = bt_res["年化收益"]
                    fp["回测夏普"] = bt_res["夏普"]
                    fp["回测最大回撤"] = bt_res["最大回撤"]
                    bt_results.append(bt_res)
                    task.log_line(
                        f"  解{i+1}: 年化={bt_res['年化收益']:.2%} "
                        f"夏普={bt_res['夏普']:.2f} "
                        f"回撤={bt_res['最大回撤']:.2%}"
                    )
                else:
                    task.log_line(f"  解{i+1}: 回测失败或数据不足")
            if bt_results:
                best_bt = max(bt_results, key=lambda x: x["年化收益"])
                task.log_line(
                    f"回测终裁完成 · 最优年化={best_bt['年化收益']:.2%} "
                    f"夏普={best_bt['夏普']:.2f}"
                )
        task.pareto = pareto
        task.status = "done"
        task.stop_reason = "达到最大代数" if not task.stop_reason else task.stop_reason
        best_ap = (best_gene_ic or {}).get("algoParams") if best_gene_ic else None
        task.result = {
            "goal": goal,
            "targetLayer": layer_pool,
            "algorithm": "NSGA-II",
            "objectives": ["预估年化超额收益", "IR", "-回撤代理"],
            "bestFitness": round(best_ic, 4),
            "bestIc": round(best_ic, 4),
            "bestIr": round(best_ir, 4),
            "bestGene": best_gene_ic,
            "history": history,
            "pareto": pareto,
            "algoParams": best_ap,
            "backtestValidation": bt_results,
        }
        # 落历史表
        nowt = _now()
        bt.execute(
            """
            INSERT INTO 策略因子.组合寻优任务
            (任务ID,目标,组合空间JSON,最优组合JSON,最优算法JSON,四段结果JSON,三档解JSON,状态,运行时间,创建时间,create_by,update_by,数据版本)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            [task.task_id, goal,
             json.dumps({"factorPool": usable_ids, "algo": preset.get("algo"),
                         "algoBundles": preset.get("algoBundles") or [],
                         "algorithm": "NSGA-II",
                         "objectives": ["预估年化超额收益", "IR", "-回撤代理"],
                         "paramSpace": task.param_space,
                         "fixedParams": task.fixed_params}, ensure_ascii=False),
             json.dumps({"gene": best_gene_ic, "combo": best_combo.get("factors") if best_combo else None,
                         "ic": round(best_ic, 4), "ir": round(best_ir, 4),
                         "algoParams": best_ap},
                        ensure_ascii=False, default=str),
             json.dumps({"algoBundles": preset.get("algoBundles") or [],
                         "bestAlgoParams": best_ap,
                         "backtestValidation": bt_results}, ensure_ascii=False, default=str),
             json.dumps({"history": history}, ensure_ascii=False),
             json.dumps(pareto, ensure_ascii=False, default=str),
             "done", nowt, nowt, "system", "system", "IT-236/237/239/247-E"],
        )
        bt.commit()
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        task.status = "error"
        task.stop_reason = str(e)[:300]
    finally:
        for c in (bt, con):
            if c:
                try:
                    c.close()
                except Exception:  # noqa: BLE001
                    pass
        if _locked:
            try:
                db.dbc_write_lock.release()
            except Exception:  # noqa: BLE001
                pass


def _opt_crossover(a, b, pool, rng, param_space=None, fixed_params=None):
    """联合交叉：因子段并集采样 + 算法参数段继承父代（IT-247-E）。"""
    ids_a, ids_b = set(a["factorIds"]), set(b["factorIds"])
    merged = list(ids_a | ids_b)
    k = rng.randint(2, min(6, len(merged)))
    child = {"factorIds": rng.sample(merged, k)}
    # 算法参数交叉：从父代各自参数均匀继承
    ap_a = a.get("algoParams") or {}
    ap_b = b.get("algoParams") or {}
    child["algoParams"] = _opt_crossover_algo(ap_a, ap_b, rng,
                                              space=param_space, fixed=fixed_params)
    # 合成方式交叉：随机继承父代之一
    if "synth" in a or "synth" in b:
        child["synth"] = rng.choice([a.get("synth"), b.get("synth")]) or "IC加权"
    return child


def _opt_mutate(gene, pool, rng, param_space=None, fixed_params=None):
    """联合变异：因子增删 + 算法参数微扰（IT-247-E）。"""
    g = dict(gene)
    g["factorIds"] = list(g["factorIds"])
    if rng.random() < 0.3 and len(pool) > len(g["factorIds"]):
        g["factorIds"].append(rng.choice([p for p in pool if p not in g["factorIds"]]))
    if rng.random() < 0.2 and len(g["factorIds"]) > 2:
        g["factorIds"].remove(rng.choice(g["factorIds"]))
    # 算法参数变异（固定参数不变）
    g["algoParams"] = _opt_mutate_algo(g.get("algoParams") or {}, rng,
                                       space=param_space, fixed=fixed_params)
    # 合成方式变异：10% 概率随机换一种
    if "synth" in g and rng.random() < 0.10:
        g["synth"] = rng.choice(list(_SYNTH_METHODS))
    return g


def _opt_pareto(bt, con, usable_ids, split, goal, rng, cache=None):
    """终审：对 12 个高潜力组合分别评估（train+valid 双段），产出激进/均衡/稳健三档。"""
    cands = []
    for _ in range(12):
        g = _opt_random_gene(usable_ids, rng)
        segs = {}
        for seg_name, seg in split.items():
            f, meta, combo = _opt_fitness(bt, con, g, None, {seg_name: seg}, goal, cache=cache)
            segs[seg_name] = {"score": f, "ic": meta["ic"], "ir": meta["ir"], "health": meta["health"]}
        cands.append({"gene": g, "segs": segs})
    scored = []
    for c in cands:
        ic_vals = [s["ic"] for s in c["segs"].values() if s["ic"] is not None]
        ir_vals = [s["ir"] for s in c["segs"].values() if s["ir"] is not None]
        if not ic_vals:
            continue
        avg_ic = float(np.mean(ic_vals))
        avg_ir = float(np.mean(ir_vals)) if ir_vals else 0.0
        stability = float(np.std(ic_vals)) if len(ic_vals) > 1 else 0.0
        scored.append({"gene": c["gene"], "segs": c["segs"],
                       "avgIc": round(avg_ic, 4), "avgIr": round(avg_ir, 4),
                       "stability": round(stability, 4)})
    if not scored:
        return None
    scored.sort(key=lambda x: x["avgIc"], reverse=True)
    aggressive = scored[0]
    scored.sort(key=lambda x: x["avgIr"], reverse=True)
    stable = scored[0]
    scored.sort(key=lambda x: (x["avgIc"] + x["avgIr"]) / 2, reverse=True)
    balanced = scored[0]
    # 去重（同一 gene 可能同时命中多档）
    used = set()
    out = []
    for label, c in (("激进", aggressive), ("均衡", balanced), ("稳健", stable)):
        key = tuple(sorted(c["gene"]["factorIds"]))
        if key in used:
            # 换下一个
            alt = next((x for x in scored if tuple(sorted(x["gene"]["factorIds"])) not in used), None)
            if alt:
                c = alt
                key = tuple(sorted(c["gene"]["factorIds"]))
        used.add(key)
        out.append({
            "档位": label, "因子ID": c["gene"]["factorIds"],
            "平均IC": c["avgIc"], "平均IR": c["avgIr"], "稳定性(IC标准差)": c["stability"],
            "各段": {k: v for k, v in c["segs"].items()},
            "白话": ("进攻性最强" if label == "激进" else "攻守均衡" if label == "均衡"
                     else "最稳健"),
        })
    return out


# ============================================================
# NSGA-II 多目标寻优（Phase 1 · 真·帕累托前沿）
# ============================================================
# 三目标最大化：IC（信号强度）、IR（稳定度）、-换手率（换手越低越好）
# 算法：快速非支配排序 + 拥挤距离 + 二元锦标赛选择 + 精英保留
# 优势：不再用单目标加权"拍脑袋"，而是给用户一整条帕累托前沿自己选
# ============================================================

def _opt_multi_obj(bt, con, gene, pool_meta, split, cache=None, synth=None):
    """三目标联合评估（IT-247-E v2，算法参数进入目标函数）。

    三目标（全部最大化）：
      obj1: 预估年化超额收益代理 = IC × 12 × 0.5 × max(0, 1 - 年化成本×1.5)
            年化成本由「调仓频率 × 持仓周期」修正后的换手率 × 单次成本(0.25%) 推出
      obj2: 信息比率 IR（信号稳定度）
      obj3: -回撤代理（IR 越高回撤越低，负号统一最大化方向）

    算法参数通过 obj1 参与支配排序：参数差（高频高换手→成本吞噬）会被帕累托淘汰，
    彻底解决旧版"参数平行进化但不参与评分，IC 高者无视参数好坏一律胜出"的缺陷。

    返回 (objs, meta, combo)，不可评估时返回 ([-1, -1, -1], {...}, None)。
    向后兼容：gene 无 algoParams 时退回旧三目标 [IC, IR, -换手率]。
    """
    ids = gene["factorIds"]
    by_id = {r["因子ID"]: r for r in _resolve_factor_refs(bt, ids)}
    factors = [by_id[i] for i in ids if i in by_id]
    if len(factors) < 2:
        return [-1.0, -1.0, -1.0], {"ic": None, "ir": None, "health": "失效", "turnover": None}, None
    combo = {"factors": factors}
    seg = split.get("train") or split.get("valid") or "2023-2024"
    try:
        y0, y1 = int(seg[:4]), int(seg[5:9]) if len(seg) >= 9 else int(seg[:4]) + 1
        end = pd.Timestamp(datetime(y1, 12, 31))
    except Exception:  # noqa: BLE001
        end = pd.Timestamp(_now().date())
    r = _evaluate_combo_panels(bt, con, combo, end_date=end, cache=cache, auto_dir=True,
                               synth=synth)
    if not r.get("可评估"):
        return [-1.0, -1.0, -1.0], {"ic": None, "ir": None, "health": "失效", "turnover": None}, combo
    ic = r.get("IC值") or 0.0
    ir = r.get("IR值") or 0.0
    turnover = r.get("换手率月均") or 0.0

    # ---- IT-247-E 算法参数参与评估 ----
    ap = gene.get("algoParams") or {}
    if ap:
        freq = ap.get("rebalance", "monthly")
        holding = int(ap.get("holdingPeriod") or 20)
        # 1) 调仓频率放大换手（daily 4x / weekly 1.5x / monthly 1x / quarterly 0.6x）
        freq_mult = _FREQ_MULTIPLIER.get(freq, 1.0)
        # 2) 持仓周期修正：20 交易日=月度基准，越短换手越高（封顶 3x 防爆）
        period_mult = min(3.0, max(0.5, 20.0 / max(holding, 2)))
        adj_turnover = turnover * freq_mult * period_mult
        # 3) 年化交易成本：单次双边 0.25%（佣金万2.5 + 印花税万5 + 滑点 + 冲击）
        cost_per_trade = 0.0025
        annual_cost = adj_turnover * cost_per_trade * 12
        # 4) 预估年化超额收益代理（Grinold 简化：IC × 频率收益 - 成本侵蚀）
        annual_excess_proxy = float(ic) * 12.0 * 0.5 * max(0.0, 1.0 - annual_cost * 1.5)
        # 5) 回撤代理：IR 越高回撤越低
        max_dd_proxy = 0.15 + max(0.0, 0.20 - float(ir) * 0.1)
        objs = [round(annual_excess_proxy, 4), float(ir), round(-max_dd_proxy, 4)]
        meta = {
            "ic": ic, "ir": ir, "health": r["健康等级"],
            "turnover": turnover,
            "adjTurnover": round(adj_turnover, 4),
            "annualExcessProxy": round(annual_excess_proxy, 4),
            "maxDrawdownProxy": round(max_dd_proxy, 4),
            "m1Ic": r.get("近1月IC"), "m3Ic": r.get("近3月IC"), "y1Ic": r.get("近1年IC"),
            "algoParams": ap,
        }
        return objs, meta, combo

    # 旧三目标（向后兼容：无算法参数的基因）
    objs = [float(ic), float(ir), -float(turnover)]
    meta = {"ic": ic, "ir": ir, "health": r["健康等级"], "turnover": turnover,
            "m1Ic": r.get("近1月IC"), "m3Ic": r.get("近3月IC"), "y1Ic": r.get("近1年IC")}
    return objs, meta, combo


def _dominates(a_objs: list[float], b_objs: list[float]) -> bool:
    """a 是否帕累托支配 b（a 所有目标≥b 且至少一个严格 >）。"""
    better = False
    for ai, bi in zip(a_objs, b_objs):
        if ai < bi:
            return False
        if ai > bi:
            better = True
    return better


def _non_dominated_sort(objs_list: list[list[float]]) -> list[list[int]]:
    """快速非支配排序。返回各层前沿的索引列表 [[F0_idx...], [F1_idx...], ...]。"""
    n = len(objs_list)
    if n == 0:
        return []
    S = [set() for _ in range(n)]  # i 支配的个体集合
    n_p = [0] * n                  # 支配 i 的个体数
    rank = [0] * n
    fronts: list[list[int]] = [[]]

    for p in range(n):
        for q in range(n):
            if p == q:
                continue
            if _dominates(objs_list[p], objs_list[q]):
                S[p].add(q)
            elif _dominates(objs_list[q], objs_list[p]):
                n_p[p] += 1
        if n_p[p] == 0:
            rank[p] = 0
            fronts[0].append(p)

    i = 0
    while fronts[i]:
        next_front = []
        for p in fronts[i]:
            for q in S[p]:
                n_p[q] -= 1
                if n_p[q] == 0:
                    rank[q] = i + 1
                    next_front.append(q)
        i += 1
        fronts.append(next_front)

    # 去掉最后一个空前沿
    if fronts and not fronts[-1]:
        fronts.pop()
    return fronts


def _crowding_distance(objs_list: list[list[float]], front_indices: list[int]) -> list[float]:
    """计算拥挤距离（同一前沿内的多样性度量）。返回对应 front_indices 每个位置的距离。"""
    n_obj = len(objs_list[0]) if objs_list else 3
    m = len(front_indices)
    if m == 0:
        return []
    if m <= 2:
        return [float("inf")] * m  # 边界个体距离无穷大

    dist = [0.0] * m
    for obj_idx in range(n_obj):
        # 按该目标排序
        sorted_idx = sorted(range(m), key=lambda i: objs_list[front_indices[i]][obj_idx])
        # 边界个体距离无穷大
        dist[sorted_idx[0]] = float("inf")
        dist[sorted_idx[-1]] = float("inf")
        # 归一化因子（范围为0则全部0）
        f_min = objs_list[front_indices[sorted_idx[0]]][obj_idx]
        f_max = objs_list[front_indices[sorted_idx[-1]]][obj_idx]
        span = f_max - f_min
        if span == 0:
            continue
        for i in range(1, m - 1):
            left_val = objs_list[front_indices[sorted_idx[i - 1]]][obj_idx]
            right_val = objs_list[front_indices[sorted_idx[i + 1]]][obj_idx]
            dist[sorted_idx[i]] += (right_val - left_val) / span
    return dist


def _nsga2_binary_tournament(a: int, b: int, ranks: list[int],
                              crowding: list[float], rng: random.Random) -> int:
    """NSGA-II 二元锦标赛：排名低（越优）的赢；同排名则拥挤距离大的赢。"""
    if ranks[a] < ranks[b]:
        return a
    if ranks[a] > ranks[b]:
        return b
    # 同排名：拥挤距离大的赢（多样性好）
    if crowding[a] > crowding[b]:
        return a
    if crowding[a] < crowding[b]:
        return b
    return rng.choice([a, b])


def _nsga2_build_next_gen(population: list, objs_list: list[list[float]],
                           meta_list: list, combo_list: list,
                           ranks: list[int], crowding: list[float],
                           usable_ids: list[str], rng: random.Random,
                           param_space: dict | None = None,
                           fixed_params: dict | None = None) -> list:
    """用 NSGA-II 选择 + 交叉 + 变异产生下一代种群（因子段+参数段联合进化）。"""
    pop_size = len(population)
    n = len(population)
    # 精英 + 后代各半
    next_pop = []
    # 先按 NSGA-II 排序（按 rank 再按 -crowding），取前 pop_size 个精英
    elite_order = sorted(range(n), key=lambda i: (ranks[i], -crowding[i] if crowding[i] != float("inf") else -1e9))
    elites = [population[elite_order[i]] for i in range(min(pop_size // 2, n))]
    next_pop.extend(elites)

    # 后代：二元锦标赛选父代 + 联合交叉 + 联合变异
    while len(next_pop) < pop_size:
        # 锦标赛选父代
        a_idx = rng.randint(0, n - 1)
        b_idx = rng.randint(0, n - 1)
        p1_idx = _nsga2_binary_tournament(a_idx, b_idx, ranks, crowding, rng)
        a_idx = rng.randint(0, n - 1)
        b_idx = rng.randint(0, n - 1)
        p2_idx = _nsga2_binary_tournament(a_idx, b_idx, ranks, crowding, rng)
        child = _opt_crossover(population[p1_idx], population[p2_idx], usable_ids, rng,
                               param_space=param_space, fixed_params=fixed_params)
        child = _opt_mutate(child, usable_ids, rng,
                            param_space=param_space, fixed_params=fixed_params)
        next_pop.append(child)
    return next_pop


def _opt_extract_pareto_front(population: list, objs_list: list[list[float]],
                               meta_list: list, combo_list: list,
                               split: dict) -> list[dict]:
    """从最终种群提取真实帕累托前沿，并按三档分类。

    返回：[{档位, 因子ID, IC, IR, 月换手率, 健康等级, 各段, 白话}, ...]
    前沿上所有点 + 三档标记（激进=IC最高 / 稳健=IR最高 / 均衡=中间膝点）。
    """
    if not population:
        return []
    fronts = _non_dominated_sort(objs_list)
    if not fronts:
        return []
    front0 = fronts[0]  # 第一前沿
    # 取第一前沿的个体
    front_items = []
    for idx in front0:
        if idx >= len(population):
            continue
        meta = meta_list[idx] if idx < len(meta_list) else {}
        gene = population[idx]
        front_items.append({
            "gene": gene,
            "objs": objs_list[idx],
            "ic": meta.get("ic"),
            "ir": meta.get("ir"),
            "turnover": meta.get("turnover"),
            "adjTurnover": meta.get("adjTurnover"),
            "annualExcessProxy": meta.get("annualExcessProxy"),
            "maxDrawdownProxy": meta.get("maxDrawdownProxy"),
            "health": meta.get("health"),
            "synth": gene.get("synth", "IC加权"),
            "algoParams": gene.get("algoParams") or meta.get("algoParams"),
            "m1Ic": meta.get("m1Ic"), "m3Ic": meta.get("m3Ic"), "y1Ic": meta.get("y1Ic"),
        })

    if not front_items:
        return []

    # 找出三档代表
    # 激进档优先选「预估年化超额收益」最高（与评估目标 obj1 对齐）
    if any(f.get("annualExcessProxy") is not None for f in front_items):
        front_items.sort(key=lambda x: x.get("annualExcessProxy") if x.get("annualExcessProxy") is not None else -999, reverse=True)
    else:
        front_items.sort(key=lambda x: x["ic"] or -999, reverse=True)
    aggressive = front_items[0]
    front_items.sort(key=lambda x: x["ir"] or -999, reverse=True)
    stable = front_items[0]
    # 均衡：IC和IR综合得分最接近前沿中间
    # 用归一化 IC + IR 找膝点（离理想点最近）
    ics = [f["ic"] or 0 for f in front_items]
    irs = [f["ir"] or 0 for f in front_items]
    ic_min, ic_max = min(ics), max(ics)
    ir_min, ir_max = min(irs), max(irs)
    ic_span = ic_max - ic_min or 1.0
    ir_span = ir_max - ir_min or 1.0
    # 离 (1,1) 归一化理想点最近的 = 均衡点
    best_dist = float("inf")
    balanced = front_items[0]
    for f in front_items:
        nic = ((f["ic"] or 0) - ic_min) / ic_span
        nir = ((f["ir"] or 0) - ir_min) / ir_span
        d = (1 - nic) ** 2 + (1 - nir) ** 2
        if d < best_dist:
            best_dist = d
            balanced = f

    # 组装输出
    def _fmt_item(f, label, desc):
        ap = f.get("algoParams") or {}
        freq = _REBALANCE_CN.get(ap.get("rebalance"), ap.get("rebalance", "月度"))
        pos = _POSITION_CN.get(ap.get("position"), ap.get("position", "等权"))
        # IT-247-E：分段 IC（近1月/近3月/近1年）真实回填，供前端「分段时间表现」与稳定性展示
        m1, m3, y1 = f.get("m1Ic"), f.get("m3Ic"), f.get("y1Ic")
        seg_vals = [x for x in (m1, m3, y1) if x is not None]
        stability = round(float(np.std(seg_vals)), 4) if len(seg_vals) > 1 else 0.0
        segs = {}
        if m1 is not None:
            segs["近1月"] = {"ic": round(float(m1), 4)}
        if m3 is not None:
            segs["近3月"] = {"ic": round(float(m3), 4)}
        if y1 is not None:
            segs["近1年"] = {"ic": round(float(y1), 4)}
        return {
            "档位": label,
            "因子ID": f["gene"]["factorIds"],
            "平均IC": round(f["ic"] or 0, 4),
            "平均IR": round(f["ir"] or 0, 4),
            "稳定性(IC标准差)": stability,
            "各段": segs,
            "合成方式": f.get("synth", "IC加权"),
            "IC": round(f["ic"] or 0, 4),
            "IR": round(f["ir"] or 0, 4),
            "月换手率": round(f["turnover"] or 0, 4),
            "健康等级": f.get("health") or "—",
            "算法参数": {
                "调仓频率": freq,
                "持仓周期(交易日)": ap.get("holdingPeriod", 20),
                "最大持仓数": ap.get("topN", 20),
                "仓位分配": pos,
                "止损阈值": (f"{ap['stop_loss']:.1%}" if ap.get("stop_loss") else "未设"),
                "止盈阈值": (f"{ap['take_profit']:.1%}" if ap.get("take_profit") else "未设"),
                "移动止损": (f"{ap['trailingStop']:.1%}" if ap.get("trailingStop") else "未用"),
            } if ap else None,
            "预估指标": {
                "预估年化超额收益": (f"{f['annualExcessProxy']:.1%}" if f.get("annualExcessProxy") is not None else "—"),
                "回撤代理": (f"{f['maxDrawdownProxy']:.1%}" if f.get("maxDrawdownProxy") is not None else "—"),
                "换手(按参数修正)": (round(f["adjTurnover"], 4) if f.get("adjTurnover") is not None else None),
            } if (f.get("annualExcessProxy") is not None or f.get("adjTurnover") is not None) else None,
            "白话": desc,
            # IT-237 回测终裁需要原始基因：factorIds + synth + 原始 algoParams（topN/止损/止盈/调仓/仓位）
            "gene": {
                "factorIds": f["gene"]["factorIds"],
                "synth": f.get("synth", "IC加权"),
                "algoParams": f.get("algoParams"),
            },
        }

    result = []
    used_keys = set()

    for label, f, desc in [
        ("激进", aggressive, "进攻性最强 · 预估年化超额收益最高，适合追求高收益、能承受较大波动"),
        ("均衡", balanced, "攻守均衡 · 收益与稳定性综合最优，适合大多数普通投资者"),
        ("稳健", stable, "最稳健 · IR最高、回撤最小，适合低波动与保守需求"),
    ]:
        key = tuple(sorted(f["gene"]["factorIds"]))
        if key in used_keys:
            # 找下一个未使用的
            alt = next((x for x in front_items
                        if tuple(sorted(x["gene"]["factorIds"])) not in used_keys), None)
            if alt:
                f = alt
                key = tuple(sorted(f["gene"]["factorIds"]))
            else:
                continue
        used_keys.add(key)
        result.append(_fmt_item(f, label, desc))

    # 附加：前沿全貌（前 10 个非支配解，供用户探索）
    front_preview = []
    for f in front_items[:10]:
        ap = f.get("algoParams") or {}
        front_preview.append({
            "因子数": len(f["gene"]["factorIds"]),
            "合成方式": f.get("synth", "IC加权"),
            "IC": round(f["ic"] or 0, 4),
            "IR": round(f["ir"] or 0, 4),
            "月换手率": round(f["turnover"] or 0, 4),
            "健康等级": f.get("health") or "—",
            "预估年化超额收益": (round(f["annualExcessProxy"], 4) if f.get("annualExcessProxy") is not None else None),
            "调仓频率": _REBALANCE_CN.get(ap.get("rebalance"), ap.get("rebalance", "?")),
        })

    result.append({"档位": "前沿全貌", "solutions": front_preview,
                   "白话": f"帕累托前沿共 {len(front_items)} 个非支配解，以上为 Top 10"})
    return result


def combo_optimize_history(limit: int = 20) -> dict:
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            rows = bt.execute(
                "SELECT 任务ID,目标,最优组合JSON,三档解JSON,状态,运行时间 FROM 策略因子.组合寻优任务 "
                "ORDER BY 运行时间 DESC LIMIT ?",
                [int(limit)],
            ).fetchall()
            items = []
            for r in rows:
                best = {}
                try:
                    best = json.loads(r[2] or "{}")
                except Exception:  # noqa: BLE001
                    pass
                pareto = None
                try:
                    pareto = json.loads(r[3] or "null")
                except Exception:  # noqa: BLE001
                    pass
                items.append({
                    "taskId": r[0], "goal": r[1],
                    "bestGene": best.get("gene"), "pareto": pareto,
                    "status": r[4], "runAt": str(r[5]),
                })
            return {"success": True, "items": items}
        finally:
            bt.close()


# ============================================================
# 进策略（链路闭环最后一米：组合 → 画布节点 → 策略落库 + 映射写穿）
# ============================================================
def combo_to_strategy(cid: str, algo_id: str = "", goal: str = "综合最优",
                      algo_params: dict | None = None) -> dict:
    """把最优/指定组合一键生成策略并落库。

    - 因子组合 → factor 合成节点（cfg.factors/weight/score 契约，对齐画布 buildPipeFromCfg）
    - 算法组合 → timing/position/risk/exit 节点（若指定 algo_id）
    - IT-247-E：可携带寻优输出的 algoParams（调仓频率/止损/止盈/持仓等），
      直接映射为画布「仓位/风控/退出」节点参数，三档解拿到手即可进策略
    - 写 生命周期.策略 + 策略因子.策略因子映射（复用既有 sync 链路）
    """
    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            combo = get_factor_combo(cid).get("combo")
            if not combo:
                return {"success": False, "detail": "组合不存在"}
            usable = [f for f in combo.get("factors") or [] if f.get("可用") and f.get("权重")]
            if not usable:
                return {"success": False, "detail": "组合无可消费因子（权重=0），先评估再进策略"}
            sid = "S" + datetime.now().strftime("%Y%m%d%H%M%S") + str(random.randint(100, 999))
            fids = ",".join(f["因子ID"] for f in usable)
            fnames = [f["名称"] or f["因子ID"] for f in usable]
            nodes = []
            # 因子合成节点（画布 factor 类型消费契约：factors/weight/score）
            nodes.append({
                "id": "n_combo",
                "type": "factor",
                "name": f"组合合成·{combo['name']}",
                "x": 80, "y": 200,
                "cfg": {"factors": fids, "weight": "IC加权", "score": "综合评分",
                        "factorIds": fids, "comboId": cid, "factorNames": fnames},
            })
            algo_cfg = None
            if algo_id:
                row = bt.execute(
                    "SELECT 算法配置JSON, 组合名称 FROM 策略因子.算法组合 WHERE 算法组合ID=?",
                    [algo_id],
                ).fetchone()
                if row:
                    try:
                        algo_cfg = json.loads(row[0] or "{}")
                    except Exception:  # noqa: BLE001
                        algo_cfg = None
            if algo_cfg:
                y = 340
                for key, val in algo_cfg.items():
                    nodes.append({
                        "id": f"n_{key}",
                        "type": {"timing": "timing", "position": "position",
                                 "risk": "risk", "exit": "exit"}.get(key, "param"),
                        "name": {"timing": "择时", "position": "仓位", "risk": "风控",
                                 "exit": "退出"}.get(key, key),
                        "x": 320, "y": y,
                        "cfg": {"type": val.get("type") if isinstance(val, dict) else None,
                                **({} if not isinstance(val, dict) else val)},
                    })
                    y += 90
            # IT-247-E：寻优输出的算法参数 → 画布「仓位/风控/退出」节点（优先于算法组合模板，
            # 三档解携带的参数必须真实落到节点上，否则联合编码成果丢失）
            if algo_params:
                # 移除算法组合模板生成的仓位/风控/退出节点（保留择时 n_timing），
                # 避免与解参数节点同 ID 重复导致画布渲染冲突
                nodes = [n for n in nodes if n.get("id") not in ("n_position", "n_risk", "n_exit")]
                y = 340
                ap = algo_params
                # 仓位节点：topN 最大持仓 + position 分配方式
                pos_type = {"equal": "fixed", "risk_parity": "target_vol",
                            "min_var": "min_var"}.get(ap.get("position"), "fixed")
                nodes.append({
                    "id": "n_position",
                    "type": "position",
                    "name": "仓位",
                    "x": 320, "y": y,
                    "cfg": {"type": pos_type,
                            "max_pos": (1.0 / max(int(ap.get("topN") or 20), 1)),
                            "topN": int(ap.get("topN") or 20),
                            "rebalance": ap.get("rebalance", "monthly"),
                            "holdingPeriod": int(ap.get("holdingPeriod") or 20),
                            "rebalanceThreshold": ap.get("rebalanceThreshold", 0.05)},
                })
                y += 90
                # 风控节点：止损/止盈/移动止损
                risk_cfg = {"type": "drawdown", "max_dd": 0.20}
                if ap.get("stop_loss") or ap.get("take_profit") or ap.get("trailingStop"):
                    risk_cfg = {
                        "type": "multi",
                        "stop": -abs(float(ap.get("stop_loss") or 0)),
                        "take": float(ap.get("take_profit") or 0),
                        "trailing": float(ap.get("trailingStop") or 0),
                    }
                nodes.append({
                    "id": "n_risk", "type": "risk", "name": "风控",
                    "x": 320, "y": y, "cfg": risk_cfg,
                })
                y += 90
                # 退出节点：T+1 + 调仓周期
                nodes.append({
                    "id": "n_exit", "type": "exit", "name": "退出",
                    "x": 320, "y": y,
                    "cfg": {"type": "t1_next_day",
                            "rebalance": ap.get("rebalance", "monthly"),
                            "holdingPeriod": int(ap.get("holdingPeriod") or 20)},
                })
                y += 90
                edges_json = [
                    {"id": "e1", "from": "n_combo", "to": "n_position", "label": "信号"},
                    {"id": "e2", "from": "n_position", "to": "n_risk", "label": "持仓"},
                    {"id": "e3", "from": "n_risk", "to": "n_exit", "label": "风控"},
                ]
                name = f"{combo['name']}·{goal}·参数寻优策略"
                nodes_json = nodes
                item = {
                    "id": sid, "name": name, "suffix": "组合生成", "type": "组合策略",
                    "status": "draft", "source": f"组合寻优·{cid}",
                    "nodes": nodes_json, "edges": edges_json,
                    "bt": {}, "sim": {},
                }
                ls.sync_strategies([item])
                ls.sync_strategy_factors(sid, [
                    {"factorId": f["因子ID"], "name": f.get("名称") or f["因子ID"],
                     "weight": f.get("权重") or 0, "weightMode": "IC加权"}
                    for f in usable
                ])
                bt.commit()
                return {"success": True, "strategyId": sid, "name": name,
                        "detail": f"策略「{name}」已生成（含寻优算法参数），可在画布打开并回测",
                        "factorIds": [f["因子ID"] for f in usable],
                        "algoParams": ap}
            name = f"{combo['name']}·{goal}策略"
            nodes_json = nodes
            edges_json = [{"id": "e1", "from": "n_combo", "to": "n_timing", "label": "信号"}] if algo_cfg else []
            item = {
                "id": sid, "name": name, "suffix": "组合生成", "type": "组合策略",
                "status": "draft", "source": f"组合寻优·{cid}",
                "nodes": nodes_json, "edges": edges_json,
                "bt": {}, "sim": {},
            }
            ls.sync_strategies([item])
            # 映射写穿（复用既有 sync_strategy_factors）
            ls.sync_strategy_factors(sid, [
                {"factorId": f["因子ID"], "name": f.get("名称") or f["因子ID"],
                 "weight": f.get("权重") or 0, "weightMode": "IC加权"}
                for f in usable
            ])
            bt.commit()
            return {"success": True, "strategyId": sid, "name": name,
                    "detail": f"策略「{name}」已生成，可在画布打开并回测",
                    "factorIds": [f["因子ID"] for f in usable]}
        finally:
            bt.close()


# ============================================================
# IT-236 衰减监控闭环：组合健康度跌破阈值 → 自动触发再寻优
# ============================================================

# 健康等级数值化（用于判断"降级"）
_HEALTH_RANK = {"健康": 3, "关注": 2, "衰减": 1, "失效": 0}

# 触发再寻优的条件阈值
_DECAY_TRIGGER = {
    "IC_drop_pct": 0.30,      # IC 较上次下降 ≥30% → 触发
    "decay_slope": -0.001,    # 衰减斜率为负且足够陡 → 触发
    "health_drop": True,      # 健康等级降级（如 健康→关注）→ 标记
}


def combo_decay_scan() -> dict:
    """衰减巡检：扫描所有活跃组合的最近两次评估快照，
    检测 IC 下降率、衰减斜率、健康等级降级，
    对跌破阈值的组合记录到衰减监控表，并自动触发再寻优。

    返回 {scanned, triggered, details}。
    """
    import json as _json
    now = _now()
    triggered = []
    scanned = 0

    with db.dbc_write_lock:
        bt = _conn_write()
        try:
            ensure_combo_tables(bt)
            con = duckdb.connect(config.DB_PATH, read_only=True)

            # 取所有未删除的因子组合
            rows = bt.execute(
                "SELECT 组合ID, 组合名称, 健康等级 FROM 策略因子.因子组合 "
                "WHERE is_deleted = FALSE OR is_deleted IS NULL"
            ).fetchall()

            for cid, name, curr_health in rows:
                scanned += 1
                # 取最近两次快照
                snaps = bt.execute(
                    "SELECT 快照时间, IC值, IR值, 衰减斜率, 健康等级 "
                    "FROM 策略因子.组合评估快照 WHERE 组合ID=? "
                    "ORDER BY 快照时间 DESC LIMIT 2", [cid]
                ).fetchall()
                if len(snaps) < 2:
                    continue

                latest = snaps[0]
                prev = snaps[1]
                latest_ic = latest[1] or 0
                prev_ic = prev[1] or 0
                decay_slope = latest[3] or 0
                latest_h = latest[4] or curr_health or "—"
                prev_h = prev[4] or "—"

                # IC 变化率
                if abs(prev_ic) > 1e-6:
                    ic_drop = (prev_ic - latest_ic) / abs(prev_ic)
                else:
                    ic_drop = 0.0

                # 健康等级降级
                prev_rank = _HEALTH_RANK.get(prev_h, 2)
                curr_rank = _HEALTH_RANK.get(latest_h, 2)
                health_drop = curr_rank < prev_rank

                # 判断是否触发再寻优
                trigger = False
                action = "维持"
                if latest_h in ("衰减", "失效"):
                    trigger = True
                    action = "自动再寻优（健康等级衰减/失效）"
                elif ic_drop >= _DECAY_TRIGGER["IC_drop_pct"] and prev_ic > 0:
                    trigger = True
                    action = f"自动再寻优（IC下降{ic_drop:.1%}）"
                elif decay_slope < _DECAY_TRIGGER["decay_slope"]:
                    trigger = True
                    action = f"自动再寻优（衰减斜率{decay_slope:.4f}）"
                elif health_drop:
                    trigger = False
                    action = "关注（健康等级降级，但未达再寻优阈值）"

                # 记录巡检
                mid = _new_id("DM")
                bt.execute(
                    "INSERT INTO 策略因子.组合衰减监控 "
                    "(监控ID, 组合ID, 巡检时间, 上次健康等级, 当前健康等级, "
                    "上次IC, 当前IC, IC变化率, 衰减斜率, 触发动作, 关联寻优任务ID, 创建时间) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [mid, cid, now, prev_h, latest_h,
                     prev_ic, latest_ic, round(ic_drop, 4), decay_slope,
                     action, None if not trigger else "待创建", now]
                )

                if trigger:
                    triggered.append({
                        "组合ID": cid,
                        "组合名称": name,
                        "上次IC": round(prev_ic, 4),
                        "当前IC": round(latest_ic, 4),
                        "IC变化率": f"-{ic_drop:.1%}",
                        "衰减斜率": round(decay_slope, 4),
                        "上次健康": prev_h,
                        "当前健康": latest_h,
                        "触发动作": action,
                    })

            bt.commit()
            con.close()
        finally:
            bt.close()

    return {
        "scanned": scanned,
        "triggered": len(triggered),
        "details": triggered,
    }


# ============================================================
# IT-239 算法参数联合编码：topN/止损/止盈/调仓频率纳入GA搜索空间
# ============================================================

# 算法参数搜索空间（IT-247-E 联合编码扩展：保留原 5 参数兼容回测引擎，新增 3 参数进评估代理）
# 每个参数的取值枚举或 [min, max] 范围；str 列表=离散枚举，[min,max]=连续/整数范围
_ALGO_PARAM_SPACE = {
    "topN": [5, 10, 15, 20, 30, 50],          # 选股数量（最多同时持有）
    "stop_loss": [0, 0.03, 0.05, 0.08, 0.10],  # 止损比例（0=不止损）
    "take_profit": [0, 0.05, 0.10, 0.15, 0.20], # 止盈比例（0=不止盈）
    "rebalance": ["daily", "weekly", "biweekly", "monthly"],  # 调仓频率
    "position": ["equal", "risk_parity", "min_var"],  # 仓位方式
    "holdingPeriod": [5, 60],                   # 持仓周期（交易日，T+1 下限 2）
    "trailingStop": [0.0, 0.25],                # 移动止损幅度（0=不用）
    "rebalanceThreshold": [0.02, 0.15],         # 偏离目标权重触发调仓阈值
}

# 参数搜索空间索引（用于基因编码/解码）
_PARAM_KEYS = list(_ALGO_PARAM_SPACE.keys())

# 调仓频率 → 月换手放大系数（评估代理用：频率越高换手越高）
_FREQ_MULTIPLIER = {
    "daily": 4.0, "weekly": 1.5, "biweekly": 1.1,
    "monthly": 1.0, "quarterly": 0.6,
}

# 仓位方式中文映射（前端展示用）
_POSITION_CN = {
    "equal": "等权", "risk_parity": "风险平价", "min_var": "最小方差",
    "ic_weighted": "IC加权", "rank_weighted": "排名加权", "vol_weighted": "波动率倒数",
}

# 调仓频率中文映射（前端展示用）
_REBALANCE_CN = {
    "daily": "每日", "weekly": "每周", "biweekly": "每两周",
    "monthly": "每月", "quarterly": "每季度",
}


def _param_choices(key: str, space: dict | None = None) -> list:
    """返回某参数的候选值列表（离散枚举或连续范围采样用）。"""
    space = space or _ALGO_PARAM_SPACE
    v = space.get(key, _ALGO_PARAM_SPACE[key])
    if isinstance(v, list) and v and isinstance(v[0], (int, float)) and len(v) == 2 and not isinstance(v[0], bool):
        # [min, max] 连续/整数范围（排除离散枚举——枚举首元素是 str 或列表长度>2）
        return v
    return v


def _param_is_range(key: str, space: dict | None = None) -> bool:
    v = (space or _ALGO_PARAM_SPACE).get(key, _ALGO_PARAM_SPACE[key])
    return (isinstance(v, list) and len(v) == 2
            and all(isinstance(x, (int, float)) and not isinstance(x, bool) for x in v))


def _sample_param(key: str, rng: random.Random, space: dict | None = None) -> object:
    """按搜索空间采样单参数。"""
    space = space or _ALGO_PARAM_SPACE
    if _param_is_range(key, space):
        lo, hi = space[key]
        if isinstance(lo, int) and isinstance(hi, int):
            return rng.randint(lo, hi)
        return round(rng.uniform(lo, hi), 4)
    choices = space.get(key, _ALGO_PARAM_SPACE[key])
    return rng.choice(list(choices))


def _param_nudge(key: str, val: object, rng: random.Random, space: dict | None = None) -> object:
    """参数变异：范围内微扰（连续）或随机换（离散）。"""
    space = space or _ALGO_PARAM_SPACE
    if _param_is_range(key, space):
        lo, hi = space[key]
        if isinstance(lo, int) and isinstance(hi, int):
            step = max(1, (hi - lo) // 10)
            return max(lo, min(hi, int(val) + rng.choice([-step, -1, 1, step])))
        return round(max(lo, min(hi, float(val) + rng.gauss(0, (hi - lo) * 0.08))), 4)
    choices = space.get(key, _ALGO_PARAM_SPACE[key])
    return rng.choice(list(choices))


def _opt_random_algo_params(rng: random.Random, space: dict | None = None,
                            fixed: dict | None = None) -> dict:
    """随机生成算法参数基因（支持自定义搜索空间 + 固定参数）。"""
    space = space or _ALGO_PARAM_SPACE
    fixed = fixed or {}
    out = {}
    for k in _PARAM_KEYS:
        out[k] = fixed.get(k, _sample_param(k, rng, space))
    return out


def _opt_crossover_algo(a: dict, b: dict, rng: random.Random,
                        space: dict | None = None, fixed: dict | None = None) -> dict:
    """算法参数交叉：每个参数随机继承父代之一（固定参数不变）。"""
    space = space or _ALGO_PARAM_SPACE
    fixed = fixed or {}
    child = {}
    for k in _PARAM_KEYS:
        if k in fixed:
            child[k] = fixed[k]
        else:
            child[k] = rng.choice([a.get(k), b.get(k)])
    return child


def _opt_mutate_algo(params: dict, rng: random.Random, rate: float = 0.15,
                     space: dict | None = None, fixed: dict | None = None) -> dict:
    """算法参数变异：每个参数 rate 概率微扰/换值（固定参数不变）。"""
    space = space or _ALGO_PARAM_SPACE
    fixed = fixed or {}
    out = dict(params)
    for k in _PARAM_KEYS:
        if k in fixed:
            continue
        if rng.random() < rate:
            out[k] = _param_nudge(k, out.get(k), rng, space)
    return out


# ============================================================
# IT-237 回测级验证：Pareto 前沿接入真实回测引擎终裁
# ============================================================

# --- IT-245 市值分层配因子池：层→指数→池键 权威映射（与 scripts/mcap_layer.py 同口径） ---
_LAYER_INDEX = {
    "沪深300": "000300", "大盘": "000300",
    "中证500": "000905", "中盘": "000905",
    "中证1000": "000852", "小盘": "000852",
}
_LAYER_CN = {"000300": "大盘", "000905": "中盘", "000852": "小盘"}


def _canon_layer_pool(layer) -> str:
    """把 大盘/中盘/小盘 或 指数名 归一为回测引擎池键（沪深300/中证500/中证1000）。"""
    aliases = {"大盘": "沪深300", "中盘": "中证500", "小盘": "中证1000"}
    s = str(layer or "").strip()
    if not s or s == "None" or s == "default":
        return "沪深300"  # 未指定目标层 → 保守默认大盘池（历史行为兼容）
    return aliases.get(s, s)


def _layer_membership(con, index_code, start, end):
    """目标指数在 [start,end) 交易日内的 SCD 成员 (股票代码,交易日期)。纳入<=t<剔除。

    A股铁律：SCD 精确区间，杜绝「单一时点成分跑全历史」的生存者偏差；
    与 data_service.get_pool_codes 的按时点快照同源（行情.指数成分历史SCD）。
    返回 DataFrame 或 None（无成分/无交易）。con 为主库只读连接。
    """
    rows = con.execute(
        f"""SELECT 股票代码, 纳入日期, 剔除日期
            FROM {_qt('行情.指数成分历史SCD')}
            WHERE 指数代码=? AND 纳入日期 < DATE '{end}'
              AND (剔除日期 IS NULL OR 剔除日期 > DATE '{start}')""",
        [index_code]).fetchall()
    if not rows:
        return None
    tds = [r[0] for r in con.execute(
        f"SELECT DISTINCT 交易日期 FROM {_qt('因子.核心因子')} "
        f"WHERE 交易日期 BETWEEN DATE '{start}' AND DATE '{end}'").fetchall()]
    if not tds:
        return None
    day_idx = pd.DatetimeIndex(sorted(tds))
    parts = []
    for (scode, sin, sout) in rows:
        sin = pd.Timestamp(sin)
        sout = None if sout is None else pd.Timestamp(sout)
        mask = (day_idx >= sin)
        if sout is not None:
            mask &= (day_idx < sout)
        if mask.any():
            parts.append(pd.DataFrame({"股票代码": str(scode), "交易日期": day_idx[mask]}))
    if not parts:
        return None
    return pd.concat(parts, ignore_index=True)


def _opt_backtest_validate(bt, con, gene, algo_params, pool_meta, split,
                           layer_pool="沪深300"):
    """对 Pareto 前沿个体做真实回测终裁。

    使用回测引擎 run_backtest() 在测试段做真实回测，
    返回 (年化收益, 夏普, 最大回撤) 或 None。

    IT-245：终裁池按目标市值层（layer_pool）确定——回报信号在池内重标准化、
    回测池也用目标指数成分，消除「全市场有边际但沪深300内退化噪声」的股票池域错配。
    """
    try:
        from app.engine.backtest_engine import run_backtest
    except ImportError:
        return None

    ids = gene.get("factorIds", [])
    if len(ids) < 2:
        return None

    # 构建因子组合信息
    by_id = {r["因子ID"]: r for r in pool_meta}
    factors = [by_id[i] for i in ids if i in by_id]
    if len(factors) < 2:
        return None

    # 合成方式
    synth = gene.get("synth", "IC加权")

    # 取因子组合的 IC 加权方向
    weighted = _compute_synth_weights(factors, synth if synth != "IC加权" else "IC加权")
    fid_weights = {w["因子ID"]: w.get("权重", 0) for w in weighted}
    fid_dirs = {w["因子ID"]: w.get("方向", 1) for w in weighted}

    # 构建回测参数
    seg = split.get("test") or split.get("valid") or "2025-2026"
    try:
        y0, y1 = int(seg[:4]), int(seg[5:9]) if len(seg) >= 9 else int(seg[:4]) + 1
    except Exception:  # noqa: BLE001
        y0, y1 = 2025, 2026
    # 终裁窗收紧为测试段最后 1 年：界定时长与内存（沪深300×1185列），跨候选排序口径保持一致
    if y1 - y0 > 1:
        y0 = y1 - 1

    # ---- IT-241+IT-245：分层终裁——池内重标准化 + 目标层回测池 ----
    # 组合服务已统一以 @long:因子ID 读取 因子.因子信号 长表；此处只按 dir×weight 合成综合分，
    # 再由回测引擎对综合分做每交易日横截面排名选股，与生产策略口径完全一致。
    # IT-245：终裁前把回报信号限制到目标指数 SCD 成员并做池内当日截面秩标准化，
    # 消除「全市场有边际但目标池内退化」的股票池域错配（IT-240 负年化根因）。
    _pool = _canon_layer_pool(layer_pool)
    _lidx = _LAYER_INDEX.get(_pool) or "000300"
    _mem = _layer_membership(con, _lidx, f"{y0}-01-01", f"{y1}-12-31")
    score_frame = _opt_build_composite_frame(
        bt, factors, fid_dirs, fid_weights, y0, y1, layer_mem=_mem)
    if score_frame is None or score_frame.empty:
        return None

    inj_col = "_combo_score"
    _FREQ_MAP = {"daily": "日度", "weekly": "周度", "biweekly": "周度", "monthly": "月度",
                 "日度": "日度", "周度": "周度", "月度": "月度"}
    _freq = str(algo_params.get("rebalance", "月度"))
    # IT-245：终裁池 = 目标市值层（沪深300/中证500/中证1000），不再是单一硬编码沪深300；
    # 层内成分按时点快照由回测引擎承担，与因子池按层过滤形成「因子×池」双向对齐。
    params = {
        "pool": _pool,
        "start": f"{y0}-01-01",
        "end": f"{y1}-12-31",
        "topN": algo_params.get("topN", 10),
        "freq": _FREQ_MAP.get(_freq, "月度"),
        "factor_type": inj_col,
        "fact_cfg": {"signal_frames": {inj_col: score_frame}, "extra_cols": [inj_col]},
        # 止损以负比例传回测引擎（契约要求 stop_loss∈[-0.95,0]，0=不设）；GA 空间为正比例故取负
        "stop_loss": -abs(float(algo_params.get("stop_loss", 0) or 0)),
        "take_profit": float(algo_params.get("take_profit", 0) or 0),
        "position": algo_params.get("position", "equal") or "equal",
        "cost_cfg": {"commission": 0.0003, "stamp": 0.001, "slippage": 0.001},
        "exec_cfg": {"t1": True, "price_limit": True},
    }

    try:
        result = run_backtest(params)
        if result and result.get("nav"):
            nav = result["nav"]
            met = result.get("metrics") or {}
            ret = (nav[-1]["value"] / nav[0]["value"] - 1) if len(nav) > 1 else 0
            years = ((y1 - y0) or 1)
            ann_ret = (1 + ret) ** (1 / years) - 1 if ret > -1 else ret
            # 优先取引擎 metrics 的诚实口径，缺失再以上面 nav 推导兜底
            _ann = met.get("annual_return", round(ann_ret, 4))
            _sharpe = met.get("sharpe", 0)
            _mdd = met.get("max_drawdown", 0)
            _exc = met.get("excess_return", 0)
            if _ann is None:
                _ann = round(ann_ret, 4)
            return {
                "年化收益": round(float(_ann), 4),
                "超额收益": round(float(_exc), 4),
                "夏普": round(float(_sharpe), 4),
                "最大回撤": round(float(_mdd), 4),
            }
    except Exception:  # noqa: BLE001
        return None
    return None


def _opt_build_composite_frame(bt, factors, fid_dirs, fid_weights, y0, y1,
                               layer_mem=None):
    """从长表构建组合复合综合分（股票代码,交易日期,信号值），跨 y0~y1 全窗。

    与 _load_signal 口径一致：逐因子读 因子.因子信号 → 每交易日截面秩标准化 →
    方向×权重加权合成综合分。任何因子读取失败/空即跳过，仍用其余因子合成。

    IT-245：若传入 layer_mem（目标指数 SCD 成员），先把综合分限制到目标层成员，
    再做池内当日截面秩标准化（消除跨市值层 scale 稀释的股票池域错配）。
    """
    import pandas as pd  # noqa: PLC0415
    start = f"{y0}-01-01"
    end = f"{y1}-12-31"
    panels = []
    for f in factors:
        fid = f["因子ID"]
        col = f.get("物化列")
        sdf = None
        try:
            if col and str(col).startswith("@long:"):
                fl = str(col)[len("@long:"):]
                sdf = bt.execute(
                    f"SELECT 股票代码, 交易日期, 信号值 AS f "
                    f"FROM {_qt('因子.因子信号')} "
                    f"WHERE \"因子ID\" = ? AND 交易日期 BETWEEN DATE '{start}' AND DATE '{end}' "
                    f"AND 信号值 IS NOT NULL",
                    [fl],
                ).df()
            else:
                sdf = bt.execute(
                    f'SELECT 股票代码, 交易日期, "{col}" AS f '
                    f"FROM {_qt('因子.自定义因子')} "
                    f"WHERE 交易日期 BETWEEN DATE '{start}' AND DATE '{end}' "
                    f"AND \"{col}\" IS NOT NULL",
                ).df()
        except Exception:  # noqa: BLE001
            sdf = None
        # IT-245 宽表回退：长表激活不完整或列名不符时，回退 因子.自定义因子.fc_{fid}
        if sdf is None or sdf.empty:
            try:
                sdf = bt.execute(
                    f'SELECT 股票代码, 交易日期, "fc_{fid}" AS f '
                    f"FROM {_qt('因子.自定义因子')} "
                    f"WHERE 交易日期 BETWEEN DATE '{start}' AND DATE '{end}' "
                    f"AND \"fc_{fid}\" IS NOT NULL",
                ).df()
            except Exception:  # noqa: BLE001
                sdf = None
        if sdf is None or sdf.empty:
            continue
        sdf = sdf.astype({"股票代码": str}).dropna(subset=["f"])
        sdf["rk"] = sdf.groupby("交易日期")["f"].rank(pct=True) - 0.5
        sdf = sdf[["股票代码", "交易日期", "rk"]].rename(columns={"rk": fid})
        panels.append(sdf)
    if not panels:
        return None
    m = panels[0]
    for p in panels[1:]:
        m = m.merge(p, on=["股票代码", "交易日期"], how="outer")
    m["信号值"] = 0.0
    cnt = 0
    for f in factors:
        fid = f["因子ID"]
        if fid not in m.columns:
            continue
        w = float(fid_weights.get(fid, 0) or 0)
        d = float(fid_dirs.get(fid, 1) or 1)
        if w == 0 and fid_weights:
            continue
        m["信号值"] = m["信号值"] + (d * w * m[fid])
        cnt += 1
    if cnt == 0:
        return None
    m = m.dropna(subset=["信号值"])
    # IT-245：池内重标准化——仅在目标指数 SCD 成员内做当日截面秩标准化，
    # 规避「全市场有边际但目标池内退化/被跨层股票稀释」的股票池域错配。
    if layer_mem is not None and not layer_mem.empty:
        lm = layer_mem.copy()
        lm["股票代码"] = lm["股票代码"].astype(str)
        lm["交易日期"] = pd.to_datetime(lm["交易日期"])
        m["股票代码"] = m["股票代码"].astype(str)
        m["交易日期"] = pd.to_datetime(m["交易日期"])
        m = m.merge(lm, on=["股票代码", "交易日期"], how="inner")
        if not m.empty:
            m["信号值"] = m.groupby("交易日期")["信号值"].rank(pct=True) - 0.5
    # 注入帧列名固定为 信号值（回测引擎按该列重命名注入），类型正确化
    m["信号值"] = m["信号值"].astype(float)
    return m[["股票代码", "交易日期", "信号值"]]

