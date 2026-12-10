"""数据源更新计划与运行台账服务（数据层能力升级 v2 · IT-080）

面向「数据管理中枢」提供三大能力：
1. 数据源更新计划 —— 每个数据源可配置交易日更新时间点、运行日、自动重试次数/间隔、启用状态。
2. 数据更新任务（运行台账）—— 记录每次自动/手动/重试触发的运行状态、耗时、结果摘要。
3. 数据源依赖映射 —— 数据源 → 衍生表 → 前端模块，更新后下游联动可见。

内置调度器：每分钟扫描更新计划，到点触发对应数据源更新；失败自动重试
（默认 3 次 × 5 分钟），仍失败标记失败，可手动重试或立即触发。

诚实约束：仅「有自动执行命令」的数据源可被调度器自动触发；无命令的数据源
（如资金流/财务等尚未接入自动同步脚本）如实标记「手动更新」，绝不假调度。
"""
from __future__ import annotations

import datetime as _dt
import os
import shlex
import subprocess
import sys
import threading
import time
import uuid

from .. import config, db

_SCHEMA = "元数据"
_PLAN_TABLE = f"{_SCHEMA}.数据源更新计划"
_TASK_TABLE = f"{_SCHEMA}.数据更新任务"
_DEP_TABLE = f"{_SCHEMA}.数据源依赖"

SCRIPTS_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "scripts"
)

# 数据源 → 执行命令 映射（有命令才能被调度器自动触发；同一命令多数据源共享一次执行）
_COMMANDS = {
    "行情.日K线综合视图": ("daily_pipeline", "python3 daily_pipeline.py"),
    # IT-187（2026-08-31）：调度标识由「行情.复权因子」更名「行情.复权因子链」——
    # 旧名与 IT-185 已 DROP 的遗留表「行情.复权因子」同名，易误读为指向已作废表；
    # 实际指向权威复权因子链（复权因子_事件级 + 复权因子_ASOF），更名消除歧义。
    "行情.复权因子链": ("daily_pipeline", "python3 daily_pipeline.py"),
    "行情.指数K线": ("sync_index_kline", "python3 sync_index_kline.py"),
    "基础信息.股票列表": ("sync_stock_list", "python3 sync_stock_list.py"),
    "资金流.北向资金": ("sync_northbound", "python3 sync_northbound.py"),
    "资金流.融资融券": ("sync_margin", "python3 sync_margin.py"),
    # IT-178（承接 IT-177 P2-a）：资金流主力缺口已切 L2（mootdx）承接段，每日续供驱动脚本
    # 落到 L2AMO16 承载表，统一视图为派生查询自动随动；旧「资金流.详细资金流」(东财口径) 已废弃并停用调度。
    "资金流.日频资金流_L2AMO16": ("daily_l2amo16", "python3 daily_l2amo16_mootdx.py"),
    "财务.财务季报": ("sync_financial", "python3 sync_financial.py"),
    "因子.核心因子": ("sync_core_factors", "python3 sync_core_factors.py"),
    # IT-222：因子自进化闭环 —— 每日衰减监控 + ev_ 增量物化 + 月度再验证 + 存量污染处置。
    # 依赖「因子.核心因子」(ret_1d) 先行（18:00），排 18:30 交易日。
    "因子.因子衰减监控": ("factor_decay_monitor", "python3 factor_decay_monitor.py"),
    # IT-234：因子评估自动补齐 —— 对「有物化列」因子算完整评估档案（IC/IR多窗口/换手/衰减/拥挤度/样本/覆盖），
    # 写回 生命周期.因子 评估列 + 生命周期.因子评估快照。依赖「因子.核心因子」(ret_1d, 18:00) 与
    # 「因子.因子衰减监控」(18:30) 先行，排 19:00 交易日，幂等（默认距上次评估>7天才重算）。
    "因子.因子评估": ("factor_eval", "python3 factor_eval.py"),
    # IT-181：因子.日频因子 已弃用。该表（东财/通达信口径）11列资金流/通达信因子全空、无消费方，
    # 资金流信号已由「资金流.日频资金流统一视图」(L2) 与「因子.核心因子中性化」L2列提供，
    # 故不再纳入调度，避免每日写入空行。核心因子仍由 sync_core_factors 更新。
}

# 默认更新计划（数据源标识 → 默认配置；「默认合理化 + 按需可调」）
_DEFAULT_PLAN = [
    {"数据源标识": "行情.日K线综合视图", "更新时间点": "17:30", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    # IT-187：调度标识更名「行情.复权因子链」（原「行情.复权因子」与已DROP旧表同名，见 _COMMANDS 注释）。
    {"数据源标识": "行情.复权因子链", "更新时间点": "17:30", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    {"数据源标识": "行情.指数K线", "更新时间点": "17:30", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    {"数据源标识": "因子.核心因子", "更新时间点": "18:00", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    # IT-222：因子自进化闭环每日监控（依赖核心因子 ret_1d 就绪，排 18:30）
    {"数据源标识": "因子.因子衰减监控", "更新时间点": "18:30", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    # 因子.日频因子：已弃用（空骨架、无消费方、资金流信号已由统一视图/核心因子中性化覆盖），停止排程。
    {"数据源标识": "资金流.日频资金流_L2AMO16", "更新时间点": "18:30", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    {"数据源标识": "资金流.北向资金", "更新时间点": "18:30", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    {"数据源标识": "资金流.融资融券", "更新时间点": "18:30", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    {"数据源标识": "财务.财务季报", "更新时间点": "19:00", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
    {"数据源标识": "基础信息.股票列表", "更新时间点": "19:00", "运行日": "交易日",
     "自动重试次数": 3, "重试间隔分钟": 5, "启用状态": True},
]

# 数据源依赖映射：数据源 → [(衍生表, 前端模块), ...]
_DEPENDENCIES = {
    "行情.日K线综合视图": [
        ("行情.日K线不复权", "回测引擎 · 画布行情组件 · 因子计算"),
        ("行情.日K线不复权_增强", "回测引擎 · 技术指标组件"),
    ],
    # IT-187：调度标识更名「行情.复权因子链」（原「行情.复权因子」与已DROP旧表同名，见 _COMMANDS 注释）。
    "行情.复权因子链": [
        ("行情.复权因子_事件级", "价格双轨 · 前/后复权校准"),
        ("行情.复权因子_ASOF", "回测引擎 · 复权对齐"),
    ],
    "行情.指数K线": [("行情.指数K线", "大盘基准 · 择时过滤")],
    "因子.核心因子": [("因子.核心因子", "因子库 · IC/IR 评估")],
    # IT-222：因子自进化闭环监控表（依赖核心因子 ret_1d 次日收益源）
    "因子.因子衰减监控": [("因子.因子衰减监控", "因子库 · 健康监控 · 衰减预警")],
    # IT-234：因子评估自动补齐（依赖核心因子 ret_1d + 宽表 因子.自定义因子）
    "因子.因子评估": [("生命周期.因子评估快照", "因子库 · 评估档案 · 多窗口IC/IR"), 
                      ("生命周期.因子", "因子库 · 评估属性展示")],
    # 因子.日频因子：已弃用（资金流信号改由统一视图承担、无消费方），移除依赖映射。
    "资金流.日频资金流_L2AMO16": [("资金流.日频资金流统一视图", "资金流组件 · 主力动向(L2)")],
    "资金流.北向资金": [("资金流.北向资金", "北向组件 · 大盘情绪")],
    "资金流.融资融券": [("资金流.融资融券", "杠杆资金组件")],
    "财务.财务季报": [("财务.财务季报", "基本面因子 · 财务组件")],
    "基础信息.股票列表": [("基础信息.股票列表", "股票池 · 全A列表")],
}

_scheduler_thread = None
_scheduler_stop = threading.Event()

# IT-225-C③ 无人值守稳健性：孤儿 running 收割阈值。
# _run_command 子进程超时上限 3600s（1h），合法长任务（如 daily_pipeline）最长约 1h；
# 阈值取 4200s（70min）> 3600s + 余量，避免误杀仍在合法运行的任务。
# 超过阈值仍为 running → 判定工作线程已消亡（子进程可能被杀/后端 daemon 异常），诚实收口为 interrupted，
# 防止「永久 running → _command_ran_today 误判今日已跑 → 阻断当天正式调度」的无人值守僵尸。
_REAP_STALE_SECONDS = 4200


def _reap_stale_running():
    """收割孤儿 running 任务（每轮调度 tick 调用，幂等自愈）。

    运行台账里 running 超过阈值的任务，视为工作线程已消亡（子进程被杀/后端异常退出）。
    收口为 interrupted 并留痕；对应更新计划若仍停留在「运行中」一并纠正为「中断」，
    以恢复该数据源的可调度性（不被并发防重/今日已跑阻断）。
    返回本次收割条数。
    """
    cutoff = (_dt.datetime.now() - _dt.timedelta(seconds=_REAP_STALE_SECONDS)).isoformat(
        sep=" ", timespec="seconds")
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            rows = con.execute(
                f"SELECT 任务ID, 数据源标识 FROM {_TASK_TABLE} "
                f"WHERE 状态='running' AND 开始时间 < ?", [cutoff]).fetchall()
            if not rows:
                return 0
            for tid, src in rows:
                con.execute(
                    f"UPDATE {_TASK_TABLE} SET 状态='interrupted', 结束时间=current_timestamp, "
                    f"结果摘要=COALESCE(结果摘要,'') || ' · 孤儿运行收割（超时无完成，子进程已消亡）' "
                    f"WHERE 任务ID=? AND 状态='running'", [tid])
                con.execute(
                    f"UPDATE {_PLAN_TABLE} SET 上次运行状态='中断', 更新时间=current_timestamp "
                    f"WHERE 数据源标识=? AND 上次运行状态='运行中'", [src])
            con.commit()
            return len(rows)
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# ======================================================================
# 建表与种子（启动幂等）
# ======================================================================
def ensure_tables():
    """启动时幂等建齐三张表（更新计划 / 更新任务 / 依赖映射）+ 种子默认计划与依赖。"""
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {_SCHEMA}")
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {_PLAN_TABLE} (
                    数据源标识 VARCHAR PRIMARY KEY,
                    更新时间点 VARCHAR NOT NULL DEFAULT '17:30',
                    运行日 VARCHAR NOT NULL DEFAULT '交易日',
                    自动重试次数 INTEGER NOT NULL DEFAULT 3,
                    重试间隔分钟 INTEGER NOT NULL DEFAULT 5,
                    启用状态 BOOLEAN NOT NULL DEFAULT TRUE,
                    执行命令 VARCHAR,
                    上次运行状态 VARCHAR,
                    上次运行时间 TIMESTAMP,
                    上次运行日期 VARCHAR,
                    更新时间 TIMESTAMP DEFAULT current_timestamp
                )""")
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {_TASK_TABLE} (
                    任务ID VARCHAR PRIMARY KEY,
                    数据源标识 VARCHAR NOT NULL,
                    触发方式 VARCHAR NOT NULL DEFAULT 'manual',
                    状态 VARCHAR NOT NULL DEFAULT 'running',
                    开始时间 TIMESTAMP DEFAULT current_timestamp,
                    结束时间 TIMESTAMP,
                    耗时秒 DOUBLE,
                    结果摘要 VARCHAR,
                    重试次数 INTEGER NOT NULL DEFAULT 0,
                    下次重试时间 TIMESTAMP
                )""")
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {_DEP_TABLE} (
                    数据源标识 VARCHAR NOT NULL,
                    衍生表 VARCHAR NOT NULL,
                    前端模块 VARCHAR,
                    PRIMARY KEY (数据源标识, 衍生表)
                )""")
            con.commit()
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass
    _seed_defaults()


def _seed_defaults():
    """种子默认计划与依赖（仅当表为空时写入，幂等）。"""
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            n = con.execute(f"SELECT COUNT(*) FROM {_PLAN_TABLE}").fetchone()[0]
            if n == 0:
                for p in _DEFAULT_PLAN:
                    cmd = _COMMANDS.get(p["数据源标识"])
                    con.execute(
                        f"""INSERT INTO {_PLAN_TABLE}
                            (数据源标识, 更新时间点, 运行日, 自动重试次数, 重试间隔分钟, 启用状态, 执行命令)
                            VALUES (?, ?, ?, ?, ?, ?, ?)""",
                        [p["数据源标识"], p["更新时间点"], p["运行日"], p["自动重试次数"],
                         p["重试间隔分钟"], p["启用状态"], cmd[1] if cmd else None],
                    )
            n = con.execute(f"SELECT COUNT(*) FROM {_DEP_TABLE}").fetchone()[0]
            if n == 0:
                for src, deps in _DEPENDENCIES.items():
                    for dep, mod in deps:
                        con.execute(
                            f"INSERT INTO {_DEP_TABLE}(数据源标识, 衍生表, 前端模块) VALUES (?, ?, ?)",
                            [src, dep, mod],
                        )
            # 幂等命令回填：对"已有计划但执行命令为空/过期"的数据源，用 _COMMANDS 补齐，
            # 保证新增同步脚本在下次启动时自动接管调度（无需人工改库）。
            for src, cmd in _COMMANDS.items():
                con.execute(
                    f"UPDATE {_PLAN_TABLE} SET 执行命令=? WHERE 数据源标识=? AND "
                    f"(执行命令 IS NULL OR 执行命令 <> ?)",
                    [cmd[1], src, cmd[1]],
                )
            # IT-178 存量库迁移：停用陈旧「资金流.详细资金流」，接续「资金流.日频资金流_L2AMO16」。
            # 对全新库由上方 _DEFAULT_PLAN 种子覆盖；对存量库靠这里显式迁移，保证两态终态一致。
            _migrate_fundflow_schedule(con)
            # IT-187 存量库迁移：调度标识「行情.复权因子」→「行情.复权因子链」（消除与已DROP旧表同名歧义）。
            _migrate_adjfactor_schedule(con)
            # IT-187 存量库清理：停用已弃用数据源的调度残留行 + 删除陈旧依赖映射行。
            _prune_deprecated_schedule(con)
            # IT-222 存量库迁移：UPSERT「因子.因子衰减监控」计划行 + 依赖映射（18:30 · 交易日 · 启用）。
            _seed_factor_monitor_schedule(con)
            # IT-234 存量库迁移：UPSERT「因子.因子评估」计划行 + 依赖映射（19:00 · 交易日 · 启用）。
            # 注意：本函数须在此处显式调用，漏挂会导致评估调度永不入册（历史缺陷已修复）。
            _seed_factor_eval_schedule(con)
            con.commit()
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# 陈旧东财口径数据源标识（IT-178 停用，保留常量以便可追溯）
_LEGACY_FUNDFLOW_SRC = "资金流.详细资金流"
_NEW_FUNDFLOW_SRC = "资金流.日频资金流_L2AMO16"
_NEW_FUNDFLOW_CMD = "python3 daily_l2amo16_mootdx.py"


def _migrate_fundflow_schedule(con):
    """幂等迁移：停用陈旧详细资金流计划行；UPSERT 新 L2 续供计划行（18:30 · 交易日 · 启用）。"""
    con.execute(
        f"UPDATE {_PLAN_TABLE} SET 启用状态=FALSE, 执行命令=NULL, 更新时间=current_timestamp "
        f"WHERE 数据源标识=?",
        [_LEGACY_FUNDFLOW_SRC],
    )
    con.execute(
        f"""INSERT INTO {_PLAN_TABLE}
            (数据源标识, 更新时间点, 运行日, 自动重试次数, 重试间隔分钟, 启用状态, 执行命令, 更新时间)
            VALUES (?, '18:30', '交易日', 3, 5, TRUE, ?, current_timestamp)
            ON CONFLICT (数据源标识) DO UPDATE SET
              更新时间点=excluded.更新时间点, 运行日=excluded.运行日,
              自动重试次数=excluded.自动重试次数, 重试间隔分钟=excluded.重试间隔分钟,
              启用状态=excluded.启用状态, 执行命令=excluded.执行命令,
              更新时间=excluded.更新时间""",
        [_NEW_FUNDFLOW_SRC, _NEW_FUNDFLOW_CMD],
    )


# IT-187：调度标识「行情.复权因子」与 IT-185 已 DROP 的遗留表同名，易误读；更名「行情.复权因子链」。
_LEGACY_ADJF_SRC = "行情.复权因子"
_NEW_ADJF_SRC = "行情.复权因子链"


def _migrate_adjfactor_schedule(con):
    """幂等迁移：更新计划/依赖映射中「行情.复权因子」标识统一更名「行情.复权因子链」。

    数据更新任务（运行台账）为历史审计记录，保留原名不涂改，如实反映当时运行的标识。
    """
    con.execute(
        f"UPDATE {_PLAN_TABLE} SET 数据源标识=?, 更新时间=current_timestamp WHERE 数据源标识=?",
        [_NEW_ADJF_SRC, _LEGACY_ADJF_SRC],
    )
    con.execute(
        f"UPDATE {_DEP_TABLE} SET 数据源标识=? WHERE 数据源标识=?",
        [_NEW_ADJF_SRC, _LEGACY_ADJF_SRC],
    )


# IT-187：清理已弃用数据源的调度残留（存量库历史遗留，代码 _DEFAULT_PLAN/_DEPENDENCIES 已移除但旧行仍在）。
_DEPRECATED_SCHEDULE_SRCS = ["因子.日频因子", "资金流.详细资金流"]


def _prune_deprecated_schedule(con):
    """幂等清理：停用已弃用数据源的计划行（防误触发调度），删除陈旧依赖映射行。

    - 「因子.日频因子」：IT-181 弃用，但存量计划行仍启用且误挂 sync_core_factors 命令，
      会于 18:00 误触发一次核心因子同步（重复且标识误导），故停用并清空命令。
    - 「资金流.详细资金流」：IT-178 已停用计划行；此处一并删除其陈旧依赖映射行。
    """
    con.execute(
        f"UPDATE {_PLAN_TABLE} SET 启用状态=FALSE, 执行命令=NULL, 更新时间=current_timestamp "
        f"WHERE 数据源标识=?",
        [_DEPRECATED_SCHEDULE_SRCS[0]],
    )
    for src in _DEPRECATED_SCHEDULE_SRCS:
        con.execute(f"DELETE FROM {_DEP_TABLE} WHERE 数据源标识=?", [src])


# IT-222：因子自进化闭环调度数据源标识（常量供迁移/回填复用）
_FACTOR_MON_SRC = "因子.因子衰减监控"


def _seed_factor_monitor_schedule(con):
    """幂等迁移：UPSERT「因子.因子衰减监控」调度计划行 + 依赖映射。

    存量库计划表非空时 _DEFAULT_PLAN 不会自动补插，故显式迁移：
    计划行缺失 → 插入（18:30 · 交易日 · 启用 · 挂 factor_decay_monitor 命令）；
    已存在 → 仅回填执行命令（幂等）。依赖映射缺失 → 补齐。
    """
    cmd = _COMMANDS[_FACTOR_MON_SRC][1]
    row = con.execute(
        f"SELECT 数据源标识 FROM {_PLAN_TABLE} WHERE 数据源标识=?", [_FACTOR_MON_SRC]).fetchone()
    if row is None:
        con.execute(
            f"""INSERT INTO {_PLAN_TABLE}
                (数据源标识, 更新时间点, 运行日, 自动重试次数, 重试间隔分钟, 启用状态, 执行命令, 更新时间)
                VALUES (?, '18:30', '交易日', 3, 5, TRUE, ?, current_timestamp)""",
            [_FACTOR_MON_SRC, cmd],
        )
    else:
        con.execute(
            f"UPDATE {_PLAN_TABLE} SET 执行命令=?, 启用状态=TRUE, 更新时间=current_timestamp "
            f"WHERE 数据源标识=?",
            [cmd, _FACTOR_MON_SRC],
        )
    dep = con.execute(
        f"SELECT 1 FROM {_DEP_TABLE} WHERE 数据源标识=? AND 衍生表=?",
        [_FACTOR_MON_SRC, _FACTOR_MON_SRC]).fetchone()
    if dep is None:
        con.execute(
            f"INSERT INTO {_DEP_TABLE}(数据源标识, 衍生表, 前端模块) VALUES (?, ?, ?)",
            [_FACTOR_MON_SRC, _FACTOR_MON_SRC, "因子库 · 健康监控 · 衰减预警"],
        )


# IT-234：因子评估自动补齐调度数据源标识（常量供迁移/回填复用）
_FACTOR_EVAL_SRC = "因子.因子评估"


def _seed_factor_eval_schedule(con):
    """幂等迁移：UPSERT「因子.因子评估」调度计划行 + 依赖映射。

    存量库计划表非空时 _DEFAULT_PLAN 不会自动补插，故显式迁移：
    计划行缺失 → 插入（19:00 · 交易日 · 启用 · 挂 factor_eval 命令）；
    已存在 → 仅回填执行命令（幂等）。依赖映射缺失 → 补齐。
    """
    cmd = _COMMANDS[_FACTOR_EVAL_SRC][1]
    row = con.execute(
        f"SELECT 数据源标识 FROM {_PLAN_TABLE} WHERE 数据源标识=?", [_FACTOR_EVAL_SRC]).fetchone()
    if row is None:
        con.execute(
            f"""INSERT INTO {_PLAN_TABLE}
                (数据源标识, 更新时间点, 运行日, 自动重试次数, 重试间隔分钟, 启用状态, 执行命令, 更新时间)
                VALUES (?, '19:00', '交易日', 3, 5, TRUE, ?, current_timestamp)""",
            [_FACTOR_EVAL_SRC, cmd],
        )
    else:
        con.execute(
            f"UPDATE {_PLAN_TABLE} SET 执行命令=?, 启用状态=TRUE, 更新时间=current_timestamp "
            f"WHERE 数据源标识=?",
            [cmd, _FACTOR_EVAL_SRC],
        )
    for dep, mod in _DEPENDENCIES[_FACTOR_EVAL_SRC]:
        d = con.execute(
            f"SELECT 1 FROM {_DEP_TABLE} WHERE 数据源标识=? AND 衍生表=?",
            [_FACTOR_EVAL_SRC, dep]).fetchone()
        if d is None:
            con.execute(
                f"INSERT INTO {_DEP_TABLE}(数据源标识, 衍生表, 前端模块) VALUES (?, ?, ?)",
                [_FACTOR_EVAL_SRC, dep, mod],
            )


# ======================================================================
# 通用查询
# ======================================================================
def _rows(sql, params=None):
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            cur = con.execute(sql, params) if params else con.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def recover_interrupted():
    """启动时把遗留 running 状态的任务强制纠正为 interrupted（进程曾中断，daemon 线程已死）。

    与 agent_orchestrator.recover_interrupted 同模式（IT-218）：后端重启后，任务工作线程
    （daemon）随之消亡，子进程被孤儿化，台账永远停在 running 且并发防重会把该源判 busy
    阻断再次触发。启动对账把这类任务收口为 interrupted，写入中断原因摘要。
    """
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            cur = con.execute(
                f"UPDATE {_TASK_TABLE} SET 状态='interrupted', 结束时间=current_timestamp, "
                f"结果摘要=COALESCE(结果摘要,'') || ' · 后端进程重启中断（启动对账）' "
                f"WHERE 状态='running'",
            )
            con.commit()
            n = cur.fetchone()
            # 计划状态一并收口：上次运行状态仍为「运行中」且已无 running 任务的源 → 标记中断
            cur = con.execute(
                f"UPDATE {_PLAN_TABLE} SET 上次运行状态='中断' "
                f"WHERE 上次运行状态='运行中' AND 数据源标识 NOT IN "
                f"(SELECT 数据源标识 FROM {_TASK_TABLE} WHERE 状态='running')",
            )
            con.commit()
            m = cur.fetchone()
            return {"success": True, "interrupted": (n[0] if n else 0),
                    "plan_corrected": (m[0] if m else 0)}
        except Exception as e:  # noqa: BLE001
            return {"success": False, "detail": str(e)[:200]}
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _update_plan_status(source: str, status: str, run_at=None):
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            if run_at is not None:
                con.execute(
                    f"UPDATE {_PLAN_TABLE} SET 上次运行状态=?, 上次运行时间=?, 上次运行日期=? WHERE 数据源标识=?",
                    [status, run_at, _dt.date.today().isoformat(), source],
                )
            else:
                con.execute(
                    f"UPDATE {_PLAN_TABLE} SET 上次运行状态=?, 上次运行时间=current_timestamp, 上次运行日期=? WHERE 数据源标识=?",
                    [status, _dt.date.today().isoformat(), source],
                )
            con.commit()
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# ======================================================================
# 更新计划查询与保存
# ======================================================================
def list_schedules():
    """返回全部更新计划，附最近一次任务状态与「是否可自动调度」。"""
    plans = _rows(f"SELECT * FROM {_PLAN_TABLE} ORDER BY 更新时间点, 数据源标识")
    for p in plans:
        p["可自动调度"] = bool(p.get("执行命令"))
        p["执行命令"] = p.get("执行命令") or "无自动命令（手动更新）"
        last = _rows(
            f"SELECT 状态, 开始时间, 结果摘要, 触发方式 FROM {_TASK_TABLE} "
            f"WHERE 数据源标识=? ORDER BY 开始时间 DESC LIMIT 1",
            [p["数据源标识"]],
        )
        if last:
            p["最近任务"] = last[0]
    return {"items": plans, "count": len(plans)}


def save_schedule(payload: dict):
    """保存单个数据源的更新计划（UPSERT）。"""
    src = (payload.get("数据源标识") or "").strip()
    if not src:
        return {"success": False, "detail": "缺少数据源标识"}
    time_p = (payload.get("更新时间点") or "17:30").strip()
    run_days = (payload.get("运行日") or "交易日").strip()
    retry_n = int(payload.get("自动重试次数") or 3)
    retry_i = int(payload.get("重试间隔分钟") or 5)
    enabled = bool(payload.get("启用状态", True))
    cmd = _COMMANDS.get(src)
    now_s = _dt.datetime.now().isoformat(sep=" ", timespec="seconds")
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            con.execute(
                f"""INSERT INTO {_PLAN_TABLE}
                    (数据源标识, 更新时间点, 运行日, 自动重试次数, 重试间隔分钟, 启用状态, 执行命令, 更新时间)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (数据源标识) DO UPDATE SET
                      更新时间点=excluded.更新时间点, 运行日=excluded.运行日,
                      自动重试次数=excluded.自动重试次数, 重试间隔分钟=excluded.重试间隔分钟,
                      启用状态=excluded.启用状态, 执行命令=excluded.执行命令,
                      更新时间=excluded.更新时间""",
                [src, time_p, run_days, retry_n, retry_i, enabled, cmd[1] if cmd else None, now_s],
            )
            con.commit()
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass
    return {"success": True, "数据源标识": src}


# ======================================================================
# 运行台账：手动触发 / 重试 / 查询
# ======================================================================
def _new_task(source: str, trigger: str, retry_n: int = 0) -> str:
    tid = "T" + _dt.datetime.now().strftime("%Y%m%d%H%M%S") + uuid.uuid4().hex[:6]
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            con.execute(
                f"INSERT INTO {_TASK_TABLE}(任务ID, 数据源标识, 触发方式, 状态, 重试次数) VALUES (?, ?, ?, 'running', ?)",
                [tid, source, trigger, retry_n],
            )
            con.commit()
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass
    return tid


def _finish_task(tid: str, status: str, elapsed: float, summary: str, next_retry=None):
    with db.dbc_write_lock:
        con = db.bt_conn()
        try:
            con.execute(
                f"""UPDATE {_TASK_TABLE} SET 状态=?, 结束时间=current_timestamp, 耗时秒=?, 结果摘要=?, 下次重试时间=?
                    WHERE 任务ID=?""",
                [status, elapsed, summary, next_retry, tid],
            )
            con.commit()
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _last_retry_count(source: str) -> int:
    rows = _rows(
        f"SELECT 重试次数 FROM {_TASK_TABLE} WHERE 数据源标识=? AND 触发方式 IN ('auto','retry') "
        f"ORDER BY 开始时间 DESC LIMIT 1",
        [source],
    )
    return int(rows[0]["重试次数"]) if rows else 0


def _run_command(source: str, cmd: str):
    """执行数据源更新命令（subprocess），返回 (成功, 摘要, 耗时秒)。

    注意：
    * 绝不用 `bash -lc` 套命令——login shell 会重置 PYTHONHOME/PYTHONPATH，
      导致子进程 python 找不到 encodings 模块、`init_fs_encoding` 致命秒退(rc=1)。
    * 绝不靠 PATH 解析裸命令名 `python3`——后端进程常以极简 PATH 启动
      （仅含 app 目录），Shlex+shell=False 会在 PATH 里找不到 python3 而失败。
      因此把命令中的 python3/python 动态替换为当前解释器绝对路径 sys.executable（必然存在）。
    """
    t0 = time.time()
    try:
        argv = shlex.split(cmd)
        argv = [sys.executable if a in ("python3", "python") else a for a in argv]
        p = subprocess.run(argv, cwd=SCRIPTS_DIR, text=True, capture_output=True,
                           timeout=3600, env=os.environ.copy())
        dur = round(time.time() - t0, 1)
        tail = (p.stdout or "").strip().splitlines()
        tail = tail[-3:] if tail else []
        if p.returncode == 0:
            return True, f"完成 · {dur}s" + (" · " + tail[-1][:80] if tail else ""), dur
        err = (p.stderr or "").strip().splitlines()
        err = err[-3:] if err else []
        return False, f"失败(rc={p.returncode}) · {dur}s" + (" · " + (err[-1][:140] if err else "")), dur
    except subprocess.TimeoutExpired:
        return False, f"超时(>3600s) · {round(time.time() - t0, 1)}s", round(time.time() - t0, 1)
    except Exception as e:  # noqa: BLE001
        return False, f"异常: {str(e)[:120]}", round(time.time() - t0, 1)


def _worker(source: str, tid: str, cmd: str, trigger: str, plan: dict):
    """任务工作线程：执行命令 → 落台账 → 失败按计划自动重试。"""
    ok, summary, elapsed = _run_command(source, cmd)
    if ok:
        _finish_task(tid, "success", elapsed, summary)
        _update_plan_status(source, "成功")
        return
    # 失败：自动/重试触发的任务按计划自动重试（重试次数内）
    if trigger in ("auto", "retry"):
        max_retry = int(plan.get("自动重试次数") or 3)
        interval = int(plan.get("重试间隔分钟") or 5)
        done = _last_retry_count(source)
        if done < max_retry:
            next_retry = _dt.datetime.now() + _dt.timedelta(minutes=interval)
            _finish_task(tid, "failed", elapsed,
                         summary + f" · 已安排自动重试({done + 1}/{max_retry})", next_retry)
            _update_plan_status(source, "待重试", next_retry)
            return
    _finish_task(tid, "failed", elapsed, summary)
    _update_plan_status(source, "失败")


def run_update(source: str, trigger: str = "manual"):
    """手动/接口触发一次数据源更新。返回任务ID。"""
    plan = _rows(f"SELECT * FROM {_PLAN_TABLE} WHERE 数据源标识=?", [source])
    if not plan:
        return {"success": False, "detail": "未找到该数据源更新计划"}
    plan = plan[0]
    cmd = plan.get("执行命令")
    if not cmd:
        return {"success": False, "detail": "该数据源暂无自动执行命令，仅支持手动更新（未接入自动同步脚本）"}
    retry_n = (_last_retry_count(source) + 1) if trigger == "retry" else 0
    tid = _new_task(source, trigger, retry_n)
    _update_plan_status(source, "运行中")
    th = threading.Thread(target=_worker, args=(source, tid, cmd, trigger, plan), daemon=True)
    th.start()
    return {"success": True, "任务ID": tid, "数据源标识": source, "触发方式": trigger}


# IT-225-B · 一键补拉扩全自动源（2026-09-05）。
# 原只挂 2 源（日K全链路 + mootdx L2），但 _COMMANDS 已具备 10 个可自动源。现将一键补拉
# 扩到全部「有自动命令」的源，覆盖 A 档（日K全链路：日K/复权/增强/核心因子/L2pytdx/5分钟K）
# + B 档可自动续供源（指数K线/股票列表/北向/融资融券/财务季报）。依赖顺序：
#   · daily_pipeline 内部保证 A 档全链路先后序（核心因子在此覆盖，故不单列因子.核心因子，
#     避免与 daily_pipeline 内 sync_core_factors 重复触发）。
#   · 因子衰减监控 依赖 核心因子 ret_1d 就绪（18:00 后），此处若一并触发恐早于核心因子，
#     故不纳入一键补拉，仍由日常调度器 18:30 独立负责。
# 诚实边界：该列表只含「可自动取源」项；C/D 档（源存在缺脚本 / 源断供）无法一键补拉，
# 前端如实标「待接入」，绝不在此处伪造可补。
_RUN_ALL_SOURCES = [
    "行情.日K线综合视图",      # daily_pipeline 全链路（日K/复权/增强/核心因子/L2pytdx/5分钟K/交易日历/pit快照）
    "行情.指数K线",
    "基础信息.股票列表",
    "资金流.北向资金",
    "资金流.融资融券",
    "财务.财务季报",
    "资金流.日频资金流_L2AMO16",  # mootdx L2 独立口径（与日K链路并行不冲突）
]


def run_all_latest(trigger: str = "manual"):
    """一键补拉四类关键数据到最新：按依赖安全顺序触发关键数据源。

    - 「行情.日K线综合视图」→ daily_pipeline 覆盖 日K/复权/增强/核心因子/L2资金流pytdx/5分钟K 全链路。
    - 「资金流.日频资金流_L2AMO16」→ mootdx L2 口径（独立表，与日K链路并行不冲突）。
    返回每源触发结果 + 并发防重：源已有 running 任务则跳过并标注。
    """
    results, busy = [], []
    running = {r["数据源标识"] for r in _rows(
        f"SELECT 数据源标识 FROM {_TASK_TABLE} WHERE 状态='running'")}
    for src in _RUN_ALL_SOURCES:
        plan = _rows(f"SELECT * FROM {_PLAN_TABLE} WHERE 数据源标识=?", [src])
        if not plan or not plan[0].get("执行命令"):
            results.append({"数据源标识": src, "skipped": True, "detail": "无自动命令或未配置"})
            continue
        if src in running:
            busy.append(src)
            results.append({"数据源标识": src, "skipped": True, "detail": "该源已有任务运行中，跳过并发触发"})
            continue
        r = run_update(src, trigger=trigger)
        results.append({"数据源标识": src, "任务ID": r.get("任务ID"),
                        "触发方式": r.get("触发方式")})
    return {"success": True, "results": results, "count": len(results),
            "并发跳过": busy}


def retry_task(task_id: str):
    """对失败任务手动重试：以该数据源新建一次 retry 任务。"""
    rows = _rows(f"SELECT * FROM {_TASK_TABLE} WHERE 任务ID=?", [task_id])
    if not rows:
        return {"success": False, "detail": "未找到该任务"}
    return run_update(rows[0]["数据源标识"], trigger="retry")


def list_tasks(limit: int = 50, source: str = "", status: str = ""):
    """查询运行台账（按开始时间倒序）。"""
    sql = f"SELECT * FROM {_TASK_TABLE}"
    conds, params = [], []
    if source:
        conds.append("数据源标识=?")
        params.append(source)
    if status:
        conds.append("状态=?")
        params.append(status)
    if conds:
        sql += " WHERE " + " AND ".join(conds)
    sql += " ORDER BY 开始时间 DESC LIMIT ?"
    params.append(int(limit))
    tasks = _rows(sql, params)
    for t in tasks:
        if t.get("下次重试时间") and t.get("状态") == "failed":
            t["展示状态"] = "待重试"
        else:
            t["展示状态"] = t.get("状态")
    return {"items": tasks, "count": len(tasks)}


def dependencies():
    """查询数据源依赖映射（数据源 → 衍生表 → 前端模块）。"""
    rows = _rows(f"SELECT * FROM {_DEP_TABLE} ORDER BY 数据源标识, 衍生表")
    grouped = {}
    for r in rows:
        grouped.setdefault(r["数据源标识"], []).append(
            {"衍生表": r["衍生表"], "前端模块": r["前端模块"]}
        )
    return {"items": grouped, "count": len(rows)}


# ======================================================================
# 内置调度器
# ======================================================================
def _is_trading_day():
    """轻量交易日判断：周一至周五视为交易日（节假日由数据链路 QMT 探针自动跳过）。"""
    return _dt.date.today().weekday() < 5


def _scheduler_loop():
    while not _scheduler_stop.is_set():
        try:
            _scheduler_tick()
        except Exception:  # noqa: BLE001
            pass
        _scheduler_stop.wait(60)


def _scheduler_tick():
    now = _dt.datetime.now()
    today = _dt.date.today().isoformat()
    hhmm = now.strftime("%H:%M")
    # IT-225-C③：每轮先收割孤儿 running 任务（自愈无人值守僵尸，幂等）。
    try:
        _reap_stale_running()
    except Exception:  # noqa: BLE001
        pass
    plans = _rows(f"SELECT * FROM {_PLAN_TABLE} WHERE 启用状态=TRUE")
    for p in plans:
        src = p["数据源标识"]
        cmd = p.get("执行命令")
        if not cmd:
            continue
        # ① 到点触发（窗口触发：HH:MM >= 计划时间，而非精确相等）
        #   IT-225-C④ 加固：旧逻辑「HH:MM == 计划时间」是单次瞬态窗口，一旦本 tick 因
        #   duckdb 锁等待/慢探测而跨分钟，当日即永久漏更（退回精确相等会错过的场景）。
        #   现改为「当前未成功 且 已到（或超过）计划时间点」，配合 _command_ran_today
        #   阻断（已建 running/success 任务则不重复触发）+ 冷却门禁（失败后按重试间隔
        #   再试），既吸收 tick 延迟韧性、又不紧循环刷子进程。
        plan_min = p.get("更新时间点")
        if plan_min and hhmm >= plan_min and not _already_succeeded_today(p, today):
            if p.get("运行日") == "交易日" and not _is_trading_day():
                continue
            if _command_ran_today(cmd):
                continue
            # 冷却门禁：若今日已尝试过（上次运行时间是今天）但尚未成功，则距上次尝试不足
            # 冷却间隔（取计划重试间隔，默认 15 分钟）时跳过，避免失败时每 60s 紧循环。
            last_t = p.get("上次运行时间")
            if last_t and _already_attempted_today(p, today):
                try:
                    span_min = (now - last_t).total_seconds() / 60.0
                    cooldown = max(int(p.get("重试间隔分钟") or 15), 15)
                    if span_min < cooldown:
                        continue
                except Exception:  # noqa: BLE001
                    pass
            run_update(src, trigger="auto")
        # ② 待重试触发（上次运行状态=待重试 且 到点）
        if p.get("上次运行状态") == "待重试" and p.get("上次运行时间") and now >= p["上次运行时间"]:
            run_update(src, trigger="retry")


def _already_succeeded_today(p, today: str) -> bool:
    """该更新计划今日是否已成功完成（用于到点触发门禁）。

    IT-225-C④：任意「已产生结果」的状态（成功/失败/中断）都会把 上次运行日期 置为今天。
    若用「今日未跑过」作门禁，当日 中断/failed 后正式到点不再触发 → 断更。
    改为只有「今日已成功」才跳过，否则允许当日到点重跑直至成功（无人值守自愈）。
    """
    return p.get("上次运行日期") == today and p.get("上次运行状态") == "成功"


def _command_ran_today(cmd: str) -> bool:
    rows = _rows(
        f"""SELECT COUNT(*) AS c FROM {_TASK_TABLE}
            WHERE 数据源标识 IN (SELECT 数据源标识 FROM {_PLAN_TABLE} WHERE 执行命令=?)
              AND 开始时间 >= CURRENT_DATE AND 状态 IN ('running','success')""",
        [cmd],
    )
    return bool(rows and rows[0]["c"] > 0)


def start_scheduler():
    """启动内置调度器线程（幂等）。"""
    global _scheduler_thread
    if _scheduler_thread and _scheduler_thread.is_alive():
        return
    _scheduler_stop.clear()
    _scheduler_thread = threading.Thread(target=_scheduler_loop, daemon=True)
    _scheduler_thread.start()
