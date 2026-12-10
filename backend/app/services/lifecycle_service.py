"""因子库 / 策略与因子生命周期 · 数据接口与状态持久化
策略工厂一键生成、生命周期状态流转、因子库增删改查，统一落库到独立结果库(bt_results.duckdb)。
前端 localStorage 作为快速缓存与离线兜底，后端 DuckDB 为权威持久化，两端写穿同步。

数据模型（三张表，均落在「生命周期」schema 下）：
  生命周期.策略     策略ID/名称/标签/类型/状态/来源/节点JSON/连线JSON/更新时间/创建时间
  生命周期.因子     因子ID/名称/类别/阶段/IC值/关键词JSON/来源/更新时间/创建时间
  生命周期.流转记录 记录ID/对象类型/对象ID/原状态/新状态/备注/时间  （生命周期审计流）
"""
import functools
import json
import traceback
import uuid
from datetime import datetime

import duckdb

from .. import config, db
from . import factor_validate


def _locked(fn):
    """把函数体纳入全局共享写锁（bt_results.duckdb 单写锁）。

    本模块所有读写都用可写连接（_connect()），与因子进化/配方实证/回测落库等
    写同一结果库的模块共用 app/db.dbc_write_lock，杜绝跨模块各自持锁导致的
    非全局串行化（"Conflict on update!" / "different configuration"）。
    """
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with db.dbc_write_lock:
            return fn(*args, **kwargs)
    return wrapper


def _connect():
    import duckdb
    return duckdb.connect(config.BT_DB_PATH, read_only=False)


def _now():
    return datetime.now()


def _fmt(dt):
    if not dt:
        return ""
    try:
        return dt.strftime("%m-%d %H:%M")
    except Exception:  # noqa: BLE001
        return str(dt)[:16]


def init_schema(con):
    """建库建表（幂等）。"""
    con.execute("CREATE SCHEMA IF NOT EXISTS 生命周期")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 生命周期.策略 (
            策略ID      VARCHAR PRIMARY KEY,
            名称        VARCHAR,
            标签        VARCHAR,
            类型        VARCHAR,
            状态        VARCHAR,
            来源        VARCHAR,
            节点JSON    VARCHAR,
            连线JSON    VARCHAR,
            表现JSON    VARCHAR,
            更新时间    TIMESTAMP,
            创建时间    TIMESTAMP
        )
        """
    )
    # 兼容旧库：已存在但缺 表现JSON 列时补列（幂等迁移，供后端 D9 判据读取回测/模拟盘表现）
    try:
        con.execute("ALTER TABLE 生命周期.策略 ADD COLUMN IF NOT EXISTS 表现JSON VARCHAR")
    except Exception:  # noqa: BLE001
        pass
    # J-01 版本管理：主表加「当前版本」列（幂等迁移）。策略每次有变更自动生成不可变快照，版本号单调递增。
    try:
        con.execute("ALTER TABLE 生命周期.策略 ADD COLUMN IF NOT EXISTS 当前版本 INTEGER")
    except Exception:  # noqa: BLE001
        pass
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 生命周期.策略版本快照 (
            快照ID            VARCHAR PRIMARY KEY,
            策略ID            VARCHAR,
            版本号            INTEGER,
            名称              VARCHAR,
            标签              VARCHAR,
            类型              VARCHAR,
            状态              VARCHAR,
            来源              VARCHAR,
            节点JSON          VARCHAR,
            连线JSON          VARCHAR,
            表现JSON          VARCHAR,
            操作类型          VARCHAR,
            操作备注          VARCHAR,
            血缘锚点前版本号   INTEGER,
            创建时间          TIMESTAMP,
            UNIQUE(策略ID, 版本号)
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 生命周期.因子 (
            因子ID      VARCHAR PRIMARY KEY,
            名称        VARCHAR,
            类别        VARCHAR,
            阶段        VARCHAR,
            IC值        DOUBLE,
            IR值        DOUBLE,
            IC趋势JSON  VARCHAR,
            关键词JSON   VARCHAR,
            来源        VARCHAR,
            更新时间    TIMESTAMP,
            创建时间    TIMESTAMP,
            "公式/定义"    VARCHAR,
            白话说明    VARCHAR,
            本地可算    VARCHAR,
            计算说明    VARCHAR,
            URL          VARCHAR,
            收集文件    VARCHAR,
            验证状态    VARCHAR
        )
        """
    )
    # 兼容旧库：已存在但缺 IR/趋势列时补列（幂等迁移）
    try:
        con.execute("ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS IR值 DOUBLE")
        con.execute("ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS IC趋势JSON VARCHAR")
    except Exception:  # noqa: BLE001
        pass
    # 兼容旧库：缺详情列时补列（IT-055 因子库 8000 因子详情卡展示用）
    for col, typ in [("公式/定义", "VARCHAR"), ("白话说明", "VARCHAR"),
                     ("本地可算", "VARCHAR"), ("计算说明", "VARCHAR"),
                     ("URL", "VARCHAR"), ("收集文件", "VARCHAR"), ("验证状态", "VARCHAR")]:
        try:
            con.execute(f"ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS \"{col}\" {typ}")
        except Exception:  # noqa: BLE001
            pass
    # IT-234 因子域自进化闭环：评估列扩展（幂等，兼容旧数据；前端因子库评估属性展示与 D2 判断支撑用）
    for col, typ in [("样本量", "INTEGER"), ("数据覆盖度", "DOUBLE"),
                     ("最近验证时间", "TIMESTAMP"), ("换手率月均", "DOUBLE"),
                     ("衰减斜率", "DOUBLE"), ("拥挤度", "DOUBLE"), ("评估JSON", "VARCHAR"),
                     ("健康等级", "VARCHAR"), ("建议动作", "VARCHAR")]:
        try:
            con.execute(f"ALTER TABLE 生命周期.因子 ADD COLUMN IF NOT EXISTS {col} {typ}")
        except Exception:  # noqa: BLE001
            pass
    # IT-234 因子评估快照（历史留痕，主键 (因子ID, 快照时间)，供多窗口评估对比）
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 生命周期.因子评估快照 (
            因子ID      VARCHAR,
            快照时间    TIMESTAMP,
            IC值        DOUBLE,
            IR值        DOUBLE,
            近1月IC     DOUBLE,
            近3月IC     DOUBLE,
            近1年IC     DOUBLE,
            换手率月均  DOUBLE,
            衰减斜率    DOUBLE,
            拥挤度      DOUBLE,
            样本量      INTEGER,
            数据覆盖度  DOUBLE,
            评估JSON    VARCHAR,
            创建时间    TIMESTAMP,
            PRIMARY KEY (因子ID, 快照时间)
        )
        """
    )
    # IT-234 策略×因子血缘映射（主键 (策略ID, 因子ID) 唯一，UPSERT 幂等）
    con.execute("CREATE SCHEMA IF NOT EXISTS 策略因子")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 策略因子.策略因子映射 (
            策略ID      VARCHAR,
            因子ID      VARCHAR,
            因子名称    VARCHAR,
            权重        DOUBLE,
            权重方式    VARCHAR,
            快照时间    TIMESTAMP,
            创建时间    TIMESTAMP,
            create_by   VARCHAR,
            PRIMARY KEY (策略ID, 因子ID)
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS 生命周期.流转记录 (
            记录ID      VARCHAR PRIMARY KEY,
            对象类型    VARCHAR,
            对象ID      VARCHAR,
            原状态      VARCHAR,
            新状态      VARCHAR,
            备注        VARCHAR,
            时间        TIMESTAMP
        )
        """
    )
    # J-01 存量基线：为从未有过快照的存量策略补 v1 初始基线快照（幂等，仅在缺 v1 时写入）
    _backfill_v1_baseline(con)


# ==================== D9 数据准入门槛（权威后端，与前端 lifeGate 同源口径，防越级） ====================
_GATE_IC_STORE = 0.03    # 因子 验证中→入库 最低 |IC|（良好档起点，行业最佳实践）
_GATE_IR_STORE = 0.15    # 因子 验证中→入库 最低 |IR|（良好档起点，行业最佳实践；与 IC 双门槛并列）
_GATE_SAMPLE_MIN = 500   # 因子 候选→验证中 最低样本量（数据够不够，验证才具代表性）
_GATE_ANN_CEIL = 0.0     # 策略 已回测→已通过 最低年化（>0 即有正收益方可验收）
_GATE_SIM_DD = 0.30      # 策略 模拟盘→实盘 最大回撤上限（30%，过高禁上实盘）

# 用户特批入库白名单（IT-067）：主机明确决定「综合得分/均线乖差」IC 略低于 0.03（0.0291/0.0273）但 IR 强达标
# 时仍入库。这是【具名、可审计、单因子】的特批，非全局放宽门槛；特批因子仍需 |IR|>=0.15，并在流转记录注明「用户特批」。
# 口径：cu11=均线乖差(ma_diff)，cu19=综合得分(combo_score)。不得加入更多因子除非用户再次明确点名。
_SPECIAL_APPROVE_STORE = {"cu11", "cu19"}


def _num(obj, key):
    """安全取数值字段，None/异常返回 None。"""
    try:
        v = (obj or {}).get(key)
        return float(v) if v is not None else None
    except Exception:  # noqa: BLE001
        return None


def _pct(v):
    try:
        return f"{v * 100:.1f}%"
    except Exception:  # noqa: BLE001
        return "--"


def _strategy_gate(nodes, bt, sim, to):
    """D9 策略流转数据准入门槛（与前端 lifeGate 同源口径）。不达标返回"差在哪"文案，达标返回 None。"""
    if to in ("backtest", "backtesting"):
        # 设计中→回测中/已回测 都需画布回测链路完整（数据源/选股/输出 三要素）
        types = set((n or {}).get("type") for n in (nodes or []))
        if not ({"data", "select", "output"} <= types):
            return "画布回测链路不完整（缺 数据源/选股/输出 模块），先去画布补全再提交回测。"
        return None
    if to == "optimizing":
        if _num(bt, "ann") is None and _num(bt, "ret") is None:
            return "尚无回测结果作为寻优基线，请先提交基础回测。"
        return None
    if to == "validated":
        ann = _num(bt, "ann")
        if ann is None:
            return "尚无回测结果，无法进行四段验收，请先提交回测。"
        if ann <= _GATE_ANN_CEIL:
            return f"回测年化 {_pct(ann)} 未达正收益，暂不建议验收通过，建议先调优。"
        return None
    if to == "live":
        sim_ann = _num(sim, "ann")
        sim_dd = _num(sim, "dd")
        if sim_ann is None and sim_dd is None:
            return "模拟盘尚无运行表现数据，请先在模拟盘运行并观察收益/回撤达标后再部署实盘（高风险）。"
        if sim_ann is None or sim_ann <= 0:
            return f"模拟盘年化 {_pct(sim_ann if sim_ann is not None else 0)} 未达正收益，暂不建议上实盘，先优化模拟表现。"
        if sim_dd is not None and sim_dd > _GATE_SIM_DD:
            return f"模拟盘最大回撤 {_pct(sim_dd)} 超 {_pct(_GATE_SIM_DD)}，风险过高，暂不建议上实盘。"
        return None
    return None


def _strategy_gate_current(nodes, bt, sim, state):
    """D9 数据一致性对账：核对"当前状态"是否被数据支撑（防历史越级状态误导用户）。
    返回 {ok, reason, suggest}。ok=False 表示当前状态与数据不符，suggest 为数据一致的回退状态。
    与 _strategy_gate（流转目标门槛）同源口径。"""
    ann = _num(bt, "ann")
    sim_ann = _num(sim, "ann")
    sim_dd = _num(sim, "dd")
    if state == "backtesting":
        # 回测中为进行态：若已产出了回测结果却仍停在「回测中」（异常/中断后未流转），
        # 则对账为应回退到「已回测」；否则视为合理的进行中状态，放行。
        if ann is not None:
            return {"ok": False,
                    "reason": "回测已完成但状态仍停在「回测中」，请同步为「已回测」并查看结果",
                    "suggest": "backtest"}
        return {"ok": True, "reason": "", "suggest": ""}
    if state == "validated":
        if ann is None:
            return {"ok": False,
                    "reason": "状态为「已通过」但无回测结果，该状态无法成立",
                    "suggest": "design"}
        if ann <= _GATE_ANN_CEIL:
            return {"ok": False,
                    "reason": f"回测年化 {_pct(ann)} 为负，「已通过」状态无法成立",
                    "suggest": "backtest"}
        return {"ok": True, "reason": "", "suggest": ""}
    if state == "optimizing":
        if ann is None:
            return {"ok": False,
                    "reason": "状态为「寻优中」但无回测基线，该状态无法成立",
                    "suggest": "backtest"}
        return {"ok": True, "reason": "", "suggest": ""}
    if state == "simulation":
        if ann is None:
            return {"ok": False,
                    "reason": "状态为「模拟盘」但无回测数据，该状态无法成立",
                    "suggest": "backtest"}
        return {"ok": True, "reason": "", "suggest": ""}
    if state == "live":
        if sim_ann is None and sim_dd is None:
            return {"ok": False,
                    "reason": "状态为「实盘」但无模拟盘表现数据（高风险），该状态无法成立",
                    "suggest": "simulation"}
        return {"ok": True, "reason": "", "suggest": ""}
    return {"ok": True, "reason": "", "suggest": ""}


def _factor_gate_current(ic, ir, stage, fid=""):
    """D9 因子数据一致性对账：已入库须 |IC|>=0.03 且 |IR|>=0.15 双达标（特批白名单除外）。返回 {ok, reason, suggest}。"""
    v = float(ic or 0.0)
    w = float(ir or 0.0)
    if stage == "stored":
        if fid in _SPECIAL_APPROVE_STORE:
            if abs(w) < _GATE_IR_STORE:
                return {"ok": False,
                        "reason": f"状态为「已入库」但该因子为特批入库，仍需 IR {w:.3f} 达 {_GATE_IR_STORE:.3f} 门槛，该状态无法成立",
                        "suggest": "validating"}
            return {"ok": True, "reason": "特批入库（用户特批）", "suggest": ""}
        if abs(v) < _GATE_IC_STORE or abs(w) < _GATE_IR_STORE:
            miss = []
            if abs(v) < _GATE_IC_STORE:
                miss.append(f"IC {v:.3f} 未达 {_GATE_IC_STORE:.3f}")
            if abs(w) < _GATE_IR_STORE:
                miss.append(f"IR {w:.3f} 未达 {_GATE_IR_STORE:.3f}")
            return {"ok": False,
                    "reason": f"状态为「已入库」但{'；'.join(miss)}（IC/IR 双门槛），该状态无法成立",
                    "suggest": "validating"}
    return {"ok": True, "reason": "", "suggest": ""}


def _build_gate_report(perf):
    """把策略的表现JSON（bt/sim/overfit）组装为三级闸门引擎可读的 report。"""
    bt = (perf or {}).get("bt") or {}
    sim = (perf or {}).get("sim") or {}
    overfit = (perf or {}).get("overfit") or {}
    return {
        "metrics": bt,
        "params": (bt or {}).get("params") or {},
        "bt": bt,
        "sim": sim,
        "overfit": overfit,
        "comply": (bt or {}).get("comply") or (bt or {}).get("compliance") or {},
        "train": (overfit or {}).get("train") or {},
        "test": (overfit or {}).get("test") or {},
        "oos": (overfit or {}).get("oos") or {},
        "verified": (overfit or {}).get("verified") or {},
    }


def _strategy_gate_intercept(sid, to, perf):
    """IT-009 三级强制质量闸门硬拦截（生命周期联动）。

    已通过(validated)：三级闸门整体不为红（fail 拦截）
    实盘(live)：三级闸门整体全绿（pass 才放行）
    其余状态不在闸门拦截范围，交由既有 D9 数据门槛判定。
    返回 None 放行；返回文案则该状态被闸门拦截（含拦截留痕）。
    """
    if to not in ("validated", "live"):
        return None
    try:
        from ..gate import GateEngine
        engine = GateEngine()
        r = engine.run_for_strategy(sid, _build_gate_report(perf), trigger_by="lifecycle")
        overall = (r or {}).get("overall", "warn")
        # 取真正未通过的子闸门（排除策略总闸的汇总回声），并按文案去重
        failed = []
        seen = set()
        for g in (r or {}).get("gates", []):
            if g.get("verdict") != "fail" or g.get("gate_id") == "strategy_total":
                continue
            txt = g.get("summary", "").strip()
            if txt and txt not in seen:
                seen.add(txt)
                failed.append(txt)
        det = "；".join(failed) or "存在未通过或未交付的三级闸门"
        if to == "live":
            if overall != "pass":
                return f"上实盘须通过全部三级闸门（数据质量/回测合规/过拟合），当前未达标：{det}"
            return None
        # validated
        if overall == "fail":
            return f"验收须通过三级闸门，当前有闸门未通过：{det}"
        return None
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        # 引擎异常不阻断原有 D9 门槛；记录告警提示，交由用户核查
        return f"三级闸门引擎执行异常，本次验收未通过闸门校验：{str(e)[:150]}"


# ==================== 策略 ====================

def _read_strategy_core(con, sid):
    """读取策略主表关键字段（含当前版本），用于版本变更检测。不存在返回 None。"""
    row = con.execute(
        "SELECT 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON, 当前版本 "
        "FROM 生命周期.策略 WHERE 策略ID=?", [sid],
    ).fetchone()
    if row is None:
        return None
    cols = [d[0] for d in con.description]
    return dict(zip(cols, row))


def _json_equal(a, b):
    """JSON 语义相等（忽略键序/空白），用于判断策略内容是否真正变化，避免空快照。"""
    try:
        return json.loads(a or "null") == json.loads(b or "null")
    except Exception:  # noqa: BLE001
        return (a or "") == (b or "")


def _insert_snapshot(con, sid, name, suffix, stype, status, source,
                     nodes, edges, perf, version, ts, op, note, from_version=None):
    """写入一条不可变版本快照。血缘锚点前版本号=from_version（回滚时指向被回滚到的版本）。"""
    con.execute(
        """
        INSERT INTO 生命周期.策略版本快照
        (快照ID, 策略ID, 版本号, 名称, 标签, 类型, 状态, 来源,
         节点JSON, 连线JSON, 表现JSON, 操作类型, 操作备注, 血缘锚点前版本号, 创建时间)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [str(uuid.uuid4()), sid, version, name, suffix, stype, status, source,
         nodes, edges, perf, op, note or "", from_version, ts],
    )


def _backfill_v1_baseline(con):
    """为存量策略补齐 v1 初始基线快照（幂等，供 init_schema 调用）。

    J-01 上线前落库的存量策略从未生成过版本快照。用其当前行状态补一条 v1 基线快照
    并回写 当前版本=1，使「当前版本 与 快照」真实一一对应，杜绝版本历史空洞。
    已具 v1 快照的策略跳过，绝不动既有快照、不覆盖用户数据。
    返回本次补齐条数。
    """
    try:
        rows = con.execute(
            """
            SELECT s.策略ID, s.名称, s.标签, s.类型, s.状态, s.来源,
                   s.节点JSON, s.连线JSON, s.表现JSON
            FROM 生命周期.策略 s
            LEFT JOIN 生命周期.策略版本快照 v
              ON v.策略ID = s.策略ID AND v.版本号 = 1
            WHERE v.快照ID IS NULL
            """
        ).fetchall()
        if not rows:
            return 0
        cols = [d[0] for d in con.description]
        nowt = _now()
        for r in rows:
            d = dict(zip(cols, r))
            con.execute("UPDATE 生命周期.策略 SET 当前版本=? WHERE 策略ID=?", [1, d["策略ID"]])
            _insert_snapshot(con, d["策略ID"], d["名称"], d["标签"], d["类型"],
                             d["状态"], d["来源"], d["节点JSON"], d["连线JSON"],
                             d["表现JSON"], 1, nowt, "初始基线",
                             "J-01 版本管理上线 · 存量基线快照", None)
        con.commit()
        return len(rows)
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return 0


@_locked
def sync_strategies(items):
    """批量 upsert 策略（策略工厂一键生成/画布保存时调用）。

    J-01 版本管理：首次落库生成 v1 快照；内容有变更时生成下一个版本（版本号单调递增）并同步「当前版本」；
    内容未变化（仅更新时间刷新）不生成空快照，避免版本号被无意义操作刷高。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        n = 0
        nowt = _now()
        for it in items or []:
            sid = it.get("id")
            if not sid:
                continue
            name = it.get("name") or "未命名策略"
            suffix = it.get("suffix") or it.get("标签")
            stype = it.get("type") or it.get("标签")
            status = it.get("status") or it.get("lifeStage") or "draft"
            source = it.get("source")
            nodes = json.dumps(it.get("nodes") or [], ensure_ascii=False)
            edges = json.dumps(it.get("edges") or [], ensure_ascii=False)
            perf = json.dumps(
                {"bt": it.get("bt") or {}, "sim": it.get("sim") or {}}, ensure_ascii=False
            )
            old = _read_strategy_core(con, sid)
            n += 1
            if old is not None:
                changed = (
                    (old.get("名称") or "") != name
                    or (old.get("标签") or "") != (suffix or "")
                    or (old.get("类型") or "") != (stype or "")
                    or (old.get("状态") or "") != status
                    or (old.get("来源") or "") != (source or "")
                    or not _json_equal(old.get("节点JSON"), nodes)
                    or not _json_equal(old.get("连线JSON"), edges)
                    or not _json_equal(old.get("表现JSON"), perf)
                )
                if not changed:
                    # 内容未变化：仅刷新更新时间，不新增快照、不动版本号（防空快照刷版本）
                    con.execute("UPDATE 生命周期.策略 SET 更新时间=? WHERE 策略ID=?", [nowt, sid])
                    continue
                new_version = (old.get("当前版本") or 0) + 1
                con.execute(
                    """
                    INSERT INTO 生命周期.策略
                    (策略ID, 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON, 当前版本, 更新时间, 创建时间)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (策略ID) DO UPDATE SET
                      名称=excluded.名称, 标签=excluded.标签, 类型=excluded.类型,
                      状态=excluded.状态, 来源=excluded.来源, 节点JSON=excluded.节点JSON,
                      连线JSON=excluded.连线JSON, 表现JSON=excluded.表现JSON,
                      当前版本=excluded.当前版本, 更新时间=excluded.更新时间
                    """,
                    [sid, name, suffix, stype, status, source, nodes, edges, perf,
                     new_version, nowt, nowt],
                )
                _insert_snapshot(con, sid, name, suffix, stype, status, source,
                                 nodes, edges, perf, new_version, nowt, "画布保存",
                                 "画布保存/自动生成", old.get("当前版本"))
            else:
                # 首次落库：生成 v1 快照
                new_version = 1
                con.execute(
                    """
                    INSERT INTO 生命周期.策略
                    (策略ID, 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON, 当前版本, 更新时间, 创建时间)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [sid, name, suffix, stype, status, source, nodes, edges, perf,
                     new_version, nowt, nowt],
                )
                _insert_snapshot(con, sid, name, suffix, stype, status, source,
                                 nodes, edges, perf, new_version, nowt, "画布保存",
                                 "首次创建", None)
        con.commit()
        return {"success": True, "synced": n}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _parse_strategy_row(d):
    """把一条 生命周期.策略 行解析为前端策略对象（与 get_strategy 同口径，保证两端字段一致）。"""
    d["id"] = d.pop("策略ID")
    d["name"] = d.pop("名称")
    d["suffix"] = d.pop("标签")
    d["type"] = d.pop("类型")
    d["status"] = d.pop("状态")
    d["source"] = d.pop("来源")
    d["currentVersion"] = d.pop("当前版本") or 1
    try:
        d["nodes"] = json.loads(d.pop("节点JSON") or "[]")
    except Exception:  # noqa: BLE001
        d["nodes"] = []
    try:
        d["edges"] = json.loads(d.pop("连线JSON") or "[]")
    except Exception:  # noqa: BLE001
        d["edges"] = []
    try:
        _perf = json.loads(d.pop("表现JSON") or "{}")
    except Exception:  # noqa: BLE001
        _perf = {}
    d["bt"] = _perf.get("bt") or {}
    d["sim"] = _perf.get("sim") or {}
    d["updatedAt"] = _fmt(d.pop("更新时间"))
    d["createdAt"] = _fmt(d.pop("创建时间"))
    # D9 数据一致性对账（权威）：核对"当前状态"是否被回测/模拟盘数据支撑，异常则给出建议回退态
    d["chk"] = _strategy_gate_current(
        d.get("nodes") or [], d.get("bt") or {}, d.get("sim") or {},
        d.get("status") or "draft",
    )
    return d


def _strategy_bt_flat(bt):
    """从策略 bt 表现中提取扁平指标（兼容 metrics 嵌套与旧扁平格式），供排序/推荐统一口径。
    返回 {ann, dd, sharpe, ex}，缺失项为 None。"""
    if not bt:
        return {"ann": None, "dd": None, "sharpe": None, "ex": None}
    m = bt.get("metrics") or {}
    ann = m.get("annual_return")
    if ann is None:
        ann = bt.get("ann")
    dd = m.get("max_drawdown")
    if dd is None:
        dd = bt.get("dd")
    sh = m.get("sharpe")
    if sh is None:
        sh = bt.get("sharpe")
    ex = m.get("excess_return")
    if ex is None:
        ex = bt.get("ex")
    return {"ann": ann, "dd": dd, "sharpe": sh, "ex": ex}


@_locked
def list_strategies(page=0, size=0, q="", status="", type="", source="", sort="time", dir="auto", lite=False):
    """查询策略列表（IT-066：支持分页/搜索/筛选/排序/lite 轻量模式，后端权威）。

    - page/size：分页（size<=0 表示不分页全量返回，兼容旧前端调用）
    - q：模糊搜索 名称/类型/来源
    - status/type/source：精确筛选
    - sort：time(更新时间) / name(名称) / ann(年化) / dd(回撤) / sharpe(夏普)
    - dir：auto(按字段语义默认方向) / asc / desc，手动覆盖排序方向
    - lite：True 时不返回 nodes/edges（列表页轻量模式，避免全量画布结构撑爆响应）

    IT-142：排序字段与方向分离。各字段默认「最佳方向」：
      time/ann/sharpe → desc（最新/最高回报/最优风险调整回报在前）
      name/dd        → asc（字典序 / 回撤最小在前，回撤为正值，越小越优）
    """
    # 字段语义默认方向（dir='auto' 时使用）
    DEF_REV = {"time": True, "name": False, "ann": True, "dd": False, "sharpe": True}
    con = None
    try:
        con = _connect()
        init_schema(con)
        rows = con.execute(
            "SELECT 策略ID, 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON, 当前版本, 更新时间, 创建时间 "
            "FROM 生命周期.策略"
        ).fetchall()
        cols = [d[0] for d in con.description]
        out = []
        for r in rows:
            d = _parse_strategy_row(dict(zip(cols, r)))
            out.append(d)
        # ---- 搜索 ----
        if q:
            _q = q.strip().lower()
            out = [d for d in out if _q in (d["name"] or "").lower()
                   or _q in (d["type"] or "").lower() or _q in (d["source"] or "").lower()]
        # ---- 筛选 ----
        if status:
            out = [d for d in out if d["status"] == status]
        if type:
            out = [d for d in out if d["type"] == type]
        if source:
            out = [d for d in out if d["source"] == source]
        # ---- 排序（Python 层，bt 指标在 JSON 内无法 SQL 排序；624 条量级可接受）----
        _d = dir.strip().lower() if dir else "auto"
        rev = DEF_REV.get(sort, True) if _d == "auto" else (_d == "desc")
        if sort == "name":
            out.sort(key=lambda d: d["name"] or "", reverse=rev)
        elif sort == "ann":
            out.sort(key=lambda d: _strategy_bt_flat(d["bt"])["ann"] if _strategy_bt_flat(d["bt"])["ann"] is not None else -999, reverse=rev)
        elif sort == "dd":
            out.sort(key=lambda d: _strategy_bt_flat(d["bt"])["dd"] if _strategy_bt_flat(d["bt"])["dd"] is not None else 999, reverse=rev)
        elif sort == "sharpe":
            out.sort(key=lambda d: _strategy_bt_flat(d["bt"])["sharpe"] if _strategy_bt_flat(d["bt"])["sharpe"] is not None else -999, reverse=rev)
        else:
            out.sort(key=lambda d: d["updatedAt"] or "", reverse=rev)
        total = len(out)
        # ---- lite 轻量模式：剥离画布结构，仅保留元数据+绩效+对账 ----
        if lite:
            for d in out:
                d.pop("nodes", None)
                d.pop("edges", None)
        # ---- 分页 ----
        if size and size > 0:
            start = page * size
            out = out[start:start + size]
        return {"success": True, "items": out, "total": total, "page": page, "size": size}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300], "items": [], "total": 0}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# 达标策略推荐 · 默认达标标准（IT-066：181 条真实回测中达标策略优先生成推荐）
# 对齐项目 D9 门槛口径：年化>0（正收益）、夏普>0、最大回撤<40%（合理风控）、超额>0（跑赢基准）
REC_ANN_MIN = 0.0
REC_SHARPE_MIN = 0.0
REC_DD_MAX = 0.40
REC_EX_MIN = 0.0


@_locked
def recommend_strategies(limit=10, ann_min=None, sharpe_min=None, dd_max=None, ex_min=None):
    """达标策略优先生成推荐（IT-066）。

    从 生命周期.策略 读取真实回测表现（表现JSON.bt），按达标标准筛选：
      年化收益 > ann_min（默认 0）、夏普 > sharpe_min（默认 0）、
      最大回撤 < dd_max（默认 0.40）、超额收益 > ex_min（默认 0）。
    综合评分（0-100）= 年化 40% + 夏普 30% + 回撤 20% + 超额 10%（相对池内最优归一化）。
    只读不写，不改变任何策略状态；未达标策略如实排除并说明达标标准。
    """
    ann_min = REC_ANN_MIN if ann_min is None else ann_min
    sharpe_min = REC_SHARPE_MIN if sharpe_min is None else sharpe_min
    dd_max = REC_DD_MAX if dd_max is None else dd_max
    ex_min = REC_EX_MIN if ex_min is None else ex_min
    con = None
    try:
        con = _connect()
        init_schema(con)
        rows = con.execute(
            "SELECT 策略ID, 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON, 当前版本, 更新时间, 创建时间 "
            "FROM 生命周期.策略"
        ).fetchall()
        cols = [d[0] for d in con.description]
        cands = []
        for r in rows:
            d = _parse_strategy_row(dict(zip(cols, r)))
            bt = _strategy_bt_flat(d["bt"])
            ann, dd, sh, ex = bt["ann"], bt["dd"], bt["sharpe"], bt["ex"]
            # 必须有真实回测指标（metrics 或扁平格式）才算"已回测"，无指标不参与推荐
            if ann is None and sh is None and dd is None:
                continue
            # 达标判定：缺失的指标按不达标处理（诚实：缺项不冒充达标）
            if ann is None or ann <= ann_min:
                continue
            if sh is None or sh <= sharpe_min:
                continue
            if dd is None or dd >= dd_max:
                continue
            if ex is None or ex <= ex_min:
                continue
            cands.append({"d": d, "ann": ann, "dd": dd, "sharpe": sh, "ex": ex})
        if not cands:
            return {"success": True, "criteria": _rec_criteria(ann_min, sharpe_min, dd_max, ex_min),
                    "candidates": [], "total": 0}
        # 归一化评分（相对池内最优）
        max_ann = max(c["ann"] for c in cands)
        max_sh = max(c["sharpe"] for c in cands)
        max_ex = max(c["ex"] for c in cands)
        for c in cands:
            s_ann = c["ann"] / max_ann if max_ann > 0 else 0
            s_sh = c["sharpe"] / max_sh if max_sh > 0 else 0
            s_dd = max(0.0, 1.0 - c["dd"] / dd_max)
            s_ex = c["ex"] / max_ex if max_ex > 0 else 0
            c["score"] = round(100 * (0.40 * s_ann + 0.30 * s_sh + 0.20 * s_dd + 0.10 * s_ex), 1)
        cands.sort(key=lambda c: c["score"], reverse=True)
        out = []
        for c in cands[:limit]:
            d = c["d"]
            out.append({
                "id": d["id"], "name": d["name"], "type": d["type"], "status": d["status"],
                "source": d["source"], "updatedAt": d["updatedAt"],
                "bt": d["bt"], "sim": d["sim"], "chk": d["chk"],
                "ann": c["ann"], "dd": c["dd"], "sharpe": c["sharpe"], "ex": c["ex"],
                "score": c["score"],
                "reason": _rec_reason(c["ann"], c["dd"], c["sharpe"], c["ex"]),
            })
        return {"success": True, "criteria": _rec_criteria(ann_min, sharpe_min, dd_max, ex_min),
                "candidates": out, "total": len(cands)}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300], "candidates": [], "total": 0}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _rec_criteria(ann_min, sharpe_min, dd_max, ex_min):
    return {
        "ann_min": ann_min, "sharpe_min": sharpe_min,
        "dd_max": dd_max, "ex_min": ex_min,
        "desc": f"年化>{ann_min:.0%} · 夏普>{sharpe_min:.0f} · 最大回撤<{dd_max:.0%} · 超额>{ex_min:.0%}",
    }


def _rec_reason(ann, dd, sharpe, ex):
    parts = []
    if ann is not None:
        parts.append(f"年化 {ann:.1%}")
    if sharpe is not None:
        parts.append(f"夏普 {sharpe:.2f}")
    if dd is not None:
        parts.append(f"回撤 {dd:.1%}")
    if ex is not None:
        parts.append(f"超额 {ex:.1%}")
    return " · ".join(parts)


@_locked
def get_strategy(sid):
    """按 ID 查询单个策略（含完整节点/连线），未找到时 item=None。

    供前端在 localStorage 精简持久化（仅元数据）时，于打开策略时按需回源补全结构。
    与 list_strategies 同口径解析，保证两端字段一致，避免"列表可见却打开缺节点"。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute(
            "SELECT 策略ID, 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON, 当前版本, 更新时间, 创建时间 "
            "FROM 生命周期.策略 WHERE 策略ID = ? ORDER BY 更新时间 DESC LIMIT 1",
            [sid],
        ).fetchone()
        if row is None:
            return {"success": False, "detail": f"策略不存在：{sid}", "item": None}
        cols = [d[0] for d in con.description]
        d = dict(zip(cols, row))
        d["id"] = d.pop("策略ID")
        d["name"] = d.pop("名称")
        d["suffix"] = d.pop("标签")
        d["type"] = d.pop("类型")
        d["status"] = d.pop("状态")
        d["source"] = d.pop("来源")
        d["currentVersion"] = d.pop("当前版本") or 1
        try:
            d["nodes"] = json.loads(d.pop("节点JSON") or "[]")
        except Exception:  # noqa: BLE001
            d["nodes"] = []
        try:
            d["edges"] = json.loads(d.pop("连线JSON") or "[]")
        except Exception:  # noqa: BLE001
            d["edges"] = []
        try:
            perf = json.loads(d.pop("表现JSON") or "{}")
        except Exception:  # noqa: BLE001
            perf = {}
        d["bt"] = perf.get("bt") or {}
        d["sim"] = perf.get("sim") or {}
        d["updatedAt"] = _fmt(d.pop("更新时间"))
        d["createdAt"] = _fmt(d.pop("创建时间"))
        d["chk"] = _strategy_gate_current(
            d.get("nodes") or [], d.get("bt") or {}, d.get("sim") or {},
            d.get("status") or "draft",
        )
        return {"success": True, "item": d}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300], "item": None}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def set_strategy_state(sid, state, note=""):
    """更新策略生命周期状态，并写入流转记录。

    D9 门槛：不只校验流转合法性，还做数据准入门槛判定（与前端 lifeGate 同源口径）。
    后端权威落库同样拦截，避免绕过前端直接改库越级上实盘/验收（反孤岛：不依赖单一入口）。
    """
    try:
        assert state in _STRATEGY_STATES, f"非法策略状态：{state}"
    except AssertionError as e:
        return {"success": False, "detail": str(e)}
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute(
            "SELECT 状态, 节点JSON, 表现JSON FROM 生命周期.策略 WHERE 策略ID=?", [sid]
        ).fetchone()
        old = (row[0] if row else None) or "draft"
        if not _can_transit(old, state, _STRATEGY_TRANSITIONS):
            return {
                "success": False,
                "detail": f"非法流转：策略当前为「{old}」，不能直接转为「{state}」",
                "from": old,
                "to": state,
            }
        # D9 数据准入门槛：读取画布节点与回测/模拟盘表现，未达标即拦截并说明差在哪
        nodes = []
        try:
            nodes = json.loads(row[1]) if (row and row[1]) else []
        except Exception:  # noqa: BLE001
            nodes = []
        perf = {}
        try:
            perf = json.loads(row[2]) if (row and row[2]) else {}
        except Exception:  # noqa: BLE001
            perf = {}
        gate_err = _strategy_gate(nodes, perf.get("bt") or {}, perf.get("sim") or {}, state)
        if gate_err:
            return {
                "success": False,
                "detail": gate_err,
                "from": old,
                "to": state,
            }
        # IT-009 三级强制质量闸门硬拦截：已通过须三级闸门不为红；上实盘须全绿。
        gate_intercept = _strategy_gate_intercept(sid, state, perf)
        if gate_intercept:
            return {
                "success": False,
                "detail": gate_intercept,
                "from": old,
                "to": state,
                "gate_blocked": True,
            }
        con.execute(
            "UPDATE 生命周期.策略 SET 状态=?, 更新时间=? WHERE 策略ID=?",
            [state, _now(), sid],
        )
        con.execute(
            "INSERT INTO 生命周期.流转记录 "
            "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
            [str(uuid.uuid4()), "strategy", sid, old, state, note or "", _now()],
        )
        con.commit()
        return {"success": True, "id": sid, "from": old, "to": state}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def delete_strategy(sid):
    con = None
    try:
        con = _connect()
        init_schema(con)
        con.execute("DELETE FROM 生命周期.策略 WHERE 策略ID=?", [sid])
        con.execute("DELETE FROM 生命周期.策略版本快照 WHERE 策略ID=?", [sid])  # J-01：级联清理孤儿快照，防版本表残留
        con.execute("DELETE FROM 生命周期.流转记录 WHERE 对象ID=? AND 对象类型='strategy'", [sid])  # 级联清理审计留痕
        con.commit()
        return {"success": True, "id": sid}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# ==================== 策略版本快照与回滚（J-01） ====================

@_locked
def list_strategy_versions(sid, limit=100):
    """按版本号倒序列出某策略的全量不可变快照（版本历史）。每条含 版本号/操作类型/备注/血缘锚点/时间。"""
    con = None
    try:
        con = _connect()
        init_schema(con)
        current = None
        r2 = con.execute("SELECT 当前版本 FROM 生命周期.策略 WHERE 策略ID=?", [sid]).fetchone()
        if r2:
            current = r2[0]
        rows = con.execute(
            "SELECT 快照ID, 策略ID, 版本号, 名称, 标签, 类型, 状态, 来源, "
            "操作类型, 操作备注, 血缘锚点前版本号, 创建时间 "
            "FROM 生命周期.策略版本快照 WHERE 策略ID=? ORDER BY 版本号 DESC LIMIT ?",
            [sid, int(limit)],
        ).fetchall()
        cols = [d[0] for d in con.description]
        out = []
        for r in rows:
            d = dict(zip(cols, r))
            d["snapshotId"] = d.pop("快照ID")
            d["strategyId"] = d.pop("策略ID")
            d["version"] = d.pop("版本号")
            d["name"] = d.pop("名称")
            d["suffix"] = d.pop("标签")
            d["type"] = d.pop("类型")
            d["status"] = d.pop("状态")
            d["source"] = d.pop("来源")
            d["op"] = d.pop("操作类型")
            d["note"] = d.pop("操作备注") or ""
            d["prevVersion"] = d.pop("血缘锚点前版本号")
            d["createdAt"] = _fmt(d.pop("创建时间"))
            out.append(d)
        return {"success": True, "items": out, "currentVersion": current}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "items": [], "currentVersion": None}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def get_strategy_version(sid, version):
    """取某策略指定版本的完整快照内容（含节点/连线/表现），供预览与回滚源。"""
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute(
            "SELECT 快照ID, 策略ID, 版本号, 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON, "
            "操作类型, 操作备注, 血缘锚点前版本号, 创建时间 "
            "FROM 生命周期.策略版本快照 WHERE 策略ID=? AND 版本号=?",
            [sid, int(version)],
        ).fetchone()
        if row is None:
            return {"success": False, "detail": f"版本不存在：{sid} v{version}", "item": None}
        cols = [d[0] for d in con.description]
        d = dict(zip(cols, row))
        d["snapshotId"] = d.pop("快照ID")
        d["strategyId"] = d.pop("策略ID")
        d["version"] = d.pop("版本号")
        d["name"] = d.pop("名称")
        d["suffix"] = d.pop("标签")
        d["type"] = d.pop("类型")
        d["status"] = d.pop("状态")
        d["source"] = d.pop("来源")
        try:
            d["nodes"] = json.loads(d.pop("节点JSON") or "[]")
        except Exception:  # noqa: BLE001
            d["nodes"] = []
        try:
            d["edges"] = json.loads(d.pop("连线JSON") or "[]")
        except Exception:  # noqa: BLE001
            d["edges"] = []
        try:
            perf = json.loads(d.pop("表现JSON") or "{}")
        except Exception:  # noqa: BLE001
            perf = {}
        d["bt"] = perf.get("bt") or {}
        d["sim"] = perf.get("sim") or {}
        d["op"] = d.pop("操作类型")
        d["note"] = d.pop("操作备注") or ""
        d["prevVersion"] = d.pop("血缘锚点前版本号")
        d["createdAt"] = _fmt(d.pop("创建时间"))
        return {"success": True, "item": d}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "item": None}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def rollback_strategy(sid, version, note=""):
    """把策略回滚到指定版本快照（一键回滚）。

    - 覆盖主表 名称/标签/类型/状态/来源/节点/连线/表现 为快照内容
    - 回滚动作本身记为【新版本】（版本号单调递增，op=回滚，血缘锚点=被回滚到的版本号），
      保证永不丢失任何历史、回滚本身可追溯、可再回退（版本锁+审计闭环）。
    - 写『流转记录』留痕。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        # 校验目标版本存在
        snap = _snapshot_row(con, sid, int(version))
        if snap is None:
            return {"success": False, "detail": f"版本不存在：{sid} v{version}"}
        row = con.execute("SELECT 当前版本 FROM 生命周期.策略 WHERE 策略ID=?", [sid]).fetchone()
        old_version = (row[0] if row else 0) or 0
        new_version = old_version + 1
        ts = _now()
        con.execute(
            """
            UPDATE 生命周期.策略 SET
             名称=?, 标签=?, 类型=?, 状态=?, 来源=?, 节点JSON=?, 连线JSON=?, 表现JSON=?,
             当前版本=?, 更新时间=?
            WHERE 策略ID=?
            """,
            [snap["名称"], snap["标签"], snap["类型"], snap["状态"], snap["来源"],
             snap["节点JSON"], snap["连线JSON"], snap["表现JSON"], new_version, ts, sid],
        )
        _insert_snapshot(con, sid, snap["名称"], snap["标签"], snap["类型"], snap["状态"], snap["来源"],
                         snap["节点JSON"], snap["连线JSON"], snap["表现JSON"],
                         new_version, ts, "回滚", note or f"回滚到版本 v{version}", int(version))
        con.execute(
            "INSERT INTO 生命周期.流转记录 "
            "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
            [str(uuid.uuid4()), "strategy", sid,
             f"v{old_version}", f"v{new_version}",
             f"[版本回滚] 回滚自 v{version} · {note or ''}".strip(), ts],
        )
        con.commit()
        return {"success": True, "id": sid, "fromVersion": int(version), "toVersion": new_version,
                "currentVersion": new_version}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _snapshot_row(con, sid, version):
    """读快照主键列（供回滚覆盖主表）。不存在返回 None。"""
    row = con.execute(
        "SELECT 名称, 标签, 类型, 状态, 来源, 节点JSON, 连线JSON, 表现JSON "
        "FROM 生命周期.策略版本快照 WHERE 策略ID=? AND 版本号=?",
        [sid, int(version)],
    ).fetchone()
    if row is None:
        return None
    cols = [d[0] for d in con.description]
    return dict(zip(cols, row))


@_locked
def correct_strategy_state(sid, to, note=""):
    """D9 数据一致性纠正：把被数据否定的状态强制回退到建议态。

    不走 set_strategy_state 的流转白名单（合法≠达标：纠正属于"系统对账后的回退"，
    不是用户主动流转，如 validated→backtest 本就不在合法白名单内），
    但同样写『流转记录』留痕，保证可追溯、可审计（反孤岛：纠正也要有据可查）。
    """
    try:
        assert to in _STRATEGY_STATES, f"非法纠正目标状态：{to}"
    except AssertionError as e:
        return {"success": False, "detail": str(e)}
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute("SELECT 状态 FROM 生命周期.策略 WHERE 策略ID=?", [sid]).fetchone()
        old = (row[0] if row else None) or "draft"
        if old == to:
            return {"success": True, "id": sid, "from": old, "to": to, "noop": True}
        con.execute(
            "UPDATE 生命周期.策略 SET 状态=?, 更新时间=? WHERE 策略ID=?", [to, _now(), sid]
        )
        con.execute(
            "INSERT INTO 生命周期.流转记录 "
            "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
            [str(uuid.uuid4()), "strategy", sid, old, to,
             f"[数据一致性纠正] {note or ''}".strip(), _now()],
        )
        con.commit()
        return {"success": True, "id": sid, "from": old, "to": to}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# ==================== 因子 ====================

@_locked
def sync_factors(items):
    """批量 upsert 因子（因子库初始化/新增时调用）。"""
    con = None
    try:
        con = _connect()
        init_schema(con)
        n = 0
        for it in items or []:
            fid = it.get("id")
            if not fid:
                continue
            # IT-094 拦截演示种子写穿：来源=预置 的前端假因子（IC 为写死假值、从未真实校验）
            # 一律禁止 UPSERT 进权威库，防止假 IC/假状态污染与作弊复发（前端+后端双重拦截之一）。
            _src = it.get("src") or it.get("来源") or ""
            if _src == "预置":
                continue
            keys = json.dumps(it.get("keys") or [it.get("name")], ensure_ascii=False)
            stage = it.get("stage") or it.get("阶段") or "candidate"
            ir = it.get("ir")
            ic_trend_json = json.dumps(it.get("icTrend") or {}, ensure_ascii=False)
            nowt = _now()
            con.execute(
                """
                INSERT INTO 生命周期.因子
                (因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, 更新时间, 创建时间,
                 "公式/定义", 白话说明, 本地可算, 计算说明, URL, 收集文件, 验证状态)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (因子ID) DO UPDATE SET
                  名称=excluded.名称, 类别=excluded.类别, 阶段=excluded.阶段,
                  IC值=excluded.IC值, IR值=excluded.IR值, IC趋势JSON=excluded.IC趋势JSON,
                  关键词JSON=excluded.关键词JSON, 来源=excluded.来源, 更新时间=excluded.更新时间,
                  "公式/定义"=excluded."公式/定义", 白话说明=excluded.白话说明, 本地可算=excluded.本地可算,
                  计算说明=excluded.计算说明, URL=excluded.URL, 收集文件=excluded.收集文件,
                  验证状态=excluded.验证状态
                """,
                [fid, it.get("name"), it.get("cat") or it.get("类别"),
                 stage, float(it.get("ic") or 0.0), ir, ic_trend_json,
                 keys, it.get("src") or it.get("来源"), nowt, nowt,
                 it.get("formula") or it.get("公式/定义"),
                 it.get("desc") or it.get("白话说明") or it.get("description"),
                 it.get("local") or it.get("本地可算"),
                 it.get("computeNote") or it.get("计算说明"),
                 it.get("url") or it.get("URL"),
                 it.get("collectFile") or it.get("收集文件"),
                 it.get("verify") or it.get("验证状态")],
            )
            n += 1
        con.commit()
        return {"success": True, "synced": n}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _row_to_factor(d, col_index=None):
    """把一行元组(cols字典)规整成前端因子对象（IT-061：分页/精简两套出口复用同一规整逻辑，杜绝口径分叉）。

    IT-234：新增评估属性（样本量/覆盖度/最近验证时间/换手月均/衰减斜率/拥挤度/健康等级/建议动作），
    供前端因子库 D2 判断支撑（好坏一目了然）。用 d.get 兜底，兼容未 SELECT 新列的旧调用方。
    """
    d = dict(d)
    d["id"] = d.pop("因子ID")
    d["name"] = d.pop("名称")
    d["cat"] = d.pop("类别")
    d["stage"] = d.pop("阶段")
    d["ic"] = d.pop("IC值") or 0.0
    d["ir"] = d.pop("IR值")
    try:
        d["icTrend"] = json.loads(d.pop("IC趋势JSON") or "{}")
    except Exception:  # noqa: BLE001
        d["icTrend"] = {}
    d["src"] = d.pop("来源")
    try:
        d["keys"] = json.loads(d.pop("关键词JSON") or "[]")
    except Exception:  # noqa: BLE001
        d["keys"] = []
    d["updatedAt"] = _fmt(d.pop("更新时间"))
    d["createdAt"] = _fmt(d.pop("创建时间"))
    d["formula"] = d.pop("公式/定义") or ""
    d["desc"] = d.pop("白话说明") or ""
    d["local"] = d.pop("本地可算") or ""
    d["computeNote"] = d.pop("计算说明") or ""
    d["url"] = d.pop("URL") or ""
    d["collectFile"] = d.pop("收集文件") or ""
    d["verify"] = d.pop("验证状态") or ""
    # IT-234 评估属性（ID-002 因子评估自动补齐产出；缺失=尚未评估，如实显示）
    # 字段名与 factor_meta() 出口统一为 lastVerifiedAt，前端 pullFactorsBackend/factorEvalBadge 同口径读取
    d["sampleSize"] = d.pop("样本量", None)
    d["coverage"] = d.pop("数据覆盖度", None)
    d["lastVerifiedAt"] = _fmt(d.pop("最近验证时间", None))
    d["turnoverMonthly"] = d.pop("换手率月均", None)
    d["decaySlope"] = d.pop("衰减斜率", None)
    d["crowding"] = d.pop("拥挤度", None)
    d["evalJson"] = d.pop("评估JSON", None)
    # IT-234-C 修复：健康等级列同时存在「纯字符串(因子评估/衰减监控写入)」与「JSON 序列化值」两种格式，
    # 统一兼容归一：纯字符串直读、JSON 字符串解析、NULL 返回 None（前端 factorHealthBadge 期望字符串）。
    _hv = d.pop("健康等级", None) or None
    if _hv and isinstance(_hv, str) and _hv.strip().startswith(("{", '"')):
        try:
            _hv = json.loads(_hv)
        except Exception:  # noqa: BLE001
            pass  # 非 JSON 文本按原字符串直读
    d["health"] = _hv
    try:
        d["healthAction"] = d.pop("建议动作", "") or ""
    except Exception:  # noqa: BLE001
        d["healthAction"] = ""
    # D9 数据一致性对账（权威）：已入库须 IC/IR 双达标（特批白名单除外），异常则给出建议回退态
    d["chk"] = _factor_gate_current(d.get("ic") or 0.0, d.get("ir") or 0.0,
                                    d.get("stage") or "candidate", d.get("id") or "")
    if col_index is not None:
        d["canValidate"] = factor_validate.factor_can_validate(d["id"], d["name"], col_index)
    return d


@_locked
def list_factors(page=0, size=20, q="", cat="", local="", verify="", sort="default"):
    """服务端分页/搜索/筛选/排序 + 阶段统计（IT-061：8000 因子库按需拉取，前端不再全量加载至 localStorage 导致配额超限/卡死）。

    page 从 0 起；size 每页条数（默认 20）；q 模糊搜索（名称/类别/白话/公式/来源/关键词）；
    cat/local/verify 精确筛选（local 支持 本地可算/需扩展/待定 三桶）；sort=default|ic|ir|time。
    返回 {success, items, total, page, size, pages, counts}，counts 为全库阶段分布（候选/验证中/已入库/已淘汰）。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        try:
            page = max(0, int(page or 0))
        except Exception:  # noqa: BLE001
            page = 0
        try:
            size = max(1, min(500, int(size or 20)))
        except Exception:  # noqa: BLE001
            size = 20
        conds, vals = [], []
        if cat:
            conds.append('"类别" = ?')
            vals.append(cat)
        if local:
            if local == "待定":
                conds.append('("本地可算" IS NULL OR "本地可算" NOT IN (\'本地可算\', \'需扩展\'))')
            else:
                conds.append('"本地可算" = ?')
                vals.append(local)
        if verify:
            conds.append('"验证状态" = ?')
            vals.append(verify)
        if q:
            ql = f"%{q}%"
            conds.append("(名称 LIKE ? OR 类别 LIKE ? OR 白话说明 LIKE ? OR \"公式/定义\" LIKE ? OR 来源 LIKE ? OR CAST(关键词JSON AS VARCHAR) LIKE ?)")
            vals += [ql, ql, ql, ql, ql, ql]
        where = ("WHERE " + " AND ".join(conds)) if conds else ""

        # 全库阶段统计（与筛选无关，反映库构成）
        counts = {"候选": 0, "验证中": 0, "已入库": 0, "已淘汰": 0}
        total_all = 0
        for stage, cnt in con.execute("SELECT 阶段, COUNT(*) FROM 生命周期.因子 GROUP BY 阶段").fetchall():
            total_all += int(cnt)
            key = _FACTOR_STATE_CN.get(stage)
            if key:
                counts[key] = int(cnt)

        total = con.execute(f"SELECT COUNT(*) FROM 生命周期.因子 {where}", vals).fetchone()[0]
        pages = max(1, -(-int(total) // size))

        col_idx = factor_validate._build_col_index()
        order = '"名称"'
        if sort == "ic":
            order = 'IC值 DESC NULLS LAST, "名称"'
        elif sort == "ir":
            order = 'IR值 DESC NULLS LAST, "名称"'
        elif sort == "time":
            order = '"更新时间" DESC NULLS LAST, "名称"'
        rows = con.execute(
            f"SELECT 因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, 更新时间, 创建时间, "
            f"\"公式/定义\", 白话说明, 本地可算, 计算说明, URL, 收集文件, 验证状态, "
            f"样本量, 数据覆盖度, 最近验证时间, 换手率月均, 衰减斜率, 拥挤度, 评估JSON, 健康等级, 建议动作 "
            f"FROM 生命周期.因子 {where} ORDER BY {order} LIMIT {int(size)} OFFSET {int(page) * int(size)}",
            vals,
        ).fetchall()
        cols = [d[0] for d in con.description]
        out = [_row_to_factor(dict(zip(cols, r)), col_idx) for r in rows]
        return {"success": True, "items": out, "total": int(total),
                "page": page, "size": size, "pages": pages,
                "counts": {"tot": total_all, **counts}}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "items": [], "total": 0, "counts": {}}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def factor_health():
    """遗传进化因子的健康监控（读「因子.因子衰减监控」最新日快照，供前端监控看板）。

    IT-222：对来源=遗传进化的 stored 因子，返回其最新一条 daily 健康判定
    （健康/关注/衰减/失效/数据滞后）+ 近1月/近3月滚动 IC/IR + 覆盖度/拥挤度 + 建议动作。
    表尚未生成（脚本首跑前）或库中无监控行时返回空列表，前端据此展示「暂无监控数据」。
    """
    con = None
    try:
        # IT-247-E 修复：同进程内对同一 duckdb 文件必须统一 read_only 配置，
        # 与 _connect() 保持一致（read_only=False），否则报
        # "Can't open a connection to same database file with a different configuration"
        con = _connect()
        # 是否存在监控表（首跑前可能尚未建立）
        has = con.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema='因子' AND table_name='因子衰减监控'").fetchone()
        if not has:
            return {"success": True, "items": [], "note": "监控表尚未生成（每日任务首跑后可见）"}
        rows = con.execute(
            f"""
            SELECT m.因子ID, L.名称, L.阶段, L.IC值, L.IR值,
                   m.统计日期, m.滚动IC近1月, m.滚动IC近3月, m.滚动IR近1月, m.滚动IR近3月,
                   m.样本覆盖度, m.拥挤度, m.健康等级, m.建议动作
            FROM (
                SELECT 因子ID, MAX(统计日期) AS maxd
                FROM 因子.因子衰减监控
                WHERE 再验证类型='daily'
                GROUP BY 因子ID
            ) t
            JOIN 因子.因子衰减监控 m
              ON m.因子ID=t.因子ID AND m.统计日期=t.maxd AND m.再验证类型='daily'
            LEFT JOIN 生命周期.因子 L ON L.因子ID=m.因子ID
            ORDER BY m.健康等级 LIKE '衰减' DESC, m.健康等级 LIKE '失效' DESC,
                     L.更新时间 DESC
            """
        ).fetchall()
        cols = [d[0] for d in con.description]
        out = [dict(zip(cols, r)) for r in rows]
        for o in out:
            o["统计日期"] = str(o["统计日期"]) if o.get("统计日期") else None
            o["名称"] = o.get("名称") or o["因子ID"]
        return {"success": True, "items": out}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "items": []}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def factor_meta():
    """精简因子元数据（全量）：供前端 loadFactorLib 存入 localStorage 做离线兜底 / 余模块统计。

    IT-061：避免把 8000 因子【详情】(公式/白话/趋势大字段) 全量塞进 localStorage（超限静默失败）。
    这里只返回轻量字段（体积 ~<1.5MB），详情按页走 list_factors 单独拉取。
    IT-070：_build_col_index 已加模块级 TTL 缓存（60s），且本函数在锁内只做 DB 查询 +
    纯内存处理；首次调用时索引构建（rglob 扫盘 + 读 parquet schema）可能耗时数秒，
    但命中缓存后不再重复扫盘，接口从 4~23s 降到亚秒级。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        col_idx = factor_validate._build_col_index()
        # IT-068 性能优化：只 SELECT 轻量列，不再把 8090 因子的重文本列（公式/白话/计算说明/URL/收集文件）
        # 全量读入内存再丢弃（此前每次进入因子库页 pullFactorsBackend→factors/meta 耗时 4~8s）。
        # canValidate 仍用统一列名索引正确判定；输出字段与旧版完全一致，不含任何重列。
        rows = con.execute(
            "SELECT 因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, "
            "更新时间, 创建时间, 本地可算, 验证状态, "
            "样本量, 数据覆盖度, 最近验证时间, 换手率月均, 衰减斜率, 拥挤度, 健康等级, 建议动作 "
            "FROM 生命周期.因子 ORDER BY 名称"
        ).fetchall()
        cols = [d[0] for d in con.description]
        _ci = {c: i for i, c in enumerate(cols)}
        out = []
        for r in rows:
            fid = r[_ci["因子ID"]]
            nm = r[_ci["名称"]]
            try:
                icTrend = json.loads(r[_ci["IC趋势JSON"]] or "{}")
            except (ValueError, TypeError):
                icTrend = {}
            try:
                keys = json.loads(r[_ci["关键词JSON"]] or "[]")
            except (ValueError, TypeError):
                keys = []
            # TK-2105/F4：后端权威 chk（D9 状态↔数据对账）下发前端，杜绝本地 lifeStateChk 兜底造成的『假红警』
            # 与「一键纠正破坏性保护」配套：入库门槛判定唯一口径收敛到后端 _factor_gate_current
            db_stage = r[_ci["阶段"]] or ""
            stage_key = _FACTOR_STAGE_KEY.get(db_stage) or db_stage
            can_val = bool(factor_validate.factor_can_validate(fid, nm, col_idx))
            chk_res = _factor_gate_current(r[_ci["IC值"]], r[_ci["IR值"]], stage_key, fid)
            out.append({
                "id": fid, "name": nm, "cat": r[_ci["类别"]], "stage": db_stage,
                "ic": (r[_ci["IC值"]] or 0.0), "ir": r[_ci["IR值"]],
                "icTrend": icTrend, "keys": keys, "src": r[_ci["来源"]],
                "updatedAt": _fmt(r[_ci["更新时间"]]), "createdAt": _fmt(r[_ci["创建时间"]]),
                "local": r[_ci["本地可算"]] or "", "verify": r[_ci["验证状态"]] or "",
                "canValidate": can_val,
                "chk": chk_res,
                # IT-234 因子域自进化闭环：评估属性下发（前端因子库 D2 判断支撑 / 因子池选择器用）
                "sampleSize": r[_ci["样本量"]],
                "coverage": r[_ci["数据覆盖度"]],
                "lastVerifiedAt": _fmt(r[_ci["最近验证时间"]]),
                "turnoverMonthly": r[_ci["换手率月均"]],
                "decaySlope": r[_ci["衰减斜率"]],
                "crowding": r[_ci["拥挤度"]],
                "health": r[_ci["健康等级"]] or "",
                "healthAction": r[_ci["建议动作"]] or "",
            })
        return {"success": True, "items": out}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "items": []}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def get_factor_detail(fid):
    """按因子ID取完整详情（公式/白话/计算说明/URL/本地可算/验证状态 + IC/IR/IC趋势）。

    IT-061：前端打开详情卡时单条拉取，避免把 8000 因子【重详情】常驻 localStorage 导致配额超限/卡死。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        col_idx = factor_validate._build_col_index()
        r = con.execute(
            "SELECT 因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, 更新时间, 创建时间, "
            "\"公式/定义\", 白话说明, 本地可算, 计算说明, URL, 收集文件, 验证状态 "
            "FROM 生命周期.因子 WHERE 因子ID=?", [fid]
        ).fetchone()
        if not r:
            return {"success": False, "detail": "因子不存在", "item": None}
        cols = [d[0] for d in con.description]
        d = _row_to_factor(dict(zip(cols, r)), col_idx)
        return {"success": True, "item": d}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "item": None}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def set_factor_state(fid, state, note=""):
    """更新因子生命周期状态，并写入流转记录。

    D9 门槛：验证中→已入库 需 IC/IR 双达标（|IC|>=0.03 且 |IR|>=0.15，与前端 lifeGate 同源口径）；
    特批白名单（_SPECIAL_APPROVE_STORE）可豁免 IC，但仍需 |IR|>=0.15，并在流转注明「用户特批」。
    后端权威落库同样拦截，避免绕过前端直接改库。
    """
    try:
        assert state in _FACTOR_STATES, f"非法因子状态：{state}"
    except AssertionError as e:
        return {"success": False, "detail": str(e)}
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute(
            "SELECT 阶段, IC值, IR值 FROM 生命周期.因子 WHERE 因子ID=?", [fid]
        ).fetchone()
        old = (row[0] if row else None) or "candidate"
        ic = float(row[1]) if (row and row[1] is not None) else 0.0
        ir = float(row[2]) if (row and row[2] is not None) else 0.0
        if not _can_transit(old, state, _FACTOR_TRANSITIONS):
            return {
                "success": False,
                "detail": f"非法流转：因子当前为「{old}」，不能直接转为「{state}」",
                "from": old,
                "to": state,
            }
        # D9 数据准入门槛（双门槛 + 特批白名单）：验证中→已入库 需达标
        if state == "stored":
            if fid in _SPECIAL_APPROVE_STORE:
                if abs(ir) < _GATE_IR_STORE:
                    return {
                        "success": False,
                        "detail": f"该因子为特批入库（豁免 IC 门槛），仍需 IR {ir:.3f} 达 {_GATE_IR_STORE:.3f}，暂不建议入库",
                        "from": old,
                        "to": state,
                    }
                # 特批入库：备注附加「用户特批」留痕（不改动外部传入 note 的展示，追加审计标识）
                note = (note.rstrip("/") + "/" if note else "") + "用户特批"
            elif abs(ic) < _GATE_IC_STORE or abs(ir) < _GATE_IR_STORE:
                miss = []
                if abs(ic) < _GATE_IC_STORE:
                    miss.append(f"IC {ic:.3f} 未达 {_GATE_IC_STORE:.3f}")
                if abs(ir) < _GATE_IR_STORE:
                    miss.append(f"IR {ir:.3f} 未达 {_GATE_IR_STORE:.3f}")
                return {
                    "success": False,
                    "detail": f"{'；'.join(miss)}（IC/IR 双门槛），暂不建议入库，建议再观察或调整周期",
                    "from": old,
                    "to": state,
                }
        con.execute(
            "UPDATE 生命周期.因子 SET 阶段=?, 更新时间=? WHERE 因子ID=?",
            [state, _now(), fid],
        )
        con.execute(
            "INSERT INTO 生命周期.流转记录 "
            "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
            [str(uuid.uuid4()), "factor", fid, old, state, note or "", _now()],
        )
        con.commit()
        return {"success": True, "id": fid, "from": old, "to": state}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def delete_factor(fid):
    con = None
    try:
        con = _connect()
        init_schema(con)
        con.execute("DELETE FROM 生命周期.因子 WHERE 因子ID=?", [fid])
        con.commit()
        return {"success": True, "id": fid}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def correct_factor_state(fid, to, note=""):
    """D9 数据一致性纠正：把被数据否定的因子状态强制回退到建议态（stored→validating 等）。

    不走 set_factor_state 流转白名单，但写『流转记录』留痕，保证可追溯、可审计。
    """
    try:
        assert to in _FACTOR_STATES, f"非法纠正目标状态：{to}"
    except AssertionError as e:
        return {"success": False, "detail": str(e)}
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute("SELECT 阶段, IC值, IR值 FROM 生命周期.因子 WHERE 因子ID=?", [fid]).fetchone()
        old_cn = (row[0] if row else None) or "候选"
        old = _FACTOR_STAGE_KEY.get(old_cn) or old_cn
        if old == to:
            return {"success": True, "id": fid, "from": old, "to": to, "noop": True}
        # TK-2105/F4：破坏性纠正保护——当前已入库(stored)且仍达 IC/IR 双门槛（含特批）时，
        # 拒绝清空合法入库状态回退到 validating，避免前端假红警误伤已入库真因子。
        if (old == "stored" and to == "validating"):
            gate = _factor_gate_current(row[1] if len(row) > 1 else None,
                                        row[2] if len(row) > 2 else None, old, fid)
            if gate.get("ok"):
                return {"success": True, "id": fid, "from": old, "to": to, "noop": True,
                        "guard": "因子仍达入库门槛，拒绝破坏性回退",
                        "chk": gate}
        con.execute(
            "UPDATE 生命周期.因子 SET 阶段=?, 更新时间=? WHERE 因子ID=?", [to, _now(), fid]
        )
        con.execute(
            "INSERT INTO 生命周期.流转记录 "
            "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
            [str(uuid.uuid4()), "factor", fid, old, to,
             f"[数据一致性纠正] {note or ''}".strip(), _now()],
        )
        con.commit()
        return {"success": True, "id": fid, "from": old, "to": to}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _store_gate_detail(fid, ic, ir):
    """入库门槛判定（单一事实来源，供 set_factor_state/batch_promote/对账共用）。

    返回 (eligible, note, is_special)：
      - 普通因子：|IC|>=0.03 且 |IR|>=0.15 双达标才可入库
      - 特批白名单：豁免 IC，仍需 |IR|>=0.15，note 注明「用户特批」
    绝不因凑数而放低门槛。
    """
    v = float(ic or 0.0)
    w = float(ir or 0.0)
    if fid in _SPECIAL_APPROVE_STORE:
        if abs(w) < _GATE_IR_STORE:
            return False, f"特批入库仍缺 IR {w:.3f}（需≥{_GATE_IR_STORE:.3f}）", True
        return True, "特批入库（用户特批）", True
    miss = []
    if abs(v) < _GATE_IC_STORE:
        miss.append(f"IC {v:.3f}（需≥{_GATE_IC_STORE:.3f}）")
    if abs(w) < _GATE_IR_STORE:
        miss.append(f"IR {w:.3f}（需≥{_GATE_IR_STORE:.3f}）")
    if miss:
        return False, "；".join(miss), False
    return True, f"IC {v:.3f}/IR {w:.3f} 双达标", False


@_locked
def batch_promote():
    """按 IC/IR 双门槛批量推进剩余候选/验证中因子入库（IT-067）。

    扫描全库有真实 IC/IR 的因子，对每个「候选/验证中」判定（_store_gate_detail）：
      - 达标 → 候选先转验证中、再转已入库（两段合法流转，各留审计）
      - 特批白名单 → 豁免 IC、仍需 IR，备注「用户特批」
      - 未达标 → 如实跳过并列明原因，绝不放低门槛凑数
    已入库/已淘汰 跳过；无真实 IC/IR 的因子（如 FC* 派生、未验证）跳过并计入待验证。
    """
    con = None
    try:
        con = _connect()
        init_schema(con)
        rows = con.execute(
            "SELECT 因子ID, 名称, 阶段, IC值, IR值 FROM 生命周期.因子"
        ).fetchall()
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "promoted": [], "skipped": [], "stat": {}}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass

    _nowdt = _now()
    con2 = None
    result = {"promoted": [], "skipped": [], "stat": {"scanned": 0, "promoted": 0,
             "special": 0, "skipped": 0, "not_validated": 0}}
    try:
        con2 = _connect()
        init_schema(con2)
        for (fid, name, stage, ic, ir) in rows:
            real = (ic is not None and ir is not None)  # 有真实 IC/IR 才算已验证
            stage = stage or "candidate"
            result["stat"]["scanned"] += 1
            if not real or abs(float(ic or 0.0)) < 1e-9 and abs(float(ir or 0.0)) < 1e-9:
                # 无真实 IC/IR（0 或缺省）：未验证，不可盲目推进
                if stage in ("candidate", "validating"):
                    result["stat"]["not_validated"] += 1
                    result["skipped"].append({"id": fid, "name": name, "ic": ic or 0.0,
                        "ir": ir or 0.0, "stage": stage, "reason": "无真实 IC/IR（未批量校验），不可入库"})
                continue
            if stage == "stored":
                continue
            if stage == "retired":
                continue
            if stage not in ("candidate", "validating"):
                continue
            ok, note, is_special = _store_gate_detail(fid, float(ic or 0.0), float(ir or 0.0))
            if not ok:
                result["stat"]["skipped"] += 1
                result["skipped"].append({"id": fid, "name": name, "ic": float(ic or 0.0),
                    "ir": float(ir or 0.0), "stage": stage, "reason": note})
                continue
            # 推进：候选→验证中→已入库（两段合法流转 + 审计）
            hops = ["validating", "stored"] if stage == "candidate" else ["stored"]
            prev = stage
            for hop in hops:
                con2.execute(
                    "UPDATE 生命周期.因子 SET 阶段=?, 更新时间=? WHERE 因子ID=?",
                    [hop, _nowdt, fid],
                )
                con2.execute(
                    "INSERT INTO 生命周期.流转记录 "
                    "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
                    [str(uuid.uuid4()), "factor", fid, prev, hop,
                     note, _nowdt],  # note 已含「用户特批」（特批时），勿再拼接避免重复
                )
                prev = hop
            con2.commit()
            result["promoted"].append({"id": fid, "name": name, "ic": float(ic or 0.0),
                "ir": float(ir or 0.0), "stage": "stored", "reason": note, "special": is_special})
            result["stat"]["promoted"] += 1
            if is_special:
                result["stat"]["special"] += 1
        con2.close()
        return {"success": True, **result}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "promoted": [], "skipped": [], "stat": {}}
    finally:
        if con2:
            try:
                con2.close()
            except Exception:  # noqa: BLE001
                pass


# ==================== IT-234 因子池 / 策略×因子映射 / 衰减处置（ID-001 · ID-003） ====================

_POOL_STAGES = ("stored", "validating")  # 因子池 = 已入库 + 验证中（可被策略消费的候选）


def list_factor_pool(q="", sort="ic", limit=500):
    """因子池（ID-001）：已入库 + 验证中 因子全集，含完整评估属性与白话结论。

    与 list_factors 同口径复用 _row_to_factor（评估列/健康档/建议动作/chk 全带上），
    但只出「可消费」两态，供前端画布因子池选择器 / 因子库「池视图」使用。
    sort：ic(默认)/ir/time；limit 上限 2000（池子用于选择器，不追求全量分页）。
    IT-247-E 修复：统一可写连接配置（_connect()）+ 全局写锁串行化——同进程内
    DuckDB 同一文件禁止混合 read_only 配置，否则并发查询报 different configuration。
    """
    con = None
    try:
        con = _connect()
        try:
            init_schema(con)
        except Exception:  # noqa: BLE001  表结构由写侧保证已存在，此处建表失败不阻断
            pass
        # IT-234 修正：数据库阶段列实际存 英文键(stored/validating) + 中文(已物化=物化可算≈stored) 混合值，
        # 按「可被策略消费」语义归一过滤，绝不拿中文展示名(已入库/验证中)去匹配（否则恒空）。
        conds, vals = ["阶段 IN (?,?,?)"], [*_POOL_STAGES, "已物化"]
        if q:
            ql = f"%{q}%"
            conds.append("(名称 LIKE ? OR 类别 LIKE ? OR 白话说明 LIKE ? OR CAST(关键词JSON AS VARCHAR) LIKE ?)")
            vals += [ql, ql, ql, ql]
        where = "WHERE " + " AND ".join(conds)
        order = "IC值 DESC NULLS LAST, 名称"
        if sort == "ir":
            order = "IR值 DESC NULLS LAST, 名称"
        elif sort == "time":
            order = "更新时间 DESC NULLS LAST, 名称"
        limit = max(1, min(2000, int(limit or 500)))
        rows = con.execute(
            f"SELECT 因子ID, 名称, 类别, 阶段, IC值, IR值, IC趋势JSON, 关键词JSON, 来源, 更新时间, 创建时间, "
            f"\"公式/定义\", 白话说明, 本地可算, 计算说明, URL, 收集文件, 验证状态, "
            f"样本量, 数据覆盖度, 最近验证时间, 换手率月均, 衰减斜率, 拥挤度, 评估JSON, 健康等级, 建议动作 "
            f"FROM 生命周期.因子 {where} ORDER BY {order} LIMIT {int(limit)}",
            vals,
        ).fetchall()
        cols = [d[0] for d in con.description]
        col_idx = factor_validate._build_col_index()
        out = [_row_to_factor(dict(zip(cols, r)), col_idx) for r in rows]
        return {"success": True, "items": out, "total": len(out)}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "items": [], "total": 0}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


def _canvas_factor_ids(nodes):
    """从策略画布 nodes 中解析因子节点：优先取节点上 fid/factorId（因子池选择器选中），
    否则按 factType='factor'/type 命中因子类 且 factCfg.factors 关键词拆分。
    返回 [{fid, name, weight}]；fid 可能为空（自由关键词因子，未关联生命周期.因子）。
    """
    out = []
    if not nodes:
        return out
    for n in nodes:
        if not isinstance(n, dict):
            continue
        tp = str(n.get("type") or "").lower()
        ft = str(n.get("factType") or "").lower()
        if tp not in ("factor",) and ft not in ("factor",) and "因子" not in str(n.get("title") or n.get("name") or ""):
            continue
        fid = n.get("fid") or n.get("factorId") or ""
        name = str(n.get("title") or n.get("name") or "").strip()
        cfg = n.get("factCfg") or n.get("cfg") or {}
        weight = cfg.get("weight") if isinstance(cfg, dict) else None
        out.append({"fid": fid, "name": name, "weight": weight})
    return out


@_locked
def get_strategy_factors(sid):
    """策略用因子清单 + 权重 + 归因（ID-001）。

    ① 权威：策略因子.策略因子映射 中该策略全部行（画布保存时同步，UPSERT 幂等）；
    ② 兜底对账：从策略画布 nodes 实时解析因子节点，两套清单都返回，
       前端可见「画布实际用了什么」 vs 「映射表登记了什么」，不一致即提示同步。
    每个映射行 JOIN 生命周期.因子 附评估信息（IC/IR/健康档/最近验证时间/建议动作）→ 归因展示。
    IT-247-E 修复：统一可写连接配置（_connect()）+ 全局写锁串行化（同进程内禁止混合 read_only 配置）。
    """
    con = None
    try:
        con = _connect()
        try:
            init_schema(con)
        except Exception:  # noqa: BLE001  表结构由写侧保证已存在，此处建表失败不阻断
            pass
        mapped = []
        rows = con.execute(
            f"""
            SELECT m.因子ID, m.因子名称, m.权重, m.权重方式, m.快照时间,
                   L.阶段, L.IC值, L.IR值, L.健康等级, L.建议动作, L.最近验证时间, L.数据覆盖度
            FROM 策略因子.策略因子映射 m
            LEFT JOIN 生命周期.因子 L ON L.因子ID = m.因子ID
            WHERE m.策略ID = ?
            ORDER BY m.权重 DESC NULLS LAST, m.因子名称
            """,
            [sid],
        ).fetchall()
        for r in rows:
            mapped.append({
                "factorId": r[0], "name": r[1] or r[0], "weight": r[2],
                "weightMode": r[3], "snapshotAt": _fmt(r[4]),
                "stage": r[5] or "", "ic": r[6], "ir": r[7],
                "health": r[8] or "", "action": r[9] or "",
                "lastValidatedAt": _fmt(r[10]), "coverage": r[11],
            })
        # 画布兜底对账
        row = con.execute("SELECT 节点JSON FROM 生命周期.策略 WHERE 策略ID=?", [sid]).fetchone()
        nodes = []
        if row and row[0]:
            try:
                nodes = json.loads(row[0])
            except Exception:  # noqa: BLE001
                nodes = []
        canvas = _canvas_factor_ids(nodes)
        mapped_ids = {m["factorId"] for m in mapped if m["factorId"]}
        not_mapped = [c for c in canvas if not (c.get("fid") and c["fid"] in mapped_ids)]
        return {"success": True, "strategyId": sid,
                "mapped": mapped, "canvas": canvas, "notMapped": not_mapped}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "mapped": [], "canvas": [], "notMapped": []}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def sync_strategy_factors(sid, items):
    """画布保存时同步策略×因子映射（ID-001，幂等 UPSERT + 全量替换）。

    items: [{factorId, name, weight, weightMode}] —— 前端把画布全部因子节点解析后提交。
    语义：全量替换（本策略不在 items 中的旧映射删除），保证映射表与画布实时一致；
    主键 (策略ID, 因子ID) UPSERT 幂等；写流转记录留痕。
    """
    if not sid:
        return {"success": False, "detail": "缺少策略ID"}
    if items is None:
        items = []
    con = None
    try:
        con = _connect()
        init_schema(con)
        now_ts = _now()
        # ① 全量替换：先删本策略旧映射（物理删除映射行非核心业务数据，主键幂等重建，不涉历史留痕表）
        con.execute("DELETE FROM 策略因子.策略因子映射 WHERE 策略ID=?", [sid])
        n = 0
        seen = set()
        for it in items:
            fid = str(it.get("factorId") or "").strip()
            name = str(it.get("name") or "").strip() or fid
            if not fid:
                continue  # 无因子ID 的关键词因子不落映射（无法唯一关联），由画布兜底清单展示
            if fid in seen:
                continue  # 画布重复节点去重
            seen.add(fid)
            try:
                weight = float(it.get("weight")) if it.get("weight") not in (None, "") else None
            except Exception:  # noqa: BLE001
                weight = None
            wmode = str(it.get("weightMode") or "等权").strip() or "等权"
            # UPSERT（幂等）：因子ID 变更时保留最优先出现的新名称
            con.execute(
                "INSERT INTO 策略因子.策略因子映射 "
                "(策略ID, 因子ID, 因子名称, 权重, 权重方式, 快照时间, 创建时间, create_by) "
                "VALUES (?,?,?,?,?,?,?,?) "
                "ON CONFLICT (策略ID, 因子ID) DO UPDATE SET "
                "因子名称=excluded.因子名称, 权重=excluded.权重, 权重方式=excluded.权重方式, "
                "快照时间=excluded.快照时间, 创建时间=excluded.创建时间, create_by=excluded.create_by",
                [sid, fid, name, weight, wmode, now_ts, now_ts, "canvas"],
            )
            n += 1
        if n or not items:
            con.execute(
                "INSERT INTO 生命周期.流转记录 "
                "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
                [str(uuid.uuid4()), "strategy", sid, "canvas", "canvas",
                 f"策略×因子映射同步：{n} 个因子（全量替换，幂等）", now_ts],
            )
        con.commit()
        return {"success": True, "strategyId": sid, "synced": n}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300], "synced": 0}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


@_locked
def factor_decay_action(fid, action, note=""):
    """失效因子处置（ID-003）：衰减/失效因子的事件订阅动作。

    action=reevolve → 强制回退 已入库/验证中 → 候选（重新进挖掘管道再进化），
    action=retire   → 已入库/验证中 → 已淘汰（归档停用）。
    不走正常流转白名单（stored→candidate 本不在白名单），但强制留痕「衰减处置」流转记录，
    保证可追溯；对「健康/关注」档因子执行时给出提醒但仍按用户指令执行（用户强权）。
    """
    assert action in ("reevolve", "retire"), f"非法处置动作：{action}"
    con = None
    try:
        con = _connect()
        init_schema(con)
        row = con.execute(
            "SELECT 阶段, IC值, IR值, 健康等级 FROM 生命周期.因子 WHERE 因子ID=?", [fid]
        ).fetchone()
        if not row:
            return {"success": False, "detail": f"因子不存在：{fid}"}
        old_cn = row[0] or "候选"
        old = _FACTOR_STAGE_KEY.get(old_cn) or old_cn
        to = "candidate" if action == "reevolve" else "retired"
        if old == to:
            return {"success": True, "id": fid, "from": old, "to": to, "noop": True}
        cur_health = row[3] or "未知"
        # 处置留痕：备注固定前缀「衰减处置」+ 动作 + 当前健康档（可追溯归因）
        remark = f"[衰减处置/{action}] 健康档={cur_health}" + (f" IC={row[1]} IR={row[2]}" if row[1] is not None else "")
        if note:
            remark += f" | {note}"
        con.execute(
            "UPDATE 生命周期.因子 SET 阶段=?, 更新时间=? WHERE 因子ID=?", [to, _now(), fid]
        )
        con.execute(
            "INSERT INTO 生命周期.流转记录 "
            "(记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间) VALUES (?,?,?,?,?,?,?)",
            [str(uuid.uuid4()), "factor", fid, old, to, remark, _now()],
        )
        con.commit()
        return {"success": True, "id": fid, "from": old, "to": to, "health": cur_health, "action": action}
    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        return {"success": False, "detail": str(e)[:300]}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# ==================== 流转记录（审计流） ====================

@_locked
def list_trail(entity_type=None, limit=50):
    con = None
    try:
        con = _connect()
        init_schema(con)
        sql = (
            "SELECT 记录ID, 对象类型, 对象ID, 原状态, 新状态, 备注, 时间 "
            "FROM 生命周期.流转记录"
        )
        params = []
        if entity_type:
            sql += " WHERE 对象类型=?"
            params.append(entity_type)
        sql += " ORDER BY 时间 DESC LIMIT ?"
        params.append(int(limit))
        rows = con.execute(sql, params).fetchall()
        cols = [d[0] for d in con.description]
        out = []
        for r in rows:
            d = dict(zip(cols, r))
            d["recordId"] = d.pop("记录ID")
            d["entityType"] = d.pop("对象类型")
            d["entityId"] = d.pop("对象ID")
            d["from"] = d.pop("原状态")
            d["to"] = d.pop("新状态")
            d["note"] = d.pop("备注")
            d["time"] = _fmt(d.pop("时间"))
            out.append(d)
        return {"success": True, "items": out}
    except Exception as e:  # noqa: BLE001
        return {"success": False, "detail": str(e)[:300], "items": []}
    finally:
        if con:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass


# 合法状态集合（与前端 STRATEGY_LIFE / FACTOR_LIFE 对齐，用于后端校验）
_STRATEGY_STATES = {"draft", "design", "backtesting", "backtest", "optimizing",
                    "validated", "simulation", "live", "retired"}
_FACTOR_STATES = {"candidate", "validating", "stored", "retired"}
# 阶段英文键 → 前端中文标签（IT-061 阶段统计 counts 口径）
_FACTOR_STATE_CN = {"candidate": "候选", "validating": "验证中", "stored": "已入库", "retired": "已淘汰"}
# DB阶段中文 → 英文key 反向映射（与前端 _FACTOR_STAGE_MAP 同源口径，TK-2105/F4）
# 用于 factor_meta 计算权威 chk：DB「已物化/物化可算」归一为 stored（实际已入库判定归一到4态）
_FACTOR_STAGE_KEY = {
    "候选": "candidate", "验证中": "validating", "已入库": "stored", "已淘汰": "retired",
    "已物化": "stored", "物化可算": "stored", "内置示例": "candidate",
}

# 状态流转白名单（与前端 STRATEGY_TRANSITIONS / FACTOR_TRANSITIONS 对齐）
# A→[B,...] 表示允许从 A 状态直接流转到 B 状态；非法流转会被后端拦截并提示。
_STRATEGY_TRANSITIONS = {
    "draft": ["design"],
    "design": ["backtesting", "retired"],
    "backtesting": ["backtest", "design", "retired"],
    "backtest": ["design", "optimizing", "validated", "retired"],
    "optimizing": ["backtest", "validated", "retired"],
    "validated": ["simulation", "retired"],
    "simulation": ["validated", "live", "retired"],
    "live": ["retired"],
    "retired": [],
}
_FACTOR_TRANSITIONS = {
    "candidate": ["validating", "retired"],
    "validating": ["candidate", "stored", "retired"],
    "stored": ["retired"],
    "retired": [],
}


def _can_transit(old, new, transitions):
    """判断 old → new 是否为合法流转，并对无原状态（首次落库）放行。"""
    if old is None:
        return True
    return new in transitions.get(old, [])