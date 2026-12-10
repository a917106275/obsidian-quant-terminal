#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-079 每日数据流水线（17:30 调度）
===================================
以 QMT relay 为日K主源，每日把行情链路增量补到最新交易日，链路顺序固定：

  ① 日K增量       : qmt_kline_sync.py --full --end auto
                      (auto=探 QMT 侧最新可用交易日；增量补数/幂等)
  ② 除权因子同步   : qmt_xdxr_sync.py --full
                      (全量对账 UPSERT，除权日对齐；必须先于复权因子重建)
  ③ 复权因子重建   : rebuild_adj_factor_tables.py --apply
                      (全量重建 ASOF 快照，约 8s；依赖 ② 的最新除权事件)
  ③b 复权价表重建  : rebuild_adj_price.py --apply
                      (全量重建「行情.日K线前复权/后复权」价表，依赖 ①日K×③ASOF；
                       前复权用于信号计算、后复权用于基准。全量重建约 3s，重复=0。
                       曾因漏配本步导致前复权价表停在旧日(08-25)、主链表已到最新(09-04)，
                       形成 8 个交易日断层——必须与 ASOF 同日推进，杜绝前复权消费断层。)
  ④ 增强表增量回填 : rebuild_enhanced_kline.py --incremental
                      (只补主表新增交易日涉及股票的增强行)
  ⑤ L2资金流增量续更 : sync_l2_fundflow_pytdx_incremental.py
                      (pytdx 逐笔口径独立表 `资金流.日频资金流_pytdx口径` 每日增量
                       UPSERT，对账日K成交额(95~98%)；绝不写权威表)
  ⑤b 5分钟K缺口续更 : sync_min_kline_baostock.py --since <最新已完成交易日>
                      (baostock 5分钟K 独立表 `行情.5分钟K线_baostock口径` 渠道:不复权
                       每日增量 UPSERT，对账日K成交额≈0偏差; 绝不混权威口径。
                       IT-101: pytdx公共镜像批量回填被限流失败, 已切换 baostock 作
                       唯一外部源。baostock 协议非线程安全, 脚本强制单线程串行)
  ⑥ 终审           : 全量重复/覆盖/涨跌幅自洽断言，任一失败抛错

设计要点：
  - 全链路自动串联，遇到非交易日/节假日：QMT 探针返回的"最新交易日"与库内一致，
    kline 步骤直接"无新增→结束"，后续各步幂等快速通过，天然跳过空转日。
  - 每步独立、失败即停（set -e 语义），任一步失败即中断整个流水线并告警，
    避免"日K更新了但复权因子/增强表没跟上"产生数据断层。
  - 全程日志到 output_log，供事后审计与排障。
"""
import os
import subprocess
import sys
import time
import json
import urllib.request
import datetime

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
DB = "data/quant.duckdb"
# IT-222-D · 宽表（因子.自定义因子/技术因子/ev_ 物化列）+ 因子衰减监控 所在可写结果库
BTDB = "data/bt_results.duckdb"
RELAY = os.environ.get("QMT_RELAY_URL", "http://127.0.0.1:8000")
TOKEN = os.environ.get("QMT_RELAY_TOKEN", "")
HEADERS = {"X-API-Token": TOKEN}
LOG = os.path.join(SCRIPTS, "daily_pipeline.log")


def log(msg):
    line = f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    with open(LOG, "a") as f:
        f.write(line + "\n")


def _enh_coverage_drift():
    """主表_增强表行级覆盖漂移计数（主表有而增强表没有的 (股票代码,交易日) 数）。

    IT-225-D2（真实端到端复验发现）：rebuild_enhanced_kline.py --incremental 仅按
    「是否存在新交易日」(主表 MAX > 增强表 MAX) 决定是否回填；当 qmt_kline_sync
    填补主表中间历史缺口(如退市疑似/断供重连股票补行)而未推进最新交易日时，
    incremental 会「无新增日→跳过」，导致主表比增强表多出的中间行长期不同步，
    最终审计「主表_增强表覆盖差」漂移报 FAIL（本次实测 +407 行）。
    本函数在增量回填后探测该漂移：>0 时应追加一次全量重建对齐(复用已验证的
    rebuild_enhanced_kline.py --full --apply)，实现无人值守自愈。
    """
    try:
        import duckdb as _d
        con = _d.connect(DB, read_only=True)
        try:
            return int(con.execute(
                "SELECT COUNT(*) FROM ("
                "  SELECT 股票代码,交易日期 FROM 行情.日K线不复权 "
                "  EXCEPT SELECT 股票代码,交易日期 FROM 行情.日K线不复权_增强)").fetchone()[0])
        finally:
            try:
                con.close()
            except Exception:  # noqa: BLE001
                pass
    except Exception as e:  # noqa: BLE001 探测失败不阻断，诚实告警
        log(f"⚠ 增强表覆盖自检失败: {e}")
        return 0


def probe_latest_trade_date():
    """复用与 qmt_kline_sync 相同的探针语义：从 QMT 侧取最新可用交易日。"""
    import duckdb
    candidates = ["600519", "601398", "000001", "600036", "000858", "601988"]
    mx = None
    end = (datetime.date.today() + datetime.timedelta(days=5)).strftime("%Y%m%d")
    start = "20260601"
    for code in candidates:
        url = (f"{RELAY}/api/kline?codes={code}&period=1d&dividend_type=none"
               f"&start={start}&end={end}")
        req = urllib.request.Request(url, headers=HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                d = json.load(r)
            if not isinstance(d, dict) or not d.get("success"):
                continue
            data = d.get("data") or {}
            for _c, v in (data.items() if isinstance(data, dict) else []):
                if not isinstance(v, dict):
                    continue
                for rw in (v.get("rows") or []):
                    if isinstance(rw, (list, tuple)) and rw:
                        t = str(rw[0])[:8]
                        if len(t) == 8 and t >= start:
                            mx = max(mx, t) if mx else t
        except Exception:
            continue
    return mx


def probe_success():
    """确认 QMT relay 可达，否则整条数据链路无源，必须中止。"""
    try:
        req = urllib.request.Request(f"{RELAY}/api/health", headers=HEADERS)
        with urllib.request.urlopen(req, timeout=8) as r:
            d = json.load(r)
        return isinstance(d, dict) and d.get("success")
    except Exception:
        return False


LOCK_ERR = "Conflicting lock"


def run_step(name, cmd, retries=3, wait=10):
    """执行流水线步骤；DuckDB 为文件级单写多读锁，后端进程/其他脚本短暂持锁期间，
    本步骤写库会报 Conflicting lock（读请求结束即释放，属暂时性冲突）。
    写步骤均主键幂等，等待退避后重试安全；非锁冲突失败立即终止流水线。"""
    for attempt in range(1, retries + 1):
        log(f"— 步骤[{name}] 开始(第{attempt}次尝试): {cmd}")
        t0 = time.time()
        p = subprocess.run(cmd, cwd=SCRIPTS, text=True, capture_output=True)
        dur = round(time.time() - t0, 1)
        out = (p.stdout or "") + (p.stderr or "")
        for ln in out.splitlines()[-30:]:
            log(f"      {ln}")
        if p.returncode == 0:
            log(f"✓ 步骤[{name}] 完成 {dur}s")
            return True
        if LOCK_ERR in out and attempt < retries:
            log(f"⚠ 步骤[{name}] 遇库锁冲突({dur}s)，{wait}s 后退避重试…")
            time.sleep(wait)
            continue
        log(f"✗ 步骤[{name}] 失败(rc={p.returncode}) after {dur}s，流水线终止")
        return False
    log(f"✗ 步骤[{name}] 重试{retries}次后仍失败，流水线终止")
    return False


def final_audit():
    import duckdb
    con = duckdb.connect(DB, read_only=True)
    checks = {}
    checks["主表重复"] = con.execute("""SELECT COUNT(*) FROM (
        SELECT 股票代码,交易日期 FROM 行情.日K线不复权 GROUP BY 1,2 HAVING COUNT(*)>1)""").fetchone()[0]
    checks["增强表重复"] = con.execute("""SELECT COUNT(*) FROM (
        SELECT 股票代码,交易日期 FROM 行情.日K线不复权_增强 GROUP BY 1,2 HAVING COUNT(*)>1)""").fetchone()[0]
    checks["主表_增强表覆盖差"] = con.execute("""SELECT COUNT(*) FROM (
        (SELECT 股票代码,交易日期 FROM 行情.日K线不复权) EXCEPT
        (SELECT 股票代码,交易日期 FROM 行情.日K线不复权_增强))""").fetchone()[0]
    checks["主表_ASOF覆盖差"] = con.execute("""SELECT COUNT(*) FROM (
        (SELECT 股票代码,交易日期 FROM 行情.日K线不复权) EXCEPT
        (SELECT 股票代码,交易日期 FROM 行情.复权因子_ASOF))""").fetchone()[0]
    checks["涨跌幅不自洽>0.05pp"] = con.execute("""
        SELECT COUNT(*) FROM 行情.日K线不复权_增强
        WHERE 前收盘价 IS NOT NULL AND 收盘价 IS NOT NULL
        AND ABS(收盘价/前收盘价-1-涨跌幅/100) > 0.0005""").fetchone()[0]
    # 覆盖断层防线（抵御 checkpoint 误记导致的「单日覆盖骤减仍静默通过」）：
    # 取最近 10 个交易日，统计每个交易日的股票覆盖数；任一日低于该窗中位数 50% 判为断层。
    _cov = con.execute("""
        WITH d AS (SELECT DISTINCT 交易日期 FROM 行情.日K线不复权 ORDER BY 交易日期 DESC LIMIT 10),
        c AS (SELECT 交易日期, COUNT(DISTINCT 股票代码) n FROM 行情.日K线不复权
              WHERE 交易日期 IN (SELECT 交易日期 FROM d) GROUP BY 交易日期)
        SELECT 交易日期, n,
               MEDIAN(n) OVER () AS med
        FROM c ORDER BY 交易日期""").fetchall()
    cov_bad = [f"{r[0]}:{r[1]}" for r in _cov if r[1] < r[2] * 0.5]
    checks["覆盖断层(近10日单日覆盖<中位50%)"] = len(cov_bad)
    if cov_bad:
        checks["_cov_bad_detail"] = ",".join(cov_bad)
    rows = {}
    for t in ["日K线不复权", "日K线不复权_增强"]:
        rows[t] = con.execute(f"SELECT COUNT(*),MIN(交易日期),MAX(交易日期) FROM 行情.{t}").fetchone()
    con.close()

    log("[终审]")
    ok = True
    for k, v in checks.items():
        flag = "PASS" if v == 0 else "FAIL"
        if v != 0:
            ok = False
        log(f"   {flag} {k} = {v} (应为0)")
    for t, (n, mn, mx) in rows.items():
        log(f"   {t}: 行数={n} 最早={mn} 最新={mx}")
    if not ok:
        log("终审未通过，存在数据断层/重复/自洽问题")
    return ok


# IT-225-C · 中央多源策略层接入：QMT 主源不可达/慢时，用 >2 候选源链兜底日K续更。
#   选源决策与审计统一走 data_source_policy.select()（同一权威层，前端「多源策略」Tab 透明可见）。
for _p in (os.path.dirname(SCRIPTS), os.path.join(os.path.dirname(SCRIPTS), "..")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
try:
    from app.services import data_source_policy as _dsp
    _POLICY_OK = True
except Exception as _e:  # noqa: BLE001
    _dsp = None
    _POLICY_OK = False
    log(f"⚠ 多源策略层未加载({_e}) → 本次维持 QMT 单源旧行为")


def _policy_choose(category, note=""):
    """从中央多源策略层选出某类目的采用源，落审计。失败返回 (None, 原因)。"""
    if not (_POLICY_OK and _dsp):
        return None, "策略层未加载"
    try:
        sel = _dsp.select(category, commit=True)
        return sel.get("chosen"), sel.get("reason")
    except Exception as _e:  # noqa: BLE001
        log(f"⚠ 多源策略选源异常({category}): {_e}")
        return None, f"策略层异常:{_e}"


def _daily_k_fallback_step():
    """QMT 主源不可达时，按多源策略链为「日K线」选兜底续更源，返回对应步骤命令或 None。"""
    chosen, reason = _policy_choose("日K线", "QMT不可达降级续更")
    log(f"· 日K线多源选源: 采用={chosen} ({reason})")
    if chosen in ("pytdx", "mootdx"):
        # IT-225-C · mootdx 日K续更脚本已就绪(同库同表同UPSERT铁律)，三段式链 QMT→mootdx→pytdx 全部可执行。
        #   策略层选中哪一个，就走对应脚本；mootdx 也失败/限流时由策略层在下一轮降级 pytdx。
        _end = datetime.date.today().strftime("%Y%m%d")
        if chosen == "pytdx":
            return ("日K续更-降级pytdx",
                    ["python3", os.path.join(SCRIPTS, "sync_daily_kline_pytdx_all.py"),
                     "--full", "--end", _end])
        return ("日K续更-降级mootdx",
                ["python3", os.path.join(SCRIPTS, "sync_daily_kline_mootdx_all.py"),
                 "--full", "--end", _end])
    log("⚠ 日K线候选源全部不可达 → 诚实停更（对外源断供，等待源恢复或人工介入）")
    return None


def _enh_align_steps():
    """增强表增量回填 + 覆盖漂移自愈（IT-225-D2）。

    先跑增量回填(新交易日场景，每晚常态)；随后探测主表_增强表行级覆盖漂移，
    >0 时追加一次全量重建(--full --apply)对齐，保证无人值守下主表/增强表永不失配。
    """
    seq = [("增强表增量回填", ["python3", "rebuild_enhanced_kline.py", "--incremental"])]
    drift = _enh_coverage_drift()
    if drift > 0:
        log(f"⚠ 增强表覆盖漂移 {drift} 行 → 追加全量重建对齐（无人值守自愈）")
        seq.append(("增强表全量对齐", ["python3", "rebuild_enhanced_kline.py", "--full", "--apply"]))
    return seq


def main():
    log("========== 每日数据流水线启动 ==========")
    qmt_ok = probe_success()
    probe = probe_latest_trade_date() if qmt_ok else None
    if not qmt_ok:
        choosen, reason = _policy_choose("日K线", "QMT不可达降级续更")
        log(f"⚠ QMT relay 不可达 → 按多源策略层降级（日K候选源链第二/三源）；选源={choosen}（{reason}）")
    log(f"QMT 最新可用交易日探针: {probe}")

    steps = []
    if qmt_ok:
        steps += [
        # 主源 QMT 正常：全链路走 QMT（优先级默认），审计已在策略层标记为「QMT relay 优先级默认」
        ("日K增量", ["python3", "qmt_kline_sync.py", "--full", "--end", "auto"]),
        ("除权因子同步", ["python3", "qmt_xdxr_sync.py", "--full"]),
        ("复权因子重建", ["python3", "rebuild_adj_factor_tables.py", "--apply"]),
        # ③b 复权价表重建：rebuild_adj_factor_tables 仅重建 ASOF 因子快照，不带价表。
        #    前复权/后复权价表若不同步重建会停在旧日（曾 08-25 vs 主链 09-04 差 8 交易日），
        #    导致画布行情/回测信号读前复权断层。依赖 ①日K×③ASOF 已就绪，插在③之后；约3s幂等。
        ("复权价表重建", ["python3", "rebuild_adj_price.py", "--apply"]),
        # ④ 增强表增量回填 + 覆盖漂移自愈（IT-225-D2）：增量后探测主表_增强表行级漂移，
        #      >0 自动追加全量重建对齐；依赖①日K×③复权因子_ASOF，须在⑤a核心因子前。
        *_enh_align_steps(),
        # ⑤a 核心因子补齐：依赖「日K不复权 × 复权因子_ASOF」，须在①③后执行（IT-补拉四类）
        ("核心因子补齐", ["python3", "sync_core_factors.py"]),
        # IT-224 交易日历自动补齐：以「日K不复权」权威交易日集合为准，幂等追加缺失日（先备份）。
        # 依赖日K已同步，故挂在本步之后；即使日历滞后于行情最新(曾 08-25 vs 09-04)，本步自动拉齐。
        ("交易日历自动补齐", ["python3", "sync_trading_calendar.py", "--apply"]),
        # IT-224 pit样本快照增量维护：以「交易日历」月末调仓日为网格，幂等 UPSERT 逐池逐月末
        # 历史时点样本快照(SDC 落库)。月初首个交易日须重算上月末快照，故在日历补齐后执行。
        ("样本快照增量维护", ["python3", "sync_pit_snapshot.py", "--apply"]),
        ]
    else:
        # IT-225-C · QMT 主源不可达：不再整链跳过，改由多源策略层选兜底源续更日K，
        #    保证「每日更新」不因单一主源故障而停摆（用户「A源挂了换B源」语义）。
        _fb = _daily_k_fallback_step()
        if _fb:
            steps.append(_fb)
        else:
            log("⚠ QMT 不可达且日K兜底源不可用 → 本日日K（及其派生复权/增强/核心因子）诚实停更，"
                "其余与 QMT 无关步骤继续")
    # ⑤ L2资金流增量续更：pytdx 独立口径表，与 QMT 无关，恒执行（IT-099）
    steps.append(("L2资金流增量续更", ["python3", os.path.join(SCRIPTS, "sync_l2_fundflow_pytdx_incremental.py")]))
    # ⑤b 5分钟K缺口续更：since=主表最新已完成交易日, baostock 需 YYYY-MM-DD（IT-101，与QMT无关恒执行）
    import duckdb as _duckdb
    _con = _duckdb.connect(DB, read_only=True)
    _dmax = str(_con.execute("SELECT MAX(交易日期) FROM 行情.日K线不复权").fetchone()[0])[:10]
    _con.close()
    steps.append(("5分钟K缺口续更", ["python3",
                 os.path.join(SCRIPTS, "sync_min_kline_baostock.py"),
                 "--since", _dmax]))
    # IT-222-D · 技术因子增量重算（DuckDB 自产，依赖 ①日K × ③复权因子_ASOF 已就绪，故排在 QMT 链路后）。
    # 闭环目的：新行情入库后，宽表内 25 个技术基列必须在同日推进，否则 18:30 因子衰减监控的
    # ev_ 物化/IC 落在陈旧基列上，「数据入库→因子→监控→前端」动态链路断裂。
    # 增量语义：write_start = 宽表已有最大交易日，从该日起重算并 UPSERT 到最新（含新增日）；
    #            read_start = write_start − 150 自然日，保证写窗内所有日期滑动窗口(ma60 最宽)完整，
    #            避免用 NaN 覆盖既有技术列（增量防损）。
    _bt = None
    try:
        _bt = _duckdb.connect(BTDB, read_only=True)
        _wmax = _bt.execute("SELECT MAX(交易日期) FROM 因子.自定义因子").fetchone()[0]
    except Exception:
        _wmax = None
    finally:
        if _bt:
            try:
                _bt.close()
            except Exception:  # noqa: BLE001
                pass
    if _wmax is not None:
        _ws = str(_wmax)[:10]
        _rs = max(str(_wmax - _dt.timedelta(days=150))[:10], "2020-01-01")
        steps.append(("技术因子增量重算",
                      ["python3", "recompute_technical_factors.py",
                       "--start", _rs, "--write-start", _ws]))
    else:
        # 宽表尚空 → 全量回填（首跑）
        steps.append(("技术因子全量回填", ["python3", "recompute_technical_factors.py"]))
    for name, cmd in steps:
        _script = str(cmd[1]) if len(cmd) > 1 else ""
        if _script.endswith(".py") and not os.path.isabs(_script) \
                and not os.path.exists(os.path.join(SCRIPTS, _script)):
            log(f"⚠ 跳过「{name}」：{_script} 未随开源版提供（属可选扩展脚本）")
            continue
        if not run_step(name, cmd):
            return 1

    log("全链路步骤完成，执行最终审计...")
    if not final_audit():
        return 1

    # 交叉印证：探针最新日 应 与 主表最新日 对齐(±容忍节假日)
    import duckdb
    con = duckdb.connect(DB, read_only=True)
    db_max = str(con.execute("SELECT MAX(交易日期) FROM 行情.日K线不复权").fetchone()[0])[:10].replace("-", "")
    con.close()
    if qmt_ok and probe and db_max != probe:
        log(f"⚠ 主表最新 {db_max} 与 QMT 探针 {probe} 不一致（可能停工/退市覆盖差异，非致命但需关注）")
    elif qmt_ok:
        log(f"✓ 主表与 QMT 最新一致: {db_max}")
    log("========== 每日数据流水线完成 ==========")
    return 0


if __name__ == "__main__":
    sys.exit(main())