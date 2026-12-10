#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-076 QMT 日K线(不复权)断点补数同步脚本 v7
============================================
目标：以 QMT relay 的 /api/kline(dividend_type=none 裸价) 作为「日K线不复权」主源，
     把全库从断点增量补到最新交易日(默认 2026-08-21)。

v5→v6 预热逻辑再重构(IT-076-FIX-5)：
  * 实测铁律：QMT relay 的 xtdata 下载子系统【天生低吞吐、任何并发即假死】——
    * with 6 并发 /api/download(有界窗) 首轮 40只 OK，但全库 4780 只里一旦撞上慢股就把
      download 执行池占死不释放(waiting=7 永久挂起、total 冻结→接口假死)。
    * with 6 并发 /api/kline?download_first=true → 7只 20s 超时 + 1只连接重置。
    * with 2 并发 download_first=true → 半数股票空返回失败。
    * 串行 download_first=true → 每只 0.1~0.25s、全部达标(达 20260821)、零假死。
  * v6 = 串行单相流水线：对每只直接 /api/kline?download_first=true 一次取数(下载+读合一)，
    天然串行无并发 → 绝不堵接口、绝不假死。4780只 约15-20min 全程可控。
  * checkpoint 语义：仅“读完且真落库OK”后记入 done；中断最多重复一次幂等取数+UPSERT。

遵守规则：
  1. 单位口径已验证对齐：QMT close/volume/amount 与库内一致。
  2. 去重铁律：(股票代码,交易日期) 唯一键；staging 审计 + UPSERT + 终审重复=0。
  3. 写库前整表备份，可回滚。
  4. 退市股：end=最后交易日，库内已≥退市日→跳过，避免全历史下载。

用法：
  python qmt_kline_sync.py --dry-run --codes 000159
  python qmt_kline_sync.py --limit 50
  python qmt_kline_sync.py --full --end 20260821
"""
import argparse
import datetime
import json
import os
import random
import time
import urllib.request

import duckdb

RELAY = os.environ.get("QMT_RELAY_URL", "http://127.0.0.1:8000")
TOKEN = os.environ.get("QMT_RELAY_TOKEN", "")
HEADERS = {"X-API-Token": TOKEN}

DB = "data/quant.duckdb"
BAK_DIR = "data/pipeline_scripts/backup_IT076"
BAK = os.path.join(BAK_DIR, "kline_backup_IT076.duckdb")
CHECKPOINT = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".qmt_kline_done.json")

TARGET = "行情.日K线不复权"
DATE_COL = "交易日期"
CODE_COL = "股票代码"

SAFE_START = "20250101"   # 库内空/极老时的兜底下载起点(有界, 严禁无界触发全历史)
FETCH_TIMEOUT = 25        # 单只取数http超时(实测冷股0.1~0.25s)
RETRY_BACKOFF = True

# v7 突发-停顿策略：实测 QMT relay 在持续批量下载下 ~6min 会崩(速率8→3.5→1.7只/s后Connection refused,数秒自行重启)。
# 因此按 BURST 只/批 取数 → 每批落库+存checkpoint(崩溃安全) → 停顿 PAUSE 秒让 relay 下载子系统恢复 → 崩后自动等其重启再续。
BURST = 120            # 每批取数只数
BURST_PAUSE = 20       # 每批之间停顿秒数(让relay恢复, 防累计退化崩溃)
HEALTH_TIMEOUT = 300   # relay崩溃后最长等待其自动重启秒数


def load_done(path):
    if os.path.exists(path):
        try:
            with open(path) as f:
                return set(json.load(f))
        except Exception:
            pass
    return set()


def save_done(done, path):
    with open(path, "w") as f:
        json.dump(sorted(done), f)


def http_get_json(path, timeout=FETCH_TIMEOUT, retries=2):
    url = RELAY + path
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.load(r)
        except Exception as e:
            last = e
            if i < retries:
                time.sleep(min(2 ** i + random.random(), 3))
    return {"success": False, "error": f"conn:{type(last).__name__}:{str(last)[:60]}"}


# IT-079 每日任务动态截止日：以企稳在市的多个权重股探 QMT 侧最新可用交易日为全局 end，
# 避免每日任务把截止日固化在历史日期导致永远补不上新交易日。交易日历表(行情.交易日历)曾停在
# 06-11 不可作锚，故以 QMT 实际可返回的最新 K 线日为准。
PROBE_CODES = ["600519", "601398", "000001", "600036", "000858", "601988"]  # 权重蓝筹, 极少停牌


def probe_latest_trade_date(start="20260601"):
    """从 QMT 侧探查最新可用交易日。对多个稳定权重股取近窗 K 线, 取所有股票最新日中最大的。
    返回 (最大交易日期 'YYYYMMDD', 样例 list)。失败返回 (None, [])."""
    mx = None
    sample = []
    end = (datetime.date.today() + datetime.timedelta(days=5)).strftime("%Y%m%d")
    dstart = start.replace("-", "")
    for code in PROBE_CODES:
        d = http_get_json(
            f"/api/kline?codes={code}&period=1d&dividend_type=none"
            f"&start={dstart}&end={end}", timeout=20, retries=1)
        if not isinstance(d, dict) or not d.get("success"):
            continue
        data = d.get("data") or {}
        for _c, v in (data.items() if isinstance(data, dict) else []):
            if not isinstance(v, dict):
                continue
            rs = v.get("rows") or []
            for rw in rs:
                if isinstance(rw, (list, tuple)) and rw:
                    t = str(rw[0])[:8]           # list行: 首列为日期'YYYYMMDD'(实测 kline 返回list非dict)
                else:
                    rd = _row_dict(rw)
                    t = str(rd.get("time") or "")[:10].replace("-", "")
                if len(t) == 8 and t >= dstart:
                    mx = max(mx, t) if mx else t
        if mx:
            sample.append((code, mx))
    return mx, sample


def _is_conn_err(err):
    """连接层故障(relay崩/重启/重置)判据；取数没达标(非连接故障)不算崩。"""
    if not err:
        return False
    return err.startswith("conn:") or "refused" in err.lower() or "reset" in err.lower()


def wait_relay_up(timeout=HEALTH_TIMEOUT, interval=3):
    """poll /api/health 直到 relay 恢复。成功返回等待秒数，超时返回 None。"""
    t0 = time.time()
    while time.time() - t0 < timeout:
        d = http_get_json("/api/health", timeout=8, retries=0)
        if isinstance(d, dict) and d.get("success"):
            return time.time() - t0
        time.sleep(interval)
    return None


def _recover(code, err):
    """对连接层故障(c)约定：'noop'=非连接故障无需恢复；'recovered'=崩后已恢复；'abort'=长时间未恢复中止。"""
    if not _is_conn_err(err):
        return "noop"
    print(f"  [relay故障]{code}: {err} → 等待自动重启(≤{HEALTH_TIMEOUT}s)...", flush=True)
    waited = wait_relay_up(HEALTH_TIMEOUT)
    if waited is None:
        return "abort"
    print(f"  [恢复] relay {round(waited, 1)}s 后可用。", flush=True)
    return "recovered"


def process_stocks(codes, plan, all_recs, read_ok, fails, t0all, label):
    """v7 突发-停顿串行取数(download_first=true, 下载+读合一, 天然不堵接口)。
    按 BURST 只/批串行 → 批间停顿 BURST_PAUSE 让 relay 下载子系统恢复 →
    连接层故障时 poll health 等重启再续(不因单点失败而丢后续)。"""
    if not codes:
        return
    print(f"\n[{label}] 突发-停顿串行 {len(codes)} 只 (BURST={BURST}, PAUSE={BURST_PAUSE}s)...", flush=True)
    for si in range(0, len(codes), BURST):
        batch = codes[si:si + BURST]
        for c in batch:
            start = plan[c][1]
            dend_c = plan[c][2]
            recs, reach, err = fetch_one(c, start, dend_c)
            if reach:
                latest = plan[c][0]
                all_recs.extend(recs if not latest else [r for r in recs if r[DATE_COL] > latest])
                read_ok.add(c)
                continue
            st = _recover(c, err)
            if st == "abort":
                fails[c] = err
                print(f"  relay {HEALTH_TIMEOUT}s 未恢复，中止本段(已完成 {len(read_ok)} 只)。", flush=True)
                return
            if st == "recovered":
                time.sleep(BURST_PAUSE)   # 刚恢复, 先停顿让其彻底稳定, 避免立刻被压垮
                recs, reach, err = fetch_one(c, start, dend_c)
                if reach:
                    latest = plan[c][0]
                    all_recs.extend(recs if not latest else [r for r in recs if r[DATE_COL] > latest])
                    read_ok.add(c)
                    continue
            fails.setdefault(c, err)
        el = round(time.time() - t0all, 1)
        done_here = min(si + len(batch), len(codes))
        print(f"  [{done_here}/{len(codes)}] ok{len(read_ok)} fail{len(fails)} "
              f"累计行{len(all_recs)} 耗{el}s 速率~{round(len(read_ok)/max(el,0.1),1)}只/s", flush=True)
        if done_here < len(codes):
            print(f"    批间停顿 {BURST_PAUSE}s(让relay下载子系统恢复)...", flush=True)
            time.sleep(BURST_PAUSE)


def _row_dict(rw):
    if isinstance(rw, dict):
        return rw
    if isinstance(rw, (list, tuple)):
        keys = ["index", "time", "open", "high", "low", "close", "volume",
                "amount", "settelementPrice", "openInterest", "preClose", "suspendFlag"]
        return {k: (rw[i] if i < len(rw) else None) for i, k in enumerate(keys)}
    return {}


def _num(x):
    try:
        return float(x) if x not in (None, "") else None
    except (TypeError, ValueError):
        return None


def fetch_one(code, start, end):
    """串行单只：/api/kline download_first=true 一次取数(下载+读合一)。
    返回 (recs, reach, err)。reach=True 表示数据最新>=目标end。"""
    dend = f"{end[:4]}-{end[4:6]}-{end[6:8]}"
    dstart = f"{start[:4]}-{start[4:6]}-{start[6:8]}"
    d = http_get_json(
        f"/api/kline?codes={code}&period=1d&dividend_type=none"
        f"&start={start}&end={end}&download_first=true", timeout=FETCH_TIMEOUT)
    if not isinstance(d, dict) or not d.get("success"):
        return [], False, str(d.get("error") or "fetch-fail")
    data = d.get("data") or {}
    rows = []
    for _c, v in (data.items() if isinstance(data, dict) else []):
        if isinstance(v, dict):
            rows = v.get("rows") or []
            break
    mx = None
    recs = []
    for rw in rows:
        m = _row_dict(rw)
        dstr = str(m.get("index", ""))
        if len(dstr) != 8 or not dstr.isdigit():
            continue
        ddate = f"{dstr[:4]}-{dstr[4:6]}-{dstr[6:8]}"
        if not (dstart <= ddate <= dend):
            continue
        o, h, l, c = _num(m.get("open")), _num(m.get("high")), _num(m.get("low")), _num(m.get("close"))
        if c is None or o is None:
            continue
        if mx is None or ddate > mx:
            mx = ddate
        recs.append({
            CODE_COL: code, DATE_COL: ddate,
            "开盘价": o, "最高价": h, "最低价": l, "收盘价": c,
            "成交量": _num(m.get("volume")), "成交额": _num(m.get("amount")),
        })
    reach = bool(recs) and mx is not None and mx >= dend
    return recs, reach, ""


def build_universe(con, codes=None, limit=None, end="20260821"):
    """返回 {code: (latest, start_back, end_c, skip)}。退市股 end=退市日。"""
    if codes:
        clist = [c.strip() for c in codes.split(",") if c.strip()]
    else:
        clist = [r[0] for r in con.execute(f'SELECT DISTINCT "{CODE_COL}" FROM {TARGET}').fetchall()]
    if limit:
        clist = clist[:limit]

    delist = {}
    try:
        # 退市识别改挂权威清单「基础信息.退市股票」，不再依赖停更冗余骑乘表「行情.退市股日K增强」。
        # （该骑乘表止更于2026-06-12、无消费方、数据与主表重复，已弃用；主表含退市股至各自退市日，
        #   生存者偏差合规由主表保证。权威清单到最新退市日可自动识别新退市股，跳过其全历史回填。）
        rows = con.execute("""
            SELECT 股票代码, CAST(max(交易日期) AS VARCHAR)
            FROM 行情.日K线不复权
            WHERE 股票代码 IN (SELECT DISTINCT 股票代码 FROM 基础信息.退市股票)
            GROUP BY 股票代码
        """).fetchall()
        for c, last in rows:
            delist[c] = str(last)[:10]
    except Exception:
        delist = {}

    plan = {}
    for c in clist:
        r = con.execute(f'SELECT MAX("{DATE_COL}") FROM {TARGET} WHERE "{CODE_COL}"=?', [c]).fetchone()
        latest = str((r or (None,))[0])[:10] if (r or (None,))[0] else None

        if c in delist:
            dend = delist[c]
            if latest and latest >= dend:
                plan[c] = (latest, "00000000", dend, True)
                continue
            back = (datetime.date.fromisoformat(dend) - datetime.timedelta(days=7)).strftime("%Y%m%d")
        else:
            dend = end
            latest8 = latest.replace("-", "") if latest else None
            if latest8 and latest8 >= dend:
                plan[c] = (latest, "00000000", dend, True)
                continue
            if latest8 and latest8[:4] >= "20240101":
                back = (datetime.date.fromisoformat(latest) - datetime.timedelta(days=7)).strftime("%Y%m%d")
            else:
                back = SAFE_START
        plan[c] = (latest, back, dend, False)
    return plan, delist


def backup_stage(con):
    os.makedirs(BAK_DIR, exist_ok=True)
    bak = duckdb.connect(BAK)
    try:
        sch, tbl = TARGET.split(".")
        n = con.execute(f"SELECT COUNT(*) FROM {TARGET}").fetchone()[0]
        bak.execute(f"CREATE SCHEMA IF NOT EXISTS {sch}")
        bak.execute(f"DROP TABLE IF EXISTS {sch}.{tbl}")
        df = con.execute(f"SELECT * FROM {TARGET}").df()
        bak.execute(f"CREATE TABLE {sch}.{tbl} AS SELECT * FROM df")
        vn = bak.execute(f"SELECT COUNT(*) FROM {sch}.{tbl}").fetchone()[0]
        print(f"  备份 {'OK' if vn == n else 'FAIL'} {TARGET} rows={n}(verify={vn})")
    finally:
        bak.close()


def write_staging_and_upsert(con, recs):
    con.execute("DROP TABLE IF EXISTS 行情._staging_qmt_kline")
    con.execute(f"""
        CREATE TABLE 行情._staging_qmt_kline (
            {CODE_COL} VARCHAR, {DATE_COL} VARCHAR, 开盘价 DOUBLE, 最高价 DOUBLE,
            最低价 DOUBLE, 收盘价 DOUBLE, 成交量 DOUBLE, 成交额 DOUBLE,
            UNIQUE({CODE_COL}, {DATE_COL})
        )
    """)
    seen = set()
    chunk = []
    for r in recs:
        k = (r[CODE_COL], r[DATE_COL])
        if k in seen:
            continue
        seen.add(k)
        chunk.append((r[CODE_COL], r[DATE_COL], r["开盘价"], r["最高价"],
                      r["最低价"], r["收盘价"], r["成交量"], r["成交额"]))
        if len(chunk) >= 50000:
            con.executemany(f"INSERT INTO 行情._staging_qmt_kline VALUES (?,?,?,?,?,?,?,?)", chunk)
            chunk = []
    if chunk:
        con.executemany(f"INSERT INTO 行情._staging_qmt_kline VALUES (?,?,?,?,?,?,?,?)", chunk)

    st = con.execute("SELECT COUNT(*) FROM 行情._staging_qmt_kline").fetchone()[0]
    stu = con.execute(f"SELECT COUNT(*) FROM (SELECT {CODE_COL},{DATE_COL} FROM 行情._staging_qmt_kline GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
    print(f"staging: {st} 行, 内部重复 {stu}(应为0)")
    assert stu == 0, "staging 内部重复！中断"

    con.execute(f"""
        INSERT INTO {TARGET} ({CODE_COL},{DATE_COL},开盘价,最高价,最低价,收盘价,成交量,成交额)
        SELECT {CODE_COL},{DATE_COL},开盘价,最高价,最低价,收盘价,成交量,成交额
        FROM 行情._staging_qmt_kline
        ON CONFLICT ({CODE_COL},{DATE_COL}) DO NOTHING
    """)

    final_dup = con.execute(f"SELECT COUNT(*) FROM (SELECT {CODE_COL},{DATE_COL} FROM {TARGET} GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
    final_max = con.execute(f"SELECT MAX({DATE_COL}) FROM {TARGET}").fetchone()[0]
    final_cnt = con.execute(f"SELECT COUNT(*) FROM {TARGET}").fetchone()[0]
    print(f"[终审] {TARGET}: 共 {final_cnt} 行, 最新 {final_max}, 重复 {final_dup}(应为0)")
    assert final_dup == 0, "日K线不复权出现重复！中断"
    con.execute("DROP TABLE IF EXISTS 行情._staging_qmt_kline")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--codes", default="")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--end", default="auto",
                    help="补数截止日期 YYYYMMDD(非退市股); 缺省 auto=探 QMT 侧最新可用交易日")
    ap.add_argument("--ignore-checkpoint", action="store_true")
    ap.add_argument("--missing", action="store_true",
                    help="强制处理库内不足截止日的非退市股(无视checkpoint误记), 写库后独立复查缺口清零")
    ap.add_argument("--retries", type=int, default=2, help="失败重试轮数")
    args = ap.parse_args()

    end = args.end.replace("-", "")
    if not end or end.lower() == "auto":
        probed, sample = probe_latest_trade_date()
        if not probed:
            print("[致命] 无法自动探测 QMT 最新交易日，未指定 --end 时中止(免用错误锚误判缺口)。", flush=True)
            return
        end = probed
        print(f"[截止日] --end=auto → 探 QMT 侧最新可用交易日 {end} ({sample})", flush=True)

    con = duckdb.connect(DB)
    plan, delist = build_universe(con, args.codes, args.limit, end)
    universe_all = list(plan.keys())
    done_read = set() if args.ignore_checkpoint else load_done(CHECKPOINT)
    if args.missing:
        # 强制：库内不足 end 且非退市跳的全部重处理(免去被误记checkpoint的缺口股被跳过)
        todo = [c for c in universe_all if not plan[c][3]]
    else:
        todo = [c for c in universe_all if c not in done_read and not plan[c][3]]
    if args.codes:
        todo = [c for c in universe_all if c in todo or (args.missing and not plan[c][3])]

    con.close()
    n_skip = sum(1 for c in universe_all if plan[c][3])
    print(f"代码宇宙: {len(universe_all)} 只 | 待处理: {len(todo)} | 已成功: {len(done_read)} | 完整退市跳: {n_skip}")

    if not todo:
        print("无待处理股票，结束。")
        return

    t0all = time.time()
    all_recs = []
    read_ok = set()
    fails = {}

    process_stocks(todo, plan, all_recs, read_ok, fails, t0all, "取数")
    if fails:
        print("  首轮失败样例:", list(fails.items())[:6], flush=True)

    # 失败重试(同样走突发-停顿+崩溃恢复)
    for rnd in range(1, args.retries + 1):
        if not fails:
            break
        retry = list(fails.keys())
        fails = {}
        if RETRY_BACKOFF:
            time.sleep(1.0 + rnd)   # 退避, 让 relay 下载子系统喘口气
        process_stocks(retry, plan, all_recs, read_ok, fails, t0all, f"重试{rnd}")
        print(f"  重试{rnd}后: ok{len([x for x in retry if x in read_ok])} 剩余fail{len(fails)}", flush=True)

    print(f"\n[取数完成] 成功{len(read_ok)} 失败{len(fails)} 总行{len(all_recs)} 耗时{round(time.time()-t0all,1)}s", flush=True)
    if fails:
        print("  最终失败(下次重跑自动补):", list(fails.items())[:8])

    if args.dry_run:
        print(f"\n[DRY-RUN] 未写库。读取行数: {len(all_recs)}, 成功股票: {len(read_ok)}")
        return
    if not all_recs:
        print("无新增行，跳过写库。")
        if read_ok:
            done_read |= set(read_ok)
            save_done(done_read, CHECKPOINT)
        return

    con = duckdb.connect(DB)
    print("写库前备份...")
    backup_stage(con)
    write_staging_and_upsert(con, all_recs)
    con.close()

    done_read |= set(read_ok)
    save_done(done_read, CHECKPOINT)
    print(f"\n完成 ✅ 处理 {len(todo)} 只, 成功写入{len(read_ok)} 失败{len(fails)} 行{len(all_recs)} "
          f"总耗时{round(time.time()-t0all,1)}s")

    if args.missing:
        # 独立复查缺口是否清零(不被checkpoint/打印误导)
        con = duckdb.connect(DB)
        delist_codes = set(r[0] for r in con.execute(
            "SELECT DISTINCT 股票代码 FROM 基础信息.退市股票").fetchall())
        still = []
        for c in todo:
            r = con.execute(f"SELECT MAX({DATE_COL}) FROM {TARGET} WHERE {CODE_COL}=?",
                            [c]).fetchone()
            latest = str((r or (None,))[0])[:10] if (r or (None,))[0] else None
            if c in delist_codes:
                continue
            if latest is None or latest < end:
                still.append((c, latest))
        con.close()
        print(f"\n[缺口复查] {TARGET} 中仍不足 {end} 的非退市股: {len(still)}")
        for c, l in sorted(still):
            print("   ", c, l)


if __name__ == "__main__":
    main()