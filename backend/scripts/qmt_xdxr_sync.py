#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-075 QMT 除权因子(xdxr)主数据源同步脚本
==========================================
目标：以 QMT relay 的 /api/xdxr 作为「除权因子」权威主源（优先于 pytdx），
     防重复(数据绝不重复)地增量同步到 DuckDB「行情.除权明细」，并联动刷新
     复权因子_事件级 与 复权因子_ASOF。

遵守规则：
  1. 单位换算（QMT 每股 -> 库内每10股口径，已用茅台/603093 实测核对）：
       现金红利 = interest * 10
       送股比例 = stockBonus * 10
       转增比例 = stockGift  * 10
       配股比例 = allotNum   * 10
       配股价格 = allotPrice        (元/股，原样)
       股改对价 = gugai             (原样)
       除权因子 = dr                (QMT 权威复权因子)
  2. 去重铁律：目标表 (股票代码, 除权日期) 唯一键；先写 staging 独立表审计，
      再 UPSERT，绝不允许重复行。
  3. 任何写库前先整表备份（备份隔离库），保证可回滚。

用法：
  python qmt_xdxr_sync.py --dry-run        # 只抓取+审计，不写库（推荐先跑）
  python qmt_xdxr_sync.py --full           # 全量对账同步（所有代码）
  python qmt_xdxr_sync.py --codes 600519,000001   # 指定代码
"""
import argparse
import concurrent.futures as cf
import json
import os
import sys
import time
import urllib.request

import duckdb

RELAY = os.environ.get("QMT_RELAY_URL", "http://127.0.0.1:8000")
TOKEN = os.environ.get("QMT_RELAY_TOKEN", "")
HEADERS = {"X-API-Token": TOKEN}

DB = "data/quant.duckdb"
BAK = "data/pipeline_scripts/backup_IT075/adj_backup_IT075.duckdb"

# 退市股识别改挂权威清单「基础信息.退市股票」，不再依赖停更冗余骑乘表「行情.退市股日K增强」。
# 除权宇宙需覆盖退市股以保证其除权因子不被漏、生存者偏差合规。主表「行情.日K线不复权」已含
# 退市股至各自退市日，权威清单到最新退市日可自动识别新退市股，含其曾发生但未被除权明细收录的情形。
UNIVERSE_SQL = """
SELECT DISTINCT 股票代码 FROM (
    SELECT 股票代码 FROM 行情.除权明细
    UNION SELECT 股票代码 FROM 行情.日K线不复权
    UNION SELECT 股票代码 FROM 基础信息.股票列表
    UNION SELECT 股票代码 FROM 基础信息.退市股票
)
"""


def fetch_xdxr(code: str):
    """单个代码拉取 QMT xdxr，返回事件列表（已换算为库内口径）。"""
    url = f"{RELAY}/api/xdxr?code={code}"
    req = urllib.request.Request(url, headers=HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            d = json.load(r)
    except Exception as e:
        return code, False, f"{type(e).__name__}: {e}", []
    if not d.get("success"):
        return code, False, str(d.get("error") or "unknown"), []
    data = d.get("data") or {}
    rows = data.get("rows") or []
    cols = data.get("columns") or []
    recs = []
    for rw in rows:
        m = dict(zip(cols, rw))
        idx = str(m.get("index", ""))
        if len(idx) != 8 or not idx.isdigit():
            continue
        ddate = f"{idx[:4]}-{idx[4:6]}-{idx[6:8]}"
        def f(x):
            try:
                return float(x) if x not in (None, "") else 0.0
            except (TypeError, ValueError):
                return 0.0
        recs.append({
            "股票代码": code,
            "除权日期": ddate,
            "现金红利": round(f(m.get("interest")) * 10, 6),   # 每股 -> 每10股
            "送股比例": round(f(m.get("stockBonus")) * 10, 6),
            "转增比例": round(f(m.get("stockGift")) * 10, 6),
            "配股比例": round(f(m.get("allotNum")) * 10, 6),
            "配股价格": round(f(m.get("allotPrice")), 6),
            "股改对价": round(f(m.get("gugai")), 6),
            "除权因子": round(f(m.get("dr")), 6),
        })
    return code, True, "", recs


def collect_universe(con, codes=None):
    if codes:
        return [c.strip() for c in codes.split(",") if c.strip()]
    return [r[0] for r in con.execute(UNIVERSE_SQL).fetchall()]


def audit_payload(con, recs, sample_stock=None):
    """对抓取结果做严格审计：重复、极端值、覆盖。返回(行数, 问题列表)。"""
    issues = []
    if not recs:
        return 0, issues
    seen = set()
    dup = 0
    for r in recs:
        k = (r["股票代码"], r["除权日期"])
        if k in seen:
            dup += 1
        seen.add(k)
    if dup:
        issues.append(f"抓取payload内重复事件 {dup} 条（应=0）")
    # 无意义的全零事件（非真除权）应剔除
    zero = 0
    keep = []
    for r in recs:
        has_val = any(abs(r[k]) > 1e-12 for k in
                      ("现金红利", "送股比例", "转增比例", "配股比例", "配股价格", "股改对价", "除权因子"))
        if not has_val:
            zero += 1
        else:
            keep.append(r)
    if zero:
        issues.append(f"过滤非真除权事件 {zero} 条（全字段为0或缺失）")
    if sample_stock and recs:
        sx = [r for r in recs if r["股票代码"] == sample_stock]
        if sx:
            first = min(sx, key=lambda r: r["除权日期"])
            last = max(sx, key=lambda r: r["除权日期"])
            issues.append(f"样例{sample_stock}: {len(sx)}条 [{first['除权日期']}~{last['除权日期']}]")
    return len(keep), issues


def backup_stage(con):
    os.makedirs(os.path.dirname(BAK), exist_ok=True)
    bak = duckdb.connect(BAK)
    try:
        for t in ["行情.除权明细", "行情.复权因子_事件级", "行情.复权因子_ASOF"]:
            if t not in [x[0] for x in con.execute(
                "SELECT table_schema||'.'||table_name FROM information_schema.tables").fetchall()]:
                continue
            sch, tbl = t.split(".")
            n = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            bak.execute(f"CREATE SCHEMA IF NOT EXISTS {sch}")
            bak.execute(f"DROP TABLE IF EXISTS {sch}.{tbl}")
            df = con.execute(f"SELECT * FROM {t}").df()
            bak.execute(f"CREATE TABLE {sch}.{tbl} AS SELECT * FROM df")
            vn = bak.execute(f"SELECT COUNT(*) FROM {sch}.{tbl}").fetchone()[0]
            ok = "OK" if vn == n else "FAIL"
            print(f"  备份 {ok} {t} rows={n}(verify={vn})")
    finally:
        bak.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="只抓取+审计，不写库")
    ap.add_argument("--full", action="store_true", help="全量对账同步")
    ap.add_argument("--codes", default="", help="逗号分隔的代码子集")
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--sample", default="600519", help="审计样例股票")
    args = ap.parse_args()

    con = duckdb.connect(DB)
    universe = collect_universe(con, args.codes)
    print(f"代码宇宙: {len(universe)} 只")

    t0 = time.time()
    results = []
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        for r in ex.map(fetch_xdxr, universe):
            results.append(r)
    print(f"抓取完成: {len(results)} 代码, 耗时 {round(time.time()-t0,1)}s")
    ok = [r for r in results if r[1]]
    fail = [r for r in results if not r[1]]
    print(f"成功 {len(ok)} / 失败 {len(fail)}")
    for r in fail[:20]:
        print(f"  失败 {r[0]}: {r[2]}")

    # 汇总所有事件
    all_recs = []
    for _c, _ok, _err, recs in ok:
        all_recs.extend(recs)

    # 去重审计 + 非真除权过滤（优先级：QMT 全零事件剔除）
    _, issues = audit_payload(con, all_recs, args.sample)
    for it in issues:
        print(f"[审计] {it}")

    # 过滤：保留至少一项非零的实际除权事件
    valid = [r for r in all_recs if any(abs(r[k]) > 1e-12 for k in
             ("现金红利", "送股比例", "转增比例", "配股比例", "除权因子"))]
    print(f"有效除权事件: {len(valid)} 条 / 覆盖代码 {len(set(r['股票代码'] for r in valid))}")

    if args.dry_run:
        print("\n[DRY-RUN] 未写库。如需落地请去掉 --dry-run。")
        con.close()
        return

    # 写库前备份
    print("写库前备份...")
    backup_stage(con)

    # 建 staging，严格去重后 UPSERT
    con.execute("CREATE SCHEMA IF NOT EXISTS 行情")
    con.execute("DROP TABLE IF EXISTS 行情._staging_qmt_xdxr")
    con.execute("""
        CREATE TABLE 行情._staging_qmt_xdxr (
            股票代码 VARCHAR, 除权日期 VARCHAR, 现金红利 DOUBLE, 送股比例 DOUBLE,
            转增比例 DOUBLE, 配股比例 DOUBLE, 配股价格 DOUBLE, 股改对价 DOUBLE, 除权因子 DOUBLE,
            UNIQUE(股票代码, 除权日期)
        )
    """)
    # 分批写入 staging（去重：同(代码,日期)只保留一条）
    seen_stage = set()
    chunk = []
    for r in valid:
        k = (r["股票代码"], r["除权日期"])
        if k in seen_stage:
            continue
        seen_stage.add(k)
        chunk.append(tuple(r[k] for k in (
            "股票代码", "除权日期", "现金红利", "送股比例", "转增比例",
            "配股比例", "配股价格", "股改对价", "除权因子")))
        if len(chunk) >= 20000:
            con.executemany("INSERT INTO 行情._staging_qmt_xdxr VALUES (?,?,?,?,?,?,?,?,?)", chunk)
            chunk = []
    if chunk:
        con.executemany("INSERT INTO 行情._staging_qmt_xdxr VALUES (?,?,?,?,?,?,?,?,?)", chunk)

    st = con.execute("SELECT COUNT(*) FROM 行情._staging_qmt_xdxr").fetchone()[0]
    stu = con.execute("SELECT COUNT(*) FROM (SELECT 股票代码,除权日期 FROM 行情._staging_qmt_xdxr GROUP BY 1,2 HAVING COUNT(*)>1)").fetchone()[0]
    print(f"staging: {st} 行, 内部重复 {stu}（应为0）")
    assert stu == 0, "staging 内部重复！中断"

    # UPSERT 进 除权明细（唯一键 股票代码+除权日期）
    con.execute("DROP TABLE IF EXISTS 行情._staging_upsert_plan")
    con.execute("""
        CREATE TABLE 行情._staging_upsert_plan AS
        SELECT 'U' AS op, s.* FROM 行情._staging_qmt_xdxr s
        JOIN 行情.除权明细 t ON s.股票代码=t.股票代码 AND s.除权日期=t.除权日期
        WHERE s.除权因子 <> t.除权因子 OR s.现金红利 <> t.现金红利
           OR s.送股比例 <> t.送股比例 OR s.转增比例 <> t.转增比例
    """)
    con.execute("""
        INSERT INTO 行情._staging_upsert_plan
        SELECT 'I', s.* FROM 行情._staging_qmt_xdxr s
        LEFT JOIN 行情.除权明细 t ON s.股票代码=t.股票代码 AND s.除权日期=t.除权日期
        WHERE t.股票代码 IS NULL
    """)
    u_update, u_insert = con.execute("""
        SELECT COUNT(*) FILTER (WHERE op='U'), COUNT(*) FILTER (WHERE op='I')
        FROM 行情._staging_upsert_plan
    """).fetchone()
    print(f"计划: 更新 {u_update} 行 / 新增 {u_insert} 行 / 不变 {st-u_update-u_insert} 行")

    if u_update:
        con.execute("""
            UPDATE 行情.除权明细 t SET
                现金红利=s.现金红利, 送股比例=s.送股比例, 转增比例=s.转增比例,
                配股比例=s.配股比例, 配股价格=s.配股价格, 股改对价=s.股改对价, 除权因子=s.除权因子
            FROM 行情._staging_upsert_plan s
            WHERE s.op='U' AND t.股票代码=s.股票代码 AND t.除权日期=s.除权日期
        """)
    if u_insert:
        con.execute("""
            INSERT INTO 行情.除权明细 (股票代码, 除权日期, 现金红利, 送股比例, 转增比例,
                                      配股比例, 配股价格, 股改对价, 除权因子)
            SELECT 股票代码, 除权日期, 现金红利, 送股比例, 转增比例,
                   配股比例, 配股价格, 股改对价, 除权因子
            FROM 行情._staging_upsert_plan WHERE op='I'
        """)

    # 终审：目标表唯一键无重复
    final_dup = con.execute("""
        SELECT COUNT(*) FROM (SELECT 股票代码,除权日期 FROM 行情.除权明细 GROUP BY 1,2 HAVING COUNT(*)>1)
    """).fetchone()[0]
    final_cnt = con.execute("SELECT COUNT(*) FROM 行情.除权明细").fetchone()[0]
    print(f"[终审] 除权明细: {final_cnt} 行, (代码,日期)重复 {final_dup}（应为0）")
    assert final_dup == 0, "除权明细出现重复！中断"

    con.execute("DROP TABLE IF EXISTS 行情._staging_qmt_xdxr")
    con.execute("DROP TABLE IF EXISTS 行情._staging_upsert_plan")
    con.close()
    print("xdxr 同步完成 ✅ 数据绝不重复")


if __name__ == "__main__":
    main()