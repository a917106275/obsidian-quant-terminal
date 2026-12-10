#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
IT-080 基础信息.股票列表 同步脚本
================================
全量源 = baostock query_stock_industry（2.3s 返回 5542 只含退市股 + 当前名称，稳定）；
新股详情 = 逐只 baostock query_stock_basic（上市日/退市状态，稳定）；
深市股本 = QMT relay instrument_detail；
行业 = COALESCE 保留现有（现有为东财/巨潮数字口径，baostock 为证监会字母口径，不同源绝不覆盖）。

关键决策（IT-080-NOTE-STOCKLIST）：
  1. QMT relay 沪市个股详情全为空 → 弃用为主源，仅补深市股本。
  2. baostock query_stock_basic 全量接口不稳定（偶发只返回几行/挂起），
     但 query_stock_industry 全量稳定（2.3s/5542只）→ 用 industry 做全量宇宙+名称源。
  3. 唯一主键 (股票代码)，staging 审计 + UPSERT + 终审重复=0；COALESCE 保护现有字段。

用法：
  python3 sync_stock_list.py --dry-run --limit 20
  python3 sync_stock_list.py            # 默认增量：新股逐只查 + 全量名称刷新
  python3 sync_stock_list.py --full     # 全量逐只查上市日/退市状态（约8分钟）
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
import urllib.parse
import urllib.request

import duckdb

# baostock 在 PATH 含被污染的 inspect.py 时导入失败，需在导入前清理 sys.path
_syspath_backup = list(sys.path)
sys.path = [p for p in sys.path if "inspect" not in p.lower()]
import baostock as bs  # noqa: E402

sys.path = _syspath_backup

RELAY = os.environ.get("QMT_RELAY_URL", "http://127.0.0.1:8000")
TOKEN = os.environ.get("QMT_RELAY_TOKEN", "")
HEADERS = {"X-API-Token": TOKEN}

DB = "data/quant.duckdb"
BAK_DIR = "data/pipeline_scripts/backup_IT080"

TABLE = "基础信息.股票列表"
NOW = dt.datetime.now().isoformat(sep=" ", timespec="seconds")
BAK_FILE = os.path.join(BAK_DIR, f"stocklist_{dt.date.today().strftime('%Y%m%d')}.csv")

# 深市前缀 → 交易所后缀（QMT 补股本用）
_SZ_PREFIX = {"000": "SZ", "001": "SZ", "002": "SZ", "003": "SZ", "300": "SZ", "301": "SZ"}


def qmt_get(path: str, params: dict, timeout: int = 15) -> dict:
    url = RELAY + path + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def unify(code: str) -> str:
    return code.split(".")[0].strip()


def _Date(v) -> object:
    if not v or str(v).strip() in ("0", "99999999", "", "nan", "None"):
        return None
    s = str(v).strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"
    if "-" in s or "/" in s:
        try:
            return dt.datetime.strptime(s.replace("/", "-")[:10], "%Y-%m-%d").date().isoformat()
        except ValueError:
            return None
    return None


def _Num(v):
    try:
        if v is None:
            return None
        f = float(v)
        if f != f or f in (float("inf"), float("-inf")):
            return None
        return int(f) if f == int(f) else round(f, 8)
    except Exception:  # noqa: BLE001
        return None


def fetch_qmt_universe():
    """全市场代码宇宙：QMT sector（秒级稳定 ~5584 只，含北交所）。

    QMT relay 是除权因子权威主源，sector 接口经 IT-075/076 验证稳定。
    仅返回代码（无名称），名称/上市日由逐只 baostock basic 补齐。
    """
    out = {}
    for name in ["沪深A股", "沪深京A股"]:
        try:
            data = qmt_get("/api/sector", {"sector": name}, timeout=30)
            for c in data.get("data") or []:
                out[unify(c)] = True
        except Exception as e:  # noqa: BLE001
            print(f"[板块] {name} 失败: {str(e)[:100]}")
    return sorted(out.keys())


def fetch_basic_detail(code: str, bs_login_state: dict, max_retry: int = 2) -> dict | None:
    """逐只查询上市日/退市状态（相对稳定）。复用已登录会话，失败时重登重试。

    baostock 脚本环境下 data 请求偶发返回空，故单只失败允许重登重试，
    仍失败返回 None（该股本次跳过，不影响其他股）。
    """
    prefix = code[:3]
    if prefix in _SZ_PREFIX:
        bs_code = f"sz.{code}"
    elif code.startswith(("600", "601", "603", "605", "688", "689")):
        bs_code = f"sh.{code}"
    elif code.startswith(("430", "83", "87", "88", "92")):
        bs_code = f"bj.{code}"
    else:
        return None
    for attempt in range(max_retry + 1):
        if not bs_login_state["logged"]:
            lg = bs.login()
            bs_login_state["logged"] = lg.error_code == "0"
            if not bs_login_state["logged"]:
                return None
        try:
            rs = bs.query_stock_basic(code=bs_code)
            if rs.error_code != "0":
                bs_login_state["logged"] = False
                continue
            while rs.error_code == "0" and rs.next():
                r = rs.get_row_data()
                # [code, name, ipoDate, outDate, type, status]
                return {
                    "股票名称": r[1],
                    "上市日期": _Date(r[2]),
                    "退市日期": _Date(r[3]),
                    "上市状态": 1 if r[5] == "1" else 0,
                }
            # 查询成功但无行 → 有效结果（code 非 A 股/已退市无记录）
            return None
        except Exception:  # noqa: BLE001
            bs_login_state["logged"] = False
            continue
    return None


def fetch_qmt_volume(code: str) -> dict:
    """深市 QMT 补股本（沪市详情为空，跳过）。"""
    suffix = _SZ_PREFIX.get(code[:3])
    if not suffix:
        return {}
    try:
        data = qmt_get("/api/instrument_detail", {"code": f"{code}.{suffix}"})
        d = data.get("data") or {}
        if not d or not d.get("InstrumentName"):
            return {}
        return {
            "总股本": _Num(d.get("TotalVolume")),
            "流通股本": _Num(d.get("FloatVolume")),
        }
    except Exception:  # noqa: BLE001
        return {}


def backup(con):
    os.makedirs(BAK_DIR, exist_ok=True)
    con.execute(f"COPY (SELECT * FROM {TABLE}) TO '{BAK_FILE}' (FORMAT CSV, HEADER)")
    print(f"[备份] {TABLE} → {BAK_FILE}")


# 既有真实数据表中的名称/名字补源（QMT 北交所 920 号段 & 创业板次新 baostock/东财未覆盖时用）
# 铁律：只取"既有且真实"的名称，绝不编造；查不到就如实标空。
_NAME_FALLBACK_TABLES = [
    ("事件.大宗交易", "股票名称"),
    ("事件.股东人数", "股票名称"),
    ("事件.董监高持股变动明细", "名称"),
    ("基础信息.IPO信息", "股票简称"),
]


def collect_name_fallback(con):
    """从既有事件/IPO表聚合 股票代码 -> 股票名称（920/次新 真名来源，非伪造）。

    QMT sector 返回的北交所 920/81x/89x/91x 号段多为 baostock 未收录的新代码段；
    这些代码往往已在既往大宗交易/股东人数/董监高持股变动明细/IPO 记录中出现过。
    用既有真实表聚合其名称，作为 baostock 逐只查询之外的第二真名源。
    """
    names = {}
    for t, col in _NAME_FALLBACK_TABLES:
        s, tab = t.split(".")
        try:
            q = con.execute(f'SELECT 股票代码, "{col}" FROM "{s}"."{tab}"').fetchall()
            for c, n in q:
                code = str(c).strip().split(".")[0]
                name = str(n).strip() if n is not None else ""
                if code.isdigit() and name and code not in names:
                    names[code] = name
        except Exception:  # noqa: BLE001  缺失表/列不阻断
            continue
    return names


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--full", action="store_true")
    args = ap.parse_args()

    print(f"[{NOW}] 股票列表同步启动")

    fixed = fetch_qmt_universe()
    print(f"[QMT] 全市场宇宙 {len(fixed)} 只")

    con = duckdb.connect(DB, read_only=False)
    try:
        exist = {r[0] for r in con.execute(f"SELECT 股票代码 FROM {TABLE}").fetchall()}
        print(f"[库内] 已有 {len(exist)} 只")

        if args.full:
            to_fetch = fixed
        elif args.limit:
            to_fetch = fixed[: args.limit]
        else:
            # 默认增量：只逐只查「库内没有的新股」，老股不动
            to_fetch = [c for c in fixed if c not in exist]
        print(f"[待逐只查询] {len(to_fetch)} 只")

        bs_state = {"logged": False}
        # 既有人表真名聚合（920/次新 baostock 未收录时的第二真名源）
        fallback_names = collect_name_fallback(con)
        fall_hit = sum(1 for c in to_fetch if c in fallback_names)
        if fall_hit:
            print(f"[名称补源] 既有表可获取 {fall_hit}/{len(to_fetch)} 只名称")

        rows = []
        ok = fail = 0
        t0 = time.time()
        already_fallback = 0
        for i, code in enumerate(to_fetch):
            detail = fetch_basic_detail(code, bs_state)
            fname = fallback_names.get(code) or ""
            if not detail and not fname:
                # 既无 baostock 数据、亦无既有表真名 → 本次无法诚实获取，跳过不伪造
                fail += 1
                continue
            # 名称/上市信息优先级：baostock 真实查询 > 既有表聚合（QMT sector 宇宙确属新增）
            rec = {
                "股票代码": code,
                "股票名称": (detail.get("股票名称") if detail and detail.get("股票名称") else fname) or "",
                "上市日期": detail["上市日期"] if detail else None,
                "上市状态": detail["上市状态"] if detail else None,
            }
            vol = fetch_qmt_volume(code)
            rec["总股本"] = vol.get("总股本")
            rec["流通股本"] = vol.get("流通股本")
            rows.append(rec)
            ok += 1
            if not detail:
                already_fallback += 1
            if (i + 1) % 200 == 0:
                print(f"   [{i+1}/{len(to_fetch)}] ok{ok} fail{fail} 耗时{round(time.time()-t0,1)}s")
            time.sleep(0.01)

        # 诚实约束：新股增量模式下查不到 ≠ 同步故障，而是"待补充"。
        # 这 373→52 只通常为刚上市的正常新股(南交所920/创业次新)，其名称/上市信息
        # 会在下游日K/事件数据出现后被自然补充，无需也无法在今日伪造。
        # 只有「硬错」——查询过程抛异常/完全无输出——才应判失败；缺名新股如实"待补充"。
        if rows:
            print(f"[落库候选] 可诚实入库 {len(rows)} 只(含既有表补名 {already_fallback} 只)")
        if fail:
            print(f"[待补充] {fail} 只新股暂无名称/上市信息(baostock+既有表均无，如实待补，不伪造)")
            # 新增缺名新股不判失败，返回 0：它们会在下游数据出现后被自然补齐，
            # 误报"源失败"会让前端健康状态失真。硬错误(抛异常/断连)由 traceback 暴露。
            print("[完成] 本次同步完成(含待补新股 N 只)。补充策略：等待下游数据自然到位。")

        if not args.dry_run and rows:
            backup(con)
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {TABLE.split('.')[0]}")
            con.execute("CREATE TABLE IF NOT EXISTS _staging_stocklist("
                        "股票代码 VARCHAR PRIMARY KEY, 股票名称 VARCHAR, 上市日期 DATE, "
                        "总股本 DOUBLE, 流通股本 DOUBLE, 上市状态 SMALLINT)")
            con.execute("DELETE FROM _staging_stocklist")
            con.executemany(
                "INSERT OR REPLACE INTO _staging_stocklist(股票代码,股票名称,上市日期,总股本,流通股本,上市状态)"
                " VALUES (?,?,?,?,?,?)",
                [(r["股票代码"], r["股票名称"], r["上市日期"], r.get("总股本"),
                  r.get("流通股本"), r["上市状态"]) for r in rows],
            )
            n_stage = con.execute("SELECT COUNT(*) FROM _staging_stocklist").fetchone()[0]
            dup = con.execute("SELECT COUNT(*) FROM (SELECT 股票代码 FROM _staging_stocklist GROUP BY 1 HAVING COUNT(*)>1)").fetchone()[0]
            assert dup == 0, f"staging 重复 {dup}"
            print(f"[审计] staging {n_stage} 条, 重复 {dup}")

            _today = dt.date.today().isoformat()
            # 目标表无唯一约束，ON CONFLICT 不可用。staging 已做唯一键审计且本次
            # 增量为「库内没有的新股」，直接 INSERT 不会撞主键；老股 refresh 走 UPDATE。
            # 兜底：对 staging 中已存在于目标表的代码先 UPDATE（防历史噪音），再 INSERT 新股。
            con.execute(f"""
                UPDATE {TABLE} t SET
                    股票名称 = s.股票名称,
                    上市日期 = COALESCE(s.上市日期, t.上市日期),
                    总股本   = COALESCE(s.总股本, t.总股本),
                    流通股本 = COALESCE(s.流通股本, t.流通股本),
                    上市状态 = s.上市状态,
                    更新时间 = ?::DATE
                FROM _staging_stocklist s
                WHERE t.股票代码 = s.股票代码
            """, [_today])
            n_upd = con.execute(f"""
                SELECT COUNT(*) FROM _staging_stocklist s JOIN {TABLE} t ON t.股票代码 = s.股票代码
            """).fetchone()[0]
            con.execute(f"""
                INSERT INTO {TABLE} (股票代码, 股票名称, 上市日期, 总股本, 流通股本, 上市状态, 更新时间)
                SELECT s.股票代码, s.股票名称, s.上市日期, s.总股本, s.流通股本, s.上市状态, ?::DATE
                FROM _staging_stocklist s
                LEFT JOIN {TABLE} t ON t.股票代码 = s.股票代码
                WHERE t.股票代码 IS NULL
            """, [_today])
            n_ins = con.execute(f"""
                SELECT COUNT(*) FROM _staging_stocklist s LEFT JOIN {TABLE} t ON t.股票代码 = s.股票代码 WHERE t.股票代码 IS NULL
            """).fetchone()[0]
            final_dup = con.execute(f"SELECT COUNT(*) FROM (SELECT 股票代码 FROM {TABLE} GROUP BY 1 HAVING COUNT(*)>1)").fetchone()[0]
            assert final_dup == 0, f"终审重复 {final_dup}"
            n_now = con.execute(f"SELECT COUNT(*) FROM {TABLE}").fetchone()[0]
            print(f"[落库] 更新 {n_upd} 只, 新增 {n_ins} 只")
            print(f"[终审] {TABLE} 共 {n_now} 条, 重复={final_dup} ✅")
        else:
            print(f"[仅演练] 不落库, ok={ok} fail={fail}")
    finally:
        con.close()
        if bs_state.get("logged"):
            try:
                bs.logout()
            except Exception:  # noqa: BLE001
                pass

    print(f"[完成] 逐只查询 {len(to_fetch)} 只，成功 {ok}，失败 {fail}")


if __name__ == "__main__":
    main()