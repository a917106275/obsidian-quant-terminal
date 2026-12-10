# -*- coding: utf-8 -*-
"""IT-207 历史股本双源全量批量续跑（东财F10 × 巨潮）v2
承接试点（600519/000001/000858=185行）后对全量 A 股续跑。

v2 修复（2026-09-01）：
  1) 代码过滤：跳过必然无数据的指数(399/360/395)与债券(010/018/019/020)，
     消除每只 ~27s 的无效重试（此前 8h 零新增的根因）。
  2) 空 DataFrame 列结构：fetch_em/fetch_cninfo 空返回也带正确列，
     修复 merge_dual 里 set_index('变动日期') 的 KeyError。
  3) 超时看门狗：单次接口调用 60s 超时，防网络挂死阻塞全流程。

数据源：
  源A 东财F10  stock_zh_a_gbjg_em   （事件级，单位：股）
  源B 巨潮      stock_share_change_cninfo（含定期报告快照，单位：万股，×10000 对齐）

合并规则（同一 股票+变动日期）：
  - 双源均有且总股本一致         -> 取该值，来源='双源一致'
  - 仅东财 / 仅巨潮              -> 单源值，来源对应
  - 双源均有但总股本不一致        -> 取东财事件级值，来源='东财(巨潮分歧)'，分歧登记

主键 (股票代码,变动日期)；每只股票一个事务提交（断点安全），已存在主键跳过→幂等续跑。
"""
import io, sys, time, argparse, threading, re
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
import duckdb, pandas as pd
import warnings
warnings.filterwarnings('ignore')

DB = 'data/quant.duckdb'
TBL = '基础信息.个股股本变更SCD'
STOCK_TBL = '基础信息.股票列表'

SLEEP_API = 0.35      # 两次接口调用间隔（限速，避免 akshare/源触发风控）
MAX_RETRY = 3         # 单接口最大重试次数
FETCH_TIMEOUT = 60    # 单次接口调用超时（秒），防网络挂死
COMMIT_EVERY = 1      # 每只股票一个事务（断点安全）

# 空 DataFrame 必须带正确列结构，否则 merge_dual 的 set_index('变动日期') 会 KeyError
EMPTY_EM = pd.DataFrame(columns=['变动日期', '总股本', '已流通股份', '已上市流通A股', '变动原因'])
EMPTY_CN = pd.DataFrame(columns=['变动日期', '总股本', '已流通股份', '变动原因'])

# 必然无股本数据的代码段（指数/债券），跳过避免无效重试
SKIP_RE = re.compile(r'^(399|360|395|010|018|019|020)\d{3}$')


def _load_ak():
    import akshare as ak
    return ak


def _run_with_timeout(fn, timeout=FETCH_TIMEOUT):
    """在守护线程中执行 fn，超时返回 (None, 'timeout')。"""
    box = {}

    def runner():
        try:
            box['val'] = fn()
        except Exception as e:  # noqa: BLE001
            box['err'] = e

    t = threading.Thread(target=runner, daemon=True)
    t.start()
    t.join(timeout)
    if t.is_alive():
        return None, 'timeout'
    if 'err' in box:
        return None, box['err']
    return box.get('val'), None


def fetch_em(ak, code):
    df = ak.stock_zh_a_gbjg_em(code)
    if df is None or df.empty:
        return EMPTY_EM.copy()
    out = pd.DataFrame({
        '变动日期': pd.to_datetime(df['变更日期'], errors='coerce').dt.date,
        '总股本': pd.to_numeric(df['总股本'], errors='coerce'),
        '已流通股份': pd.to_numeric(df['已流通股份'], errors='coerce'),
        '已上市流通A股': pd.to_numeric(df['已上市流通A股'], errors='coerce'),
        '变动原因': df['变动原因'].astype(str),
    })
    return out.dropna(subset=['变动日期', '总股本'])


def fetch_cninfo(ak, code):
    df = ak.stock_share_change_cninfo(code)
    if df is None or df.empty:
        return EMPTY_CN.copy()
    num_cols = ['总股本', '已流通股份', '人民币普通股']
    for c in num_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors='coerce') * 10000.0
    out = pd.DataFrame({
        '变动日期': pd.to_datetime(df['变动日期'], errors='coerce').dt.date
        if '变动日期' in df else pd.to_datetime(df['变更日期'], errors='coerce').dt.date,
        '总股本': pd.to_numeric(df['总股本'], errors='coerce'),
        '已流通股份': pd.to_numeric(df['已流通股份'], errors='coerce'),
        '变动原因': df['变动原因'].astype(str),
    })
    return out.dropna(subset=['变动日期', '总股本'])


def fetch_with_retry(fetcher, ak, code, label):
    last = None
    for i in range(MAX_RETRY):
        val, err = _run_with_timeout(lambda: fetcher(ak, code))
        if err is None:
            return val
        last = err
        time.sleep(1.5 * (i + 1))
    print(f'    [{label}] {code} 重试{MAX_RETRY}次仍失败: {last}', flush=True)
    return None


def merge_dual(em, cn, code):
    rows, dis = [], []
    em = em.copy().set_index('变动日期', drop=False)
    dates = sorted(set(em['变动日期']).union(set(cn['变动日期'])) if not cn.empty else set(em['变动日期']))
    for d in dates:
        emr = em.loc[em.index == d]
        cnr = cn[cn['变动日期'] == d] if not cn.empty else None
        has_em = len(emr) > 0
        has_cn = cnr is not None and len(cnr) > 0
        if has_em and has_cn:
            emv = int(emr.iloc[0]['总股本']); cnv = int(cnr.iloc[0]['总股本'])
            if emv == cnv:
                src = '双源一致'; val = emv
            else:
                src = '东财(巨潮分歧)'; val = emv
                dis.append((d, emv, cnv))
            liu = int(emr.iloc[0]['已流通股份']) if pd.notna(emr.iloc[0]['已流通股份']) else (
                int(cnr.iloc[0]['已流通股份']) if has_cn and pd.notna(cnr.iloc[0]['已流通股份']) else None)
            reason = str(emr.iloc[0]['变动原因']) if pd.notna(emr.iloc[0]['变动原因']) else (
                str(cnr.iloc[0]['变动原因']) if has_cn and pd.notna(cnr.iloc[0]['变动原因']) else '')
            a = int(emr.iloc[0]['已上市流通A股']) if '已上市流通A股' in emr.columns and pd.notna(emr.iloc[0]['已上市流通A股']) else None
        elif has_em:
            src = '东财F10'; val = int(emr.iloc[0]['总股本'])
            a = int(emr.iloc[0]['已上市流通A股']) if pd.notna(emr.iloc[0]['已上市流通A股']) else None
            liu = int(emr.iloc[0]['已流通股份']) if pd.notna(emr.iloc[0]['已流通股份']) else None
            reason = str(emr.iloc[0]['变动原因']) if pd.notna(emr.iloc[0]['变动原因']) else ''
        else:
            src = '巨潮'; val = int(cnr.iloc[0]['总股本']); a = None
            liu = int(cnr.iloc[0]['已流通股份']) if pd.notna(cnr.iloc[0]['已流通股份']) else None
            reason = str(cnr.iloc[0]['变动原因']) if pd.notna(cnr.iloc[0]['变动原因']) else ''
        rows.append((code, d, val, liu, a, reason, src))
    return rows, dis


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--limit', type=int, default=0, help='调试用：只处理前 N 只股票(默认0=全部)')
    ap.add_argument('--log', default='quant-backend/scripts/backfill_capital_scd.log')
    ap.add_argument('--resume-code', default='', help='续跑起始代码(>=某代码，用于中途重跑续接)')
    args = ap.parse_args()
    logf = open(args.log, 'a', encoding='utf-8')
    def log(msg):
        line = f'[{time.strftime("%H:%M:%S")}] {msg}'
        print(line, flush=True)
        logf.write(line + '\n'); logf.flush()

    ak = _load_ak()
    con = duckdb.connect(DB)

    # 全部待处理代码（已入库代码跳过=断点续跑）
    codes = [r[0] for r in con.execute(
        f'SELECT DISTINCT 股票代码 FROM {STOCK_TBL} WHERE 股票代码 IS NOT NULL').fetchall()]
    done = set(r[0] for r in con.execute(
        f'SELECT DISTINCT 股票代码 FROM {TBL}').fetchall())
    todo = [c for c in codes if c not in done]
    if args.resume_code:
        todo = [c for c in todo if c >= args.resume_code]
    # v2: 过滤必然无数据的指数/债券代码
    skipped = [c for c in todo if SKIP_RE.match(c)]
    todo = [c for c in todo if not SKIP_RE.match(c)]
    if args.limit:
        todo = todo[:args.limit]
    log(f'股票列表 {len(codes)} 只，已入库 {len(done)} 只，本次待跑 {len(todo)} 只'
        f'（跳过指数/债券 {len(skipped)} 只）')

    total_new = 0; total_dis = 0; total_empty = 0; total_err = 0
    t0 = time.time()
    for i, code in enumerate(todo, 1):
        em = fetch_with_retry(fetch_em, ak, code, '东财'); time.sleep(SLEEP_API)
        cn = fetch_with_retry(fetch_cninfo, ak, code, '巨潮'); time.sleep(SLEEP_API)
        if em is None:
            em = EMPTY_EM.copy()
        if cn is None:
            cn = EMPTY_CN.copy()
        if em.empty and cn.empty:
            total_empty += 1
            if i % 50 == 0:
                log(f'  进度 {i}/{len(todo)} ({code}) 双源均空累计{total_empty}')
            continue
        rows, dis = merge_dual(em, cn, code)
        if rows:
            con.execute('BEGIN TRANSACTION')
            con.executemany(
                f'INSERT OR REPLACE INTO {TBL}(股票代码,变动日期,总股本,已流通股份,已上市流通A股,变动原因,数据来源) '
                'VALUES (?,?,?,?,?,?,?)',
                rows)
            con.execute('COMMIT')
        total_new += len(rows); total_dis += len(dis)
        if (i % 50 == 0) or (i == len(todo)):
            el = time.time() - t0
            rate = i / el if el > 0 else 0
            eta = (len(todo) - i) / rate / 60 if rate > 0 else 0
            log(f'  进度 {i}/{len(todo)} ({code}) 新增{len(rows)}行 分歧{len(dis)} '
                f'累计新增{total_new}行 累计分歧{total_dis} 耗时{el/60:.0f}分 剩余约{eta:.0f}分')
        if dis:
            for d, a, b in dis[:3]:
                log(f'     分歧 {code} {d}: 东财={a} vs 巨潮={b}')
            if len(dis) > 3:
                log(f'     ...共{len(dis)}处')
    log(f'完成：累计新增 {total_new} 行，分歧 {total_dis} 处，双源均空 {total_empty} 只')
    log(f'库内代码数={con.execute(f"SELECT COUNT(DISTINCT 股票代码) FROM {TBL}").fetchone()[0]} '
        f'行数={con.execute(f"SELECT COUNT(*) FROM {TBL}").fetchone()[0]}')
    con.close(); logf.close()


if __name__ == '__main__':
    main()
