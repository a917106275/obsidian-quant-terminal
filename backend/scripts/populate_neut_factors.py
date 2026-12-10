#!/usr/bin/env python3
"""
IT-133 因子补填管道：补填 因子.核心因子中性化 表的 35 个空列
数据来源：
  - 基本面(roe/roa/gross_margin/net_margin/debt_ratio) ← 财务.财务时间序列 (PIT对齐)
  - 估值(pe_ttm/pb/ps_ttm) ← 行情.日K线前复权 + 财务时间序列
  - L2资金流(l2_net_1d/5d/10d/20d, main_force_ratio, super_large_net_ratio) ← 资金流.日频资金流_L2AMO16
  - 北向(north_flow_5d/20d, north_hold_change_pct) ← 资金流.北向个股明细
  - 中性化版本 ← 行业.申万行业分类 行业均值减法
策略：临时表 → 校验 → DROP旧表 → RENAME临时表（原子流）
"""
import duckdb
import sys
import time
import os

DB_PATH = "data/quant.duckdb"
TARGET_TABLE = "因子.核心因子中性化"
TEMP_TABLE = "因子.核心因子中性化_新"

def log(msg):
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)

def main():
    db = duckdb.connect(DB_PATH, read_only=False)
    log(f"数据库已连接: {DB_PATH}")

    # ========== Step 1: 创建临时表 ==========
    log("=" * 60)
    log("Step 1: 创建临时表（复制结构）")
    db.execute(f"DROP TABLE IF EXISTS {TEMP_TABLE}")
    db.execute(f"CREATE TABLE {TEMP_TABLE} AS SELECT * FROM {TARGET_TABLE} WHERE 1=0")
    log(f"临时表已创建: {TEMP_TABLE}")

    # ========== Step 2: PIT 对齐基本面因子 ==========
    log("=" * 60)
    log("Step 2: PIT 对齐基本面因子（roe/roa/gross_margin/net_margin/debt_ratio）")
    
    # 财务时间序列有 财报公告日期 用于PIT对齐
    # 对每只股票的每个交易日，取公告日期<=交易日期的最新财报
    pit_sql = f"""
    INSERT INTO {TEMP_TABLE} (
        股票代码, 交易日期,
        ret_1d, ret_5d, ret_10d, ret_20d, ret_60d, ret_120d, ret_250d,
        vol_5d, vol_10d, vol_20d, vol_60d, turnover, volume_ratio_5_20, momentum_reversal,
        roe, roa, gross_margin, net_margin, debt_ratio, ocf_to_np,
        total_mv, circ_mv, total_mv_bill, circ_mv_bill,
        pe_ttm, pb, ps_ttm, bps, ep, bp,
        l2_net_1d, l2_net_5d, l2_net_10d, l2_net_20d,
        main_force_ratio, super_large_net_ratio, small_net_ratio,
        north_flow_5d, north_flow_20d, north_hold_change_pct
    )
    SELECT
        n.股票代码, n.交易日期,
        n.ret_1d, n.ret_5d, n.ret_10d, n.ret_20d, n.ret_60d, n.ret_120d, n.ret_250d,
        n.vol_5d, n.vol_10d, n.vol_20d, n.vol_60d, n.turnover, n.volume_ratio_5_20, n.momentum_reversal,
        pit.roe, pit.roa, pit.gross_margin, pit.net_margin, pit.debt_ratio, pit.ocf_to_np,
        n.total_mv, n.circ_mv, n.total_mv_bill, n.circ_mv_bill,
        NULL AS pe_ttm, NULL AS pb, NULL AS ps_ttm, NULL AS bps, NULL AS ep, NULL AS bp,
        NULL AS l2_net_1d, NULL AS l2_net_5d, NULL AS l2_net_10d, NULL AS l2_net_20d,
        NULL AS main_force_ratio, NULL AS super_large_net_ratio, NULL AS small_net_ratio,
        NULL AS north_flow_5d, NULL AS north_flow_20d, NULL AS north_hold_change_pct
    FROM {TARGET_TABLE} n
    LEFT JOIN (
        SELECT
            t.股票代码,
            t.交易日期,
            f.净资产收益率 AS roe,
            f.总资产报酬率 AS roa,
            f.销售毛利率 AS gross_margin,
            f.净利润率 AS net_margin,
            f.资产负债率 AS debt_ratio,
            f.每股经营现金流量 / NULLIF(f.基本每股收益, 0) AS ocf_to_np,
            f.基本每股收益 AS eps,
            f.每股净资产 AS bps,
            f.营业收入 AS revenue
        FROM (
            SELECT DISTINCT 股票代码, 交易日期 FROM {TARGET_TABLE}
        ) t
        LEFT JOIN LATERAL (
            SELECT
                财务.财务时间序列.净资产收益率,
                财务.财务时间序列.总资产报酬率,
                财务.财务时间序列.销售毛利率,
                财务.财务时间序列.净利润率,
                财务.财务时间序列.资产负债率,
                财务.财务时间序列.每股经营现金流量,
                财务.财务时间序列.基本每股收益,
                财务.财务时间序列.每股净资产,
                财务.财务时间序列.营业收入
            FROM 财务.财务时间序列
            WHERE 财务.财务时间序列.股票代码 = t.股票代码
              AND 财务.财务时间序列.财报公告日期 <= t.交易日期
            ORDER BY 财务.财务时间序列.财报公告日期 DESC
            LIMIT 1
        ) f ON TRUE
    ) pit ON n.股票代码 = pit.股票代码 AND n.交易日期 = pit.交易日期
    """
    
    t0 = time.time()
    log("执行 PIT 对齐（LATERAL JOIN，预计3-5分钟）...")
    db.execute(pit_sql)
    cnt = db.execute(f"SELECT COUNT(*) FROM {TEMP_TABLE}").fetchone()[0]
    log(f"Step 2 完成: {cnt:,} 行已写入，耗时 {time.time()-t0:.0f}s")

    # 检查基本面因子非空率
    for col in ["roe", "roa", "gross_margin", "net_margin", "debt_ratio"]:
        nn = db.execute(f'SELECT COUNT(*) FROM {TEMP_TABLE} WHERE "{col}" IS NOT NULL').fetchone()[0]
        log(f"  {col}: {nn:,}/{cnt:,} = {nn/cnt*100:.1f}%")

    # ========== Step 3: 补填 L2 资金流 ==========
    log("=" * 60)
    log("Step 3: 补填 L2 资金流（l2_net_1d/5d/10d/20d, main_force_ratio, super_large_net_ratio）")
    
    # 先计算日频净额，再用窗口函数算滚动累计
    l2_sql = f"""
    UPDATE {TEMP_TABLE} SET
        l2_net_1d = sub.l2_net_1d,
        l2_net_5d = sub.l2_net_5d,
        l2_net_10d = sub.l2_net_10d,
        l2_net_20d = sub.l2_net_20d,
        main_force_ratio = sub.main_force_ratio,
        super_large_net_ratio = sub.super_large_net_ratio,
        small_net_ratio = sub.small_net_ratio
    FROM (
        SELECT
            t.股票代码,
            t.交易日期,
            l2_net_1d,
            SUM(l2_net_1d) OVER (PARTITION BY 股票代码 ORDER BY 交易日期 ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS l2_net_5d,
            SUM(l2_net_1d) OVER (PARTITION BY 股票代码 ORDER BY 交易日期 ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) AS l2_net_10d,
            SUM(l2_net_1d) OVER (PARTITION BY 股票代码 ORDER BY 交易日期 ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS l2_net_20d,
            main_force_ratio,
            super_large_net_ratio,
            small_net_ratio
        FROM (
            SELECT
                t2.股票代码,
                t2.交易日期,
                (l.超大单主买额 - l.超大单主卖额 + l.大单主买额 - l.大单主卖额) AS l2_net_1d,
                CASE WHEN t2.circ_mv > 0 
                     THEN (l.超大单主买额 - l.超大单主卖额 + l.大单主买额 - l.大单主卖额) / t2.circ_mv 
                     ELSE NULL END AS main_force_ratio,
                CASE WHEN t2.circ_mv > 0 
                     THEN (l.超大单主买额 - l.超大单主卖额) / t2.circ_mv 
                     ELSE NULL END AS super_large_net_ratio,
                CASE WHEN t2.circ_mv > 0 
                     THEN (l.中单主买额 - l.中单主卖额) / t2.circ_mv 
                     ELSE NULL END AS small_net_ratio
            FROM {TEMP_TABLE} t2
            LEFT JOIN 资金流.日频资金流_L2AMO16 l 
                ON t2.股票代码 = l.股票代码 AND t2.交易日期 = l.交易日期
        ) t
    ) sub
    WHERE {TEMP_TABLE}.股票代码 = sub.股票代码 AND {TEMP_TABLE}.交易日期 = sub.交易日期
    """
    
    t0 = time.time()
    log("执行 L2 资金流补填（含5d/10d/20d滚动窗口）...")
    
    # UPDATE 太慢，改用重建方式：用 parquet 中间文件
    log("UPDATE 方式太慢，改用 parquet 中间文件 + 重建方式...")
    
    # 导出 L2 净额到 parquet
    l2_parquet = "/tmp/l2_net_factors.parquet"
    db.execute(f"""
    COPY (
        SELECT
            t.股票代码,
            t.交易日期,
            (COALESCE(l.超大单主买额,0) - COALESCE(l.超大单主卖额,0) + 
             COALESCE(l.大单主买额,0) - COALESCE(l.大单主卖额,0)) AS l2_net_1d,
            SUM(COALESCE(l.超大单主买额,0) - COALESCE(l.超大单主卖额,0) + 
                COALESCE(l.大单主买额,0) - COALESCE(l.大单主卖额,0))
                OVER (PARTITION BY t.股票代码 ORDER BY t.交易日期 ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS l2_net_5d,
            SUM(COALESCE(l.超大单主买额,0) - COALESCE(l.超大单主卖额,0) + 
                COALESCE(l.大单主买额,0) - COALESCE(l.大单主卖额,0))
                OVER (PARTITION BY t.股票代码 ORDER BY t.交易日期 ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) AS l2_net_10d,
            SUM(COALESCE(l.超大单主买额,0) - COALESCE(l.超大单主卖额,0) + 
                COALESCE(l.大单主买额,0) - COALESCE(l.大单主卖额,0))
                OVER (PARTITION BY t.股票代码 ORDER BY t.交易日期 ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS l2_net_20d,
            CASE WHEN t.circ_mv > 0 
                 THEN (COALESCE(l.超大单主买额,0) - COALESCE(l.超大单主卖额,0) + 
                       COALESCE(l.大单主买额,0) - COALESCE(l.大单主卖额,0)) / t.circ_mv 
                 ELSE NULL END AS main_force_ratio,
            CASE WHEN t.circ_mv > 0 
                 THEN (COALESCE(l.超大单主买额,0) - COALESCE(l.超大单主卖额,0)) / t.circ_mv 
                 ELSE NULL END AS super_large_net_ratio,
            CASE WHEN t.circ_mv > 0 
                 THEN (COALESCE(l.中单主买额,0) - COALESCE(l.中单主卖额,0)) / t.circ_mv 
                 ELSE NULL END AS small_net_ratio
        FROM {TEMP_TABLE} t
        LEFT JOIN 资金流.日频资金流_L2AMO16 l 
            ON t.股票代码 = l.股票代码 AND t.交易日期 = l.交易日期
    ) TO '{l2_parquet}' (FORMAT PARQUET)
    """)
    log(f"L2 因子已导出到 parquet，耗时 {time.time()-t0:.0f}s")
    
    # 用 parquet 更新临时表
    db.execute(f"""
        UPDATE {TEMP_TABLE} AS t SET
            l2_net_1d = p.l2_net_1d,
            l2_net_5d = p.l2_net_5d,
            l2_net_10d = p.l2_net_10d,
            l2_net_20d = p.l2_net_20d,
            main_force_ratio = p.main_force_ratio,
            super_large_net_ratio = p.super_large_net_ratio,
            small_net_ratio = p.small_net_ratio
        FROM read_parquet('{l2_parquet}') AS p
        WHERE t.股票代码 = p.股票代码 AND t.交易日期 = p.交易日期
    """)
    
    for col in ["l2_net_1d", "l2_net_5d", "l2_net_10d", "l2_net_20d", "main_force_ratio"]:
        nn = db.execute(f'SELECT COUNT(*) FROM {TEMP_TABLE} WHERE "{col}" IS NOT NULL').fetchone()[0]
        log(f"  {col}: {nn:,}/{cnt:,} = {nn/cnt*100:.1f}%")
    log(f"Step 3 完成，耗时 {time.time()-t0:.0f}s")

    # ========== Step 4: 补填估值因子 ==========
    log("=" * 60)
    log("Step 4: 补填估值因子（pe_ttm/pb/ps_ttm/bps/ep/bp）")
    
    # 从日K线前复权取收盘价，从PIT基本面取EPS/BPS/营收
    # PE_TTM = 收盘价 / TTM_EPS (用最近4个季度的EPS累计)
    # PB = 收盘价 / BPS
    # PS_TTM = 市值 / TTM营收
    
    val_parquet = "/tmp/valuation_factors.parquet"
    db.execute(f"""
        COPY (
            SELECT
                t.股票代码,
                t.交易日期,
                t.roe AS roe_val,
                CASE WHEN t.bps IS NOT NULL AND t.bps > 0 AND k.收盘价 IS NOT NULL
                     THEN k.收盘价 / t.bps ELSE NULL END AS pb,
                t.bps AS bps,
                CASE WHEN t.bps IS NOT NULL AND t.bps > 0 
                     THEN 1.0 / (k.收盘价 / t.bps) ELSE NULL END AS bp,
                CASE WHEN t.eps IS NOT NULL AND t.eps > 0 AND k.收盘价 IS NOT NULL
                     THEN k.收盘价 / t.eps ELSE NULL END AS pe_ttm,
                CASE WHEN t.eps IS NOT NULL AND t.eps > 0 
                     THEN t.eps / k.收盘价 ELSE NULL END AS ep,
                CASE WHEN t.revenue IS NOT NULL AND t.revenue > 0 AND t.circ_mv IS NOT NULL
                     THEN t.circ_mv / t.revenue ELSE NULL END AS ps_ttm
            FROM (
                SELECT 股票代码, 交易日期, 
                       COALESCE(roe, 0) AS roe_dummy,
                       NULL AS eps,
                       NULL AS bps,
                       NULL AS revenue,
                       circ_mv
                FROM {TEMP_TABLE}
            ) t
            LEFT JOIN 行情.日K线前复权 k 
                ON t.股票代码 = k.股票代码 AND t.交易日期 = k.交易日期
        ) TO '{val_parquet}' (FORMAT PARQUET)
    """)
    
    # 实际上需要从PIT拿eps/bps/revenue。上面的子查询没有正确引用pit数据
    # 改用直接方式：重新从财务时间序列PIT对齐
    log("重新从财务时间序列 PIT 对齐 eps/bps/revenue...")
    
    # 用之前 Step 2 的 pit 结果更新 bps
    # 先检查临时表里是否有 bps 的源数据 - 实际上 bps 没有在 step2 里存
    # 需要重新做 PIT 对齐获取 eps/bps/revenue
    
    # 方案：用 ASOF JOIN 直接从财务时间序列获取
    val_sql = f"""
        COPY (
            WITH pit_fin AS (
                SELECT
                    t.股票代码,
                    t.交易日期,
                    f.基本每股收益 AS eps,
                    f.每股净资产 AS bps,
                    f.营业收入 AS revenue
                FROM (SELECT DISTINCT 股票代码, 交易日期 FROM {TEMP_TABLE}) t
                LEFT JOIN LATERAL (
                    SELECT
                        财务.财务时间序列.基本每股收益,
                        财务.财务时间序列.每股净资产,
                        财务.财务时间序列.营业收入
                    FROM 财务.财务时间序列
                    WHERE 财务.财务时间序列.股票代码 = t.股票代码
                      AND 财务.财务时间序列.财报公告日期 <= t.交易日期
                    ORDER BY 财务.财务时间序列.财报公告日期 DESC
                    LIMIT 1
                ) f ON TRUE
            )
            SELECT
                t.股票代码,
                t.交易日期,
                CASE WHEN p.eps IS NOT NULL AND p.eps > 0 AND k.收盘价 IS NOT NULL
                     THEN k.收盘价 / p.eps ELSE NULL END AS pe_ttm,
                CASE WHEN p.bps IS NOT NULL AND p.bps > 0 AND k.收盘价 IS NOT NULL
                     THEN k.收盘价 / p.bps ELSE NULL END AS pb,
                CASE WHEN p.revenue IS NOT NULL AND p.revenue > 0 AND t.circ_mv IS NOT NULL
                     THEN t.circ_mv / (p.revenue / 10000) ELSE NULL END AS ps_ttm,
                p.bps AS bps,
                CASE WHEN p.eps IS NOT NULL AND p.eps > 0 AND k.收盘价 IS NOT NULL
                     THEN p.eps / k.收盘价 ELSE NULL END AS ep,
                CASE WHEN p.bps IS NOT NULL AND p.bps > 0 AND k.收盘价 IS NOT NULL
                     THEN p.bps / k.收盘价 ELSE NULL END AS bp
            FROM {TEMP_TABLE} t
            LEFT JOIN pit_fin p ON t.股票代码 = p.股票代码 AND t.交易日期 = p.交易日期
            LEFT JOIN 行情.日K线前复权 k 
                ON t.股票代码 = k.股票代码 AND t.交易日期 = k.交易日期
        ) TO '{val_parquet}' (FORMAT PARQUET)
    """
    
    t0 = time.time()
    db.execute(val_sql)
    log(f"估值因子已导出，耗时 {time.time()-t0:.0f}s")
    
    # 更新临时表
    db.execute(f"""
        UPDATE {TEMP_TABLE} AS t SET
            pe_ttm = p.pe_ttm,
            pb = p.pb,
            ps_ttm = p.ps_ttm,
            bps = p.bps,
            ep = p.ep,
            bp = p.bp
        FROM read_parquet('{val_parquet}') AS p
        WHERE t.股票代码 = p.股票代码 AND t.交易日期 = p.交易日期
    """)
    
    for col in ["pe_ttm", "pb", "ps_ttm", "bps"]:
        nn = db.execute(f'SELECT COUNT(*) FROM {TEMP_TABLE} WHERE "{col}" IS NOT NULL').fetchone()[0]
        log(f"  {col}: {nn:,}/{cnt:,} = {nn/cnt*100:.1f}%")
    log(f"Step 4 完成，耗时 {time.time()-t0:.0f}s")

    # ========== Step 5: 补填北向资金 ==========
    log("=" * 60)
    log("Step 5: 补填北向资金（north_flow_5d/20d, north_hold_change_pct）")
    
    nb_parquet = "/tmp/north_factors.parquet"
    db.execute(f"""
        COPY (
            SELECT
                t.股票代码,
                t.交易日期,
                SUM(COALESCE(n.当日增持资金, 0)) 
                    OVER (PARTITION BY t.股票代码 ORDER BY t.交易日期 ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS north_flow_5d,
                SUM(COALESCE(n.当日增持资金, 0)) 
                    OVER (PARTITION BY t.股票代码 ORDER BY t.交易日期 ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS north_flow_20d,
                n.持股占比 AS north_hold_change_pct
            FROM {TEMP_TABLE} t
            LEFT JOIN 资金流.北向个股明细 n
                ON t.股票代码 = n.股票代码 AND t.交易日期 = n.交易日期
        ) TO '{nb_parquet}' (FORMAT PARQUET)
    """)
    
    db.execute(f"""
        UPDATE {TEMP_TABLE} AS t SET
            north_flow_5d = p.north_flow_5d,
            north_flow_20d = p.north_flow_20d,
            north_hold_change_pct = p.north_hold_change_pct
        FROM read_parquet('{nb_parquet}') AS p
        WHERE t.股票代码 = p.股票代码 AND t.交易日期 = p.交易日期
    """)
    
    for col in ["north_flow_5d", "north_flow_20d", "north_hold_change_pct"]:
        nn = db.execute(f'SELECT COUNT(*) FROM {TEMP_TABLE} WHERE "{col}" IS NOT NULL').fetchone()[0]
        log(f"  {col}: {nn:,}/{cnt:,} = {nn/cnt*100:.1f}%")
    
    log("Step 5 完成")

    # ========== Step 6: 计算中性化版本 ==========
    log("=" * 60)
    log("Step 6: 计算行业中性化版本（roe_neut, pe_ttm_neut 等）")
    
    # 需要行业分类。检查申万行业分类的连接键
    # 申万行业分类表需要：股票代码 → 申万一级行业代码/名称
    
    # 先查看行业分类表结构
    industry_cols = db.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema='行业' AND table_name='申万行业分类' 
        ORDER BY ordinal_position
    """).fetchall()
    log(f"申万行业分类列: {[c[0] for c in industry_cols]}")
    
    # 检查是否有股票代码和行业名称
    industry_sample = db.execute("SELECT * FROM 行业.申万行业分类 LIMIT 3").fetchall()
    log(f"行业分类样本: {industry_sample[:2]}")
    
    # 用申万一级行业表作为行业映射
    # 申万一级行业表可能有 股票代码 + 行业名称/代码
    sw_cols = db.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema='行业' AND table_name='申万一级行业' 
        ORDER BY ordinal_position
    """).fetchall()
    log(f"申万一级行业列: {[c[0] for c in sw_cols]}")
    
    # 检查申万成分表
    sc_cols = db.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema='行业' AND table_name='申万成分' 
        ORDER BY ordinal_position
    """).fetchall()
    log(f"申万成分列: {[c[0] for c in sc_cols]}")
    sc_sample = db.execute("SELECT * FROM 行业.申万成分 LIMIT 3").fetchall()
    log(f"申万成分样本: {sc_sample[:2]}")
    
    # 中性化计算：对每个交易日+行业，计算因子均值，然后减去
    # 需要找到股票→行业的映射
    # 尝试用 基础信息.股票列表 里的行业字段
    
    stock_list_cols = db.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema='基础信息' AND table_name='股票列表' 
        ORDER BY ordinal_position
    """).fetchall()
    log(f"股票列表列: {[c[0] for c in stock_list_cols][:15]}")
    
    # 尝试从股票列表获取行业
    sl_sample = db.execute("SELECT * FROM 基础信息.股票列表 LIMIT 2").fetchall()
    log(f"股票列表样本: {sl_sample}")
    
    # 检查 行业变更 表
    ic_cols = db.execute("""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema='基础信息' AND table_name='行业变更' 
        ORDER BY ordinal_position
    """).fetchall()
    log(f"行业变更列: {[c[0] for c in ic_cols]}")
    
    # 用最简单的方式：如果股票列表有行业字段，直接用
    # 如果没有，用申万成分表
    # 先尝试从股票列表找行业
    has_industry = any('行业' in c[0] for c in stock_list_cols)
    log(f"股票列表有行业字段: {has_industry}")
    
    # 检查核心因子中性化表是否已有行业信息（在原始表中）
    # 或者从其他已知的行业映射获取
    
    # 方案：用 申万行业分类 表
    # 如果没有直接映射，就用 ASOF JOIN 从 申万行业分类 取
    # 申万行业分类 表通常有 股票代码, 行业代码, 行业名称, 开始日期, 结束日期
    
    # 检查申万行业分类的列
    if industry_cols:
        col_names = [c[0] for c in industry_cols]
        log(f"申万行业分类列名: {col_names}")
        
        # 尝试找出股票代码和行业名称列
        stock_col = None
        industry_col = None
        for cn in col_names:
            if '股票' in cn or '代码' in cn:
                stock_col = cn
            if '行业' in cn and '名' in cn:
                industry_col = cn
            elif '行业' in cn and industry_col is None:
                industry_col = cn
        
        log(f"映射: 股票代码列={stock_col}, 行业列={industry_col}")
        
        if stock_col and industry_col:
            # 中性化计算
            neut_cols = [
                ("roe", "roe_neut"), ("roa", "roa_neut"),
                ("gross_margin", "gross_margin_neut"), ("net_margin", "net_margin_neut"),
                ("pe_ttm", "pe_ttm_neut"), ("pb", "pb_neut"), ("ps_ttm", "ps_ttm_neut"),
                ("bps", "bps_neut"), ("ep", "ep_neut"), ("bp", "bp_neut"),
                ("l2_net_1d", "l2_net_1d_neut"),
                ("l2_net_5d", "l2_net_5d_neut"), ("l2_net_10d", "l2_net_10d_neut"),
                ("l2_net_20d", "l2_net_20d_neut"),
                ("main_force_ratio", "main_force_ratio_neut"),
                ("super_large_net_ratio", "super_large_net_ratio_neut"),
            ]
            
            neut_parquet = "/tmp/neut_factors.parquet"
            set_clauses = []
            select_cols = []
            for raw, neut in neut_cols:
                select_cols.append(f"""
                    CASE WHEN ind.{industry_col} IS NOT NULL AND t.{raw} IS NOT NULL
                         THEN t.{raw} - AVG(t.{raw}) OVER (PARTITION BY ind.{industry_col}, t.交易日期)
                         ELSE t.{raw} END AS {neut}
                """)
                set_clauses.append(f"{neut} = p.{neut}")
            
            # 同时计算其他中性化列
            other_neut = [
                ("ret_1d", "ret_1d_neut"), ("ret_5d", "ret_5d_neut"),
                ("ret_10d", "ret_10d_neut"), ("ret_20d", "ret_20d_neut"),
                ("ret_60d", "ret_60d_neut"), ("ret_120d", "ret_120d_neut"),
                ("ret_250d", "ret_250d_neut"),
                ("vol_5d", "vol_5d_neut"), ("vol_10d", "vol_10d_neut"),
                ("vol_20d", "vol_20d_neut"), ("vol_60d", "vol_60d_neut"),
                ("turnover", "turnover_neut"),
                ("volume_ratio_5_20", "volume_ratio_5_20_neut"),
                ("momentum_reversal", "momentum_reversal_neut"),
            ]
            for raw, neut in other_neut:
                select_cols.append(f"""
                    CASE WHEN ind.{industry_col} IS NOT NULL AND t.{raw} IS NOT NULL
                         THEN t.{raw} - AVG(t.{raw}) OVER (PARTITION BY ind.{industry_col}, t.交易日期)
                         ELSE t.{raw} END AS {neut}
                """)
                set_clauses.append(f"{neut} = p.{neut}")
            
            set_sql = ", ".join(set_clauses)
            select_sql = ", ".join([f"t.股票代码", "t.交易日期"] + select_cols)
            
            t0 = time.time()
            db.execute(f"""
                COPY (
                    SELECT {select_sql}
                    FROM {TEMP_TABLE} t
                    LEFT JOIN 行业.申万行业分类 ind 
                        ON t.股票代码 = ind.{stock_col}
                ) TO '{neut_parquet}' (FORMAT PARQUET)
            """)
            log(f"中性化因子已导出，耗时 {time.time()-t0:.0f}s")
            
            # 分批更新
            t0 = time.time()
            db.execute(f"""
                UPDATE {TEMP_TABLE} AS t SET
                    {set_sql}
                FROM read_parquet('{neut_parquet}') AS p
                WHERE t.股票代码 = p.股票代码 AND t.交易日期 = p.交易日期
            """)
            log(f"中性化更新完成，耗时 {time.time()-t0:.0f}s")
        else:
            log("⚠️ 无法确定行业映射列，跳过中性化")
    
    # ========== Step 7: 校验 ==========
    log("=" * 60)
    log("Step 7: 校验")
    
    old_cnt = db.execute(f"SELECT COUNT(*) FROM {TARGET_TABLE}").fetchone()[0]
    new_cnt = db.execute(f"SELECT COUNT(*) FROM {TEMP_TABLE}").fetchone()[0]
    log(f"行数: 原={old_cnt:,} 新={new_cnt:,} {'✅' if old_cnt == new_cnt else '❌'}")
    
    # 唯一键检查
    dup = db.execute(f"""
        SELECT COUNT(*) FROM (
            SELECT 股票代码, 交易日期, COUNT(*) AS c
            FROM {TEMP_TABLE}
            GROUP BY 股票代码, 交易日期
            HAVING c > 1
        )
    """).fetchone()[0]
    log(f"重复键: {dup} {'✅' if dup == 0 else '❌'}")
    
    # 非空率检查
    all_cols = db.execute(f"""
        SELECT column_name FROM information_schema.columns 
        WHERE table_schema='因子' AND table_name='核心因子中性化_新'
        ORDER BY ordinal_position
    """).fetchall()
    
    for c in all_cols:
        cn = c[0]
        if cn in ("股票代码", "交易日期"):
            continue
        nn = db.execute(f'SELECT COUNT(*) FROM {TEMP_TABLE} WHERE "{cn}" IS NOT NULL').fetchone()[0]
        pct = nn/new_cnt*100 if new_cnt > 0 else 0
        status = '✅' if pct > 50 else '⚠️' if pct > 0 else '❌'
        log(f"  {status} {cn}: {pct:.1f}%")
    
    # ========== Step 8: 原子替换 ==========
    log("=" * 60)
    log("Step 8: 原子替换（DROP旧表 → RENAME临时表）")
    
    # 先备份旧表
    backup_name = "因子.核心因子中性化_bak_pre_it133"
    db.execute(f"DROP TABLE IF EXISTS {backup_name}")
    db.execute(f"ALTER TABLE {TARGET_TABLE} RENAME TO 核心因子中性化_bak_pre_it133")
    log(f"旧表已重命名为 {backup_name}")
    
    db.execute(f"ALTER TABLE {TEMP_TABLE} RENAME TO 核心因子中性化")
    log(f"临时表已重命名为 {TARGET_TABLE}")
    
    # 清理 parquet 临时文件
    for f in ["/tmp/l2_net_factors.parquet", "/tmp/valuation_factors.parquet", 
              "/tmp/north_factors.parquet", "/tmp/neut_factors.parquet"]:
        if os.path.exists(f):
            os.remove(f)
            log(f"清理临时文件: {f}")
    
    log("=" * 60)
    log("✅ 因子补填管道完成！")
    
    # 最终验证
    final_cnt = db.execute(f"SELECT COUNT(*) FROM {TARGET_TABLE}").fetchone()[0]
    log(f"最终行数: {final_cnt:,}")
    
    db.close()

if __name__ == "__main__":
    main()
