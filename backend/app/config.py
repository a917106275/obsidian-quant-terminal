"""量化后端 · 全局配置
统一管理数据库路径、回测默认参数、股票池映射等。
"""
import os
import pathlib
import re

# 项目根目录
BASE_DIR = pathlib.Path(__file__).resolve().parent.parent


# ---- IT-282：.env 加载（配置外置，呼应「配置分离推论」）----
# 优先用 python-dotenv；缺失时用内置极简解析回退（不新增硬依赖）。
# 已存在的真实环境变量优先，不被 .env 覆盖（遵循「环境变量 > 文件配置」惯例）。
def _load_env_file():
    env_path = BASE_DIR / ".env"
    if not env_path.exists():
        return
    try:
        from dotenv import load_dotenv
        load_dotenv(env_path, override=False)
        return
    except Exception:  # noqa: BLE001
        pass
    # 内置回退解析：支持 KEY=VALUE、# 注释、空行、成对引号
    try:
        for raw in env_path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v
    except Exception:  # noqa: BLE001
        pass


_load_env_file()

# ---- IT-282：统一鉴权令牌 ----
# 未配置（空串）→ 鉴权完全关闭，保持本地/局域网现有行为（零回归）
# 已配置 → 所有 /api/* 请求须携带 Authorization: Bearer <token> 或 X-API-Token
API_TOKEN = os.environ.get("QUANT_API_TOKEN", "").strip()

# DuckDB 数据库文件路径（你的真实金融数据仓库）
DB_PATH = os.environ.get(
    "QUANT_DB_PATH",
    str(BASE_DIR.parent / "data" / "quant.duckdb"),
)

# 回测结果落库路径（独立可写结果库，避免写入只读行情仓库）
# 行情仓库按只读打开，回测结果必须落在独立库中才能写入。
# 行情库只读、结果库独立可写：回测产物不与行情源混写。
BT_DB_PATH = os.environ.get(
    "QUANT_BT_DB_PATH",
    str(BASE_DIR.parent / "data" / "bt_results.duckdb"),
)

# 「项目全生命周期迭代文档」路径（品牌副标动态版本号的权威来源）
# 前端每次启动经 /api/system/version 读取最新迭代号（IT-XXX）与其版本。
ITERATION_DOC_PATH = os.environ.get(
    "QUANT_ITERATION_DOC",
    str(BASE_DIR.parent / "docs" / "项目全生命周期迭代文档.md"),
)

# 默认起始资金（元）
DEFAULT_CASH = 1_000_000

# 默认费率
DEFAULT_FEE_RATE = 0.00025       # 佣金 万2.5
DEFAULT_STAMP_RATE = 0.0005      # 印花税 卖出 万5
DEFAULT_SLIPPAGE = 0.001         # 滑点 0.1%

# 前端画布 stock pool 关键词 → 数据库指数代码 映射
POOL_INDEX_MAP = {
    "沪深300": "000300",
    "中证500": "000905",
    "中证1000": "000852",
    "上证50": "000016",
    "创业板": "399006",
    "全市场": "ALL",
    "深证成指": "399001",
}

# 指数代码 → 名称
INDEX_NAMES = {
    "000300": "沪深300",
    "000905": "中证500",
    "000852": "中证1000",
    "000016": "上证50",
    "399006": "创业板指",
    "399001": "深证成指",
    "000001": "上证指数",
}

# 大盘基准（默认回测基准）
DEFAULT_BENCHMARK = "000300"

# 数据源表名
# 说明：日K线综合视图覆盖全A股（含创业板937/科创板609）且字段完整，
#       而"日K线前复权"缺少创业板数据，故回测用综合视图。
TBL_DAILY = "行情.日K线综合视图"
# IT-222-C · DuckDB 自产技术因子的权威复权口径读源（统一 DuckDB，替代外部手工 parquet）
TBL_RAW_DAILY = "行情.日K线不复权"          # 不复权原始价+量（T+1 现金口径）
TBL_ADJ_ASOF = "行情.复权因子_ASOF"        # 当日 ASOF 累计复权因子（单调递增，无未来函数）
# IT-121 · 5分钟K跨断口统一视图（权威≤06-05 UNION ALL 承接>06-05）——分钟K展示/分钟策略唯一读取入口
TBL_MINUTE = "行情.5分钟K线统一视图"
# 指数权重表：⚠️ IT-200 判定被未来函数污染(1015行·上市日晚于采样日被当成分)，
# 已停用作选股池读取源，仅保留为历史审计参考，见 行情.指数成分历史SCD。
TBL_INDEX_WEIGHT = "行情.指数权重"
# IT-200 · 指数成分历史SCD（替代 指数权重 作为选股池按时点成分源，消除前视偏差）
# 深市(399001/399005/399006/399330/399441)国证CNI 2021-12~今完整；
# 沪市(000016/000300/000905)新浪 2005~2010 真实历史进出；不足名义60%的残缺期回落时点在册全市场。
TBL_INDEX_SCD = "行情.指数成分历史SCD"
# IT-205 · 申万行业逐时点归属SCD（官方 swsresearch StockClassifyUse_stock.xls 落库）
# 主键(股票代码,生效日期,级别)，按 生效日期 逐时点取归，消除行业分类前视偏差。
TBL_SW_INDUSTRY = "行业.申万行业分类"
TBL_INDEX = "行情.指数K线"
TBL_CAL   = "行情.交易日历"
TBL_STOCK = "基础信息.股票列表"
TBL_FACTOR = "因子.核心因子"
# 中性化因子表：唯一持有真实市值列(流通市值/总市值)，回测市值类因子只读 JOIN 接入，绝不写此表
TBL_FACTOR_NEUT = "因子.核心因子中性化"
# IT-177 · 资金流唯一读取入口：跨断口统一视图（权威L2AMO16≤06-05 UNION ALL mootdx承接段>06-05）
# 口径决策（IT-159）：mootdx 直灌 L2AMO16 为最终承接口径，统一视图两侧均读 L2AMO16。
# 旧表「资金流.详细资金流」(数据止于 2026-06-05) 降级为历史参考表，不再被回测/前端读取。
# 兼容提示：视图无「超大单买入额/卖出额」列，前端 buy/sell 展示经 data_service 映射到「主买额/主卖额」（两段全非空，净额=主买-主卖自洽）。
TBL_FUND  = "资金流.日频资金流统一视图"
TBL_FIN   = "财务.财务季报"
TBL_NORTH = "资金流.北向资金"
TBL_MARGIN = "资金流.融资融券"
# IT-229 · 股权质押：每日每股一行质押比例快照（akshare 东财口径），剔除高质押风险股用
TBL_PLEDGE = "资金流.股权质押"

# 回测结果内建表
BT_TABLE_RESULT = "回测.回测结果"
BT_TABLE_TRADE  = "回测.交易记录"
BT_TABLE_NAV    = "回测.净值曲线"

# 用户导入的自定义因子表（落库到可写结果库 bt_results.duckdb）
TBL_CUSTOM_FACTOR = "因子.自定义因子"

# 用户导入的技术因子：统一中文名 → 数据表列名（单一事实来源，供导入/回测/GA/前端共用）
# 注意：IT-222-C 后技术因子改由 scripts/recompute_technical_factors.py 从 DuckDB 内权威行情
#       （行情.日K线不复权 × 行情.复权因子_ASOF）前复权**标准口径**重算回填，覆盖 2020-01-01~最新交易日；
#       外部 parquet 源（all_factors_extended.parquet）已废除删除。
CUSTOM_FACTORS = {
    "五日均线乖离": "ma5_ratio",
    "二十日均线乖离": "ma20_ratio",
    "多空身位": "kmid",
    "RSI强弱": "rsi14",
    "五日波动率": "std5_ratio",
    "二十日波动率": "std20_ratio",
    "五日动量": "ret5",
    "二十日动量": "ret20",
    "量能比": "vol_ratio",
    "单日涨幅": "pct_chg",
    "均线乖差": "ma_diff",
    "量价背离": "vol_price_div",
    "动量加速度": "momentum_accel",
    "反转组合": "reversal_combo",
    "突破强度": "breakout",
    "趋势强度": "trend_strength",
    "稳健增长": "steady_growth",
    "乖离率": "bias_ratio",
    "综合得分": "combo_score",
    "均线量乘": "ma_vol_product",
    "动量波动": "momentum_vol",
    "标准动量": "std_momentum",
    "均线比": "ma_ratio_ratio",
    "收益比": "ret_ratio",
    "波动比": "std_ratio_ratio",
}
# 自定义因子的数据列名列表（不含 股票代码/交易日期）
CUSTOM_FACTOR_COLS = list(CUSTOM_FACTORS.values())

# ============ 因子源自动增量导入 ============
# 因子源目录：自动扫描该目录下所有 *.parquet，识别其中的因子列并增量导入。
# 目录下可能同时存在行情类/元数据类 parquet（如 adj_factor_lookup、stock_pool 等），
# 导入服务会用「非因子列白名单」过滤，只把真正的因子列当作因子。
FACTOR_SOURCE_DIR = os.environ.get(
    "QUANT_FACTOR_SOURCE_DIR",
    str(BASE_DIR.parent / "data" / "factor_source"),
)

# 自动增量导入间隔（秒）：每 10 分钟扫描一次因子源目录，检测是否有新因子列
FACTOR_IMPORT_INTERVAL = os.environ.get("QUANT_FACTOR_IMPORT_INTERVAL", 10 * 60)

# 非因子列白名单：parquet 中这些列即便存在也不视为因子（行情/元数据列）
FACTOR_META_COLS = {
    "ts_code", "date", "trade_date", "open", "pre_close", "upper_limit", "lower_limit",
    "close", "high", "low", "vol", "volume", "amount", "adj_factor",
    "ret1", "ret", "fwd_ret", "pct_chg_pre", "index_code", "stock_code",
}

# 因子列排除后缀：列名以这些后缀结尾时视为"衍生/滞后/标记"列，不作为独立因子导入。
# 例：cache_shifted.parquet 里 ma5_ratio_sig = ma5_ratio 前移一期的滞后值，
#     与基础因子信息重复，导入会污染因子库（同一因子出现两份），故排除。
FACTOR_EXCLUDE_SUFFIXES = {
    "_sig",   # 滞后一期值
}

# ============ LLM（DeepSeek）配置 ============
# API Key 严禁写死进代码：从环境变量 QUANT_LLM_API_KEY 读取，或从 quant-backend/.env 加载。
# .env 已加入忽略清单，避免 Key 泄露进版本库。
def _load_dotenv():
    env_path = BASE_DIR / ".env"
    if env_path.exists():
        try:
            for line in env_path.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())
        except Exception:  # noqa: BLE001
            pass


_load_dotenv()

# LLM 总开关：置 0 时 AI 监督降级为规则结论（不调用外部模型）
LLM_ENABLED = os.environ.get("QUANT_LLM_ENABLED", "1") == "1"
LLM_API_KEY = os.environ.get("QUANT_LLM_API_KEY", "").strip()
LLM_BASE_URL = os.environ.get("QUANT_LLM_BASE_URL", "https://api.deepseek.com/v1").strip()
# 用户指定模型：DeepSeek-V4-flash（后端统一走小写官方名，前端可覆盖）
LLM_MODEL = os.environ.get("QUANT_LLM_MODEL", "deepseek-v4-flash").strip()
LLM_TEMPERATURE = float(os.environ.get("QUANT_LLM_TEMPERATURE", "0.4"))
LLM_MAX_TOKENS = int(os.environ.get("QUANT_LLM_MAX_TOKENS", "1400"))
# SSL 校验：本机走公司/代理时自签名证书会拦截 HTTPS，置 1 用非校验上下文直连可信的 DeepSeek 端点。
# 生产环境 / 公网直连应置 0 以保留证书校验。
LLM_INSECURE_SSL = os.environ.get("QUANT_LLM_INSECURE_SSL", "1") == "1"


# ============ 数据路径体检 self-test（IT-016 P0-C） ============
# 把硬编码路径搬进 .env 后，用 selftest() 在启动时校验关键路径可达、
# 数据文件存在，并给出中文结论。杜绝"配置漂移导致后端连不上行情库"这类隐性故障。
def _path_health(label, raw, required, is_dir):
    """单项体检：返回 {label, env, value, ok, kind, detail}。"""
    exists = False
    try:
        p = pathlib.Path(raw)
        exists = p.exists() and (p.is_dir() if is_dir else p.is_file())
    except Exception:  # noqa: BLE001
        exists = False
    if exists:
        return {"label": label, "ok": True, "key": raw, "kind": "目录" if is_dir else "文件",
                "detail": "已就绪"}
    if required:
        return {"label": label, "ok": False, "key": raw, "kind": "目录" if is_dir else "文件",
                "detail": "缺失：请检查数据源是否就位"}
    return {"label": label, "ok": None, "key": raw, "kind": "目录" if is_dir else "文件",
            "detail": "未配置（可延后）"}


def selftest():
    """数据路径 + 关键依赖体检。返回 {ok, items:[...], stats:{ok,missing,optional}}。
    供启动守卫 / 前端「系统体检」面板调用。不抛异常，逐项给出中文结论。"""
    items = []
    # 数据路径体检（含环境变量映射，方便看清当前取值来源）
    items.append(_path_health("行情仓库(duckdb)", DB_PATH, True, is_dir=False))
    items.append(_path_health("回测结果库(duckdb)", BT_DB_PATH, False, is_dir=False))
    items.append(_path_health("因子源目录", FACTOR_SOURCE_DIR, False, is_dir=True))
    # 依赖库体检（导入失败 = 后端某能力缺失，明确标注）
    for dep in ("duckdb", "pandas", "numpy", "pyarrow"):
        try:
            __import__(dep)
            items.append({"label": f"依赖库 {dep}", "ok": True, "key": dep,
                          "kind": "库", "detail": "已安装"})
        except Exception:  # noqa: BLE001
            items.append({"label": f"依赖库 {dep}", "ok": False, "key": dep,
                          "kind": "库", "detail": "未安装，相关功能不可用"})
    # 汇总统计
    stats = {"ok": 0, "missing": 0, "optional": 0}
    for it in items:
        if it["ok"] is True:
            stats["ok"] += 1
        elif it["ok"] is False:
            stats["missing"] += 1
        else:
            stats["optional"] += 1
    return {"ok": stats["missing"] == 0, "items": items, "stats": stats}


def latest_iteration():
    """从「项目全生命周期迭代文档」解析最新迭代号（IT-XXX）与其版本。

    返回 dict：ok / latest_iteration / version / date / subject / path。
    供前端顶栏品牌副标动态展示，文档缺路径/解析失败时不抛异常，ok=False 以便降级。
    规则：扫描全文 IT-\\d{3}，取数值最大者作为最新迭代；版本取自「迭代记录总览」
    表中该迭代行的版本列；总览缺行或取不到版本时，版本兜底为当前平台版本 v0.13.7。
    """
    p = pathlib.Path(ITERATION_DOC_PATH)
    if not p.is_file():
        return {"ok": False, "reason": "迭代文档不存在", "path": str(p)}
    try:
        text = p.read_text(encoding="utf-8")
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "reason": f"读取失败：{e}", "path": str(p)}

    nums = [int(m) for m in re.findall(r"IT-(\d{3})\b", text)]
    if not nums:
        return {"ok": False, "reason": "未解析到迭代号", "path": str(p)}
    latest = max(nums)
    it = f"IT-{latest:03d}"

    version = date = subject = None
    for line in text.splitlines():
        if re.match(r"^\|\s*" + re.escape(it) + r"\s*\|", line):
            parts = [x.strip() for x in line.strip().strip("|").split("|")]
            if len(parts) >= 3:
                version, date = parts[1], parts[2]
            if len(parts) >= 4:
                subject = parts[3]
            break

    return {
        "ok": True,
        "latest_iteration": it,
        "version": version or "v0.13.7",
        "date": date,
        "subject": subject,
        "path": str(p),
    }