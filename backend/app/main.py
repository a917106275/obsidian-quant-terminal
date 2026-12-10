"""FastAPI 主应用入口"""
import logging

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from .api import data_api, backtest_api, optimize_api, lifecycle_api, gate_api, module_api, ai_api, dag_api, system_api, factor_evolve_api, agent_api, recipe_api, paramlib_api, factor_materialize_api, session_api, combo_api, factory_api
from .services import component_audit, factor_import, agent_orchestrator, recipe_proof, audit_service
from . import config
from .auth import auth_middleware

_log = logging.getLogger("quant-startup")
_err = logging.getLogger("quant-500")

app = FastAPI(
    title="A股量化策略平台 · 数据与回测后端",
    version="0.10.0",
    description="为前端画布提供真实行情数据与真实回测能力",
)

# 允许前端本地调试跨域
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# IT-282：统一鉴权中间件（在 CORSMiddleware 之后注册 → 位于外层、先于 CORS 执行；
# 其 401 响应自行补 CORS 头，避免前端把 401 误报为 CORS error）。
# 令牌（QUANT_API_TOKEN）未配置时完全放行，保持本地/局域网现有行为不变。
app.middleware("http")(auth_middleware)

app.include_router(data_api.router)
app.include_router(backtest_api.router)
app.include_router(optimize_api.router)
app.include_router(lifecycle_api.router)
app.include_router(gate_api.router)
app.include_router(module_api.router)
app.include_router(ai_api.router)
app.include_router(dag_api.router)
app.include_router(system_api.router)
app.include_router(factor_evolve_api.router)
app.include_router(agent_api.router)
app.include_router(recipe_api.router)
app.include_router(paramlib_api.router)
app.include_router(factor_materialize_api.router)
app.include_router(session_api.router)
app.include_router(combo_api.router)
app.include_router(factory_api.router)


@app.exception_handler(Exception)
async def _unhandled_exception_handler(request: Request, exc: Exception):
    """IT-157：未捕获异常统一转 JSON 500 + 完整 traceback 落日志 + 显式注入 CORS 头。
    修复「500 响应缺 CORS 头 → 前端把真实服务端 500 误报为 CORS error」。
    说明：注册本处理器可让未捕获异常从纯文本 'Internal Server Error' 变为带 detail 的 JSON，
    但实测该响应并未回经 CORSMiddleware —— Starlette 的 ServerErrorMiddleware 在最外层，
    ExceptionMiddleware 产生的响应向外发送时不穿过内层用户中间件，故需在处理器内**显式补 CORS 头**，
    与 main.py 的 CORSMiddleware 配置（allow_origins=['*'] + allow_credentials=True）保持一致。
    （HTTPException/RequestValidationError 仍走各自默认处理器，不受影响。）
    """
    _err.exception("未处理异常(%s)：%s", type(exc).__name__, exc)
    detail = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
    origin = request.headers.get("origin")
    return JSONResponse(
        status_code=500,
        content={"detail": detail},
        headers={
            "access-control-allow-origin": origin or "*",
            "vary": "Origin",
            "access-control-allow-credentials": "true",
        },
    )


@app.on_event("startup")
def _start_schedulers():
    """后端启动即挂载：数据路径自检 + 自动体检 + 因子源自动增量导入（均幂等）。"""
    # IT-016 P0-C：启动守卫，体检关键数据路径，缺失即告警（不阻断启动，回测/取数时再拦截到具体错误）
    try:
        st = config.selftest()
        for it in st["items"]:
            if it.get("ok") is False:
                _log.warning("启动体检未通过：%s（%s）", it.get("label"), it.get("key"))
        _log.info("启动体检完成：%s 项就绪，%s 项缺失，%s 项可选",
                  st["stats"]["ok"], st["stats"]["missing"], st["stats"]["optional"])
    except Exception:  # noqa: BLE001
        _log.exception("启动体检异常，跳过")
    component_audit.start_scheduler()
    factor_import.start_scheduler()
    # IT-192：启动即首轮数据审计（后台线程只读跑 元数据.审计规则 → 写 元数据.审计日志），幂等、不阻塞
    try:
        audit_service.bootstrap()
        _log.info("数据审计引擎已挂载（启动首轮审计后台执行）")
    except Exception:  # noqa: BLE001
        _log.warning("数据审计引擎挂载跳过（首次运行可能无表，属正常）")
    # 结果库依赖表：启动即幂等建齐（数据源平台状态 / 数据清洗报告 / 数据清洗明细 / 组件数据标准），
    # 把 DDL 从读路径挪走，读路径只做只读 SELECT，避免并发读时反复写库、接口偶发挂起
    try:
        from .services import data_lifecycle as _dlc
        _dlc.ensure_bt_tables()
        from .services import data_standards as _ds
        _ds.seed_standards()
        _log.info("结果库依赖表就绪（启停/清洗/标准）")
    except Exception:  # noqa: BLE001
        _log.warning("结果库依赖表初始化跳过（可能首次运行；读路径会回退空值/内置常量）")
    # IT-080：数据源更新计划 + 运行台账 + 失败重试与手动（启动即建表 + 启动内置调度器）
    try:
        from .services import data_schedule as _dsc
        _dsc.ensure_tables()
        # IT-225-C：中央多源策略层审计表（bt_results.元数据.数据源切换审计）启动即建
        try:
            from .services import data_source_policy as _dsp
            _dsp._ensure_audit_table()
            _log.info("多源策略层就绪（每类目≥2源 · 可用性/速度切换 · 审计表已建）")
        except Exception:  # noqa: BLE001
            _log.warning("多源策略审计表初始化跳过（首次运行可能无表）")
        # IT-218：启动即对账遗留 running 任务（后端重启 daemon 线程消亡 → 强制收口 interrupted）
        try:
            rr = _dsc.recover_interrupted()
            _log.info("数据更新任务启动对账完成：%s 个遗留任务收口中断（计划纠正 %s）",
                      rr.get("interrupted", 0), rr.get("plan_corrected", 0))
        except Exception:  # noqa: BLE001
            _log.warning("数据更新任务启动对账跳过（首次运行可能无表，属正常）")
        _dsc.start_scheduler()
        _log.info("数据源更新计划服务就绪（更新计划/运行台账/依赖映射 + 内置调度器）")
    except Exception:  # noqa: BLE001
        # IT-225-D（P1 补验沉淀）：调度器挂载失败不得静默吞掉。根因可为
        # 「孤儿进程(PPID=1) 仍持 bt_results.duckdb 写锁」，使本块 ensure_tables /
        # start_scheduler 抛 Conn conflicting lock；若仅按「首次运行」静默回退，则
        # 接口/计划表读写虽正常，但调度器未挂载 → 每日自动续更永不触发（极具迷惑性）。
        # 故改为完整落栈 + 非阻断告警，便于人工/日志/监督 Agent 定位调度器未挂载。
        _log.error(
            "数据更新计划服务初始化失败 → 调度器可能未挂载，每日自动续更将不触发。"
            "首要排查：是否残留孤儿进程持 bt_results.duckdb 写锁"
            "（lsof | grep bt_results.duckdb，或重启前清理 orphan quant-backend 进程）。"
            "异常详情：",
            exc_info=True,
        )
    # IT-016 P1-D：恢复被中断的 AGENT 任务（跨会话断点续跑），幂等
    try:
        rr = agent_orchestrator.recover_interrupted()
        _log.info("AGENT 任务跨会话恢复完成：%s 个遗留任务被标记中断", rr.get("interrupted", 0))
    except Exception:  # noqa: BLE001
        _log.warning("AGENT 任务恢复跳过（首次运行可能无表，属正常）")
    # IT-016 主线D：恢复被中断的配方实证任务（跨会话断点续跑），幂等
    try:
        rr = recipe_proof.recover_interrupted()
        _log.info("配方实证跨会话恢复完成：%s 个遗留任务被标记中断", rr.get("interrupted", 0))
    except Exception:  # noqa: BLE001
        _log.warning("配方实证恢复跳过（首次运行可能无表，属正常）")
    # IT-240：策略工厂调度器（每交易日 20:10 自动启动一个生产批次）
    try:
        from .services import factory_service as _fsvc
        _fsvc.start_scheduler()
        _log.info("策略工厂调度器已挂载（每交易日 20:10 自动启动生产批次 · 断点续跑 · 衰减替补）")
    except Exception:  # noqa: BLE001
        _log.warning("策略工厂调度器挂载跳过（首次运行可能无外盘结果库，属正常）")


@app.get("/")
def root():
    return {
        "name": "quant-backend",
        "status": "ok",
        "docs": "/docs",
    }