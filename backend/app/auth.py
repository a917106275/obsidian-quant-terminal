"""统一鉴权中间件（IT-282）

背景：IT-281 已在公网边缘网关（edge_gateway.py）加了 HTTP Basic 鉴权，但**后端自身
189 个接口零鉴权** —— 局域网内任何人直连 8000 端口即可读写全量数据，属纵深防御缺口。

本模块给后端补一层**访问令牌（Bearer Token）**鉴权：
  - 环境变量 QUANT_API_TOKEN 未配置 → **完全放行**（保持本地/局域网现有行为，零回归）
  - 已配置 → 所有 /api/* 请求必须携带 Authorization: Bearer <token> 或 X-API-Token
  - 白名单（根路径/文档/版本自检）始终放行，避免前端启动自检被误拦
  - 401 响应显式补 CORS 头（与本项目 500 处理器同因：Starlette 中间件顺序导致
    用户中间件产生的响应不穿过 CORS 中间件，若不补头，前端会把 401 误报为 CORS error）

边界：本模块只做「访问令牌」这一道门，**不做**用户体系/多租户/计费（属后续迭代）。
"""
import hmac
import logging

from fastapi import Request
from fastapi.responses import JSONResponse

from . import config

_log = logging.getLogger("quant-auth")

# 始终放行（不鉴权）的路径：文档与调试入口
WHITELIST_PREFIX = ("/docs", "/redoc", "/openapi.json")
# 始终放行（不鉴权）的精确路径：根路由与版本自检（前端启动即调用）
WHITELIST_EXACT = ("/", "/api/system/version")


def _extract_token(request: Request) -> str:
    """从 Authorization: Bearer <t> 或 X-API-Token 提取令牌（二者取其一）。"""
    auth = request.headers.get("authorization") or ""
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return (request.headers.get("x-api-token") or "").strip()


def _is_whitelisted(path: str) -> bool:
    if path in WHITELIST_EXACT:
        return True
    return any(path.startswith(p) for p in WHITELIST_PREFIX)


def _cors_headers(request: Request) -> dict:
    """与 main.py 的 CORSMiddleware（allow_origins=['*'] + allow_credentials=True）保持一致。"""
    origin = request.headers.get("origin")
    return {
        "access-control-allow-origin": origin or "*",
        "vary": "Origin",
        "access-control-allow-credentials": "true",
    }


async def auth_middleware(request: Request, call_next):
    """统一鉴权中间件：令牌未配置则完全放行；配置后仅放行白名单与持正确令牌的 /api/*。"""
    token = config.API_TOKEN

    # 未配置令牌 → 完全放行（零回归，保持本地/局域网现有行为）
    if not token:
        return await call_next(request)

    path = request.url.path

    # 非 API 路径（静态/文档）与白名单 → 放行
    if not path.startswith("/api/") or _is_whitelisted(path):
        return await call_next(request)

    # CORS 预检放行（浏览器规范：预检不带凭据）
    if request.method == "OPTIONS":
        return await call_next(request)

    provided = _extract_token(request)
    # 定长比较，防时序侧信道（与 edge_gateway.py 同标准）
    if provided and hmac.compare_digest(provided, token):
        return await call_next(request)

    client = request.client.host if request.client else "?"
    _log.warning("鉴权拒绝：path=%s client=%s", path, client)
    return JSONResponse(
        status_code=401,
        content={"detail": "未授权：缺少或错误的访问令牌（请在请求头携带 Authorization: Bearer <token>）"},
        headers=_cors_headers(request),
    )
