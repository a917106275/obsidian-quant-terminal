"""系统体检 API 路由 · 数据路径 + 依赖自检（IT-016 P0-C）
供前端「系统体检」面板调用，／启动守卫共用 config.selftest()。
"""
from fastapi import APIRouter

from .. import config

router = APIRouter(prefix="/api/system", tags=["系统体检"])


@router.get("/selftest")
def system_selftest():
    """数据路径 + 关键依赖体检。返回 config.selftest() 结果，不抛异常。"""
    return config.selftest()


@router.get("/version")
def system_version():
    """最新迭代版本号。前端顶栏品牌副标动态读取，来源为「项目全生命周期迭代文档」。"""
    return config.latest_iteration()