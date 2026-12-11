"""统一错误类型与 FastAPI 全局异常处理。

HTTP 错误统一返回 {"code": <status>, "message": ..., "data": ...}；
WS 侧复用同一批 AppError 子类，转成 {"type": "error", "data": {"code", "message"}}。
"""
from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

logger = logging.getLogger(__name__)


def error_body(code: int, message: str, data: Any = None) -> dict:
    return {"code": code, "message": message, "data": data}


class AppError(Exception):
    """业务异常基类：HTTP 返回对应 status_code，WS 转成 error 事件。"""

    status_code: int = 400
    code: str = "bad_request"
    message: str = "请求错误"

    def __init__(
        self,
        message: str | None = None,
        *,
        data: Any = None,
        code: str | None = None,
    ) -> None:
        self.message = message or self.message
        self.data = data
        if code is not None:
            self.code = code
        super().__init__(self.message)


class NotFoundError(AppError):
    status_code = 404
    code = "not_found"
    message = "资源不存在"


class ConflictError(AppError):
    status_code = 409
    code = "conflict"
    message = "状态冲突"


class BadRequestError(AppError):
    status_code = 400
    code = "bad_request"
    message = "请求参数错误"


def register_exception_handlers(app: FastAPI) -> None:
    """注册全局异常处理器，保证所有 HTTP 响应都是统一信封。"""

    @app.exception_handler(AppError)
    async def _handle_app_error(request: Request, exc: AppError) -> JSONResponse:
        data: dict = {"error": exc.code}
        if isinstance(exc.data, dict):
            data.update(exc.data)
        elif exc.data is not None:
            data["detail"] = exc.data
        return JSONResponse(
            status_code=exc.status_code,
            content=error_body(exc.status_code, exc.message, data),
        )

    @app.exception_handler(RequestValidationError)
    async def _handle_validation(request: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=error_body(422, "参数校验失败", {"errors": jsonable_encoder(exc.errors())}),
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=error_body(exc.status_code, str(exc.detail)))

    @app.exception_handler(Exception)
    async def _handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("未处理异常: %s", exc)
        return JSONResponse(status_code=500, content=error_body(500, "服务内部错误"))
