"""Global error handlers and X-Request-ID middleware for features-api."""

from __future__ import annotations

import logging
import traceback
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from schemas import AppProblem, FieldError, mask_pans
from schemas.errors import problem_body, type_for_http

_LOGGER = logging.getLogger("features")


def request_id_of(request: Request) -> str:
    value = getattr(request.state, "request_id", "")
    if isinstance(value, str) and value:
        return value
    return ""


def _unhandled_response(request: Request, exc: BaseException) -> JSONResponse:
    request_id = request_id_of(request)
    stack = mask_pans("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
    _LOGGER.error(
        "unhandled error\n%s",
        stack,
        extra={"request_id": request_id},
    )
    return JSONResponse(
        status_code=500,
        content=problem_body(
            type="internal_error",
            title="Internal server error",
            status=500,
            request_id=request_id,
        ),
    )


class RequestIdMiddleware:
    """Pure ASGI request-id middleware. Avoids BaseHTTPMiddleware overhead."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        incoming = ""
        for key, value in scope.get("headers", []):
            if key == b"x-request-id":
                incoming = value.decode("latin-1").strip()
                break
        request_id = incoming or str(uuid4())
        scope.setdefault("state", {})["request_id"] = request_id

        async def send_with_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = request_id
            await send(message)

        try:
            await self.app(scope, receive, send_with_id)
        except Exception as exc:
            request = Request(scope, receive)
            response = _unhandled_response(request, exc)
            await response(scope, receive, send_with_id)


def install_request_id_middleware(app: FastAPI) -> None:
    app.add_middleware(RequestIdMiddleware)


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(AppProblem)
    async def app_problem(request: Request, exc: AppProblem) -> JSONResponse:
        body = problem_body(
            type=exc.type,
            title=mask_pans(exc.title),
            status=exc.status,
            request_id=request_id_of(request),
            errors=exc.errors,
        )
        return JSONResponse(status_code=exc.status, content=body, headers=exc.headers)

    @app.exception_handler(HTTPException)
    async def http_exception(request: Request, exc: HTTPException) -> JSONResponse:
        title = mask_pans(str(exc.detail))
        body = problem_body(
            type=type_for_http(exc.status_code, title),
            title=title,
            status=exc.status_code,
            request_id=request_id_of(request),
        )
        return JSONResponse(
            status_code=exc.status_code,
            content=body,
            headers=dict(exc.headers or {}),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [
            FieldError(
                field=_field_name(err.get("loc", ())),
                message=mask_pans(str(err.get("msg", ""))),
            )
            for err in exc.errors()
        ]
        body = problem_body(
            type="validation_error",
            title="Request validation failed",
            status=422,
            request_id=request_id_of(request),
            errors=errors,
        )
        return JSONResponse(status_code=422, content=body)

    @app.exception_handler(Exception)
    async def unhandled(request: Request, exc: Exception) -> JSONResponse:
        return _unhandled_response(request, exc)


def _field_name(loc: object) -> str:
    if not isinstance(loc, (list, tuple)) or not loc:
        return "body"
    parts = [str(item) for item in loc if item not in {"body", "query", "path", "header"}]
    return ".".join(parts) if parts else str(loc[-1])
