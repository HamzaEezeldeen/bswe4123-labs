"""Shared observability helpers used by BOTH services.

- request ID: read/validate X-Request-ID or generate one; kept in a ContextVar
  (one value per request/task, so concurrent requests never mix their IDs)
- structured JSON logging: one JSON object per line on stdout
- unified error responses: the same JSON shape in both services
- one middleware that sets the ID, adds the X-Request-ID response header,
  writes exactly ONE request-summary log line, and turns unexpected
  exceptions into a safe 500 (no stack trace in the response)
"""
import contextvars
import json
import re
import sys
import time
import traceback
import uuid
from datetime import datetime, timezone

from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

request_id_var = contextvars.ContextVar("request_id", default="-")
SERVICE = "app"
VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9-]{8,64}$")

ERROR_CODES = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED", 409: "CONFLICT",
               422: "VALIDATION_ERROR", 500: "INTERNAL_ERROR", 502: "UPSTREAM_ERROR",
               503: "SERVICE_UNAVAILABLE", 504: "UPSTREAM_TIMEOUT"}


# ---------- Structured logging ----------
def log_event(event, level="INFO", **fields):
    """Write one JSON log line. request_id is added automatically."""
    record = {"ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
              "level": level, "service": SERVICE, "event": event,
              "request_id": request_id_var.get(), **fields}
    sys.stdout.write(json.dumps(record, default=str) + "\n")
    sys.stdout.flush()


# ---------- Unified errors ----------
class ApiError(Exception):
    """Raise this to return a unified error response."""

    def __init__(self, status, error, message, details=None):
        self.status, self.error, self.message = status, error, message
        self.details = details or []


def error_response(status, error, message, details=None):
    return JSONResponse(status_code=status, content={
        "request_id": request_id_var.get(), "status": status, "error": error,
        "message": message, "details": details or []})


async def api_error_handler(_request, exc: ApiError):
    return error_response(exc.status, exc.error, exc.message, exc.details)


async def http_exception_handler(_request, exc: StarletteHTTPException):
    return error_response(exc.status_code, ERROR_CODES.get(exc.status_code, "HTTP_ERROR"),
                          str(exc.detail))


async def validation_handler(_request, exc: RequestValidationError):
    """ONE 422 containing every problem found (Pydantic collects all of them)."""
    details = []
    for err in exc.errors():
        field = ".".join(str(part) for part in err["loc"] if part not in ("body", "path", "query"))
        message = err["msg"].removeprefix("Value error, ")
        details.append({"field": field or "body", "message": message})
    return error_response(422, "VALIDATION_ERROR", "Request validation failed", details)


# ---------- Middleware ----------
class RequestContextMiddleware:
    """Pure ASGI middleware (safe with ContextVars and with exception handling)."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        incoming = dict(scope["headers"]).get(b"x-request-id", b"").decode("latin-1")
        request_id = incoming if VALID_REQUEST_ID.match(incoming) else str(uuid.uuid4())
        token = request_id_var.set(request_id)
        status = {"code": 500, "started": False}
        started_at = time.perf_counter()

        async def send_with_id(message):
            if message["type"] == "http.response.start":
                status["code"], status["started"] = message["status"], True
                message = {**message, "headers": [*message.get("headers", []),
                                                  (b"x-request-id", request_id.encode())]}
            await send(message)

        try:
            await self.app(scope, receive, send_with_id)
        except Exception as exc:   # unexpected error: log details, hide them from the client
            log_event("unhandled_exception", "ERROR", error_type=type(exc).__name__,
                      error=str(exc)[:200], traceback=traceback.format_exc()[-1500:])
            if not status["started"]:
                await error_response(500, "INTERNAL_ERROR", "Internal server error")(
                    scope, receive, send_with_id)
        finally:
            code = status["code"]
            log_event("http_request", "ERROR" if code >= 500 else "INFO",
                      method=scope["method"], path=scope["path"], status_code=code,
                      duration_ms=round((time.perf_counter() - started_at) * 1000, 1))
            request_id_var.reset(token)


def install(app, service_name):
    """Add request IDs, JSON logging and unified error handling to a FastAPI app."""
    global SERVICE
    SERVICE = service_name
    app.add_exception_handler(ApiError, api_error_handler)
    app.add_exception_handler(StarletteHTTPException, http_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_handler)
    app.add_middleware(RequestContextMiddleware)
