"""Shared observability helpers used by the CLI client and BOTH services.

Same conventions everywhere:
- JSON log lines with common field names: timestamp, level, service, event,
  request_id, operation, exam_id, status_code, duration_ms, attempt_number, outcome
- X-Request-ID (trace correlation) in a ContextVar, one value per operation
- Unified error responses {request_id, status, error, message, details}
- One middleware: request ID + one request-summary log + safe 500 handling

Request ID vs Idempotency-Key (different jobs):
  X-Request-ID     = "which request is this?"  -> tracing/log correlation only.
  Idempotency-Key  = "is this the same operation?" -> de-duplication of effects.
A request ID never replaces an idempotency key.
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
_ctx_var = contextvars.ContextVar("log_context", default=None)
SERVICE = "app"
SINK = sys.stdout
VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9-]{8,64}$")
VALID_IDEMPOTENCY_KEY = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
CONTEXT_FIELDS = ("exam_id", "idempotency_key")   # added to every log line once known

ERROR_CODES = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED", 409: "CONFLICT",
               422: "VALIDATION_ERROR", 500: "INTERNAL_ERROR", 502: "UPSTREAM_ERROR",
               503: "SERVICE_UNAVAILABLE", 504: "UPSTREAM_TIMEOUT"}


def configure(service, stream=None):
    """Set the service name (and optionally the output stream) for log_event."""
    global SERVICE, SINK
    SERVICE = service
    if stream is not None:
        SINK = stream


def get_ctx():
    """Mutable per-request dict (shared by reference with child tasks)."""
    ctx = _ctx_var.get()
    if ctx is None:
        ctx = {}
        _ctx_var.set(ctx)
    return ctx


def bind(request_id, **context):
    """Start a new logical operation (used by the CLI client)."""
    request_id_var.set(request_id)
    _ctx_var.set(dict(context))


def log_event(event, level="INFO", **fields):
    """Write one JSON log line."""
    record = {"timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
              "level": level, "service": SERVICE, "event": event,
              "request_id": request_id_var.get()}
    ctx = get_ctx()
    record.update({k: ctx[k] for k in CONTEXT_FIELDS if k in ctx})
    record.update(fields)
    SINK.write(json.dumps(record, default=str) + "\n")
    SINK.flush()


# ---------- Unified errors ----------
class ApiError(Exception):
    def __init__(self, status, error, message, details=None):
        self.status, self.error, self.message = status, error, message
        self.details = details or []


def error_response(status, error, message, details=None, headers=None):
    return JSONResponse(status_code=status, headers=headers, content={
        "request_id": request_id_var.get(), "status": status, "error": error,
        "message": message, "details": details or []})


async def api_error_handler(_request, exc: ApiError):
    return error_response(exc.status, exc.error, exc.message, exc.details)


async def http_exception_handler(_request, exc: StarletteHTTPException):
    return error_response(exc.status_code, ERROR_CODES.get(exc.status_code, "HTTP_ERROR"),
                          str(exc.detail))


async def validation_handler(_request, exc: RequestValidationError):
    """ONE 422 containing every problem found."""
    details = []
    for err in exc.errors():
        field = ".".join(str(part) for part in err["loc"] if part not in ("body", "path", "query"))
        details.append({"field": field or "body",
                        "message": err["msg"].removeprefix("Value error, ")})
    return error_response(422, "VALIDATION_ERROR", "Request validation failed", details)


# ---------- Middleware ----------
class RequestContextMiddleware:
    """Pure ASGI middleware: request ID, one summary log per request, safe 500."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        incoming = headers.get(b"x-request-id", b"").decode("latin-1")
        request_id = incoming if VALID_REQUEST_ID.match(incoming) else str(uuid.uuid4())
        token = request_id_var.set(request_id)
        ctx = {}
        key = headers.get(b"idempotency-key", b"").decode("latin-1")
        if VALID_IDEMPOTENCY_KEY.match(key):
            ctx["idempotency_key"] = key
        ctx_token = _ctx_var.set(ctx)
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
        except Exception as exc:   # unexpected: details to the log only
            log_event("unhandled_exception", "ERROR", error_type=type(exc).__name__,
                      error=str(exc)[:200], traceback=traceback.format_exc()[-1500:])
            if not status["started"]:
                await error_response(500, "INTERNAL_ERROR", "Internal server error")(
                    scope, receive, send_with_id)
        finally:
            code = status["code"]
            # A deliberately withheld reply (lost-reply simulation) is not processing time.
            elapsed = time.perf_counter() - started_at - ctx.get("withheld_s", 0.0)
            extra = {"withheld_reply_ms": round(ctx["withheld_s"] * 1000)} if "withheld_s" in ctx else {}
            log_event("http_request", "ERROR" if code >= 500 else "INFO",
                      operation=f"{scope['method']} {scope['path']}", method=scope["method"],
                      path=scope["path"], status_code=code, duration_ms=round(elapsed * 1000, 1),
                      outcome="success" if code < 400 else "rejected" if code < 500 else "error",
                      **extra)
            request_id_var.reset(token)
            _ctx_var.reset(ctx_token)


def install(app, service_name):
    """Add request IDs, JSON logging and unified errors to a FastAPI app."""
    configure(service_name)
    app.add_exception_handler(ApiError, api_error_handler)
    app.add_exception_handler(StarletteHTTPException, http_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_handler)
    app.add_middleware(RequestContextMiddleware)
