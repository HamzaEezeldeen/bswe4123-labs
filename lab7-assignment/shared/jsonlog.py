"""Dependency-free JSON-lines logging core (used by the services AND the consumers)."""
import contextvars
import json
import re
import sys
import uuid
from datetime import datetime, timezone

request_id_var = contextvars.ContextVar("request_id", default="-")
_ctx_var = contextvars.ContextVar("log_context", default=None)
SERVICE = "app"
SINK = sys.stdout
VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9-]{8,64}$")
VALID_IDEMPOTENCY_KEY = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
CONTEXT_FIELDS = ("exam_id", "idempotency_key")   # added to every log line once known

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
