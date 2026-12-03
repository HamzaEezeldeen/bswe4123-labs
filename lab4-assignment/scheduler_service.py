"""Exam Scheduler Service for Lab 4 (Lab 3 scheduler + observability).

Same scheduling algorithm and retry design as Lab 3. New in Lab 4:
  - strict validation with all errors returned together (422)
  - unified error JSON, X-Request-ID (same ID on every call and every retry),
    structured JSON logs
  - distinct final statuses: 502 (upstream 5xx), 503 (cannot connect),
    504 (timeout)

Environment variables:
  ROOM_BOOKING_SERVICE_URL   default http://127.0.0.1:8005
  REQUEST_TIMEOUT_SECONDS    default 1.0   (per HTTP attempt)
  MAX_RETRIES                default 3     (extra attempts AFTER the first one)
  BACKOFF_BASE_SECONDS       default 0.5   (wait before retry n = base * 2**(n-1))
  ENABLE_DEBUG_CRASH         "1" adds GET /debug/crash (used by the tests only)

Run:  python -m uvicorn scheduler_service:app --port 8004
"""
import asyncio
import math
import os
import re
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date as Date

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationInfo, field_validator

import observability
from observability import error_response, log_event, request_id_var

OPEN_HOUR, CLOSE_HOUR = 8, 20
EXAM_ID_PATTERN = re.compile(r"^EXAM-\d{3,6}$")        # e.g. EXAM-001
COURSE_CODE_PATTERN = re.compile(r"^[A-Z]{4}\d{4}$")   # e.g. BSWE4321


# ---------- Configuration ----------
@dataclass(frozen=True)
class Settings:
    room_booking_service_url: str
    request_timeout_seconds: float
    max_retries: int
    backoff_base_seconds: float


def load_settings(env=None) -> Settings:
    """Read and validate settings from environment variables."""
    env = os.environ if env is None else env
    url = env.get("ROOM_BOOKING_SERVICE_URL", "http://127.0.0.1:8005").rstrip("/")
    if not re.match(r"^https?://[^/\s]+", url):
        raise ValueError("ROOM_BOOKING_SERVICE_URL must start with http:// or https://")

    def number(name, default):
        try:
            value = float(env.get(name, default))
        except ValueError:
            raise ValueError(f"{name} must be a number")
        if not math.isfinite(value):
            raise ValueError(f"{name} must be a finite number")
        return value

    timeout = number("REQUEST_TIMEOUT_SECONDS", "1.0")
    if timeout <= 0:
        raise ValueError("REQUEST_TIMEOUT_SECONDS must be greater than 0")
    try:
        retries = int(env.get("MAX_RETRIES", "3"))
    except ValueError:
        raise ValueError("MAX_RETRIES must be an integer")
    if not 0 <= retries <= 10:
        raise ValueError("MAX_RETRIES must be between 0 and 10")
    base = number("BACKOFF_BASE_SECONDS", "0.5")
    if base < 0:
        raise ValueError("BACKOFF_BASE_SECONDS must be >= 0")
    return Settings(url, timeout, retries, base)


settings = load_settings()


def backoff_delay(retry_number: int, base: float) -> float:
    """Wait before retry 1, 2, 3 ... = base, 2*base, 4*base ... (0.5, 1.0, 2.0)."""
    return base * 2 ** (retry_number - 1)


client: httpx.AsyncClient


@asynccontextmanager
async def lifespan(_app):
    global client
    async with httpx.AsyncClient(timeout=settings.request_timeout_seconds) as client:
        yield


app = FastAPI(title="Exam Scheduler Service (Lab 4)", lifespan=lifespan)
observability.install(app, "exam-scheduler")

if os.environ.get("ENABLE_DEBUG_CRASH") == "1":
    @app.get("/debug/crash")
    def crash():
        raise RuntimeError("secret internal detail")


# ---------- Retrying HTTP helper ----------
class UpstreamFailure(Exception):
    """A call to the booking service failed after all attempts."""

    def __init__(self, reason, operation, attempts_made):
        super().__init__(f"{operation}: {reason}")
        self.reason, self.operation, self.attempts_made = reason, operation, attempts_made


class UnexpectedResponse(Exception):
    """The booking service answered with a status this service cannot handle."""


class Attempts:
    """Counters for one POST /exams request."""
    total = 0      # every HTTP attempt made to the booking service
    retries = 0    # attempts that were retries


# Final-status policy: the LAST failed attempt of the call that ran out of
# attempts decides the answer (it describes the service's most recent state).
FINAL_STATUS = {
    "timeout": (504, "UPSTREAM_TIMEOUT", "The Room Booking Service is too slow (timeout)"),
    "connection_error": (503, "SERVICE_UNAVAILABLE", "The Room Booking Service cannot be reached"),
    "upstream_5xx": (502, "UPSTREAM_ERROR", "The Room Booking Service returned an error"),
}


def classify_exception(exc: httpx.TransportError) -> str:
    """Read/write/pool timeouts are 'timeout'. Everything else (including a
    connect timeout, i.e. nothing is listening) is 'connection_error'."""
    if isinstance(exc, (httpx.ReadTimeout, httpx.WriteTimeout, httpx.PoolTimeout)):
        return "timeout"
    return "connection_error"


async def call_booking_service(method, path, attempts, **kwargs):
    """Call the Room Booking Service; retry timeouts, connection errors and 5xx.

    4xx answers (404, 409, 422 ...) are real answers and are returned at once.
    Every attempt carries the SAME X-Request-ID.
    """
    op = f"{method} {path}"
    total = settings.max_retries + 1
    headers = {"X-Request-ID": request_id_var.get()}
    for attempt in range(1, total + 1):
        attempts.total += 1
        started = time.perf_counter()
        status = error_type = None
        try:
            response = await client.request(
                method, settings.room_booking_service_url + path, headers=headers, **kwargs)
            status = response.status_code
            if status < 500:
                log_event("outgoing_attempt", operation=op, attempt_number=attempt,
                          max_attempts=total, outcome="response", status_code=status,
                          duration_ms=round((time.perf_counter() - started) * 1000, 1))
                return response
            reason = "upstream_5xx"
        except httpx.TransportError as exc:
            reason, error_type = classify_exception(exc), type(exc).__name__
        log_event("outgoing_attempt", "WARNING", operation=op, attempt_number=attempt,
                  max_attempts=total, outcome="failed", failure_reason=reason,
                  upstream_status=status, error_type=error_type,
                  duration_ms=round((time.perf_counter() - started) * 1000, 1))
        if attempt < total:
            wait = backoff_delay(attempt, settings.backoff_base_seconds)
            attempts.retries += 1
            log_event("retry_scheduled", "WARNING", operation=op, attempt_number=attempt,
                      next_attempt_number=attempt + 1, failure_reason=reason,
                      backoff_seconds=wait)
            await asyncio.sleep(wait)   # non-blocking
        else:
            log_event("retries_exhausted", "ERROR", operation=op, attempt_number=attempt,
                      failure_reason=reason)
            raise UpstreamFailure(reason, op, total)


# ---------- Exam model ----------
class ExamIn(BaseModel):
    exam_id: str
    course_code: str
    date: Date
    start_hour: int = Field(ge=OPEN_HOUR, le=CLOSE_HOUR)
    end_hour: int = Field(ge=OPEN_HOUR, le=CLOSE_HOUR)
    num_students: int = Field(ge=1, le=500)

    @field_validator("exam_id")
    @classmethod
    def exam_id_pattern(cls, v: str) -> str:
        if not EXAM_ID_PATTERN.match(v):
            raise ValueError("Must look like EXAM-001 (EXAM- followed by 3 to 6 digits)")
        return v

    @field_validator("course_code")
    @classmethod
    def course_code_pattern(cls, v: str) -> str:
        if not COURSE_CODE_PATTERN.match(v):
            raise ValueError("Must look like BSWE4321 (4 capital letters followed by 4 digits)")
        return v

    @field_validator("date")
    @classmethod
    def not_in_past(cls, v: Date) -> Date:
        if v < Date.today():
            raise ValueError("Exam date must not be in the past")
        return v

    @field_validator("end_hour")
    @classmethod
    def end_after_start(cls, v: int, info: ValidationInfo) -> int:
        start = info.data.get("start_hour")   # missing if start_hour was itself invalid
        if start is not None and v <= start:
            raise ValueError("end_hour must be greater than start_hour")
        return v


def purpose_of(exam: ExamIn) -> str:
    return f"Exam {exam.exam_id} - {exam.course_code} ({exam.num_students} students)"


def same_exam(booking: dict, exam: ExamIn) -> bool:
    return (booking["date"] == exam.date.isoformat()
            and booking["start_hour"] == exam.start_hour
            and booking["end_hour"] == exam.end_hour
            and booking["purpose"] == purpose_of(exam))


def scheduled(status, exam, booking, attempts):
    return JSONResponse(status_code=status, content={
        "request_id": request_id_var.get(), "exam_id": exam.exam_id,
        "course_code": exam.course_code, "date": exam.date.isoformat(),
        "start_hour": exam.start_hour, "end_hour": exam.end_hour,
        "num_students": exam.num_students, "booking_id": booking["booking_id"],
        "room_id": booking["room_id"], "retries_used": attempts.retries})


# ---------- Endpoints ----------
@app.get("/config")
def get_config():
    return {"room_booking_service_url": settings.room_booking_service_url,
            "request_timeout_seconds": settings.request_timeout_seconds,
            "max_retries": settings.max_retries,
            "backoff_base_seconds": settings.backoff_base_seconds}


@app.post("/exams")
async def schedule_exam(exam: ExamIn):
    """201 new | 200 identical repeat | 409 no room / exam ID clash |
    422 invalid | 502 upstream 5xx | 503 cannot connect | 504 timeout."""
    attempts = Attempts()
    try:
        response = await schedule(exam, attempts)
    except UpstreamFailure as exc:
        status, code, message = FINAL_STATUS[exc.reason]
        response = error_response(
            status, code, f"{message} after {exc.attempts_made} attempts. The booking may or "
            "may not have been created; repeating the same request is safe.",
            [{"field": "upstream", "message": f"{exc.operation} failed: {exc.reason}"}])
    except UnexpectedResponse as exc:
        response = error_response(502, "UPSTREAM_ERROR", "Unexpected answer from the Room "
                                  "Booking Service", [{"field": "upstream", "message": str(exc)}])
    log_event("exam_result", "INFO" if response.status_code < 400 else "WARNING",
              exam_id=exam.exam_id, status_code=response.status_code,
              attempts_total=attempts.total, retries_used=attempts.retries)
    return response


async def schedule(exam: ExamIn, attempts: Attempts):
    # Stable ID: every retry or repeat of this exam uses the same booking ID.
    booking_id = f"exam-{exam.exam_id}"

    # 1. Already scheduled (e.g. an earlier attempt whose reply was lost)?
    r = await call_booking_service("GET", f"/bookings/{booking_id}", attempts)
    if r.status_code == 200:
        existing = r.json()
        if same_exam(existing, exam):
            return scheduled(200, exam, existing, attempts)
        return error_response(409, "EXAM_ID_CONFLICT", f"Exam ID '{exam.exam_id}' is already "
                              "scheduled with different details")
    if r.status_code != 404:
        raise UnexpectedResponse(f"GET booking returned HTTP {r.status_code}")

    # 2. Rooms big enough, smallest first (room ID breaks ties).
    r = await call_booking_service("GET", "/rooms", attempts)
    if r.status_code != 200:
        raise UnexpectedResponse(f"GET rooms returned HTTP {r.status_code}")
    eligible = sorted((room for room in r.json() if room["capacity"] >= exam.num_students),
                      key=lambda room: (room["capacity"], room["room_id"]))
    if not eligible:
        return error_response(409, "NO_ROOM_AVAILABLE",
                              f"No room is large enough for {exam.num_students} students")

    # 3. Try each room; the booking service decides whether it is free.
    body = {"date": exam.date.isoformat(), "start_hour": exam.start_hour,
            "end_hour": exam.end_hour, "purpose": purpose_of(exam)}
    for room in eligible:
        r = await call_booking_service("PUT", f"/bookings/{booking_id}", attempts,
                                       json={"room_id": room["room_id"], **body})
        if r.status_code in (200, 201):
            log_event("booking_confirmed", exam_id=exam.exam_id, booking_id=booking_id,
                      room_id=room["room_id"], booking_status=r.status_code)
            return scheduled(r.status_code, exam, r.json(), attempts)
        if r.status_code == 409:
            # Room taken, OR a concurrent identical request already booked this exam.
            check = await call_booking_service("GET", f"/bookings/{booking_id}", attempts)
            if check.status_code == 200:
                existing = check.json()
                if same_exam(existing, exam):
                    return scheduled(200, exam, existing, attempts)
                return error_response(409, "EXAM_ID_CONFLICT", f"Exam ID '{exam.exam_id}' is "
                                      "already scheduled with different details")
            log_event("room_not_free", exam_id=exam.exam_id, room_id=room["room_id"])
            continue
        if r.status_code == 404:
            continue    # room disappeared; try the next one
        raise UnexpectedResponse(f"PUT booking returned HTTP {r.status_code}")

    return error_response(409, "NO_ROOM_AVAILABLE",
                          "No free room large enough for this date and time")
