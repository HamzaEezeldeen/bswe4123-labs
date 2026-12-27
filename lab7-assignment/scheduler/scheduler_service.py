"""Exam Scheduler Service for Lab 6 (the Lab 5 scheduler + exam.scheduled events).

New in Lab 6: after a booking is committed in the Room Booking Service, the scheduler saves an
`exam.scheduled` event in a durable OUTBOX table (same SQLite file as the idempotency table) and a
background task publishes pending events to RabbitMQ with publisher confirms. The HTTP response
never waits for RabbitMQ or for any consumer; if the broker is down the exam is still booked and
the event stays pending until the broker is back. Replays of an existing exam never create a
second event (outbox has UNIQUE(exam_id)). RABBIT_PREFIX selects an isolated set of queues.
Consistency boundary: booking (Room Booking Service DB) and outbox row (scheduler DB) are TWO
commits, not one atomic transaction; see README "Outbox reliability".

Original Lab 5 description follows.

New in Lab 5:
  - POST /exams accepts an Idempotency-Key header. The outcome is stored in SQLite
    (key, canonical request fingerprint, saved status and body), so the same key
    with the same body replays the saved answer and never books twice, even after
    a restart. The same key with a different body is a 422.
  - GET /exams/{exam_id} (show an exam) and GET /rooms (list rooms) for the CLI.
  - LOSE_FIRST_REPLY_PERCENT: test mode that withholds the FIRST reply of a keyed
    request AFTER the booking and the saved result are committed (lost reply).

Environment variables (Lab 4 ones are unchanged):
  ROOM_BOOKING_SERVICE_URL, REQUEST_TIMEOUT_SECONDS, MAX_RETRIES, BACKOFF_BASE_SECONDS
  SCHEDULER_DB_PATH            SQLite file for saved idempotency results (default scheduler.db)
  LOSE_FIRST_REPLY_PERCENT     0-100, % of keys whose first reply is lost (default 0 = off)
  LOSE_REPLY_HOLD_SECONDS      how long the lost reply is withheld (default 10)
  IDEMPOTENCY_WAIT_SECONDS     how long a duplicate waits for an in-progress original (default 15)
  IDEMPOTENCY_STALE_SECONDS    age after which an unfinished claim is taken over (default 30)
  ENABLE_DEBUG_CRASH           "1" adds GET /debug/crash (tests only)

Run:  python -m uvicorn scheduler_service:app --port 8004
"""
import asyncio
import hashlib
import json
import math
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import date as Date

import httpx
from fastapi import FastAPI, Path, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationInfo, field_validator

import messaging
import observability
from observability import (VALID_IDEMPOTENCY_KEY, ApiError, error_response, get_ctx, log_event,
                           request_id_var)

OPEN_HOUR, CLOSE_HOUR = 8, 20
EXAM_ID_PATTERN = re.compile(r"^EXAM-\d{3,6}$")        # e.g. EXAM-001
COURSE_CODE_PATTERN = re.compile(r"^[A-Z]{4}\d{4}$")   # e.g. BSWE4321
PURPOSE_PATTERN = re.compile(r"^Exam (\S+) - ([A-Z]{4}\d{4}) \((\d+) students\)$")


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
DB_PATH = os.environ.get("SCHEDULER_DB_PATH", "scheduler.db")
READY_TIMEOUT = float(os.environ.get("READINESS_TIMEOUT_SECONDS", "2"))
LOSE_PERCENT = int(os.environ.get("LOSE_FIRST_REPLY_PERCENT", "0"))
HOLD_SECONDS = float(os.environ.get("LOSE_REPLY_HOLD_SECONDS", "10"))
WAIT_SECONDS = float(os.environ.get("IDEMPOTENCY_WAIT_SECONDS", "15"))
STALE_SECONDS = float(os.environ.get("IDEMPOTENCY_STALE_SECONDS", "30"))
if not 0 <= LOSE_PERCENT <= 100:
    raise ValueError("LOSE_FIRST_REPLY_PERCENT must be between 0 and 100")


def backoff_delay(retry_number: int, base: float) -> float:
    """Wait before retry 1, 2, 3 ... = base, 2*base, 4*base ... (0.5, 1.0, 2.0)."""
    return base * 2 ** (retry_number - 1)


client: httpx.AsyncClient
publisher: "messaging.OutboxPublisher"


@asynccontextmanager
async def lifespan(_app):
    global client, publisher
    publisher = messaging.OutboxPublisher(DB_PATH)
    task = asyncio.create_task(publisher.run())
    try:
        async with httpx.AsyncClient(timeout=settings.request_timeout_seconds) as client:
            yield
    finally:
        publisher.stop()
        await task


app = FastAPI(title="Exam Scheduler Service (Lab 7)", lifespan=lifespan)
observability.install(app, "exam-scheduler")

if os.environ.get("ENABLE_DEBUG_CRASH") == "1":
    @app.get("/debug/crash")
    def crash():
        raise RuntimeError("secret internal detail")


# ---------- Idempotency store (SQLite) ----------
@contextmanager
def transaction():
    """BEGIN IMMEDIATE takes SQLite's write lock: claim/save steps are atomic,
    also across several scheduler processes sharing the file."""
    con = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN IMMEDIATE")
        yield con
        con.execute("COMMIT")
    except BaseException:
        if con.in_transaction:
            con.execute("ROLLBACK")
        raise
    finally:
        con.close()


with transaction() as _con:
    _con.execute("""CREATE TABLE IF NOT EXISTS idempotency (
        key TEXT PRIMARY KEY,           -- the Idempotency-Key
        fingerprint TEXT NOT NULL,      -- hash of the canonical request body
        state TEXT NOT NULL,            -- 'in_progress' or 'done'
        exam_id TEXT NOT NULL,
        booking_id TEXT NOT NULL,       -- stable booking identity of the exam
        status_code INTEGER,            -- saved response status
        response_body TEXT,             -- saved response body (JSON text)
        original_request_id TEXT NOT NULL,
        reply_lost INTEGER NOT NULL DEFAULT 0,
        claimed_at REAL NOT NULL)""")


messaging.outbox_init(DB_PATH)


def fingerprint_of(exam) -> str:
    """Canonical representation of the VALIDATED exam: key order, whitespace and
    number formats of the raw JSON do not matter."""
    canonical = json.dumps(exam.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def claim(key, fingerprint, exam_id):
    """Atomically decide what this request must do with this key."""
    now = time.time()
    with transaction() as con:
        row = con.execute("SELECT * FROM idempotency WHERE key = ?", (key,)).fetchone()
        if row is None:
            con.execute("INSERT INTO idempotency (key, fingerprint, state, exam_id, booking_id, "
                        "original_request_id, claimed_at) VALUES (?, ?, 'in_progress', ?, ?, ?, ?)",
                        (key, fingerprint, exam_id, f"exam-{exam_id}", request_id_var.get(), now))
            return "owner", None
        if row["fingerprint"] != fingerprint:
            return "mismatch", row
        if row["state"] == "done":
            return "done", row
        if now - row["claimed_at"] > STALE_SECONDS:   # original crashed: take over
            con.execute("UPDATE idempotency SET claimed_at = ?, original_request_id = ? "
                        "WHERE key = ?", (now, request_id_var.get(), key))
            return "owner", row
        return "wait", row


def save_result(key, status_code, body_text):
    with transaction() as con:
        con.execute("UPDATE idempotency SET state = 'done', status_code = ?, response_body = ? "
                    "WHERE key = ?", (status_code, body_text, key))


def release(key):
    """Forget an unfinished claim (the outcome was an upstream failure, not saved)."""
    with transaction() as con:
        con.execute("DELETE FROM idempotency WHERE key = ? AND state = 'in_progress'", (key,))


def mark_reply_lost(key) -> bool:
    """True only the first time: a key's reply is lost at most once."""
    with transaction() as con:
        return con.execute("UPDATE idempotency SET reply_lost = 1 WHERE key = ? AND reply_lost = 0",
                           (key,)).rowcount == 1


def should_lose(key) -> bool:
    """Deterministic per key (hash), so experiments are repeatable."""
    return LOSE_PERCENT > 0 and int(hashlib.sha256(key.encode()).hexdigest()[:8], 16) % 100 < LOSE_PERCENT


# ---------- Retrying HTTP helper (as in Lab 4) ----------
class UpstreamFailure(Exception):
    def __init__(self, reason, operation, attempts_made):
        super().__init__(f"{operation}: {reason}")
        self.reason, self.operation, self.attempts_made = reason, operation, attempts_made


class UnexpectedResponse(Exception):
    pass


class Attempts:
    total = 0
    retries = 0


FINAL_STATUS = {
    "timeout": (504, "UPSTREAM_TIMEOUT", "The Room Booking Service is too slow (timeout)"),
    "connection_error": (503, "SERVICE_UNAVAILABLE", "The Room Booking Service cannot be reached"),
    "upstream_5xx": (502, "UPSTREAM_ERROR", "The Room Booking Service returned an error"),
}


def classify_exception(exc: httpx.TransportError) -> str:
    if isinstance(exc, (httpx.ReadTimeout, httpx.WriteTimeout, httpx.PoolTimeout)):
        return "timeout"
    return "connection_error"


async def call_booking_service(method, path, attempts, **kwargs):
    """Retry timeouts, connection errors and 5xx; 4xx answers are returned at once.
    Every attempt carries the same X-Request-ID (and the Idempotency-Key, if any)."""
    op = f"{method} {path}"
    total = settings.max_retries + 1
    headers = {"X-Request-ID": request_id_var.get()}
    if "idempotency_key" in get_ctx():
        headers["Idempotency-Key"] = get_ctx()["idempotency_key"]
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
                  status_code=status, error_type=error_type,
                  duration_ms=round((time.perf_counter() - started) * 1000, 1))
        if attempt < total:
            wait = backoff_delay(attempt, settings.backoff_base_seconds)
            attempts.retries += 1
            log_event("retry_scheduled", "WARNING", operation=op, attempt_number=attempt,
                      next_attempt_number=attempt + 1, failure_reason=reason,
                      backoff_seconds=wait)
            await asyncio.sleep(wait)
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
        start = info.data.get("start_hour")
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


def upstream_error_response(exc):
    status, code, message = FINAL_STATUS[exc.reason]
    return error_response(
        status, code, f"{message} after {exc.attempts_made} attempts. The booking may or may not "
        "have been created; repeating the same request is safe.",
        [{"field": "upstream", "message": f"{exc.operation} failed: {exc.reason}"}])


# ---------- Endpoints ----------
@app.get("/config")
def get_config():
    return {"room_booking_service_url": settings.room_booking_service_url,
            "request_timeout_seconds": settings.request_timeout_seconds,
            "max_retries": settings.max_retries,
            "backoff_base_seconds": settings.backoff_base_seconds,
            "lose_first_reply_percent": LOSE_PERCENT}


# ---------- Health ----------
@app.get("/health/live")
def live():
    """Liveness: the process and event loop respond. No dependency is checked."""
    return {"status": "alive"}


@app.get("/health/ready")
async def ready():
    """Readiness: local state is usable AND the Room Booking Service is ready.
    RabbitMQ is deliberately NOT required: exams can be booked while it is down (outbox)."""
    checks = {}
    try:
        await asyncio.to_thread(messaging.outbox_stats, DB_PATH)
        checks["local_state"] = "ok"
    except sqlite3.Error as exc:
        checks["local_state"] = f"error: {exc}"
    try:
        r = await asyncio.wait_for(
            client.get(settings.room_booking_service_url + "/health/ready"), READY_TIMEOUT)
        checks["room_booking"] = "ok" if r.status_code == 200 else f"HTTP {r.status_code}"
    except (httpx.HTTPError, asyncio.TimeoutError) as exc:
        checks["room_booking"] = f"unreachable: {type(exc).__name__}"
    ok = all(v == "ok" for v in checks.values())
    return JSONResponse(status_code=200 if ok else 503,
                        content={"status": "ready" if ok else "not_ready", "checks": checks})


@app.get("/rooms")
async def list_rooms():
    """Rooms, read from the Room Booking Service (the CLI talks only to the scheduler)."""
    attempts = Attempts()
    try:
        r = await call_booking_service("GET", "/rooms", attempts)
    except UpstreamFailure as exc:
        return upstream_error_response(exc)
    if r.status_code != 200:
        return error_response(502, "UPSTREAM_ERROR", "Unexpected answer from the Room Booking Service")
    return r.json()


@app.get("/exams/{exam_id}")
async def show_exam(exam_id: str = Path(pattern=EXAM_ID_PATTERN.pattern)):
    """The scheduled exam, read from the authoritative booking (SQLite in the booking service)."""
    get_ctx()["exam_id"] = exam_id
    attempts = Attempts()
    try:
        r = await call_booking_service("GET", f"/bookings/exam-{exam_id}", attempts)
    except UpstreamFailure as exc:
        return upstream_error_response(exc)
    if r.status_code == 404:
        raise ApiError(404, "EXAM_NOT_FOUND", f"Exam '{exam_id}' is not scheduled")
    if r.status_code != 200:
        return error_response(502, "UPSTREAM_ERROR", "Unexpected answer from the Room Booking Service")
    booking = r.json()
    parsed = PURPOSE_PATTERN.match(booking["purpose"])
    return {"request_id": request_id_var.get(), "exam_id": exam_id,
            "course_code": parsed.group(2) if parsed else None, "date": booking["date"],
            "start_hour": booking["start_hour"], "end_hour": booking["end_hour"],
            "num_students": int(parsed.group(3)) if parsed else None,
            "booking_id": booking["booking_id"], "room_id": booking["room_id"]}


@app.post("/exams")
async def schedule_exam(exam: ExamIn, request: Request):
    """201 new | 200 existing identical exam | 409 no room / ID clash |
    422 invalid (or Idempotency-Key reused with a different body) |
    502/503/504 upstream failures.

    With an Idempotency-Key the outcome is saved; a repeat with the same key and body
    returns the saved answer (header Idempotency-Replayed: true) without booking again."""
    get_ctx()["exam_id"] = exam.exam_id
    key = request.headers.get("idempotency-key")
    if key is None:
        return await run_schedule(exam)   # Lab 4 behaviour (the stable booking ID still protects us)
    if not VALID_IDEMPOTENCY_KEY.match(key):
        raise ApiError(422, "VALIDATION_ERROR", "Request validation failed", [
            {"field": "Idempotency-Key",
             "message": "Must be 1-128 characters from A-Z a-z 0-9 . _ : -"}])

    fingerprint = fingerprint_of(exam)
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        verdict, row = claim(key, fingerprint, exam.exam_id)
        if verdict == "owner":
            break
        if verdict == "mismatch":
            log_event("idempotency_key_reused", "WARNING", outcome="rejected")
            return error_response(
                422, "IDEMPOTENCY_KEY_REUSED",
                "This Idempotency-Key was already used with a different request body. "
                "Use a new key for a different operation.",
                [{"field": "Idempotency-Key", "message": "key reuse with a different body"}])
        if verdict == "done":
            log_event("idempotency_replay", operation="POST /exams", outcome="replayed",
                      status_code=row["status_code"], booking_id=row["booking_id"],
                      original_request_id=row["original_request_id"])
            return JSONResponse(status_code=row["status_code"], content=json.loads(row["response_body"]),
                                headers={"Idempotency-Replayed": "true",
                                         "Idempotency-Original-Request-Id": row["original_request_id"]})
        if time.monotonic() > deadline:   # an original is still running
            return error_response(409, "REQUEST_IN_PROGRESS",
                                  "The first request with this key is still being processed; "
                                  "retry shortly.", headers={"Retry-After": "1"})
        await asyncio.sleep(0.05)

    try:
        response = await run_schedule(exam)
    except BaseException:
        release(key)
        raise
    if response.status_code >= 500:       # upstream failure: outcome unknown, do not save
        release(key)
        return response
    save_result(key, response.status_code, response.body.decode())
    log_event("idempotency_saved", operation="POST /exams", outcome="saved",
              status_code=response.status_code, booking_id=f"exam-{exam.exam_id}")
    response.headers["Idempotency-Replayed"] = "false"

    if should_lose(key) and mark_reply_lost(key):
        # The booking AND the saved result are committed; now the reply is "lost":
        # it is withheld longer than any sensible client timeout.
        log_event("reply_lost_simulated", "WARNING", operation="POST /exams",
                  outcome="reply_withheld", status_code=response.status_code,
                  hold_seconds=HOLD_SECONDS)
        get_ctx()["withheld_s"] = HOLD_SECONDS
        await asyncio.sleep(HOLD_SECONDS)
    return response


def record_event(response):
    """The booking is committed: save the exam.scheduled event durably (outbox).
    200 (exam already existed) re-saves nothing new: UNIQUE(exam_id) makes it a no-op."""
    body = json.loads(response.body)
    event = messaging.build_event(body, request_id_var.get())
    if response.status_code == 201:
        log_event("exam_booked", message_id=event["message_id"], room_id=body["room_id"],
                  status="booked", booking_id=body["booking_id"])
    if messaging.outbox_add(DB_PATH, event):
        log_event("event_saved", message_id=event["message_id"], status="pending_publish",
                  event_type=event["event_type"])
        publisher.notify()


@app.get("/outbox/stats")
def outbox_stats():
    return messaging.outbox_stats(DB_PATH)


async def run_schedule(exam: ExamIn):
    attempts = Attempts()
    try:
        response = await schedule(exam, attempts)
    except UpstreamFailure as exc:
        response = upstream_error_response(exc)
    except UnexpectedResponse as exc:
        response = error_response(502, "UPSTREAM_ERROR", "Unexpected answer from the Room "
                                  "Booking Service", [{"field": "upstream", "message": str(exc)}])
    if response.status_code in (200, 201):
        record_event(response)
    log_event("exam_result", "INFO" if response.status_code < 400 else "WARNING",
              operation="POST /exams", status_code=response.status_code,
              outcome="success" if response.status_code < 400 else "rejected"
              if response.status_code < 500 else "error",
              attempts_total=attempts.total, retries_used=attempts.retries)
    return response


async def schedule(exam: ExamIn, attempts: Attempts):
    booking_id = f"exam-{exam.exam_id}"   # stable identity: same for every retry

    r = await call_booking_service("GET", f"/bookings/{booking_id}", attempts)
    if r.status_code == 200:
        existing = r.json()
        if same_exam(existing, exam):
            return scheduled(200, exam, existing, attempts)
        return error_response(409, "EXAM_ID_CONFLICT", f"Exam ID '{exam.exam_id}' is already "
                              "scheduled with different details")
    if r.status_code != 404:
        raise UnexpectedResponse(f"GET booking returned HTTP {r.status_code}")

    r = await call_booking_service("GET", "/rooms", attempts)
    if r.status_code != 200:
        raise UnexpectedResponse(f"GET rooms returned HTTP {r.status_code}")
    eligible = sorted((room for room in r.json() if room["capacity"] >= exam.num_students),
                      key=lambda room: (room["capacity"], room["room_id"]))
    if not eligible:
        return error_response(409, "NO_ROOM_AVAILABLE",
                              f"No room is large enough for {exam.num_students} students")

    body = {"date": exam.date.isoformat(), "start_hour": exam.start_hour,
            "end_hour": exam.end_hour, "purpose": purpose_of(exam)}
    for room in eligible:
        r = await call_booking_service("PUT", f"/bookings/{booking_id}", attempts,
                                       json={"room_id": room["room_id"], **body})
        if r.status_code in (200, 201):
            log_event("booking_confirmed", operation="PUT /bookings", booking_id=booking_id,
                      room_id=room["room_id"], status_code=r.status_code, outcome="booked")
            return scheduled(r.status_code, exam, r.json(), attempts)
        if r.status_code == 409:
            check = await call_booking_service("GET", f"/bookings/{booking_id}", attempts)
            if check.status_code == 200:
                existing = check.json()
                if same_exam(existing, exam):
                    return scheduled(200, exam, existing, attempts)
                return error_response(409, "EXAM_ID_CONFLICT", f"Exam ID '{exam.exam_id}' is "
                                      "already scheduled with different details")
            log_event("room_not_free", room_id=room["room_id"])
            continue
        if r.status_code == 404:
            continue
        raise UnexpectedResponse(f"PUT booking returned HTTP {r.status_code}")

    return error_response(409, "NO_ROOM_AVAILABLE",
                          "No free room large enough for this date and time")
