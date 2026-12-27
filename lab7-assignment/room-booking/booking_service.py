"""Room Booking Service for Lab 5 (the Lab 4 service, unchanged API).

Same API as Lab 4 (rooms, PUT /bookings/{id}, SQLite, validation, unified errors,
X-Request-ID, JSON logs, BOOKING_FAILURE_RATE). Lab 5 only adds the exam_id and
Idempotency-Key fields to every log line (set from the booking ID / request header).

Environment variables:
  BOOKING_DB_PATH                 SQLite file (default bookings.db)
  BOOKING_SERVICE_DELAY_SECONDS   delay added to responses (default 0)
  BOOKING_SERVICE_DELAY_METHODS   delayed methods (default GET,POST,PUT,DELETE)
  BOOKING_FAILURE_RATE            0..1, chance that a scheduler-facing call fails (default 0)
  BOOKING_FAILURE_SEED            optional integer: makes the failure sequence reproducible
  ENABLE_DEBUG_CRASH              "1" adds GET /debug/crash (used by the tests only)

Run:  python -m uvicorn booking_service:app --port 8005
"""
import asyncio
import os
import random
import socket
import sqlite3
import time
from contextlib import contextmanager
from datetime import date as Date

from fastapi import Depends, FastAPI, Path, Request, Response
from pydantic import BaseModel, Field, ValidationInfo, field_validator

import observability
from observability import ApiError, log_event

DB_PATH = os.environ.get("BOOKING_DB_PATH", "bookings.db")
DELAY = float(os.environ.get("BOOKING_SERVICE_DELAY_SECONDS", "0"))
DELAY_METHODS = {m.strip().upper() for m in
                 os.environ.get("BOOKING_SERVICE_DELAY_METHODS", "GET,POST,PUT,DELETE").split(",")}
FAILURE_RATE = float(os.environ.get("BOOKING_FAILURE_RATE", "0"))
SEED = os.environ.get("BOOKING_FAILURE_SEED")
if DELAY < 0:
    raise ValueError("BOOKING_SERVICE_DELAY_SECONDS must be >= 0")
if not 0 <= FAILURE_RATE <= 1:
    raise ValueError("BOOKING_FAILURE_RATE must be between 0 and 1")
rng = random.Random(int(SEED) if SEED else None)

OPEN_HOUR, CLOSE_HOUR = 8, 20
ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"      # booking IDs (e.g. exam-EXAM-001)
ROOM_PATTERN = r"^[A-Za-z0-9_-]{1,20}$"    # room IDs (e.g. B205)

app = FastAPI(title="Room Booking Service (Lab 7)")


class DelayMiddleware:
    """Holds each response back AFTER the work is done (simulates a slow service)."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if (scope["type"] != "http" or DELAY <= 0 or scope["method"] not in DELAY_METHODS
                or scope["path"].startswith("/health")):
            return await self.app(scope, receive, send)

        async def delayed_send(message):
            if message["type"] == "http.response.start":
                await asyncio.sleep(DELAY)   # non-blocking
            await send(message)

        await self.app(scope, receive, delayed_send)


app.add_middleware(DelayMiddleware)
observability.install(app, "booking-service")   # adds the outer request-context middleware


def maybe_inject_failure(request: Request):
    """Simulated transient failure: HTTP 500 with probability BOOKING_FAILURE_RATE.

    Used as a dependency on the calls the scheduler makes (GET /rooms,
    GET /bookings/{id}, PUT /bookings/{id}). It runs BEFORE the handler, so an
    injected failure never changes any stored data. Validation, overlap checks
    and idempotency are untouched.
    """
    booking_id = request.path_params.get("booking_id")
    if booking_id:
        tag_exam(booking_id)   # so even an injected failure is logged with its exam_id
    if FAILURE_RATE > 0 and rng.random() < FAILURE_RATE:
        log_event("failure_injected", "WARNING", method=request.method,
                  path=request.url.path, status_code=500, failure_rate=FAILURE_RATE)
        raise ApiError(500, "INJECTED_FAILURE", "Injected transient failure (simulated)")


inject = Depends(maybe_inject_failure)


def tag_exam(booking_id: str):
    """Scheduler booking IDs look like exam-EXAM-101: add exam_id to this request's logs."""
    if booking_id.startswith("exam-"):
        observability.get_ctx()["exam_id"] = booking_id.removeprefix("exam-")


# ---------- Models ----------
def not_blank(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("Must not be empty")
    return value


class RoomIn(BaseModel):
    room_id: str = Field(pattern=ROOM_PATTERN, examples=["B205"])
    building: str = Field(max_length=100)
    capacity: int = Field(ge=1, le=500)

    @field_validator("building")
    @classmethod
    def building_not_blank(cls, v: str) -> str:
        return not_blank(v)


class BookingIn(BaseModel):
    room_id: str = Field(pattern=ROOM_PATTERN)
    date: Date
    start_hour: int = Field(ge=OPEN_HOUR, le=CLOSE_HOUR)
    end_hour: int = Field(ge=OPEN_HOUR, le=CLOSE_HOUR)
    purpose: str = Field(max_length=200)

    @field_validator("purpose")
    @classmethod
    def purpose_not_blank(cls, v: str) -> str:
        return not_blank(v)

    @field_validator("room_id", mode="before")
    @classmethod
    def strip_room(cls, v):
        return v.strip() if isinstance(v, str) else v

    @field_validator("date")
    @classmethod
    def not_in_past(cls, v: Date) -> Date:
        if v < Date.today():
            raise ValueError("Must not be in the past")
        return v

    @field_validator("end_hour")
    @classmethod
    def end_after_start(cls, v: int, info: ValidationInfo) -> int:
        start = info.data.get("start_hour")   # missing if start_hour was itself invalid
        if start is not None and v <= start:
            raise ValueError("end_hour must be greater than start_hour")
        return v


class Booking(BookingIn):
    booking_id: str


# ---------- SQLite storage ----------
@contextmanager
def connect():
    con = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    con.row_factory = sqlite3.Row
    try:
        yield con
    finally:
        con.close()


def init_db(attempts=20):
    """Create tables and seed rooms. Retries: replicas may start at the same moment."""
    for attempt in range(1, attempts + 1):
        try:
            with connect() as con:
                con.executescript(SCHEMA)
                for item in filter(None, os.environ.get("SEED_ROOMS", "").split(",")):
                    room_id, building, capacity = item.split(":")
                    con.execute("INSERT OR IGNORE INTO rooms VALUES (?, ?, ?)",
                                (room_id.strip(), building.strip(), int(capacity)))
            return
        except sqlite3.OperationalError:
            if attempt == attempts:
                raise
            time.sleep(0.2)


SCHEMA = """
        CREATE TABLE IF NOT EXISTS rooms (
            room_id TEXT PRIMARY KEY, building TEXT NOT NULL, capacity INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS bookings (
            booking_id TEXT PRIMARY KEY, room_id TEXT NOT NULL, date TEXT NOT NULL,
            start_hour INTEGER NOT NULL, end_hour INTEGER NOT NULL, purpose TEXT NOT NULL);
"""
init_db()


def to_booking(row) -> Booking:
    # Rows were validated on the way in; bypass the "not in the past" rule for old rows.
    return Booking.model_construct(**{**dict(row), "date": Date.fromisoformat(row["date"])})


# ---------- Health / debug ----------
@app.get("/health")
@app.get("/health/live")
def live():
    """Liveness: the process answers. Deliberately checks no dependency."""
    return {"status": "alive", "instance": socket.gethostname()}


@app.get("/health/ready")
def ready(response: Response):
    """Readiness: the booking storage can be read AND written."""
    try:
        con = sqlite3.connect(DB_PATH, timeout=1, isolation_level=None)
        try:
            con.execute("BEGIN IMMEDIATE")          # needs write access to the database
            con.execute("SELECT COUNT(*) FROM rooms")
            con.execute("ROLLBACK")
        finally:
            con.close()
    except sqlite3.Error as exc:
        response.status_code = 503
        return {"status": "not_ready", "checks": {"storage": f"error: {exc}"}}
    return {"status": "ready", "checks": {"storage": "ok"}, "instance": socket.gethostname()}


if os.environ.get("ENABLE_DEBUG_CRASH") == "1":
    @app.get("/debug/crash")
    def crash():
        raise RuntimeError("secret internal detail")


# ---------- Rooms ----------
@app.get("/rooms", dependencies=[inject])
def list_rooms():
    with connect() as con:
        return [dict(r) for r in con.execute("SELECT * FROM rooms ORDER BY rowid")]


@app.post("/rooms", status_code=201)
def create_room(room: RoomIn):
    with connect() as con:
        try:
            con.execute("INSERT INTO rooms VALUES (?, ?, ?)",
                        (room.room_id, room.building, room.capacity))
        except sqlite3.IntegrityError:
            raise ApiError(409, "CONFLICT", f"Room '{room.room_id}' already exists")
    return room


@app.get("/rooms/{room_id}")
def get_room(room_id: str):
    with connect() as con:
        row = con.execute("SELECT * FROM rooms WHERE room_id = ?", (room_id,)).fetchone()
    if row is None:
        raise ApiError(404, "NOT_FOUND", f"Room '{room_id}' not found")
    return dict(row)


# ---------- Bookings ----------
@app.get("/bookings")
def list_bookings():
    with connect() as con:
        return [to_booking(r) for r in con.execute("SELECT * FROM bookings ORDER BY rowid")]


@app.get("/bookings/{booking_id}", dependencies=[inject])
def get_booking(booking_id: str):
    tag_exam(booking_id)
    with connect() as con:
        row = con.execute("SELECT * FROM bookings WHERE booking_id = ?", (booking_id,)).fetchone()
    if row is None:
        raise ApiError(404, "NOT_FOUND", f"Booking '{booking_id}' not found")
    return to_booking(row)


@app.put("/bookings/{booking_id}", response_model=Booking, dependencies=[inject])
def put_booking(data: BookingIn, response: Response,
                booking_id: str = Path(pattern=ID_PATTERN)):
    """Idempotent create (same rules as Labs 2 and 3).

    new ID -> 201 | same ID + identical payload -> 200 | same ID + different
    payload -> 409 | other ID, overlapping slot -> 409 | unknown room -> 404.
    BEGIN IMMEDIATE makes "check for conflicts + insert" one atomic step.
    """
    tag_exam(booking_id)
    with connect() as con:
        con.execute("BEGIN IMMEDIATE")
        try:
            row = con.execute("SELECT * FROM bookings WHERE booking_id = ?",
                              (booking_id,)).fetchone()
            if row is not None:
                existing = to_booking(row)
                same = (existing.room_id, existing.date, existing.start_hour,
                        existing.end_hour, existing.purpose) == \
                       (data.room_id, data.date, data.start_hour, data.end_hour, data.purpose)
                if not same:
                    raise ApiError(409, "CONFLICT",
                                   f"Booking '{booking_id}' already exists with different details")
                response.status_code = 200
                log_event("booking_replayed", booking_id=booking_id, room_id=data.room_id)
                return existing

            if con.execute("SELECT 1 FROM rooms WHERE room_id = ?",
                           (data.room_id,)).fetchone() is None:
                raise ApiError(404, "NOT_FOUND", f"Room '{data.room_id}' not found")

            # overlap: new_start < existing_end AND existing_start < new_end
            clash = con.execute(
                "SELECT * FROM bookings WHERE room_id = ? AND date = ? "
                "AND ? < end_hour AND start_hour < ?",
                (data.room_id, data.date.isoformat(), data.start_hour, data.end_hour)).fetchone()
            if clash is not None:
                raise ApiError(
                    409, "CONFLICT", f"Room {data.room_id} is already booked "
                    f"{clash['start_hour']}:00-{clash['end_hour']}:00 on {clash['date']} "
                    f"(booking '{clash['booking_id']}')")

            con.execute("INSERT INTO bookings VALUES (?, ?, ?, ?, ?, ?)",
                        (booking_id, data.room_id, data.date.isoformat(),
                         data.start_hour, data.end_hour, data.purpose))
            con.execute("COMMIT")
            log_event("booking_created", booking_id=booking_id, room_id=data.room_id)
            response.status_code = 201
            return Booking(booking_id=booking_id, **data.model_dump())
        except BaseException:
            if con.in_transaction:
                con.execute("ROLLBACK")
            raise


@app.delete("/bookings/{booking_id}", status_code=204)
def delete_booking(booking_id: str):
    with connect() as con:
        if con.execute("DELETE FROM bookings WHERE booking_id = ?",
                       (booking_id,)).rowcount == 0:
            raise ApiError(404, "NOT_FOUND", f"Booking '{booking_id}' not found")
    return Response(status_code=204)
