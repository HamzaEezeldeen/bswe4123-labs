# Lab Assignment 4: Making the Exam Scheduler Observable

- **University:** University of Palestine
- **Course:** Distributed Systems Lab (BSWE4123)
- **Student:** Hamza Ezzeldeen Mustafa Elkhatib
- **Student ID:** 120231615

## Overview

Lab 3's Exam Scheduler and Room Booking Service, made *observable* and more robust:

1. **Validation** in both services (fixed ID patterns, hour order, 1-500 students, no past dates). All problems of one request are returned together in a single 422.
2. **One error format** in both services, a **request ID** that travels from the scheduler to the booking service (and stays the same on every retry), and **structured JSON logs**.
3. **Precise status codes** for the scheduler: 201, 409, 422, 502, 503, 504, each tested with a real situation.
4. A **failure-injection experiment** (30% of booking calls fail) with 50 real requests: retry successes, p50/p95 latency and a complete cross-service trace.

> The assignment PDF was not available in the workspace, so this implementation follows the written requirements supplied with the task. Labs 1-3 are untouched; the Lab 3 scheduling, retry and idempotency design is reused unchanged.

## Architecture

```text
 client --POST /exams--> Exam Scheduler (8004) --GET/PUT, X-Request-ID, retries--> Room Booking Service (8005)
        <-- X-Request-ID --        |  JSON logs (stdout)                               |  JSON logs (stdout), SQLite
                                   +-------- same request_id in every record ---------+
```

| Service | File | Port | Role |
|---------|------|------|------|
| Exam Scheduler | `scheduler_service.py` | 8004 | Validates the exam, picks the smallest free room, retries, classifies failures |
| Room Booking Service | `booking_service.py` | 8005 | Rooms and bookings (SQLite), validation, optional delay and injected failures |
| Shared module | `observability.py` | - | Request ID, JSON logging, unified errors, middleware (used by both) |

## Technologies

Python 3, FastAPI, Pydantic v2, Uvicorn, HTTPX (async), SQLite.

## Project structure

```text
lab4-assignment/
  scheduler_service.py   Exam Scheduler (POST /exams, GET /config)
  booking_service.py     Room Booking Service (Lab 3 API + validation + failure injection)
  observability.py       Request ID, JSON logs, unified errors
  test_observability.py  Integration tests (starts the real services itself)
  run_experiment.py      The 50-request failure-rate experiment
  harness.py             Starts/stops services as subprocesses, parses their logs
  stub_service.py        Tiny fake service (500/404/409) for the retry tests
  experiment_output.txt  Saved real output of run_experiment.py
  requirements.txt, .gitignore, README.md
```

## Installation (Windows PowerShell)

```powershell
cd lab4-assignment
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
```

## Running the services

Room Booking Service (terminal 1). `BOOKING_FAILURE_RATE=0.3` makes about 30% of the scheduler's calls fail; use `0` for normal operation:

```powershell
$env:BOOKING_DB_PATH = "bookings.db"
$env:BOOKING_FAILURE_RATE = "0.3"
.\.venv\Scripts\python -m uvicorn booking_service:app --port 8005
```

Exam Scheduler (terminal 2):

```powershell
$env:ROOM_BOOKING_SERVICE_URL = "http://127.0.0.1:8005"
$env:REQUEST_TIMEOUT_SECONDS = "1.0"
$env:MAX_RETRIES = "3"
$env:BACKOFF_BASE_SECONDS = "0.5"
.\.venv\Scripts\python -m uvicorn scheduler_service:app --port 8004
```

Add a room and schedule an exam (terminal 3). JSON log lines appear in terminals 1 and 2:

```powershell
Invoke-RestMethod -Method Post http://127.0.0.1:8005/rooms -ContentType application/json -Body '{"room_id":"B205","building":"Engineering","capacity":40}'
Invoke-RestMethod -Method Post http://127.0.0.1:8004/exams -ContentType application/json -Body '{"exam_id":"EXAM-001","course_code":"BSWE4321","date":"2030-06-15","start_hour":9,"end_hour":11,"num_students":35}'
```

### Environment variables

| Variable | Service | Default | Meaning |
|----------|---------|---------|---------|
| `ROOM_BOOKING_SERVICE_URL` | scheduler | `http://127.0.0.1:8005` | Booking service base URL |
| `REQUEST_TIMEOUT_SECONDS` | scheduler | `1.0` | Timeout of each HTTP attempt |
| `MAX_RETRIES` | scheduler | `3` | Additional attempts after the first (so up to 4 attempts per call) |
| `BACKOFF_BASE_SECONDS` | scheduler | `0.5` | Wait before retry *n* = base x 2^(n-1): 0.5 s, 1 s, 2 s |
| `BOOKING_DB_PATH` | booking | `bookings.db` | SQLite file |
| `BOOKING_FAILURE_RATE` | booking | `0` | Probability (0 to 1) that a scheduler-facing call returns an injected HTTP 500 |
| `BOOKING_FAILURE_SEED` | booking | none | Integer seed for a reproducible failure sequence |
| `BOOKING_SERVICE_DELAY_SECONDS` / `_METHODS` | booking | `0` / all | Artificial response delay (from Lab 3) |
| `ENABLE_DEBUG_CRASH` | both | off | `1` adds `GET /debug/crash` (used only by the tests) |

## Validation rules

All rules are enforced with Pydantic validators. **Every invalid field is reported**, because Pydantic collects all field errors and one FastAPI handler turns them into a single 422.

**Exam Scheduler (`POST /exams`)**

| Field | Rule |
|-------|------|
| `exam_id` | Pattern `EXAM-` + 3 to 6 digits, e.g. `EXAM-001` |
| `course_code` | Pattern 4 capital letters + 4 digits, e.g. `BSWE4321` |
| `date` | Valid calendar date, not in the past |
| `start_hour`, `end_hour` | Integers 8 to 20 (as in Lab 2), `end_hour` greater than `start_hour` |
| `num_students` | Integer 1 to 500 |

**Room Booking Service** keeps the Lab 3 contract (it has no exam fields) and applies equivalent rules: booking ID in the URL `[A-Za-z0-9_-]{1,64}`, room ID `[A-Za-z0-9_-]{1,20}`, date valid and not in the past, hours 8-20 with `end_hour > start_hour`, purpose not empty (max 200 characters), room capacity 1-500, building not empty. The scheduler's booking ID `exam-EXAM-001` fits these rules.

Example: one request with five problems returns one 422 listing all five (real response from the tests):

```json
{"request_id":"1dfa1e6b-c869-4756-b502-1cb144f89018","status":422,"error":"VALIDATION_ERROR","message":"Request validation failed","details":[{"field":"exam_id","message":"Must look like EXAM-001 (EXAM- followed by 3 to 6 digits)"},{"field":"course_code","message":"Must look like BSWE4321 (4 capital letters followed by 4 digits)"},{"field":"date","message":"Exam date must not be in the past"},{"field":"end_hour","message":"end_hour must be greater than start_hour"},{"field":"num_students","message":"Input should be greater than or equal to 1"}]}
```

## Unified error response

Both services return every error (validation, `HTTPException`-style errors, 404 for unknown URLs, unexpected exceptions, downstream failures) in this shape:

```json
{"request_id": "uuid", "status": 422, "error": "VALIDATION_ERROR",
 "message": "Request validation failed",
 "details": [{"field": "num_students", "message": "Input should be greater than or equal to 1"}]}
```

| `error` | Status | Meaning |
|---------|--------|---------|
| `VALIDATION_ERROR` | 422 | Invalid input |
| `NOT_FOUND` | 404 | Unknown room/booking/URL |
| `CONFLICT` / `EXAM_ID_CONFLICT` | 409 | Booking conflict / exam ID reused with different details |
| `NO_ROOM_AVAILABLE` | 409 | No large-enough free room |
| `UPSTREAM_ERROR` | 502 | Booking service kept answering with 5xx |
| `SERVICE_UNAVAILABLE` | 503 | Booking service could not be reached |
| `UPSTREAM_TIMEOUT` | 504 | Booking service too slow |
| `INTERNAL_ERROR` | 500 | Unexpected exception (no stack trace or internal text is returned; details go to the log only) |
| `INJECTED_FAILURE` | 500 | Booking service: simulated failure |

The `status` field always equals the HTTP status, and `request_id` always equals the `X-Request-ID` response header. Upstream internals are never copied into the client's response.

## Request ID propagation

- Each request gets an ID: the incoming `X-Request-ID` if it matches `[A-Za-z0-9-]{8,64}`, otherwise a new UUID (so malformed or oversized values are replaced).
- The ID is stored in a `ContextVar` (one value per request, so concurrent requests never mix IDs) and returned in the `X-Request-ID` header and in every error body.
- The scheduler sends the **same** `X-Request-ID` on every call to the booking service, **including every retry**. The booking service logs it, so one ID links all records in both services.

## Structured JSON logging

Both services write one JSON object per line to stdout (the test harness redirects it to a log file outside the repository; log files are not committed). Common fields: `ts`, `level`, `service`, `event`, `request_id`.

| Service | Event | Meaning |
|---------|-------|---------|
| both | `http_request` | **One** summary per incoming request: `method`, `path`, `status_code`, `duration_ms` (written by a single middleware, also for unexpected errors, so there are no duplicates) |
| scheduler | `outgoing_attempt` | Each HTTP attempt to the booking service: `operation`, `attempt_number`, `max_attempts`, `outcome`, `status_code` or `failure_reason`/`error_type`, `duration_ms` |
| scheduler | `retry_scheduled` | Retry decision: `operation`, `attempt_number`, `failure_reason`, `backoff_seconds`, `next_attempt_number` |
| scheduler | `retries_exhausted`, `booking_confirmed`, `room_not_free`, `exam_result` | Give-up, successful booking, skipped room, final result with `attempts_total` |
| booking | `failure_injected`, `booking_created`, `booking_replayed` | Injected failure, new booking, idempotent replay |
| both | `unhandled_exception` | Unexpected error: type, message and traceback (log only) |

Passwords and tokens are never logged (none exist in this project).

## Retry policy and exponential backoff

Unchanged from Lab 3: every call to the booking service (`GET /bookings/{id}`, `GET /rooms`, `PUT /bookings/{id}`) is attempted up to `1 + MAX_RETRIES` times, with `asyncio.sleep` (never `time.sleep`) between attempts of 0.5 s, 1.0 s, 2.0 s.

| Outcome of an attempt | Retried? | `failure_reason` |
|-----------------------|----------|------------------|
| Read/write/pool timeout | Yes | `timeout` |
| Connection error (including a connect timeout: nothing listening) | Yes | `connection_error` |
| HTTP 5xx | Yes | `upstream_5xx` |
| HTTP 404, 409, 422, other 4xx | **No** (real answers) | - |

The booking ID is always `exam-<exam_id>` and is reused for every retry, so retries cannot create duplicates (the idempotent `PUT` returns 200 for an identical repeat). If the result of a booking `PUT` is unknown, the scheduler answers with an error and does **not** try another room; a repeated request first looks up `exam-<exam_id>` and returns the booking if it exists.

**Final status policy.** When a call runs out of attempts, the **last failed attempt** decides: timeout gives 504, connection error gives 503, HTTP 5xx gives 502. The last attempt describes the booking service's most recent state; the earlier attempts are all in the logs. The answer is never 409 for an infrastructure problem.

## Failure-rate configuration

`BOOKING_FAILURE_RATE` (0 to 1) makes the booking service answer **HTTP 500** (`INJECTED_FAILURE`) with that probability on the calls the scheduler makes: `GET /rooms`, `GET /bookings/{id}` and `PUT /bookings/{id}`. The decision is made **before** the handler runs, so an injected failure never changes stored data (results are easy to interpret, and idempotency, validation and overlap checks are unaffected). `BOOKING_FAILURE_SEED` makes the sequence reproducible; the experiment uses seed `2026` for that reason. A fixed seed does not change the long-run rate, but a short run can land away from 0.3 (see results).

## The six tested outcomes

Produced by real requests in `test_observability.py` (actual statuses come from that run):

| Scenario | Situation | Expected Status | Actual Status | What the Exams Office Should Do Next |
|----------|-----------|-----------------|---------------|--------------------------------------|
| 201 Created | Valid exam, free room | 201 | 201 | Confirm the exam schedule and tell the lecturer the room. |
| 409 Conflict | Two 90-student exams in the same slot (only R100 is big enough) | 409 | 409 | Choose another time or arrange extra capacity. |
| 422 Unprocessable Content | Five invalid fields in one request | 422 | 422 | Correct every field listed in the error details and resubmit. |
| 502 Bad Gateway | Booking service returns HTTP 500 on every attempt | 502 | 502 | Report the persistent upstream error to IT with the request ID. |
| 503 Service Unavailable | Booking service not running | 503 | 503 | Retry later when the booking service is reachable (the retry is safe). |
| 504 Gateway Timeout | Booking service replies too slowly | 504 | 504 | Retry later, or ask IT to investigate the slow booking service. |

## Running the experiment (50 requests, failure rate 0.3)

Starts both services (booking with `BOOKING_FAILURE_RATE=0.3`, seed 2026; scheduler with timeout 1.0 s, 3 retries, backoff 0.5 s), sends 50 sequential `POST /exams` with unique exam IDs and one exam per day (30 students, 10:00-12:00, so no booking conflicts), then reads both services' JSON logs. It writes `experiment_output.txt`.

```powershell
.\.venv\Scripts\python run_experiment.py
```

### Actual results

The number of attempts and retries per request come from the scheduler's own `outgoing_attempt` / `retry_scheduled` log records for that request ID, not from timing. "Attempts" counts all HTTP attempts for the request (a request makes 3 calls: look up the exam, list rooms, book, so 3 attempts means no retry).

Experiment: 50 POST /exams requests, BOOKING_FAILURE_RATE=0.3 (seed 2026), timeout 1.0 s, MAX_RETRIES=3, backoff base 0.5 s

| # | Exam ID | HTTP | Attempts | Retries | Retry then success | Time (ms) | Request ID |
|---|---------|------|----------|---------|--------------------|-----------|------------|
| 1 | EXAM-1000 | 201 | 4 | 1 | yes | 647 | 0770d499-c193-4bfd-ba23-eebb29577a7f |
| 2 | EXAM-1001 | 201 | 5 | 2 | yes | 1646 | c3dc2ef9-dfe3-4d45-9515-7649060375be |
| 3 | EXAM-1002 | 201 | 3 | 0 | no | 101 | 5781785b-e9d8-4e46-9257-8702899f5adc |
| 4 | EXAM-1003 | 201 | 4 | 1 | yes | 626 | 7b99467e-1dc2-4594-a5f6-53a6c8f21fe2 |
| 5 | EXAM-1004 | 201 | 4 | 1 | yes | 643 | 312d0021-480b-4ed5-8176-aefc761b8b99 |
| 6 | EXAM-1005 | 201 | 5 | 2 | yes | 1624 | 66964282-3508-4083-b6cf-39b6491cfc88 |
| 7 | EXAM-1006 | 201 | 3 | 0 | no | 128 | a8282fcf-97bd-4a50-a9d8-992209551386 |
| 8 | EXAM-1007 | 201 | 4 | 1 | yes | 616 | 01e08b4c-ff9f-41ae-914e-ee7e1f28980a |
| 9 | EXAM-1008 | 201 | 4 | 1 | yes | 672 | f1803ab5-5c66-4cad-8803-bf84392ffebd |
| 10 | EXAM-1009 | 201 | 4 | 1 | yes | 649 | 950b602f-ddf9-47af-a9eb-0406b6561330 |
| 11 | EXAM-1010 | 201 | 3 | 0 | no | 380 | 7e8b4ee0-f6be-4fae-b7a3-a5dcf790feb8 |
| 12 | EXAM-1011 | 201 | 4 | 1 | yes | 773 | d6edba5a-7d4f-470f-9805-e55e0564fbe1 |
| 13 | EXAM-1012 | 201 | 3 | 0 | no | 163 | 3dcbaa74-a437-4ed2-8fde-e60668ccbf19 |
| 14 | EXAM-1013 | 201 | 4 | 1 | yes | 713 | 782fc016-af95-49dd-af26-cd52dd7673a8 |
| 15 | EXAM-1014 | 502 | 5 | 3 | no | 3699 | 53948ba7-fced-43e9-8769-95b32728374e |
| 16 | EXAM-1015 | 201 | 4 | 1 | yes | 740 | 6c6d4d03-a0c9-4a9b-aba6-fc1586a27c13 |
| 17 | EXAM-1016 | 201 | 4 | 1 | yes | 639 | bff92c39-389d-4a51-a8b9-8a02eddb12e1 |
| 18 | EXAM-1017 | 201 | 3 | 0 | no | 89 | ab91b2b9-4633-45d5-90d6-253937da0c54 |
| 19 | EXAM-1018 | 201 | 3 | 0 | no | 166 | 55fc2b61-12b4-4ed7-a10f-dfc754be97fa |
| 20 | EXAM-1019 | 201 | 3 | 0 | no | 90 | 44983283-2200-4e31-acb1-f6e7c278a9d2 |
| 21 | EXAM-1020 | 201 | 3 | 0 | no | 100 | 1c96f3a4-fe37-444f-8411-35bb15124272 |
| 22 | EXAM-1021 | 201 | 6 | 3 | yes | 3663 | b076cc7a-a7bd-4f22-9307-ca49010e7b9b |
| 23 | EXAM-1022 | 201 | 3 | 0 | no | 112 | 7826cf5c-d85e-40ba-a83f-b0857672a6b6 |
| 24 | EXAM-1023 | 201 | 4 | 1 | yes | 630 | 20d1d436-e08e-428c-a8da-f3edd1f28150 |
| 25 | EXAM-1024 | 201 | 3 | 0 | no | 94 | dcf77aa6-c527-48e1-907a-50160b267cdd |
| 26 | EXAM-1025 | 201 | 3 | 0 | no | 88 | 85cc322c-dd18-406a-98b9-61d6d68b09bf |
| 27 | EXAM-1026 | 201 | 4 | 1 | yes | 641 | 045a396b-be69-476d-852b-40d9d3da847b |
| 28 | EXAM-1027 | 201 | 3 | 0 | no | 86 | 5fd0b0d7-ea3d-42b3-9ea9-3689f222fba8 |
| 29 | EXAM-1028 | 201 | 3 | 0 | no | 82 | 4df44499-8fa5-4948-a64b-7afd58e30748 |
| 30 | EXAM-1029 | 201 | 6 | 3 | yes | 2158 | 718ee5a2-33db-45fa-be73-45dd39af2498 |
| 31 | EXAM-1030 | 201 | 5 | 2 | yes | 1648 | 70b1e1c2-16d0-4522-99a4-efe4b55df4ea |
| 32 | EXAM-1031 | 201 | 5 | 2 | yes | 1177 | 88293ee7-2640-4edd-98fa-bd2453213ca8 |
| 33 | EXAM-1032 | 201 | 3 | 0 | no | 129 | 7ccbdf04-5880-476c-9121-566df5d7ecb0 |
| 34 | EXAM-1033 | 201 | 4 | 1 | yes | 631 | e51caf94-30f9-4643-bc07-81bf26ba5606 |
| 35 | EXAM-1034 | 201 | 3 | 0 | no | 85 | 9e2c5e91-af89-4b6a-a0f6-3ee456e774f7 |
| 36 | EXAM-1035 | 201 | 5 | 2 | yes | 1644 | 7556e336-b50a-44c2-a70e-fe8beb75409b |
| 37 | EXAM-1036 | 201 | 4 | 1 | yes | 633 | 31493303-b921-4957-a57f-dcf685090602 |
| 38 | EXAM-1037 | 201 | 3 | 0 | no | 127 | d1645d1d-e367-4bfe-920d-9cc839dba0a5 |
| 39 | EXAM-1038 | 201 | 3 | 0 | no | 119 | 9d12f778-31e1-46c8-b858-7730d7c5f758 |
| 40 | EXAM-1039 | 201 | 7 | 4 | yes | 4223 | 85caf24a-b26e-46f1-95fb-b1f1b95e131e |
| 41 | EXAM-1040 | 201 | 4 | 1 | yes | 662 | 6fa6004f-d08f-48f7-b08b-026dfd7a22ec |
| 42 | EXAM-1041 | 201 | 3 | 0 | no | 145 | e4137515-8756-432a-ab36-320a4de76219 |
| 43 | EXAM-1042 | 201 | 4 | 1 | yes | 624 | 01f21392-1b49-48e5-bfb2-b5ae9a19fcab |
| 44 | EXAM-1043 | 201 | 4 | 1 | yes | 644 | 5190ca4e-ee27-4a95-917f-dd9c6a541f5e |
| 45 | EXAM-1044 | 201 | 4 | 1 | yes | 581 | 96e1eef6-2ffe-4298-bd1f-5374eaa9ab7e |
| 46 | EXAM-1045 | 201 | 5 | 2 | yes | 1154 | 7de338d0-272b-438d-ae66-1538da821576 |
| 47 | EXAM-1046 | 201 | 4 | 1 | yes | 612 | d44881fd-5f97-4024-bde8-4df486c2b0f7 |
| 48 | EXAM-1047 | 201 | 4 | 1 | yes | 609 | 7a4aa3a3-1859-4971-aaca-2e6250fed95c |
| 49 | EXAM-1048 | 201 | 4 | 1 | yes | 654 | f42ffec2-6674-41a9-8a96-75bbf95ba7d4 |
| 50 | EXAM-1049 | 201 | 3 | 0 | no | 90 | a198ed4d-d48a-4315-842c-eba0d4f61aa3 |

Final statuses: {201: 49, 502: 1}
Booking-service calls where a failure could be injected: 195
Failures actually injected: 47 (observed rate 0.241, configured 0.3)
Requests that succeeded only after at least one retry: 30
Requests with at least one retry: 31
p50 response time (nearest-rank, all 50 requests): 626 ms
p95 response time (nearest-rank, all 50 requests): 3663 ms
Slowest / fastest: 4223 ms / 82 ms


**Statistics** (single run; all 50 `POST /exams` responses are included, including the one failure; the percentile method is nearest-rank: the value at position ceil(p/100 x n) of the sorted list, which is the 25th and 48th of 50):

| Metric | Value |
|--------|-------|
| Requests measured | 50 |
| Final statuses | 49 x 201, 1 x 502 |
| **Succeeded only after at least one retry** | **30** |
| Requests that needed a retry at all | 31 (30 succeeded, 1 ended in 502) |
| **p50** response time | **626 ms** |
| **p95** response time | **3663 ms** |
| Failures injected / eligible calls | 47 / 195 = 0.241 (configured 0.3) |

Observations:

- Latency grows in steps with the number of retries, because each retry waits for the backoff first: 19 requests needed no retry (82-380 ms), 21 needed one retry (581-773 ms, the 0.5 s backoff dominates), 6 needed two (1154-1648 ms), 3 needed three (2158-3699 ms) and 1 needed four (4223 ms, spread over two calls). Median p50 (626 ms) therefore sits in the one-retry group, and p95 (3663 ms) is set by the few requests that needed three or more retries.
- Request 15 (`EXAM-1014`) failed all four attempts of one call (3 retries) and correctly ended in **502**, not 409 or 503: the booking service was reachable but kept returning 5xx. Nothing was booked for it, and repeating the request is safe.
- The configured rate is 0.3, but only 47 of 195 eligible calls failed (24%). With 195 trials a result of 0.24 is within normal random variation (standard deviation about 0.033); the seed fixes the sequence, not the exact share.
- The integration-test run repeats this experiment with its own measurements (slightly different numbers, e.g. p50 and p95 in the test output below); the table and statistics above come from the standalone `run_experiment.py` run.

### One complete cross-service trace

Request `0770d499-c193-4bfd-ba23-eebb29577a7f` (exam `EXAM-1000`) failed on its first attempt and succeeded later. These are the real JSON log lines of **both** services for that request ID, sorted by timestamp (each record's `service` field says which service wrote it; the table below the trace explains each step):

```text
{"ts": "2026-12-03T12:47:21.971Z", "level": "WARNING", "service": "booking-service", "event": "failure_injected", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "method": "GET", "path": "/bookings/exam-EXAM-1000", "status_code": 500, "failure_rate": 0.3}
{"ts": "2026-12-03T12:47:21.973Z", "level": "ERROR", "service": "booking-service", "event": "http_request", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "method": "GET", "path": "/bookings/exam-EXAM-1000", "status_code": 500, "duration_ms": 3.8}
{"ts": "2026-12-03T12:47:21.977Z", "level": "WARNING", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "operation": "GET /bookings/exam-EXAM-1000", "attempt_number": 1, "max_attempts": 4, "outcome": "failed", "failure_reason": "upstream_5xx", "upstream_status": 500, "error_type": null, "duration_ms": 18.6}
{"ts": "2026-12-03T12:47:21.983Z", "level": "WARNING", "service": "exam-scheduler", "event": "retry_scheduled", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "operation": "GET /bookings/exam-EXAM-1000", "attempt_number": 1, "next_attempt_number": 2, "failure_reason": "upstream_5xx", "backoff_seconds": 0.5}
{"ts": "2026-12-03T12:47:22.507Z", "level": "INFO", "service": "booking-service", "event": "http_request", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "method": "GET", "path": "/bookings/exam-EXAM-1000", "status_code": 404, "duration_ms": 6.3}
{"ts": "2026-12-03T12:47:22.511Z", "level": "INFO", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "operation": "GET /bookings/exam-EXAM-1000", "attempt_number": 2, "max_attempts": 4, "outcome": "response", "status_code": 404, "duration_ms": 14.1}
{"ts": "2026-12-03T12:47:22.521Z", "level": "INFO", "service": "booking-service", "event": "http_request", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "method": "GET", "path": "/rooms", "status_code": 200, "duration_ms": 6.0}
{"ts": "2026-12-03T12:47:22.524Z", "level": "INFO", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "operation": "GET /rooms", "attempt_number": 1, "max_attempts": 4, "outcome": "response", "status_code": 200, "duration_ms": 13.4}
{"ts": "2026-12-03T12:47:22.542Z", "level": "INFO", "service": "booking-service", "event": "booking_created", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "booking_id": "exam-EXAM-1000", "room_id": "R40a"}
{"ts": "2026-12-03T12:47:22.545Z", "level": "INFO", "service": "booking-service", "event": "http_request", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "method": "PUT", "path": "/bookings/exam-EXAM-1000", "status_code": 201, "duration_ms": 17.2}
{"ts": "2026-12-03T12:47:22.551Z", "level": "INFO", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "operation": "PUT /bookings/exam-EXAM-1000", "attempt_number": 1, "max_attempts": 4, "outcome": "response", "status_code": 201, "duration_ms": 25.9}
{"ts": "2026-12-03T12:47:22.551Z", "level": "INFO", "service": "exam-scheduler", "event": "booking_confirmed", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "exam_id": "EXAM-1000", "booking_id": "exam-EXAM-1000", "room_id": "R40a", "booking_status": 201}
{"ts": "2026-12-03T12:47:22.551Z", "level": "INFO", "service": "exam-scheduler", "event": "exam_result", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "exam_id": "EXAM-1000", "status_code": 201, "attempts_total": 4, "retries_used": 1}
{"ts": "2026-12-03T12:47:22.553Z", "level": "INFO", "service": "exam-scheduler", "event": "http_request", "request_id": "0770d499-c193-4bfd-ba23-eebb29577a7f", "method": "POST", "path": "/exams", "status_code": 201, "duration_ms": 597.1}
```

| Step | Log record |
|------|-----------|
| 1 | Scheduler receives `POST /exams` (its own `http_request` summary is written last, with 201) |
| 2 | Scheduler calls the booking service: `GET /bookings/exam-EXAM-1000` (attempt 1) |
| 3 | Booking service receives it and **injects a failure** (`failure_injected`, HTTP 500) |
| 4 | Scheduler logs `outgoing_attempt` failed with `upstream_5xx` and decides to retry (`retry_scheduled`, `backoff_seconds` 0.5) |
| 5 | After 0.5 s the **same request ID** arrives again (attempt 2): 404 (not booked yet), which is a real answer, not retried |
| 6 | `GET /rooms` returns 200; `PUT /bookings/exam-EXAM-1000` creates the booking (`booking_created`, 201) |
| 7 | Scheduler logs `booking_confirmed`, `exam_result` (4 attempts, 1 retry) and the final `POST /exams` 201 |

**How the request ID helped diagnose the failure.** Searching both logs for this one ID shows: *which service failed* (`booking-service` logged `failure_injected`, not the scheduler); *why the retry happened* (`failure_reason: upstream_5xx`, status 500); *how long the scheduler waited* (`backoff_seconds: 0.5`); *how many attempts were made* (`attempts_total: 4`: two for the lookup, one for rooms, one to book, with `retries_used: 1`); and *that it finally succeeded* (booking created, `exam_result` 201). Without a shared ID, the booking service's 500 could not be matched to the scheduler's retry.

## Automated test results

`python test_observability.py` starts the real services (ports 8004-8031, temporary databases and logs), sends real HTTP requests, parses the real JSON logs, runs the 50-request experiment, and exits with code 0 only if every test passes. It covers: single and multiple validation errors in both services, unified error schema, safe handling of unexpected exceptions (one summary log, no leak), request-ID generation/reuse/replacement/propagation/concurrency, retries on timeout, connection failure and 5xx (with attempt numbers, reasons and backoff in the logs and the same ID on every retry), no retry on 404/409, the six final statuses, idempotent repeats and concurrent duplicates, and the experiment (at least 50 requests, p50/p95, retry-success recount, cross-service trace).

```text
--- Setup: two real services (booking 8005, scheduler 8004) ---
[PASS] Booking service is up
       actual: 200 | expected: 200
[PASS] Scheduler is up
       actual: 200 | expected: 200

--- 1. Validation in the scheduler (single errors) ---
[PASS] invalid exam ID: 422 with exactly one error on 'exam_id'
       actual: (422, ['exam_id']) | expected: (422, ['exam_id'])
[PASS] invalid course code: 422 with exactly one error on 'course_code'
       actual: (422, ['course_code']) | expected: (422, ['course_code'])
[PASS] end hour before start hour: 422 with exactly one error on 'end_hour'
       actual: (422, ['end_hour']) | expected: (422, ['end_hour'])
[PASS] end hour equal to start hour: 422 with exactly one error on 'end_hour'
       actual: (422, ['end_hour']) | expected: (422, ['end_hour'])
[PASS] zero students: 422 with exactly one error on 'num_students'
       actual: (422, ['num_students']) | expected: (422, ['num_students'])
[PASS] 501 students: 422 with exactly one error on 'num_students'
       actual: (422, ['num_students']) | expected: (422, ['num_students'])
[PASS] exam date in the past: 422 with exactly one error on 'date'
       actual: (422, ['date']) | expected: (422, ['date'])
[PASS] start hour before 08:00: 422 with exactly one error on 'start_hour'
       actual: (422, ['start_hour']) | expected: (422, ['start_hour'])
[PASS] end hour after 20:00: 422 with exactly one error on 'end_hour'
       actual: (422, ['end_hour']) | expected: (422, ['end_hour'])
[PASS] missing field (date): 422 with exactly one error on 'date'
       actual: (422, ['date']) | expected: (422, ['date'])
[PASS] wrong type (num_students): 422 with exactly one error on 'num_students'
       actual: (422, ['num_students']) | expected: (422, ['num_students'])
[PASS] Boundary values 1 and 500 students are accepted by validation
       actual: [201] | expected: [201]
[PASS] 500 students passes validation (409: no room that big)
       actual: 409 | expected: 409

--- 2. Multiple validation errors in ONE response ---
[PASS] Five invalid fields -> one 422
       actual: 422 | expected: 422
[PASS] ... response lists all five problems
       actual: (['course_code', 'date', 'end_hour', 'exam_id', 'num_students'], 5) | expected: (['course_code', 'date', 'end_hour', 'exam_id', 'num_students'], 5)
       example response: {"request_id":"1dfa1e6b-c869-4756-b502-1cb144f89018","status":422,"error":"VALIDATION_ERROR","message":"Request validation failed","details":[{"field":"exam_id","message":"Must look like EXAM-001 (EXAM- followed by 3 to 6 digits)"},{"field":"course_code","message":"Must look like BSWE4321 (4 capital letters followed by 4 digits)"},{"field":"date","message":"Exam date must not be in the past"},{"field":"end_hour","message":"end_hour must be greater than start_hour"},{"field":"num_students","message":"Input should be greater than or equal to 1"}]}

--- 3. Validation in the booking service ---
[PASS] Booking service: invalid booking ID in the URL -> 422 on ['booking_id']
       actual: (422, ['booking_id']) | expected: (422, ['booking_id'])
[PASS] Booking service: date in the past -> 422 on ['date']
       actual: (422, ['date']) | expected: (422, ['date'])
[PASS] Booking service: end hour before start hour -> 422 on ['end_hour']
       actual: (422, ['end_hour']) | expected: (422, ['end_hour'])
[PASS] Booking service: start before 08:00 -> 422 on ['start_hour']
       actual: (422, ['start_hour']) | expected: (422, ['start_hour'])
[PASS] Booking service: end after 20:00 -> 422 on ['end_hour']
       actual: (422, ['end_hour']) | expected: (422, ['end_hour'])
[PASS] Booking service: invalid room ID -> 422 on ['room_id']
       actual: (422, ['room_id']) | expected: (422, ['room_id'])
[PASS] Booking service: empty purpose -> 422 on ['purpose']
       actual: (422, ['purpose']) | expected: (422, ['purpose'])
[PASS] Booking service: missing field -> 422 on ['purpose']
       actual: (422, ['purpose']) | expected: (422, ['purpose'])
[PASS] Booking service: four invalid fields -> one 422 listing all
       actual: (422, ['date', 'end_hour', 'purpose', 'room_id']) | expected: (422, ['date', 'end_hour', 'purpose', 'room_id'])
[PASS] Booking service: room capacity 0 -> 422
       actual: (422, ['capacity']) | expected: (422, ['capacity'])
[PASS] Booking service: room capacity 501 -> 422
       actual: (422, ['capacity']) | expected: (422, ['capacity'])

--- 4. Unified error responses ---
[PASS] scheduler 422: same JSON keys, status matches, request_id matches header
       actual: (True, True, True, True) | expected: (True, True, True, True)
[PASS] scheduler 409: same JSON keys, status matches, request_id matches header
       actual: (True, True, True, True) | expected: (True, True, True, True)
[PASS] scheduler 404 (unknown URL): same JSON keys, status matches, request_id matches header
       actual: (True, True, True, True) | expected: (True, True, True, True)
[PASS] booking 404: same JSON keys, status matches, request_id matches header
       actual: (True, True, True, True) | expected: (True, True, True, True)
[PASS] booking 409: same JSON keys, status matches, request_id matches header
       actual: (True, True, True, True) | expected: (True, True, True, True)
[PASS] booking 422: same JSON keys, status matches, request_id matches header
       actual: (True, True, True, True) | expected: (True, True, True, True)
[PASS] Machine-readable error codes
       actual: ['VALIDATION_ERROR', 'NO_ROOM_AVAILABLE', 'NOT_FOUND', 'CONFLICT'] | expected: ['VALIDATION_ERROR', 'NO_ROOM_AVAILABLE', 'NOT_FOUND', 'CONFLICT']

--- 5. Unexpected exceptions are handled safely ---
[PASS] scheduler: crash returns 500 INTERNAL_ERROR in the unified format
       actual: (500, 'INTERNAL_ERROR', True) | expected: (500, 'INTERNAL_ERROR', True)
[PASS] scheduler: response hides the stack trace and internal detail
       actual: (False, False) | expected: (False, False)
[PASS] scheduler: exactly one request-summary log (status 500), error logged once
       actual: (1, 500, 1) | expected: (1, 500, 1)
[PASS] scheduler: the detail is in the log only
       actual: True | expected: True
[PASS] booking: crash returns 500 INTERNAL_ERROR in the unified format
       actual: (500, 'INTERNAL_ERROR', True) | expected: (500, 'INTERNAL_ERROR', True)
[PASS] booking: response hides the stack trace and internal detail
       actual: (False, False) | expected: (False, False)
[PASS] booking: exactly one request-summary log (status 500), error logged once
       actual: (1, 500, 1) | expected: (1, 500, 1)
[PASS] booking: the detail is in the log only
       actual: True | expected: True

--- 6. Request ID: generation, reuse, propagation, concurrency ---
[PASS] No incoming ID: a UUID is generated, returned in header and error body
       actual: (True, True) | expected: (True, True)
[PASS] scheduler: valid incoming ID is reused (header and body)
       actual: ('5324c80f-fdce-4ded-94f9-dbd5dc471a12', '5324c80f-fdce-4ded-94f9-dbd5dc471a12') | expected: ('5324c80f-fdce-4ded-94f9-dbd5dc471a12', '5324c80f-fdce-4ded-94f9-dbd5dc471a12')
[PASS] booking: valid incoming ID is reused (header and body)
       actual: ('5324c80f-fdce-4ded-94f9-dbd5dc471a12', '5324c80f-fdce-4ded-94f9-dbd5dc471a12') | expected: ('5324c80f-fdce-4ded-94f9-dbd5dc471a12', '5324c80f-fdce-4ded-94f9-dbd5dc471a12')
[PASS] Invalid incoming ID 'x' is replaced by a new UUID
       actual: (True, 36) | expected: (True, 36)
[PASS] Invalid incoming ID 'bad id!!' is replaced by a new UUID
       actual: (True, 36) | expected: (True, 36)
[PASS] Invalid incoming ID 'aaaaaaaaaaaa' is replaced by a new UUID
       actual: (True, 36) | expected: (True, 36)
[PASS] POST /exams keeps the caller's request ID
       actual: (201, 'b521eaa0-415e-4695-add7-eb9ea722ccdf') | expected: (201, 'b521eaa0-415e-4695-add7-eb9ea722ccdf')
[PASS] The SAME request ID reached the booking service on all 3 calls
       actual: [('GET', '/bookings/exam-EXAM-2005'), ('GET', '/rooms'), ('PUT', '/bookings/exam-EXAM-2005')] | expected: [('GET', '/bookings/exam-EXAM-2005'), ('GET', '/rooms'), ('PUT', '/bookings/exam-EXAM-2005')]
[PASS] Scheduler logged all 3 outgoing calls under that ID
       actual: 3 | expected: 3
[PASS] 20 concurrent requests: each reply carries its own request ID
       actual: ['537b1b69-7b06-40cb-a437-81134ce18dc7', 'd9e5781e-0971-4de5-bd67-6e829104df60', '9bc41cf9-e376-4a9f-932c-f5b4d33b1355', 'f9be4621-7776-48c3-ae93-b8078f850c29', 'c6187bcd-a211-4f95-aad6-f4a6c79ba0d2', '28cbf889-9140-4448-a499-9cdd251105e2', '567ff83b-7a36-496d-9ac8-fa7a7213cbe8', 'c1ecfcbc-2f99-4600-bab1-19703037ebba', '194022cf-d59c-4da3-a3ef-e6b4dac35f99', '2ee0a970-6bd2-4c89-8083-d72a301dd121', 'a9bbf29c-afce-4a74-bd3b-e0e2d9700498', '05e18535-0909-4b25-976d-035a7a557a77', '5740625a-d0c6-4704-8852-669082f63c38', 'aedfcd03-a7a1-452c-899e-6015293506ed', 'c4b7b4d5-b7b6-4bbb-90a8-47e3e59e2b52', '6a6190cd-5143-42e0-8e58-a8d300686974', '1477024f-dd98-4ed4-89e8-cd9be6b4e072', '01b64d7c-9907-4378-90a5-06ddac79ef5f', 'ee39d531-4452-42d3-a817-160b79852db3', '7ddd71dd-0944-4081-8c13-6bcde2f8633d'] | expected: ['537b1b69-7b06-40cb-a437-81134ce18dc7', 'd9e5781e-0971-4de5-bd67-6e829104df60', '9bc41cf9-e376-4a9f-932c-f5b4d33b1355', 'f9be4621-7776-48c3-ae93-b8078f850c29', 'c6187bcd-a211-4f95-aad6-f4a6c79ba0d2', '28cbf889-9140-4448-a499-9cdd251105e2', '567ff83b-7a36-496d-9ac8-fa7a7213cbe8', 'c1ecfcbc-2f99-4600-bab1-19703037ebba', '194022cf-d59c-4da3-a3ef-e6b4dac35f99', '2ee0a970-6bd2-4c89-8083-d72a301dd121', 'a9bbf29c-afce-4a74-bd3b-e0e2d9700498', '05e18535-0909-4b25-976d-035a7a557a77', '5740625a-d0c6-4704-8852-669082f63c38', 'aedfcd03-a7a1-452c-899e-6015293506ed', 'c4b7b4d5-b7b6-4bbb-90a8-47e3e59e2b52', '6a6190cd-5143-42e0-8e58-a8d300686974', '1477024f-dd98-4ed4-89e8-cd9be6b4e072', '01b64d7c-9907-4378-90a5-06ddac79ef5f', 'ee39d531-4452-42d3-a817-160b79852db3', '7ddd71dd-0944-4081-8c13-6bcde2f8633d']
[PASS] ... all 201
       actual: {201} | expected: {201}
[PASS] ... each ID has exactly one scheduler summary log
       actual: [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1] | expected: [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]
[PASS] ... and its own 3 booking-service requests
       actual: [3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3] | expected: [3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3]
[PASS] ... no ID mixing: every ID's booking calls concern its own exam
       actual: [] | expected: []

--- 7. Scheduling and idempotency ---
[PASS] Successful exam -> 201, smallest suitable room R40a, stable booking ID
       actual: (201, 'R40a', 'exam-EXAM-2026') | expected: (201, 'R40a', 'exam-EXAM-2026')
[PASS] Identical repeat -> 200 with the same booking
       actual: (200, 'exam-EXAM-2026') | expected: (200, 'exam-EXAM-2026')
[PASS] ... no second booking created
       actual: (1, 23) | expected: (1, 23)
[PASS] Same exam ID with different details -> 409 EXAM_ID_CONFLICT
       actual: (409, 'EXAM_ID_CONFLICT') | expected: (409, 'EXAM_ID_CONFLICT')
[PASS] Occupied room is skipped: 2nd exam in the same slot -> R40b
       actual: ['R40a', 'R40b'] | expected: ['R40a', 'R40b']
[PASS] Larger free room used when smaller ones are taken -> R100
       actual: 'R100' | expected: 'R100'
[PASS] No free suitable room -> 409 NO_ROOM_AVAILABLE, no booking created
       actual: (409, 'NO_ROOM_AVAILABLE', 0) | expected: (409, 'NO_ROOM_AVAILABLE', 0)
[PASS] 10 concurrent identical requests: one 201, nine 200
       actual: [200, 200, 200, 200, 200, 200, 200, 200, 200, 201] | expected: [200, 200, 200, 200, 200, 200, 200, 200, 200, 201]
[PASS] ... exactly one booking
       actual: 1 | expected: 1

--- 8. Retry policy, final statuses 502 / 503 / 504 ---
[PASS] Final-status policy table
       actual: {'timeout': 504, 'connection_error': 503, 'upstream_5xx': 502} | expected: {'timeout': 504, 'connection_error': 503, 'upstream_5xx': 502}
[PASS] Classification: read timeout -> timeout; connect timeout / connect error -> connection_error
       actual: ['timeout', 'connection_error', 'connection_error'] | expected: ['timeout', 'connection_error', 'connection_error']
[PASS] Backoff intervals for base 0.5 s
       actual: [0.5, 1.0, 2.0] | expected: [0.5, 1.0, 2.0]
[PASS] Upstream 5xx on every attempt -> 502 UPSTREAM_ERROR
       actual: (502, 'UPSTREAM_ERROR') | expected: (502, 'UPSTREAM_ERROR')
[PASS] ... upstream internals are not exposed
       actual: False | expected: False
[PASS] ... 5xx was retried: attempts 1 and 2 logged with reason upstream_5xx and backoff 0.1/0.2
       actual: [(1, 'upstream_5xx', 0.1), (2, 'upstream_5xx', 0.2)] | expected: [(1, 'upstream_5xx', 0.1), (2, 'upstream_5xx', 0.2)]
[PASS] ... 3 attempts in total (1 + MAX_RETRIES=2)
       actual: 3 | expected: 3
[PASS] ... the booking service saw the SAME request ID on every retry (3 injected failures)
       actual: (3, 3) | expected: (3, 3)
[PASS] ... no booking was created
       actual: 0 | expected: 0
[PASS] Connection failure on every attempt -> 503 SERVICE_UNAVAILABLE
       actual: (503, 'SERVICE_UNAVAILABLE') | expected: (503, 'SERVICE_UNAVAILABLE')
[PASS] ... connection failure was retried (reason connection_error, attempts 1 and 2)
       actual: [(1, 'connection_error'), (2, 'connection_error')] | expected: [(1, 'connection_error'), (2, 'connection_error')]
[PASS] Timeout on every attempt -> 504 UPSTREAM_TIMEOUT
       actual: (504, 'UPSTREAM_TIMEOUT') | expected: (504, 'UPSTREAM_TIMEOUT')
[PASS] ... timeout was retried (reason timeout, attempt 1)
       actual: [(1, 'timeout')] | expected: [(1, 'timeout')]
[PASS] ... timeouts logged as failed outgoing attempts (ReadTimeout)
       actual: ['ReadTimeout', 'ReadTimeout'] | expected: ['ReadTimeout', 'ReadTimeout']
[PASS] HTTP 404 from the booking service is NOT retried (PUT sent once, no retry events)
       actual: ([1], 0) | expected: ([1], 0)
[PASS] ... result is 409 NO_ROOM_AVAILABLE (not 503)
       actual: (409, 'NO_ROOM_AVAILABLE') | expected: (409, 'NO_ROOM_AVAILABLE')
[PASS] HTTP 409 from the booking service is NOT retried (PUT sent once, no retry events)
       actual: ([1], 0) | expected: ([1], 0)
[PASS] ... result is 409 NO_ROOM_AVAILABLE (not 503)
       actual: (409, 'NO_ROOM_AVAILABLE') | expected: (409, 'NO_ROOM_AVAILABLE')

--- 9. Experiment: 50 requests, failure rate 0.3 ---
[PASS] At least 50 requests were sent and measured
       actual: True | expected: True
[PASS] Failure rate configured at 0.3
       actual: 0.3 | expected: 0.3
[PASS] Observed injection rate is close to 0.3 (47/195 = 0.241)
       actual: True | expected: True
[PASS] p50 and p95 follow the nearest-rank method (50th and 48th of 50 values)
       actual: (619.6527000283822, 3651.9644000800326) | expected: (619.6527000283822, 3651.9644000800326)
[PASS] p95 >= p50
       actual: True | expected: True
[PASS] Retry-success count matches the logs (independent recount)
       actual: 30 | expected: 30
[PASS] At least one request succeeded only after a retry
       actual: True | expected: True
[PASS] Every measured request ID appears in both services' logs
       actual: True | expected: True
[PASS] All request IDs are unique
       actual: 50 | expected: 50
[PASS] A request that failed first and succeeded later was found
       actual: True | expected: True
[PASS] Trace: every record carries the same request ID
       actual: {'8a609a33-7014-41ab-87c3-0d20fb6c9641'} | expected: {'8a609a33-7014-41ab-87c3-0d20fb6c9641'}
[PASS] Trace: both services appear
       actual: {'booking-service', 'exam-scheduler'} | expected: {'booking-service', 'exam-scheduler'}
[PASS] Trace contains: injected failure, retry decision with backoff, booking created, final 201
       actual: True | expected: True
[PASS] Trace: every attempt reached the booking service (attempts == booking requests)
       actual: (4, True) | expected: (4, True)

--- Six tested outcomes (actual statuses from this run) ---
| Scenario | Situation | Expected Status | Actual Status | What the Exams Office Should Do Next |
|----------|-----------|-----------------|---------------|--------------------------------------|
| 201 Created | Valid exam, free room | 201 | 201 | Confirm the exam schedule and tell the lecturer the room. |
| 409 Conflict | Two 90-student exams in the same slot (only R100 is big enough) | 409 | 409 | Choose another time or arrange extra capacity. |
| 422 Unprocessable Content | Five invalid fields in one request | 422 | 422 | Correct every field listed in the error details and resubmit. |
| 502 Bad Gateway | Booking service returns HTTP 500 on every attempt | 502 | 502 | Report the persistent upstream error to IT with the request ID. |
| 503 Service Unavailable | Booking service not running | 503 | 503 | Retry later when the booking service is reachable (the retry is safe). |
| 504 Gateway Timeout | Booking service replies too slowly | 504 | 504 | Retry later, or ask IT to investigate the slow booking service. |

Total tests: 98 | Passed: 98 | Failed: 0
```

## Assumptions and limitations

- Retry safety is an **idempotent booking effect** for one SQLite database file (same as Lab 3); it is not general exactly-once distributed execution. Separate databases per server would not share bookings.
- Failures are injected before any state change; a failure *after* a successful write (a lost reply) is covered by the stable booking ID, as shown in Lab 3 with the delay experiments.
- On Windows, connecting to a port where nothing listens is reported as `ConnectTimeout`; it is classified as a **connection error** (503). Only read/write/pool timeouts count as **timeouts** (504).
- If different attempts of one call fail in different ways, the last attempt decides the final status (documented policy above).
- The failure rate is random with a fixed seed: the observed rate in a 195-call run was 0.241, not exactly 0.3.
- `X-Request-ID` values are not authenticated; a client can choose its own (valid) ID.
- Logs go to stdout; no log shipping or dashboards were built. Log files are excluded from Git.
- The experiment measures one run on one machine; exact milliseconds vary between runs.
