# Lab Assignment 5: A Safe Client for the Exams Office

**Course:** Distributed Systems Lab (BSWE4123) - University of Palestine
**Student:** Hamza Ezzeldeen Mustafa Elkhatib
**Student ID:** 120231615

## 1. Project overview

Lab 4 gave us an observable Exam Scheduler. Lab 5 adds the missing piece for the people who actually use it: a **command-line client for the Exams Office** that can never book an exam twice, even when the network drops a reply, the client is killed halfway through a batch, or the scheduler loses its answer.

Three ideas make this safe:

1. **Idempotency-Key** on `POST /exams`: the scheduler saves the outcome of each key in SQLite. The same key with the same request replays the saved answer; it never books again.
2. **A client that retries safely**: one key and one request ID per logical operation, reused on every retry. A reply that never arrives is reported as `unknown` - never as success or failure.
3. **One logging convention** in the client and both services, so a single request ID shows the whole story across all three components.

> The assignment PDF `BSWE4123_Lab_Assignment5.pdf` was not available in my workspace, so I followed the written requirements I was given. I did not read the PDF.

## 2. Architecture

```
 exams.py (CLI)  --->  Exam Scheduler (8004)  --->  Room Booking Service (8005)
 - validates input     - Idempotency-Key store       - rooms + bookings in SQLite
 - one key + one       (SQLite, scheduler.db)        - atomic conflict check
   request ID per      - room selection + retries    - delay / failure injection
   operation           - lost-reply test mode
 - retries safely      - JSON logs                   - JSON logs
 - JSON logs
```

| Component | File | Port | Storage |
|---|---|---|---|
| Exams CLI client | `exams.py` | - | none (writes JSON logs on request) |
| Exam Scheduler | `scheduler_service.py` | 8004 | `scheduler.db` (idempotency results) |
| Room Booking Service | `booking_service.py` | 8005 | `booking.db` (rooms, bookings) |

The CLI only talks to the scheduler. The scheduler is the only component that talks to the Room Booking Service, which stays the authority on what is booked.

## 3. Technologies

Python 3.14, FastAPI, Pydantic v2, Uvicorn, HTTPX, SQLite (`sqlite3` from the standard library), `argparse`.

## 4. Project structure

```
lab5-assignment/
  exams.py               CLI client (rooms | schedule | show | schedule-batch)
  scheduler_service.py   Exam Scheduler: Idempotency-Key, lost-reply mode, GET /rooms, GET /exams/{id}
  booking_service.py     Room Booking Service (Lab 4 API, log fields extended)
  observability.py       shared JSON logging, request ID, unified errors
  harness.py             starts/stops the real services for tests and experiments
  run_experiments.py     E0 baseline, E1 interrupt+resume, E2 lost first replies
  test_client.py         integration tests (real services, real CLI processes)
  exams_sample.csv       32 valid exams for the batch experiments
  exams_with_errors.csv  6 rows with deliberate problems (rejection demo)
  experiment_output.txt  real output of run_experiments.py
  test_output.txt        real output of test_client.py
  requirements.txt  .gitignore  README.md
```

Labs 1-4 are untouched. Lab 5 reuses their design (Lab 4 `observability.py`, booking service, retry and backoff logic) as copies inside this folder.

## 5. Installation (Windows PowerShell)

```powershell
cd D:\Projects\bswe4123-labs\lab5-assignment
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## 6. Running the services

Open two PowerShell windows in `lab5-assignment` (with the venv active).

**Room Booking Service (port 8005):**

```powershell
$env:BOOKING_DB_PATH = "booking.db"
python -m uvicorn booking_service:app --port 8005
```

Create the rooms once (the `R20`/`R40a`/`R40b`/`R100` rooms used by the sample data):

```powershell
python -c "import harness; harness.seed_rooms()"
```

**Exam Scheduler (port 8004):**

```powershell
$env:SCHEDULER_DB_PATH = "scheduler.db"
$env:ROOM_BOOKING_SERVICE_URL = "http://127.0.0.1:8005"
$env:REQUEST_TIMEOUT_SECONDS = "1.0"
$env:MAX_RETRIES = "3"
python -m uvicorn scheduler_service:app --port 8004
```

Both services print one JSON log line per event to their console. Delete `booking.db` and `scheduler.db` to start from scratch (they are git-ignored).

### Environment variables

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `BOOKING_DB_PATH` | booking | `bookings.db` | SQLite file with rooms and bookings |
| `BOOKING_SERVICE_DELAY_SECONDS` | booking | `0` | artificial delay (from Lab 3/4) |
| `BOOKING_FAILURE_RATE` | booking | `0` | injected HTTP 500 rate (from Lab 4) |
| `SCHEDULER_DB_PATH` | scheduler | `scheduler.db` | SQLite file with saved idempotency results |
| `ROOM_BOOKING_SERVICE_URL` | scheduler | `http://127.0.0.1:8005` | where the booking service is |
| `REQUEST_TIMEOUT_SECONDS` | scheduler | `1.0` | timeout per call to the booking service |
| `MAX_RETRIES` | scheduler | `3` | extra attempts after the first (0-10) |
| `BACKOFF_BASE_SECONDS` | scheduler | `0.5` | first backoff, doubled each retry |
| `LOSE_FIRST_REPLY_PERCENT` | scheduler | `0` | % of keys whose first reply is lost (test mode, **off by default**) |
| `LOSE_REPLY_HOLD_SECONDS` | scheduler | `10` | how long a "lost" reply is withheld |
| `IDEMPOTENCY_WAIT_SECONDS` | scheduler | `15` | how long a duplicate waits for a running original |
| `IDEMPOTENCY_STALE_SECONDS` | scheduler | `30` | age after which an unfinished claim is taken over |
| `SCHEDULER_URL` | client | `http://127.0.0.1:8004` | scheduler address |
| `EXAMS_TIMEOUT` | client | `2.0` | seconds per HTTP attempt |
| `EXAMS_MAX_RETRIES` | client | `3` | extra attempts after the first |
| `EXAMS_BACKOFF` | client | `0.5` | first backoff, doubled each retry |
| `EXAMS_LOG_FILE` | client | none | append JSON log lines to this file |

`GET /config` on the scheduler shows the active values:

```json
{
  "room_booking_service_url": "http://127.0.0.1:8005",
  "request_timeout_seconds": 1.0,
  "max_retries": 3,
  "backoff_base_seconds": 0.5,
  "lose_first_reply_percent": 0
}
```

## 7. The CLI

```powershell
python exams.py rooms
python exams.py schedule --exam-id EXAM-001 --course BSWE4321 --date 2027-01-15 --start 10 --end 12 --students 40
python exams.py show EXAM-001
python exams.py schedule-batch exams_sample.csv
```

Options before the command: `--scheduler-url`, `--timeout`, `--max-retries`, `--backoff`, `--log-file` (JSON logs) and `--verbose` (JSON logs to stderr). `schedule` also accepts `--idempotency-key` (default `lab5-exam-<EXAM-ID>`), `--no-idempotency-key` and `--no-client-validation`.

**Outcomes printed for every exam**

| Outcome | Meaning |
|---|---|
| `NEW` | this run created the booking (also when a lost reply was recovered by a retry) |
| `REPLAYED` | the exam was already scheduled; the saved answer was returned, nothing was booked |
| `REJECTED` | a definitive refusal (invalid input, no free room, key reused...) |
| `UNKNOWN` | no definitive reply arrived - the exam may or may not be scheduled |

**Exit codes:** `0` all fine, `1` a rejection or unknown exam ID, `2` invalid input / CSV / arguments, `3` at least one unknown outcome.

Real output (services started as above, with fresh databases):

```text
> python exams.py rooms
ROOM     BUILDING             CAPACITY
R20      Building A           20
R40a     Building B           40
R40b     Building B           40
R100     Main Hall            100
4 rooms (request_id=c2df771c-f697-4d06-91e9-32737e7390bf)
(exit code 0)

> python exams.py schedule --exam-id EXAM-001 --course BSWE4321 --date 2027-01-15 --start 10 --end 12 --students 40
EXAM-001    NEW       http=201 request_id=86082fd7-f30d-43a4-9604-5bc1eae91356 key=lab5-exam-EXAM-001 attempts=1 time=70ms room=R40a
(exit code 0)

> python exams.py schedule --exam-id EXAM-001 --course BSWE4321 --date 2027-01-15 --start 10 --end 12 --students 40   (run again)
EXAM-001    REPLAYED  http=201 request_id=27601b97-dc27-4770-8c0c-60336cdd833d key=lab5-exam-EXAM-001 attempts=1 time=17ms room=R40a
(exit code 0)

> python exams.py show EXAM-001
EXAM-001    SCHEDULED http=200 request_id=43e0d7b3-a0c5-4adb-9f21-e48d67cef901
    course=BSWE4321 date=2027-01-15 10:00-12:00 students=40 room=R40a booking=exam-EXAM-001
(exit code 0)

> python exams.py show EXAM-777
EXAM-777    NOT FOUND/REJECTED http=404 request_id=de588501-3aaa-44d3-9efe-e01a083f82a4
    EXAM_NOT_FOUND: Exam 'EXAM-777' is not scheduled
(exit code 1)

> python exams.py schedule --exam-id bad --course x1 --date 2020-01-01 --start 12 --end 10 --students 0
bad         REJECTED  http=-   request_id=164d9621-847e-44a4-88d6-bddd0da31bca (not sent: invalid input)
    - exam_id: Must look like EXAM-001 (EXAM- followed by 3 to 6 digits)
    - course_code: Must look like BSWE4321 (4 capital letters followed by 4 digits)
    - date: Exam date must not be in the past
    - end_hour: end_hour must be greater than start_hour
    - num_students: Must be between 1 and 500
(exit code 2)

> python exams.py schedule-batch exams_with_errors.csv
Scheduling 6 exams from D:\Projects\bswe4123-labs\lab5-assignment\exams_with_errors.csv
EXAM-201    NEW       http=201 request_id=e5af24ba-384b-4e3b-959e-db38a861e107 key=lab5-exam-EXAM-201 attempts=1 time=79ms room=R40a
bad         REJECTED  http=-   request_id=343de03a-e812-460e-b298-ac4272b0b37f (not sent: invalid input)
    - exam_id: Must look like EXAM-001 (EXAM- followed by 3 to 6 digits)
    - course_code: Must look like BSWE4321 (4 capital letters followed by 4 digits)
    - date: Exam date must not be in the past
    - end_hour: end_hour must be greater than start_hour
    - num_students: Must be between 1 and 500
EXAM-202    NEW       http=201 request_id=ffb6727f-66b0-46a8-a68a-431676ca5f82 key=lab5-exam-EXAM-202 attempts=1 time=78ms room=R100
EXAM-203    REJECTED  http=409 request_id=3b3c0243-24e7-4672-8c8e-d6b1a9b4f3fb key=lab5-exam-EXAM-203 attempts=1 time=103ms
    NO_ROOM_AVAILABLE: No free room large enough for this date and time
EXAM-201    SKIPPED   (line 6: duplicate exam ID, DIFFERENT from an earlier row; the first row wins and this one is rejected)
EXAM-204    NEW       http=201 request_id=20254716-dc01-403d-be13-67e7325d05a1 key=lab5-exam-EXAM-204 attempts=1 time=75ms room=R40a

Summary (final outcome per exam in this run): total=6 new=3 (of which recovered after a lost reply=0) replayed=0 rejected=3 unknown=0 skipped-duplicates=1
(exit code 1)

> (scheduler unreachable) python exams.py --scheduler-url http://127.0.0.1:8999 --timeout 0.5 --max-retries 1 schedule --exam-id EXAM-001 --course BSWE4321 --date 2027-01-15 --start 10 --end 12 --students 40
EXAM-001    UNKNOWN   http=-   request_id=2e9b3d92-2a1d-4b4d-be04-b6c227bf8dc2 key=lab5-exam-EXAM-001 attempts=2 time=1238ms reason=timeout (no definitive reply: the exam may or may not be scheduled; rerun the same command to find out)
(exit code 3)
```

### CSV format

`exams_sample.csv` must have exactly this header, one exam per row:

```csv
exam_id,course_code,date,start_hour,end_hour,num_students
EXAM-101,BSWE4101,2027-01-10,8,10,15
EXAM-102,BSWE4101,2027-01-10,8,10,30
```

The sample has **32 valid, unique exams** on 8 future dates. On each date four exams share one time slot and need 15, 30, 30 and 90 seats, so they land in `R20`, `R40a`, `R40b` and `R100` and never clash. The file is deterministic - rerunning it always produces the same requests.

**Batch policy:** rows are processed in file order. A rejected, invalid or unknown exam never stops the batch, because the exams are independent; every row gets a printed result and the end of the run shows a summary. A wrong header/unreadable file stops everything with exit code 2 before anything is sent. A duplicate exam ID is skipped and reported; if its other fields differ it also counts as rejected (the first row wins). Only Ctrl+C stops a batch early, and re-running the same file is always safe.

## 8. Idempotency-Key design

* **Key per operation.** The client derives the key from the exam ID: `lab5-exam-<EXAM-ID>`. Same exam, same key - never random.
* **Saved result.** The scheduler stores in SQLite: the key, a SHA-256 *fingerprint* of the canonical request, the state (`in_progress` / `done`), the exam and booking IDs, the saved status code and response body, and the original request ID.
* **Canonical comparison.** The fingerprint is computed from the *validated* exam model (`sort_keys`, no whitespace), so key order, spacing and number formatting in the raw JSON do not matter.

| Situation | Result |
|---|---|
| new key + valid body | the exam is scheduled, the answer is saved, `201`, header `Idempotency-Replayed: false` |
| same key + same body | the **saved answer** is returned (`Idempotency-Replayed: true`, `Idempotency-Original-Request-Id`), no booking, same room |
| same key + different body | `422 IDEMPOTENCY_KEY_REUSED`: "This Idempotency-Key was already used with a different request body. Use a new key for a different operation." |
| key running right now (concurrent duplicate) | the duplicate waits for the original and gets its saved answer; after 15 s it gets `409 REQUEST_IN_PROGRESS` |
| scheduler crashed during the original | the claim is taken over after 30 s; the stable booking ID `exam-<ID>` still prevents a second booking |
| upstream failure (502/503/504) | not saved (the outcome is unknown); the next attempt with the same key re-executes safely |
| definitive answers (201, 200, 409) | saved and replayed, so a replayed rejection stays a rejection |

A claim is made inside a `BEGIN IMMEDIATE` SQLite transaction with a primary key on the key, so only one request can become the owner. The booking itself is still protected by the stable booking ID and the booking service's atomic conflict check.

**Idempotency-Key vs X-Request-ID.** The *Idempotency-Key* answers "is this the same operation?" - it is what prevents a second effect. The *X-Request-ID* answers "which request is this?" - it only correlates log lines. A request ID never replaces a key: replaying a saved answer needs the key, tracing needs the request ID. The client sends both and keeps both unchanged on every retry; the scheduler forwards both to the booking service.

## 9. Client retry policy and the `unknown` outcome

* HTTPX with configurable timeout, retries and backoff (`--timeout 2.0 --max-retries 3 --backoff 0.5`: waits 0.5 s, 1 s, 2 s).
* Retried: timeouts, connection errors and HTTP 5xx. Never retried: 4xx (validation, 404, 409, key reuse).
* **A POST is retried only when it carries an Idempotency-Key**; without a key (`--no-idempotency-key`) one attempt is made and the retry is logged as skipped.
* The same key and the same request ID are used on every attempt. A new key is never generated after a timeout.
* If no definitive reply arrives, the client prints **`UNKNOWN`** and exits with code 3. It does not say "failed": the booking may exist. Rerunning the same command asks the scheduler for the saved answer and settles it (see the lost-reply experiment).
* A 5xx after the last retry is also `UNKNOWN`, not a rejection.

## 10. Lost-first-reply test mode

`LOSE_FIRST_REPLY_PERCENT` (default 0 = off) makes the scheduler lose the **first** reply of some keys *after* everything is committed:

1. the booking is created in the booking service,
2. the result is saved in `scheduler.db`,
3. only then the reply is withheld for `LOSE_REPLY_HOLD_SECONDS` (longer than the client timeout), so the client times out.

Which keys are affected is deterministic (`sha256(key) mod 100 < percent`), and a key's reply is lost **at most once** (an atomic `reply_lost` flag in the database), so the retry always gets the saved answer. The log line `reply_lost_simulated` is written at the moment the reply is withheld, and the withheld time is excluded from the scheduler's latency measurement.

## 11. Experiments

All experiments run real processes: the CLI as a subprocess, both services via Uvicorn, fresh databases for every experiment. Reproduce everything with:

```powershell
python run_experiments.py
```

Settings: client timeout 1.0 s, 3 retries, backoff 0.5 s; scheduler to booking timeout 1.0 s, 3 retries. **Counts are the final outcome per exam in a client run** (one per exam), not HTTP calls. A replay is never counted as a new booking; "recovered" is a subset of `new`.

### Real output (`experiment_output.txt`)

```text
CSV: exams_sample.csv, 32 exams. Client timeout 1.0 s, 3 retries, backoff 0.5 s. Counts are FINAL OUTCOMES PER EXAM (one per exam per client run), not HTTP calls.

=== E0 baseline (no faults) ===
exit code 0; final outcomes: {'new': 32, 'recovered': 0, 'replayed': 0, 'rejected': 0, 'unknown': 0}
authoritative state: {'bookings': 32, 'distinct_exams': 32, 'max_bookings_per_exam': 1, 'saved_idempotency_results': 32}
| Layer and unit | Samples | p50 (ms) | p95 (ms) |
|---|---|---|---|
| Client (exams.py, per exam, incl. retries/backoff) | 32 | 74.1 | 116.0 |
| Exam Scheduler (POST /exams, per exam, summed over its HTTP attempts) | 32 | 70.8 | 112.5 |
| Room Booking Service (per exam, summed; replays have none) | 32 | 25.4 | 36.1 |
| Exam Scheduler, per HTTP attempt | 32 | 70.8 | 112.5 |
| Room Booking Service, per HTTP attempt | 112 | 6.0 | 15.7 |

=== E1 interrupt and resume ===
Run 1: CLI process killed after 16 exams had printed a result (of 32). Bookings existing after the kill: 17 (difference = requests that were in flight and still completed on the server).
Run 1 outcomes: {'new': 16, 'recovered': 0, 'replayed': 0, 'rejected': 0, 'unknown': 0}
Run 2 (same file, same keys) exit 0; outcomes: {'new': 15, 'recovered': 0, 'replayed': 17, 'rejected': 0, 'unknown': 0}
authoritative state after resume: {'bookings': 32, 'distinct_exams': 32, 'max_bookings_per_exam': 1, 'saved_idempotency_results': 32}

=== E2 lost first replies (scheduler withholds 6 s, LOSE_FIRST_REPLY_PERCENT=50) ===
exit code 0; final outcomes: {'new': 32, 'recovered': 9, 'replayed': 0, 'rejected': 0, 'unknown': 0}
replies lost after commit (scheduler events reply_lost_simulated): 9
authoritative state: {'bookings': 32, 'distinct_exams': 32, 'max_bookings_per_exam': 1, 'saved_idempotency_results': 32}
| Layer and unit | Samples | p50 (ms) | p95 (ms) |
|---|---|---|---|
| Client (exams.py, per exam, incl. retries/backoff) | 32 | 90.4 | 1535.9 |
| Exam Scheduler (POST /exams, per exam, summed over its HTTP attempts) | 32 | 87.6 | 125.5 |
| Room Booking Service (per exam, summed; replays have none) | 32 | 25.9 | 40.2 |
| Exam Scheduler, per HTTP attempt | 41 | 76.9 | 116.6 |
| Room Booking Service, per HTTP attempt | 112 | 6.3 | 15.3 |
```

### E1 - batch interruption and resume

The client process is started on `exams_sample.csv` and **killed (`Popen.kill()`, real process termination)** as soon as 16 of 32 results were written to its log. Then the *same* command is run again.

* Run 1 printed results for 16 exams; the authoritative booking service held 17 bookings after the kill (one request was in flight and still completed on the server - exactly the case idempotency is for).
* Run 2: all 17 existing bookings were **replayed** and the other 15 exams were **scheduled as new**.
* Afterwards: 32 bookings, 32 distinct exams, **at most 1 booking per exam**.

### E2 - lost first replies

With `LOSE_FIRST_REPLY_PERCENT=50` and a 6 s hold, 9 of the 32 first replies were lost after the booking and the saved result existed. The client timed out on each, retried with the same key and request ID, received the saved answer, and printed `NEW ... recovered after a lost reply`. Final: 32 new (9 of them recovered), 0 replayed, 0 rejected, **0 unknown**, 32 bookings, **max 1 per exam** (read from the booking service) and 32 saved idempotency results.

(The `unknown` outcome itself is shown in the CLI examples above and tested with `--max-retries 0`: the client prints `UNKNOWN` and exits with 3, the booking exists, and rerunning the command returns `REPLAYED`.)

## 12. Consistent JSON logging

The client and both services use the same one-line JSON format and common field names:

`timestamp`, `level`, `service` (`exams-cli`, `exam-scheduler`, `booking-service`), `event`, `request_id`, `operation`, `exam_id`, `status_code`, `duration_ms`, `attempt_number`, `outcome` (plus `idempotency_key`, `failure_reason`, `backoff_seconds` where relevant).

Each service writes one `http_request` summary per request; the client writes a `client_attempt` per HTTP attempt and one `operation_result` per exam. `request_id` is created by the client, sent as `X-Request-ID`, forwarded by the scheduler to the booking service and stays the same on every retry. Log files are written outside the repository during the experiments and are git-ignored.

## 13. Latency at three layers (p50 / p95)

Measured during E0 (no faults) and E2 (lost replies) - the full tables with sample counts are in the real output above. The unit is the **logical exam operation** (one CLI run for one exam, identified by its request ID); per-HTTP-attempt rows are given as a second view. Percentiles use the **nearest-rank** method (`sorted[ceil(p/100 * n) - 1]`).

| Layer (per exam) | E0 p50 / p95 (ms) | E2 p50 / p95 (ms) |
|---|---|---|
| Client - `operation_result.duration_ms` | 74.1 / 116.0 | 90.4 / 1535.9 |
| Exam Scheduler - `POST /exams` handling | 70.8 / 112.5 | 87.6 / 125.5 |
| Room Booking Service - its requests for that exam | 25.4 / 36.1 | 25.9 / 40.2 |

Aggregation rules:

* **Client**: elapsed time seen by `exams.py` for the whole operation, including network, every retry and every backoff wait.
* **Scheduler**: the sum of its `POST /exams` processing times that carry the operation's request ID (a lost-reply exam has two: the original and the replay). The artificially withheld reply time is **not** counted.
* **Booking Service**: the sum of its request times for that request ID (GET booking, GET rooms, PUT booking, plus a conflict re-check when a room was taken). **An operation answered by an idempotent replay never calls the booking service and therefore has no booking sample** - nothing is invented for it.
* All 32 operations of each run are included (none failed or was unknown in these runs). Samples: client 32, scheduler 32, booking 32 per run.
* p95 >= p50 holds for every row (checked by the tests).

Why the layers differ: the client includes the scheduler plus the network, process start-up work of the HTTP stack and, in E2, the 1 s timeout and 0.5 s backoff of the 9 lost replies - that is why the client p95 in E2 is more than a second while the scheduler p95 stays near its E0 value. The scheduler contains its own work plus the booking-service round trips, so it is always larger than the booking layer. The booking service measures only its request handling, which is just a few milliseconds per call (see the per-attempt rows).

## 14. Real trace of one lost first reply

Exam `EXAM-109`, key `lab5-exam-EXAM-109`, request ID `1573b520-1d9e-44a3-8a27-a677981ccb47`. All lines come from the real logs of the three components, merged and sorted by timestamp (full lines in `experiment_output.txt`):

```text
{"timestamp": "2026-12-14T14:06:09.038Z", "level": "INFO", "service": "booking-service", "event": "http_request", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "GET /bookings/exam-EXAM-109", "method": "GET", "path": "/bookings/exam-EXAM-109", "status_code": 404, "duration_ms": 6.5, "outcome": "rejected"}
{"timestamp": "2026-12-14T14:06:09.041Z", "level": "INFO", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "GET /bookings/exam-EXAM-109", "attempt_number": 1, "max_attempts": 4, "outcome": "response", "status_code": 404, "duration_ms": 13.6}
{"timestamp": "2026-12-14T14:06:09.047Z", "level": "INFO", "service": "booking-service", "event": "http_request", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "idempotency_key": "lab5-exam-EXAM-109", "operation": "GET /rooms", "method": "GET", "path": "/rooms", "status_code": 200, "duration_ms": 3.7, "outcome": "success"}
{"timestamp": "2026-12-14T14:06:09.050Z", "level": "INFO", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "GET /rooms", "attempt_number": 1, "max_attempts": 4, "outcome": "response", "status_code": 200, "duration_ms": 9.5}
{"timestamp": "2026-12-14T14:06:09.064Z", "level": "INFO", "service": "booking-service", "event": "booking_created", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "booking_id": "exam-EXAM-109", "room_id": "R20"}
{"timestamp": "2026-12-14T14:06:09.067Z", "level": "INFO", "service": "booking-service", "event": "http_request", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "PUT /bookings/exam-EXAM-109", "method": "PUT", "path": "/bookings/exam-EXAM-109", "status_code": 201, "duration_ms": 13.1, "outcome": "success"}
{"timestamp": "2026-12-14T14:06:09.070Z", "level": "INFO", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "PUT /bookings/exam-EXAM-109", "attempt_number": 1, "max_attempts": 4, "outcome": "response", "status_code": 201, "duration_ms": 19.2}
{"timestamp": "2026-12-14T14:06:09.070Z", "level": "INFO", "service": "exam-scheduler", "event": "booking_confirmed", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "PUT /bookings", "booking_id": "exam-EXAM-109", "room_id": "R20", "status_code": 201, "outcome": "booked"}
{"timestamp": "2026-12-14T14:06:09.070Z", "level": "INFO", "service": "exam-scheduler", "event": "exam_result", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "status_code": 201, "outcome": "success", "attempts_total": 3, "retries_used": 0}
{"timestamp": "2026-12-14T14:06:09.081Z", "level": "INFO", "service": "exam-scheduler", "event": "idempotency_saved", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "outcome": "saved", "status_code": 201, "booking_id": "exam-EXAM-109"}
{"timestamp": "2026-12-14T14:06:09.092Z", "level": "WARNING", "service": "exam-scheduler", "event": "reply_lost_simulated", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "outcome": "reply_withheld", "status_code": 201, "hold_seconds": 6.0}
{"timestamp": "2026-12-14T14:06:10.016Z", "level": "WARNING", "service": "exams-cli", "event": "client_attempt", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "attempt_number": 1, "max_attempts": 4, "duration_ms": 1002.2, "outcome": "failed", "failure_reason": "timeout", "status_code": null, "error_type": "ReadTimeout"}
{"timestamp": "2026-12-14T14:06:10.016Z", "level": "WARNING", "service": "exams-cli", "event": "retry_scheduled", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "attempt_number": 1, "next_attempt_number": 2, "failure_reason": "timeout", "backoff_seconds": 0.5}
{"timestamp": "2026-12-14T14:06:10.524Z", "level": "INFO", "service": "exam-scheduler", "event": "idempotency_replay", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "outcome": "replayed", "status_code": 201, "booking_id": "exam-EXAM-109", "original_request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47"}
{"timestamp": "2026-12-14T14:06:10.525Z", "level": "INFO", "service": "exam-scheduler", "event": "http_request", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "method": "POST", "path": "/exams", "status_code": 201, "duration_ms": 5.5, "outcome": "success"}
{"timestamp": "2026-12-14T14:06:10.526Z", "level": "INFO", "service": "exams-cli", "event": "client_attempt", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "attempt_number": 2, "max_attempts": 4, "status_code": 201, "duration_ms": 9.8, "outcome": "response"}
{"timestamp": "2026-12-14T14:06:10.527Z", "level": "INFO", "service": "exams-cli", "event": "operation_result", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "status_code": 201, "outcome": "new", "recovered": true, "duration_ms": 1513.0, "attempts": 2, "room_id": "R20"}
{"timestamp": "2026-12-14T14:06:15.099Z", "level": "INFO", "service": "exam-scheduler", "event": "http_request", "request_id": "1573b520-1d9e-44a3-8a27-a677981ccb47", "exam_id": "EXAM-109", "idempotency_key": "lab5-exam-EXAM-109", "operation": "POST /exams", "method": "POST", "path": "/exams", "status_code": 201, "duration_ms": 83.6, "outcome": "success", "withheld_reply_ms": 6000}
```

Reading it from top to bottom:

1. The scheduler checks for an existing booking (`GET .../exam-...` = 404) and the rooms, then the booking service **creates the booking** (`booking_created`, `201`).
2. The scheduler **saves the idempotency result** (`idempotency_saved`) and then deliberately withholds the reply (`reply_lost_simulated`, `hold_seconds` 6).
3. The client times out after 1002 ms (`client_attempt` failed, `ReadTimeout`) and schedules a retry after 0.5 s (`retry_scheduled`) - **same request ID, same key**. At this moment the client has no answer: it is `unknown`.
4. The scheduler **replays the saved answer** (`idempotency_replay`) without calling the booking service again - there is no second `booking_created`.
5. The client gets `201` on attempt 2 and logs `operation_result` with `outcome: new`, `recovered: true`.
6. Much later (the end of the hold) the original handler's `http_request` summary appears, with `withheld_reply_ms` showing how much of its duration was the simulated hold.

The booking was created exactly once (one `booking_created`, and the booking service lists one booking for this exam).

## 15. Automated tests

```powershell
python test_client.py
```

It starts real services and runs the real CLI. It covers: all four CLI commands, argument/CSV validation, multi-error output (client-side and server-side), unknown outcomes, no retry for POST without a key, client backoff, key replay, canonical comparison, key reuse 422, 10 concurrent identical requests, persistence across a scheduler restart, lost-reply handling, same key and request ID on every attempt, consistent JSON fields, request ID and key propagation to all three components, the 32-exam batch, interrupt/resume, the lost-reply batch, trace extraction and the percentile functions.

Result of the run included in this repository (`test_output.txt`):

```text
CLI                passed 42  failed 0
Unknown/Retry      passed 12  failed 0
Idempotency        passed 22  failed 0
LostReply          passed 27  failed 0
Batch              passed 8  failed 0
Interrupt/Resume   passed 5  failed 0
LostReplyBatch     passed 8  failed 0
Metrics            passed 16  failed 0
Total: 140 | Passed: 140 | Failed: 0
```

The full list of checks is in `test_output.txt`. The tests re-run the three experiments, so their latency numbers differ slightly from the table above (different run, same code).

## 16. Limitations and assumptions

* The idempotent effect is guaranteed for **one scheduler database and one booking database** (SQLite). This is *not* distributed exactly-once execution; several scheduler instances would be safe only if they shared the same database file.
* A reply loss *before* the scheduler saves the result is handled by the stable booking ID (`exam-<ID>`) and the booking service's own idempotent `PUT`, not by the saved result.
* Upstream failures (502/503/504) are deliberately not saved, so the same key may execute again; this is safe because of the stable booking ID.
* Keys are never expired or cleaned up, and the key is also the exam identity: a different exam needs a different exam ID.
* Latency numbers are single runs on one Windows machine; they vary from run to run.
* `LOSE_FIRST_REPLY_PERCENT` is a test mode and must stay off in normal use.
* On Windows a refused local connection is reported by HTTPX as a connect timeout, so an unreachable scheduler takes about one timeout per attempt.
* The Lab 5 assignment PDF was not available; the implementation follows the requirements text I was given.
