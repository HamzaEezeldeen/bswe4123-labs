# Lab Assignment 6: Exam Events for Everyone Who Needs Them

**Student:** Hamza Ezzeldeen Mustafa Elkhatib  **Student ID:** 120231615
**University:** University of Palestine  **Course:** Distributed Systems Lab (BSWE4123)

## 1. Overview

After the Exam Scheduler books an exam it publishes a persistent `exam.scheduled` event to RabbitMQ.
Two independent consumers react to it:

* **Notifier** – simulates e-mailing the course students (one line per exam in `notifications.txt`).
  Two worker processes (`notifier-1`, `notifier-2`) compete on **one shared durable queue**.
* **Timetable** – keeps the exam timetable grouped by date in `timetable.json`, on **its own durable queue**.

Both consumers use manual acks, retries with exponential backoff (max 3 attempts), a dead-letter queue,
and durable duplicate detection. Lab 5 services and the `exams.py` CLI are reused unchanged
(`booking_service.py`, `observability.py`, `exams.py`, `exams_sample.csv` are copies of Lab 5; only
`scheduler_service.py` was extended, in the Lab 6 folder). Labs 1-5 were not touched.

## 2. Architecture

```
exams.py (Lab 5 CLI) --POST /exams--> Exam Scheduler --PUT /bookings--> Room Booking Service
                                          | (after booking succeeded)
                                          v
                                 outbox table (scheduler.db, SQLite)
                                          | background publisher, publisher confirms
                                          v
                     exchange  exam.events (topic, durable)   routing key exam.scheduled
                           |                                   |
                  notifier.queue (durable)             timetable.queue (durable)
                   /               \                           |
           notifier-1          notifier-2                 timetable consumer
        (competing consumers)                              -> timetable.json
        -> notifications.txt
   each queue has:  <name>.retry.1 (TTL 0.5 s)  <name>.retry.2 (TTL 1.0 s)  <name>.dlq
```

**Technology:** Python 3.14, FastAPI, Pydantic, HTTPX, Uvicorn, RabbitMQ 3.13 (Docker Compose), aio-pika, SQLite, pytest.

## 3. Project structure

| File | Purpose |
|---|---|
| `scheduler_service.py` | Lab 5 scheduler + outbox hook + background publisher + `GET /outbox/stats` |
| `booking_service.py`, `observability.py`, `exams.py`, `exams_sample.csv` | Lab 5 copies (JSON logging, request IDs, CLI, 32-exam CSV) |
| `messaging.py` | Topology, event schema, outbox + publisher, `ReliableConsumer` (ack/retry/DLQ) |
| `notifier.py` | Notifier worker (failure injection, dedup, outbox file) |
| `timetable.py` | Timetable consumer (SQLite state, deterministic JSON) |
| `harness.py` | Starts/stops real processes for tests and the experiment |
| `run_experiment.py` | The real 30+-exam experiment and measurements |
| `test_messaging.py` | 15 integration tests against real RabbitMQ and real processes |
| `docker-compose.yml`, `requirements.txt`, `.env.example`, `.gitignore` | Setup |

## 4. Setup and commands (Windows PowerShell)

```powershell
cd D:\Projects\bswe4123-labs\lab6-assignment
pip install -r requirements.txt
docker compose up -d          # RabbitMQ on 5672, management UI http://localhost:15672 (guest/guest)
```

Start everything, each in its own terminal (use the same `RABBIT_PREFIX` value everywhere; empty by default):

```powershell
# 1. Room Booking Service
python -m uvicorn booking_service:app --port 8005
# 2. Exam Scheduler
$env:ROOM_BOOKING_SERVICE_URL="http://127.0.0.1:8005"; python -m uvicorn scheduler_service:app --port 8004
# 3. Timetable consumer
python timetable.py
# 4. Two Notifier workers (30% injected failures for the experiment; default is 0 = off)
$env:NOTIFIER_FAILURE_RATE="0.3"; python notifier.py --worker-id notifier-1
$env:NOTIFIER_FAILURE_RATE="0.3"; python notifier.py --worker-id notifier-2
# 5. Lab 5 client (rooms must exist first: POST /rooms on the booking service, as in Lab 5)
python exams.py schedule-batch exams_sample.csv
```

Run the experiment and the tests:

```powershell
python run_experiment.py                    # fully automatic, starts and stops all processes itself
python -m pytest -v test_messaging.py       # needs RabbitMQ running
```

## 5. RabbitMQ topology and persistence

| Object | Type | Notes |
|---|---|---|
| `exam.events` | topic exchange, durable | routing key `exam.scheduled` |
| `notifier.queue` | durable | shared by notifier-1 and notifier-2 (competing consumers, prefetch 1) |
| `timetable.queue` | durable | separate queue, so the timetable receives its own copy of every event |
| `<name>.retry.1`, `<name>.retry.2` | durable, `x-message-ttl` 500 / 1000 ms | dead-letter back into `<name>.queue` via the default exchange |
| `notifier.dlq`, `timetable.dlq` | durable | dead letters, with diagnostic headers |

Every message is published with `delivery_mode=2` (persistent) and publisher confirms; `mandatory=True`
turns an unroutable publish into an error. The tests check durability through the management API.
Retry and DLQ messages are persistent too. Guarantee: a confirmed message survives a broker restart
(single node, classic durable queues; no replication, so a disk loss of the broker is not covered).

## 6. Outbox reliability

1. The scheduler books the exam in the Room Booking Service (its own commit).
2. It inserts the event into the `outbox` table of `scheduler.db` (`UNIQUE(exam_id)`, `INSERT OR IGNORE`)
   and returns the HTTP response. It never waits for RabbitMQ or the consumers.
3. A background task publishes pending rows with publisher confirms and only then sets `published_at`.
4. If RabbitMQ is down the task logs `event_publish_failed`, backs off (0.5 s ... 5 s) and retries; the exam stays booked.

`message_id` is a UUIDv5 of the exam ID, so it is stable for the logical event; a replay of an existing exam
(same or different Idempotency-Key) hits the unique constraint and creates **no** second event.

**Consistency boundary (honest statement):** booking (Room Booking Service DB) and outbox row (scheduler DB)
are two separate commits, not one atomic transaction. An event is guaranteed recoverable only after its
outbox row is committed. If the scheduler dies after the booking commit but before the outbox insert, the
event is not yet saved; a retry of the same exam without a saved idempotency result re-enters the "exam
already exists" path (HTTP 200) which saves the event then (unique constraint prevents duplicates). A
keyed request whose result was already saved would only replay the saved answer, so that narrow window
remains a known limitation. Publishing is at-least-once: a crash after the broker confirm but before
`published_at` is written re-publishes the same `message_id`, which the consumers deduplicate.

## 7. Consumer reliability

* **ACK/NACK:** manual acks, prefetch 1. The ack is sent only after the handler returned, i.e. after the
  effect is committed. If the retry/DLQ publish cannot be confirmed, the original is `nack(requeue=True)`.
  Test: the connection is closed while the handler is still working and the message reappears in the queue.
* **Retry/backoff:** on a failure the consumer publishes the message (persistent, confirmed) to
  `<name>.retry.<attempt>` with header `x-attempt = attempt + 1`, then acks the original. The TTL queue
  dead-letters it back after 0.5 s (after attempt 1) or 1.0 s (after attempt 2). Workers are never blocked
  during the wait. Max **3 total attempts**; the configured third delay (2.0 s) is therefore never needed.
* **DLQ:** after the 3rd failure, or immediately for malformed messages (invalid JSON, missing/ill-typed
  fields, wrong `event_type`), the original body is published to `<name>.dlq` with headers `x-failure-reason`,
  `x-attempts`, `x-failed-at`, `x-worker-id`, `x-original-queue`; the original is acked only after that confirm.
* **Duplicate prevention:**
  * *Notifier:* one SQLite transaction (`BEGIN IMMEDIATE`, shared by both workers): check
    `processed_messages` -> append the line to `notifications.txt` unless the `message_id` is already in the
    file (+fsync) -> insert `processed_messages` -> commit -> ack. A crash between file write and commit
    leaves a line without a DB row; the redelivery sees the line, does not append again, and records the row.
    So there is exactly one line per `message_id` even across crashes (tested). Duplicate -> log
    `duplicate_skipped`, ack.
  * *Timetable:* one transaction inserts `processed_messages` and the row (`entries.exam_id` primary key,
    `INSERT OR IGNORE`, so a different message for the same exam also adds no row). `timetable.json` is regenerated
    deterministically from the table after the commit and replaced atomically (`os.replace`), also at start-up
    and on duplicates, so a crash between commit and JSON write is healed on redelivery.
* **Failure injection:** `NOTIFIER_FAILURE_RATE` (0..1, default off, invalid values rejected). The failure is
  raised before the notification effect is committed; logs carry worker, message ID, attempt, reason and retry decision.
  Because failures are probabilistic, the observed failure proportion differs from exactly 30 %.
* **Logs:** JSON lines with `timestamp, level, service, event, request_id, message_id, worker_id,
  attempt_number, status, duration_ms, error` (events: `exam_booked, event_saved, event_published,
  event_publish_failed, event_received, processing_failed, retry_scheduled, message_dead_lettered,
  duplicate_skipped, notification_recorded, timetable_updated, message_acked`).

## 8. Real experiment results

Command: `python run_experiment.py` (run id `run-20261222-132011`, isolated queue prefix `exp132011.`,
`NOTIFIER_FAILURE_RATE=0.3`, 0.3 s simulated e-mail latency). The Lab 5 CLI scheduled the 32 valid exams of
`exams_sample.csv` in two batches of 16. `notifier-2` was hard-stopped (process terminated) between the batches
and restarted after the second batch while only `notifier-1` was consuming. All numbers below were measured
from the real databases, queues and JSON logs of that run (`data/` and `logs/` are git-ignored).

| # | Measurement | Result |
|---|---|---|
| A | Exams scheduled (via `exams.py schedule-batch`, 201 each) | **32** |
| B | `exam.scheduled` events saved in outbox / published (pending at end) | **32 / 32** (0) |
| C | Notifications successfully handled by notifier-1 | **27** |
| D | Notifications successfully handled by notifier-2 | **4** |
| E | Processing retries scheduled (backoff 0.5 s / 1.0 s) | **14** |
| F | Messages moved to the notifier DLQ | **1** (timetable DLQ: 0) |
| H | Timetable entries | **32** (8 dates) |
| I | Duplicate notifications prevented (`duplicate_skipped`) | **0** |
| J | Duplicate timetable updates prevented | **0** |

Distinguishing the counts: initial deliveries **32**; retry deliveries **14**; injected processing failures
**15** (14 retried + 1 final); successfully completed notifications **31** (27 + 4; `notifications.txt` has 31 lines,
31 unique message IDs); dead-lettered notifications **1** (not counted as successful); duplicate deliveries that
reached a handler **0**; broker redeliveries of the message that `notifier-2` held when it was killed: **1**
(it had not been committed, so it was processed normally by another worker, not a duplicate).
Deliveries received per worker (including retries): notifier-1 39, notifier-2 8. Queue depth right after stopping
notifier-2: `notifier.queue` held **7** ready messages (RabbitMQ retained them); at the end of batch 2: 10;
final depth of all queues: 0.

Note on E, F: 32 + 14 retry deliveries = 46 processing attempts, 31 succeeded, 15 failed.
Because failures are random (30 %), with 3 attempts roughly 2.7 % of messages (about 0.9 of 32) are expected to
reach the DLQ; one did here. Another run gives different numbers.

**DLQ contents (real):**

| exam_id | message_id | attempts | worker | failure reason |
|---|---|---|---|---|
| EXAM-109 | `e2fe542e-807a-5dde-830b-227815bd37ad` | 3 | notifier-1 | `max attempts (3) exceeded; last error: InjectedFailure: injected notifier failure (NOTIFIER_FAILURE_RATE)` |

So EXAM-109 is booked and in the timetable but its students were **not** notified (needs manual reprocessing of the DLQ).

**Timetable check (programmatic):** the experiment reads `timetable.json` and compares it with the 32 exam IDs
booked in the Room Booking Service: 32 entries, 32 unique IDs, identical sets, each exactly once
(`timetable_matches_scheduled_exams_exactly_once = True`).

**Idempotent replay:** re-running the whole CSV after the run printed `new=0 replayed=32`; the outbox stayed at
32 events (before 32, after 32), so no duplicate logical events were created.

### Cross-service trace of one real retried event (EXAM-103)

`request_id` `13fa9d6f-...` / `message_id` `4c3a38d4-...`: the first attempt failed on notifier-2
(injected failure), the retry was delivered 0.5 s later to notifier-1 which recorded the notification.
These are the actual log lines (the service `exam-scheduler` also logs the final `exam_result`):

```json
{"timestamp": "2026-12-22T11:20:38.343Z", "level": "INFO", "service": "exam-scheduler", "event": "exam_booked", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "exam_id": "EXAM-103", "idempotency_key": "lab5-exam-EXAM-103", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "room_id": "R40b", "status": "booked", "booking_id": "exam-EXAM-103"}
{"timestamp": "2026-12-22T11:20:38.356Z", "level": "INFO", "service": "exam-scheduler", "event": "event_saved", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "exam_id": "EXAM-103", "idempotency_key": "lab5-exam-EXAM-103", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "status": "pending_publish", "event_type": "exam.scheduled"}
{"timestamp": "2026-12-22T11:20:38.356Z", "level": "INFO", "service": "exam-scheduler", "event": "exam_result", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "exam_id": "EXAM-103", "idempotency_key": "lab5-exam-EXAM-103", "operation": "POST /exams", "status_code": 201, "outcome": "success", "attempts_total": 5, "retries_used": 0}
{"timestamp": "2026-12-22T11:20:38.492Z", "level": "INFO", "service": "exam-scheduler", "event": "event_published", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "status": "published", "routing_key": "exam.scheduled", "exchange": "exp132011.exam.events", "duration_ms": 57.0}
{"timestamp": "2026-12-22T11:20:38.636Z", "level": "INFO", "service": "notifier", "event": "event_received", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "worker_id": "notifier-2", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "attempt_number": 1, "status": "received", "redelivered": false}
{"timestamp": "2026-12-22T11:20:38.970Z", "level": "WARNING", "service": "notifier", "event": "processing_failed", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "worker_id": "notifier-2", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "attempt_number": 1, "status": "failed", "error": "InjectedFailure: injected notifier failure (NOTIFIER_FAILURE_RATE)", "retry_decision": "retry"}
{"timestamp": "2026-12-22T11:20:38.991Z", "level": "WARNING", "service": "notifier", "event": "retry_scheduled", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "worker_id": "notifier-2", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "attempt_number": 1, "next_attempt_number": 2, "backoff_seconds": 0.5, "status": "retry_scheduled", "retry_queue": "exp132011.notifier.retry.1"}
{"timestamp": "2026-12-22T11:20:40.265Z", "level": "INFO", "service": "notifier", "event": "event_received", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "worker_id": "notifier-1", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "attempt_number": 2, "status": "received", "redelivered": false}
{"timestamp": "2026-12-22T11:20:40.636Z", "level": "INFO", "service": "notifier", "event": "notification_recorded", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "worker_id": "notifier-1", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "attempt_number": 2, "status": "success", "outbox_file": "notifications.txt"}
{"timestamp": "2026-12-22T11:20:40.644Z", "level": "INFO", "service": "notifier", "event": "message_acked", "request_id": "13fa9d6f-ea25-4c3c-9d46-bfdcd50a0fe6", "worker_id": "notifier-1", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "attempt_number": 2, "status": "processed", "duration_ms": 378.5}
```

Mapping: booking success = `exam_booked`; event persisted = `event_saved`; published = `event_published`;
RabbitMQ delivery = `event_received` (attempt 1); injected failure = `processing_failed`; backoff =
`retry_scheduled` (0.5 s); successful retry delivery = `event_received` (attempt 2) -> `notification_recorded`
(outbox write) -> `message_acked`.

## 9. Automated tests

`python -m pytest -v test_messaging.py` (real RabbitMQ, real services and worker processes): **15 passed, 0 failed**
(136.9 s). Covered: successful publication and schema; durable exchange/queues and persistent delivery mode
(management API); same-key and new-key replay without a second event; booking succeeds while RabbitMQ is
stopped and the outbox publishes after the broker restart; retry with exponential backoff (gaps >= 0.5 s then
>= 1.0 s); DLQ after exactly 3 attempts with preserved body and reason; malformed messages to the DLQ without
calling the handler; no ack before the work is done; failure-rate validation (default off); two competing
notifier workers sharing one queue (both handle messages, one line per exam); notifier stopped while the queue
holds messages (broker retains, later drained); duplicate delivery and dedup after process restart; injected
failures (rate 1.0) -> 3 failures, 2 retries, DLQ, nothing recorded; file/DB crash-window recovery; timetable
dedup, uniqueness and restart.

## 10. Known limitations

* Booking and outbox insert are two commits (see section 6); a crash in between can delay the event until the same exam is submitted again.
* Delivery is at-least-once; correctness relies on the persisted `message_id` deduplication.
* Single RabbitMQ node without replication or quorum queues; one SQLite file per consumer is fine for this lab, not for scale.
* Messages in a DLQ are not automatically re-driven; the third delay (2.0 s) is configured but unused with 3 attempts.
* The notifier "e-mail" is a simulated line in a file; the failure injection exists only for experiments.
* Tests that stop the broker use `docker stop/start lab6-rabbitmq` and need Docker Desktop.
