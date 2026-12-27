# Lab Assignment 7: The Exam System in One Command

**Student:** Hamza Ezzeldeen Mustafa Elkhatib | **ID:** 120231615
**University of Palestine** - Distributed Systems Lab (BSWE4123)

The assignment PDF (`BSWE4123_Lab_Assignment7.pdf`) was not available in the repository, so this work
follows the written task specification. All outputs below come from real runs on 27 December 2026
(Windows 11, Docker 29.1.3, Docker Compose v2.40.3).

## 1. Overview

The exam system from Labs 5 and 6 (Room Booking Service, Exam Scheduler, RabbitMQ, Notifier,
Timetable and the `exams.py` client), packaged so that one command starts all of it. This folder is
self-contained: it imports nothing from Labs 1-6.

## 2. Architecture

```text
 client/exams.py --HTTP--> 127.0.0.1:8004
                               |
                         [ scheduler ] --HTTP--> [ room-booking:8001 ] --> booking-data
                          |  outbox (scheduler-data)
                          v  AMQP
                        [ rabbitmq ] <-- 127.0.0.1:15672 (management UI)
                          |  exam.events (durable topic exchange)
             +------------+-------------+
             v                          v
       notifier.queue             timetable.queue
      [ notifier x N ]             [ timetable ]
        notifier-data              timetable-data
```

The scheduler writes each confirmed exam and its event to SQLite (transactional outbox), then
publishes it. Consumers acknowledge only after saving their effect, deduplicate by message ID, and
use retry queues and a dead-letter queue.

## 3. Project structure

```text
lab7-assignment/
  compose.yaml   .env.example   .gitignore   README.md
  scheduler/     Dockerfile .dockerignore requirements.txt scheduler_service.py
  room-booking/  Dockerfile .dockerignore requirements.txt booking_service.py
  notifier/      Dockerfile .dockerignore requirements.txt notifier.py
  timetable/     Dockerfile .dockerignore requirements.txt timetable.py
  shared/        jsonlog.py messaging.py observability.py   (copied into each image)
  client/        exams.py exams_sample.csv requirements.txt
  scripts/       common.py measure_build.py failure_experiment.py scale_notifier.py booking_replicas.py
  tests/         test_deployment.py
```

`shared/` is passed to each build as a named build context (`additional_contexts`), so there is one
copy of the common code and each service still has its own context and `.dockerignore`.

## 4. Prerequisites

- Docker Desktop with Linux containers, and Docker Compose 2.17 or newer.
- Python 3.11+ on the host, only for the client, scripts and tests.
- Free ports 8004 and 15672. A RabbitMQ from Lab 6 that is still running would hold 15672.

## 5. One-command startup

From the `lab7-assignment` folder, create the configuration once:

```powershell
Copy-Item .env.example .env
```

Then the whole system starts with one command:

```powershell
docker compose up --build -d
```

Stop it (data is kept in named volumes):

```powershell
docker compose down
```

Delete the data as well:

```powershell
docker compose down -v
```

Use the client:

```powershell
python -m venv .venv
```

```powershell
.\.venv\Scripts\python -m pip install -r client/requirements.txt pytest
```

```powershell
.\.venv\Scripts\python client/exams.py rooms
```

```powershell
.\.venv\Scripts\python client/exams.py schedule --exam-id EXAM-500 --course BSWE4321 --date 2027-03-10 --start 9 --end 11 --students 30
```

```powershell
.\.venv\Scripts\python client/exams.py show EXAM-500
```

## 6. Environment configuration

`.env` is git-ignored. `.env.example` holds local placeholder values only; set your own
`RABBITMQ_PASSWORD` (letters, digits and `-`, because it is placed in an AMQP URL). Compose refuses
to start with a clear message if the user or password is missing. RabbitMQ stores the user when its
volume is first created, so after changing the password run `docker compose down -v`.

Other settings: host ports, request timeout, retry count and backoff, readiness timeout, message
retry delays, reconnect backoff, and fault-injection rates (all 0 by default).

## 7. Dockerfile optimization

- Official `python:3.13-slim` base image.
- `requirements.txt` is copied and installed in its own layer **before** any source code.
- Versions are pinned; each service installs only what it imports (consumers only need `aio-pika`).
- `PYTHONDONTWRITEBYTECODE`, `PYTHONUNBUFFERED`, `PIP_NO_CACHE_DIR`; `WORKDIR /app`.
- `.dockerignore` excludes `.git/`, virtual environments, caches, logs, `.env`, databases,
  generated notification and timetable files and experiment output.
- The process runs as user `app` (UID 10001); only `/app/data` is writable by it.

## 8. Non-root verification (running containers)

```powershell
docker compose exec -T scheduler id
```

```text
rabbitmq:     uid=999(rabbitmq) gid=999(rabbitmq)   | PID 1 uid=999
room-booking: uid=10001(app)    gid=10001(app)      | PID 1 uid=10001
scheduler:    uid=10001(app)    gid=10001(app)      | PID 1 uid=10001
notifier:     uid=10001(app)    gid=10001(app)      | PID 1 uid=10001
timetable:    uid=10001(app)    gid=10001(app)      | PID 1 uid=10001
```

A problem found on the first start: with the default user, the RabbitMQ health command ran as root
while the broker was still booting and created a `.erlang.cookie` the broker could not read
(`eacces`), so the container was reported unhealthy. `user: rabbitmq` in `compose.yaml` fixed it.

## 9. Image sizes

Reproduce with `.\.venv\Scripts\python scripts/measure_build.py`.

```text
$ docker image ls
IMAGE                      ID             DISK USAGE   CONTENT SIZE   EXTRA
lab7-notifier:latest       8d43f884ffb5        184MB         44.6MB        
lab7-room-booking:latest   033979f83ccb        201MB         48.8MB        
lab7-scheduler:latest      dbbdf4834c1e        210MB         50.6MB        
lab7-timetable:latest      fa4b35103a58        184MB         44.6MB

$ docker image inspect --format {{.Size}}
lab7-scheduler         50630907 bytes = 50.6 MB
lab7-room-booking      48756575 bytes = 48.8 MB
lab7-notifier          44630697 bytes = 44.6 MB
lab7-timetable         44630172 bytes = 44.6 MB
```

`CONTENT SIZE` (the value of `docker image inspect`) is the compressed size; `DISK USAGE` is the
unpacked size including the shared base image.

## 10. Cold and cached build times

| Build | Time |
|---|---|
| Cold, `--no-cache`, all four images (base image already downloaded) | 60.1 s |
| No change, all four images | 8.7 s |
| One `.py` changed: scheduler | 4.9 s |
| One `.py` changed: notifier | 7.3 s |

Times were measured with Python's monotonic `time.perf_counter()` and vary between runs.

## 11. Dependency-layer reuse evidence

The script appends a comment to one source file, rebuilds, restores the file, rebuilds again, and
compares the file inside the image with the file on disk by SHA-256.

```text
rebuild with no change (all services): 8.7 s

rebuild of scheduler after changing scheduler/scheduler_service.py: 4.9 s
  rebuilt  [1/7] FROM docker.io/library/python:3.13-slim@sha256:8ecf205d1da0963036b80808e1d91b2a92c6e
  CACHED   [2/7] WORKDIR /app
  CACHED   [3/7] RUN groupadd --gid 10001 app  && useradd --uid 10001 --gid app --no-create-home --sh
  CACHED   [4/7] COPY requirements.txt .
  CACHED   [5/7] RUN pip install -r requirements.txt
  CACHED   [6/7] COPY --from=shared . .
  rebuilt  [7/7] COPY . .
restored scheduler_service.py, rebuilt in 7.4 s; file in image == file on disk: True

rebuild of notifier after changing notifier/notifier.py: 7.3 s
  rebuilt  [1/7] FROM docker.io/library/python:3.13-slim@sha256:8ecf205d1da0963036b80808e1d91b2a92c6e
  CACHED   [2/7] WORKDIR /app
  CACHED   [3/7] RUN groupadd --gid 10001 app  && useradd --uid 10001 --gid app --no-create-home --sh
  CACHED   [4/7] COPY requirements.txt .
  CACHED   [5/7] RUN pip install -r requirements.txt
  CACHED   [6/7] COPY --from=shared . .
  rebuilt  [7/7] COPY . .
restored notifier.py, rebuilt in 10.0 s; file in image == file on disk: True
```

Step `[5/7] RUN pip install` is `CACHED`; only the final source layer is rebuilt. (`[1/7] FROM` is
not marked `CACHED` by Docker because it only resolves the base image; nothing is downloaded.)

## 12. Compose services

| Service | Image | Internal port | Health check | Volume |
|---|---|---|---|---|
| rabbitmq | rabbitmq:3.13-management | 5672, 15672 | `rabbitmq-diagnostics check_port_connectivity` | rabbitmq-data |
| room-booking | lab7-room-booking | 8001 | GET /health/ready | booking-data |
| scheduler | lab7-scheduler | 8000 | GET /health/ready | scheduler-data |
| notifier | lab7-notifier | - | heartbeat file less than 10 s old | notifier-data |
| timetable | lab7-timetable | - | heartbeat file less than 10 s old | timetable-data |

A consumer refreshes its heartbeat file only while its connection to RabbitMQ is open.

## 13. Service names (DNS)

Containers reach each other by Compose service name, never `localhost` or an IP:
`http://room-booking:8001` and `amqp://...@rabbitmq:5672/`. (`127.0.0.1` appears only inside health
checks, where a container probes itself.)

## 14. Published ports

| Host address | Target |
|---|---|
| 127.0.0.1:8004 | Scheduler API |
| 127.0.0.1:15672 | RabbitMQ management UI (sign in with the values from `.env`) |

Room Booking and AMQP are not published.

## 15. `docker compose ps`

```text
SERVICE        STATUS                        PORTS
notifier       Up 22 seconds (healthy)
rabbitmq       Up 59 seconds (healthy)       127.0.0.1:15672->15672/tcp
room-booking   Up About a minute (healthy)   8001/tcp
scheduler      Up 22 seconds (healthy)       127.0.0.1:8004->8000/tcp
timetable      Up 22 seconds (healthy)
```

## 16. Health checks

Both FastAPI services have two endpoints:

| Endpoint | Meaning | Room Booking | Scheduler |
|---|---|---|---|
| `/health/live` | the process answers | no dependency checked | no dependency checked |
| `/health/ready` | it can do its job (200 / 503) | database readable and writable (1 s lock timeout) | local database usable and Room Booking ready (2 s limit) |

Liveness never fails because of a downstream service. The dependency goes one way
(scheduler -> booking), so there is no cycle. RabbitMQ is deliberately **not** part of scheduler
readiness: exams can still be booked while it is down, because events wait in the outbox.

## 17. `depends_on` with `service_healthy`

The scheduler waits for healthy `room-booking` and `rabbitmq`; the consumers wait for `rabbitmq`.
This controls **startup order only**. It does not restart or stop anything when a dependency fails
later, and `restart: unless-stopped` restarts a process that exits, not one that is "unhealthy".
Runtime recovery comes from the application: HTTP retries in the scheduler and reconnect loops in
the publisher and consumers.

## 18. Reconnect and backoff

Each consumer makes one connection attempt; on failure it logs the reason and waits 1, 2, 4, 8, then
10 seconds (cap), with no limit on attempts. When an open connection is lost it starts again at 1 s,
declares the durable topology again and resumes. Unacknowledged messages return to the queue and
deduplication makes redelivery harmless. The outbox publisher keeps unpublished events in SQLite and
retries with a capped backoff.

## 19. Booking Service stop/restart experiment

Run `.\.venv\Scripts\python scripts/failure_experiment.py` (starts from empty volumes).
The manual commands are `docker compose stop room-booking` and `docker compose start room-booking`.

```text
================ A. Room Booking Service stopped ================
2026-12-27T12:02:59Z  $ docker compose stop room-booking
scheduler /health/ready returned 503 after 1.0 s
Docker marked the scheduler unhealthy after another 15.0 s
GET /health/live -> 200 {"status": "alive"}
GET /health/ready -> 503 {"status": "not_ready", "checks": {"local_state": "ok", "room_booking": "unreachable: ConnectTimeout"}}
SERVICE        STATUS                      PORTS
notifier       Up 30 seconds (healthy)     
rabbitmq       Up 58 seconds (healthy)     127.0.0.1:15672->15672/tcp
room-booking   Exited (0) 18 seconds ago   
scheduler      Up 30 seconds (unhealthy)   127.0.0.1:8004->8000/tcp
timetable      Up 30 seconds (healthy)

Requests while the booking service is down:
POST /exams EXAM-202 (key lab7-EXAM-202) -> HTTP 503 replayed=None body={"request_id": "f41fd134-86ad-4b61-8828-d15b79e19d19", "status": 503, "error": "SERVICE_UNAVAILABLE", "message": "The Room Booking Service cannot be reached after 4 attempts. The booking may or may not have been created; repeating the same request is safe.", "details": [{"field": "upstream", "message": "GET /bookings/exam-EXAM-202 failed: connect ...
POST /exams EXAM-201 (key lab7-EXAM-201) -> HTTP 201 replayed=true body={"request_id": "d9a3ce30-62b4-4bf6-bf76-572cc15e14a0", "exam_id": "EXAM-201", "course_code": "BSWE4321", "date": "2027-03-01", "start_hour": 9, "end_hour": 11, "num_students": 15, "booking_id": "exam-EXAM-201", "room_id": "R20", "retries_used": 0}
```

## 20. Scheduler behaviour during the failure

Liveness stayed 200, readiness became 503 after 1.0 s, and Docker marked the container unhealthy
15 s later. `POST /exams` returned 503 after four attempts with backoff 0.5, 1 and 2 s. A request
that had already succeeded was still answered from the stored idempotency result. The consumers
stayed healthy. Scheduler JSON log lines:

```text
  {"timestamp": "2026-12-27T12:03:19.373Z", "level": "WARNING", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "f41fd134-86ad-4b61-8828-d15b79e19d19", "exam_id": "EXAM-202", "idempotency_key": "lab7-EXAM-202", "operation": "GET /bookings/exam-EXAM-202", "attempt_number": 1, "max_attempts": 4, "outcome": "failed", "failure_reason": "connection_error", "status_code": null, "error_type": "Connec ...
  {"timestamp": "2026-12-27T12:03:19.373Z", "level": "WARNING", "service": "exam-scheduler", "event": "retry_scheduled", "request_id": "f41fd134-86ad-4b61-8828-d15b79e19d19", "exam_id": "EXAM-202", "idempotency_key": "lab7-EXAM-202", "operation": "GET /bookings/exam-EXAM-202", "attempt_number": 1, "next_attempt_number": 2, "failure_reason": "connection_error", "backoff_seconds": 0.5}
  ...
  {"timestamp": "2026-12-27T12:03:25.886Z", "level": "WARNING", "service": "exam-scheduler", "event": "outgoing_attempt", "request_id": "f41fd134-86ad-4b61-8828-d15b79e19d19", "exam_id": "EXAM-202", "idempotency_key": "lab7-EXAM-202", "operation": "GET /bookings/exam-EXAM-202", "attempt_number": 4, "max_attempts": 4, "outcome": "failed", "failure_reason": "connection_error", "status_code": null, "error_type": "Connec ...
  {"timestamp": "2026-12-27T12:03:25.886Z", "level": "ERROR", "service": "exam-scheduler", "event": "retries_exhausted", "request_id": "f41fd134-86ad-4b61-8828-d15b79e19d19", "exam_id": "EXAM-202", "idempotency_key": "lab7-EXAM-202", "operation": "GET /bookings/exam-EXAM-202", "attempt_number": 4, "failure_reason": "connection_error"}
```

## 21. Recovery

```text
================ Room Booking Service started again ================
2026-12-27T12:03:30Z  $ docker compose start room-booking
scheduler /health/ready returned 200 after 2.1 s
Docker marked the scheduler healthy after another 4.2 s
SERVICE        STATUS                        PORTS
notifier       Up 50 seconds (healthy)       
rabbitmq       Up About a minute (healthy)   127.0.0.1:15672->15672/tcp
room-booking   Up 7 seconds (healthy)        8001/tcp
scheduler      Up 50 seconds (healthy)       127.0.0.1:8004->8000/tcp
timetable      Up 50 seconds (healthy)
scheduler container before: 2026-12-27T12:02:47.750218259Z restarts=0
scheduler container after : 2026-12-27T12:02:47.750218259Z restarts=0  (same: Compose did not restart it)
POST /exams EXAM-202 (key lab7-EXAM-202) -> HTTP 201 replayed=false body={"request_id": "df7512bb-0325-4f17-b35f-8c6b7329c3b3", "exam_id": "EXAM-202", "course_code": "BSWE4321", "date": "2027-03-02", "start_hour": 9, "end_hour": 11, "num_students": 15, "booking_id": "exam-EXAM-202", "room_id": "R20", "retries_used": 0}
POST /exams EXAM-202 (key lab7-EXAM-202) -> HTTP 201 replayed=true body={"request_id": "df7512bb-0325-4f17-b35f-8c6b7329c3b3", "exam_id": "EXAM-202", "course_code": "BSWE4321", "date": "2027-03-02", "start_hour": 9, "end_hour": 11, "num_students": 15, "booking_id": "exam-EXAM-202", "room_id": "R20", "retries_used": 0}
POST /exams EXAM-201 (key lab7-EXAM-201) -> HTTP 201 replayed=true body={"request_id": "d9a3ce30-62b4-4bf6-bf76-572cc15e14a0", "exam_id": "EXAM-201", "course_code": "BSWE4321", "date": "2027-03-01", "start_hour": 9, "end_hour": 11, "num_students": 15, "booking_id": "exam-EXAM-201", "room_id": "R20", "retries_used": 0}
bookings in the booking service: 2 -> [('exam-EXAM-201', 'R20', '2027-03-01'), ('exam-EXAM-202', 'R20', '2027-03-02')]
```

Readiness returned 200 after 2.1 s and Docker reported healthy 4.2 s later. The scheduler was not
restarted. The failed exam was accepted on retry, repeating it replayed the stored answer, and the
booking service held exactly one booking per exam.

The same script also stops RabbitMQ:

```text
================ B. RabbitMQ stopped ================
2026-12-27T12:03:41Z  $ docker compose stop rabbitmq
GET /health/ready -> 200 {"status": "ready", "checks": {"local_state": "ok", "room_booking": "ok"}}
POST /exams EXAM-203 (key lab7-EXAM-203) -> HTTP 201 replayed=false body={"request_id": "06522b84-95fe-4a93-9b85-a80ec39a8653", "exam_id": "EXAM-203", "course_code": "BSWE4321", "date": "2027-03-03", "start_hour": 9, "end_hour": 11, "num_students": 15, "booking_id": "exam-EXAM-203", "room_id": "R20", "retries_used": 0}
outbox while the broker is down: {'total': 3, 'published': 2, 'pending': 1}
consumer health: notifier=['running/healthy'] timetable=['running/unhealthy']
2026-12-27T12:03:57Z  $ docker compose start rabbitmq
outbox drained 35.8 s after the start command returned
```

```text
notifier log lines (connection loss, backoff, reconnect):
  {"timestamp": "2026-12-27T12:03:41.587Z", "level": "WARNING", "service": "notifier", "event": "rabbitmq_connection_lost", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "backoff_seconds": 1.0}
  {"timestamp": "2026-12-27T12:03:42.589Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_connect_attempt", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 1}
  {"timestamp": "2026-12-27T12:03:42.594Z", "level": "WARNING", "service": "notifier", "event": "rabbitmq_connect_failed", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 1, "backoff_seconds": 2.0, "error": "AMQPConnectionError: [Errno 111] Connect call failed ('172.20.0.3', 5672)"}
  {"timestamp": "2026-12-27T12:03:44.596Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_connect_attempt", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 2}
  {"timestamp": "2026-12-27T12:03:48.554Z", "level": "WARNING", "service": "notifier", "event": "rabbitmq_connect_failed", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 2, "backoff_seconds": 4.0, "error": "AMQPConnectionError: [Errno -2] Name or service not known"}
  {"timestamp": "2026-12-27T12:03:52.563Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_connect_attempt", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 3}
  {"timestamp": "2026-12-27T12:03:56.503Z", "level": "WARNING", "service": "notifier", "event": "rabbitmq_connect_failed", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 3, "backoff_seconds": 8.0, "error": "AMQPConnectionError: [Errno -2] Name or service not known"}
  {"timestamp": "2026-12-27T12:04:04.511Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_connect_attempt", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 4}
  {"timestamp": "2026-12-27T12:04:04.516Z", "level": "WARNING", "service": "notifier", "event": "rabbitmq_connect_failed", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 4, "backoff_seconds": 10.0, "error": "AMQPConnectionError: [Errno 111] Connect call failed ('172.20.0.3', 5672)"}
  {"timestamp": "2026-12-27T12:04:14.522Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_connect_attempt", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 5}
  {"timestamp": "2026-12-27T12:04:14.526Z", "level": "WARNING", "service": "notifier", "event": "rabbitmq_connect_failed", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 5, "backoff_seconds": 10.0, "error": "AMQPConnectionError: [Errno 111] Connect call failed ('172.20.0.3', 5672)"}
  {"timestamp": "2026-12-27T12:04:24.528Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_connect_attempt", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 6}
  {"timestamp": "2026-12-27T12:04:24.532Z", "level": "WARNING", "service": "notifier", "event": "rabbitmq_connect_failed", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 6, "backoff_seconds": 10.0, "error": "AMQPConnectionError: [Errno 111] Connect call failed ('172.20.0.3', 5672)"}
  {"timestamp": "2026-12-27T12:04:34.539Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_connect_attempt", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 7}
  {"timestamp": "2026-12-27T12:04:34.594Z", "level": "INFO", "service": "notifier", "event": "consumer_started", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "queue": "notifier.queue", "status": "ready"}
  {"timestamp": "2026-12-27T12:04:34.594Z", "level": "INFO", "service": "notifier", "event": "rabbitmq_reconnected", "request_id": "-", "worker_id": "notifier-6054d79e1c45", "attempt_number": 7, "status": "consuming"}
  {"timestamp": "2026-12-27T12:04:34.609Z", "level": "INFO", "service": "notifier", "event": "notification_recorded", "request_id": "06522b84-95fe-4a93-9b85-a80ec39a8653", "worker_id": "notifier-6054d79e1c45", "message_id": "75270f92-2367-590e-8459-e73c3fb87d4d", "exam_id": "EXAM-203", "attempt_number": 1, "status": "success", "outbox_file": "notifications.txt"}
```

```text
outbox after: {'total': 3, 'published': 3, 'pending': 0}
notification lines: ['EXAM-201', 'EXAM-202', 'EXAM-203']
timetable: total_exams=3 ['EXAM-201', 'EXAM-202', 'EXAM-203']
bookings: 3
```

The exam booked while the broker was down was delivered afterwards. The 35.8 s includes the broker's
own boot time and the backoff wait. The timetable container showed `unhealthy` during the outage and
the notifier still showed `healthy` at that moment because Docker needs three failed checks before it
changes the state.

## 22. Three Notifier replicas

```powershell
docker compose up --build -d --scale notifier=3
```

The service has no `container_name`; all replicas consume the same durable `notifier.queue`
(competing consumers, prefetch 1) and each logs a different `worker_id` (from the container
hostname). They share one volume: a SQLite `BEGIN IMMEDIATE` transaction makes "check, append,
record" one step, so two replicas cannot write the same notification.

## 23. Thirty-exam results

Run `.\.venv\Scripts\python scripts/scale_notifier.py`. It starts from empty volumes and schedules
the 32 exams of `client/exams_sample.csv` with the Lab 5 client. To get real retries it sets
`NOTIFIER_FAILURE_RATE=0.2` and `NOTIFIER_DELAY_SECONDS=0.3` for this run.

```text
$ docker compose up --build -d --scale notifier=3
NAME                  STATUS
lab7-notifier-1       Up 26 seconds (healthy)
lab7-notifier-2       Up 24 seconds (healthy)
lab7-notifier-3       Up 25 seconds (healthy)
lab7-rabbitmq-1       Up About a minute (healthy)
lab7-room-booking-1   Up About a minute (healthy)
lab7-scheduler-1      Up 26 seconds (healthy)
lab7-timetable-1      Up 26 seconds (healthy)
consumers on notifier.queue: 3

$ python client/exams.py schedule-batch client/exams_sample.csv
Scheduling 32 exams from D:\Projects\bswe4123-labs\lab7-assignment\client\exams_sample.csv
EXAM-101    NEW       http=201 request_id=b5a5a4b8-4a55-4ca0-98f7-cf3f78e09d8e key=lab5-exam-EXAM-101 attempts=1 time=86ms room=R20
EXAM-102    NEW       http=201 request_id=617b46ba-cf83-4b2d-a469-ad7b468bc232 key=lab5-exam-EXAM-102 attempts=1 time=184ms room=R40a
EXAM-103    NEW       http=201 request_id=0167c11d-e205-46f9-a851-a83395d226e3 key=lab5-exam-EXAM-103 attempts=1 time=116ms room=R40b
...
EXAM-132    NEW       http=201 request_id=22ae6a36-a829-4e6a-880a-8ff37ed2bf4a key=lab5-exam-EXAM-132 attempts=1 time=82ms room=R100

Summary (final outcome per exam in this run): total=32 new=32 (of which recovered after a lost reply=0) replayed=0 rejected=0 unknown=0 skipped-duplicates=0
exit code 0
```

## 24. Per-worker notification counts

```text
events published (outbox): {'total': 32, 'published': 32, 'pending': 0}
replica            worker_id                handled failed retries dead-lettered duplicates
lab7-notifier-1    notifier-0cbed43cbe82         12      3       3             0          0
lab7-notifier-2    notifier-4b01e12df7e1          8      5       5             0          0
lab7-notifier-3    notifier-086e93acc05e         12      2       2             0          0
total                                            32     10      10             0          0

notification lines: 32, distinct exams: 32, duplicates: 0
notifier.dlq: 0 message(s)
reconciliation: published 32 = notified 32 + dead-lettered 0 -> True
timetable: total_exams=32, distinct=32
```

The split is not equal (12 / 8 / 12) and is not expected to be: RabbitMQ gives the next message to
whichever consumer is free, and the replica with more injected failures handled fewer.
32 published events = 32 notifications, none dead-lettered, 32 timetable entries.

```text
Deliberate duplicate: publish the stored event of one processed exam again
  {"timestamp": "2026-12-27T12:07:08.008Z", "level": "INFO", "service": "notifier", "event": "duplicate_skipped", "request_id": "b5a5a4b8-4a55-4ca0-98f7-cf3f78e09d8e", "worker_id": "notifier-4b01e12df7e1", "message_id": "a40fe274-d007-5d6f-a058-8897186b37d0", "exam_id": "EXAM-101", "attempt_number": 1, "status": "duplicate", "effect": "notification"}
  {"timestamp": "2026-12-27T12:07:08.016Z", "level": "INFO", "service": "timetable", "event": "duplicate_skipped", "request_id": "b5a5a4b8-4a55-4ca0-98f7-cf3f78e09d8e", "worker_id": "timetable-1", "message_id": "a40fe274-d007-5d6f-a058-8897186b37d0", "exam_id": "EXAM-101", "attempt_number": 1, "status": "duplicate", "effect": "timetable", "reason": "message_id already processed"}
notification lines after the duplicate: 32 (before: 32)
```

## 25. JSON log excerpts

```json
sample log lines from the three replicas:
  {"timestamp": "2026-12-27T12:06:40.296Z", "level": "INFO", "service": "notifier", "event": "notification_recorded", "request_id": "b5a5a4b8-4a55-4ca0-98f7-cf3f78e09d8e", "worker_id": "notifier-086e93acc05e", "message_id": "a40fe274-d007-5d6f-a058-8897186b37d0", "exam_id": "EXAM-101", "attempt_number": 1, "status": "success", "outbox_file": "notifications.txt"}
  {"timestamp": "2026-12-27T12:06:40.364Z", "level": "INFO", "service": "notifier", "event": "notification_recorded", "request_id": "617b46ba-cf83-4b2d-a469-ad7b468bc232", "worker_id": "notifier-0cbed43cbe82", "message_id": "1740d975-dba7-5eff-bfe3-b19311ce1b03", "exam_id": "EXAM-102", "attempt_number": 1, "status": "success", "outbox_file": "notifications.txt"}
  {"timestamp": "2026-12-27T12:06:40.732Z", "level": "INFO", "service": "notifier", "event": "notification_recorded", "request_id": "78508e01-e7c1-4c1e-99eb-5576ca40c70d", "worker_id": "notifier-4b01e12df7e1", "message_id": "17382ba2-e73e-522e-a4b6-fe4eeac406ff", "exam_id": "EXAM-106", "attempt_number": 1, "status": "success", "outbox_file": "notifications.txt"}
  {"timestamp": "2026-12-27T12:06:40.672Z", "level": "WARNING", "service": "notifier", "event": "processing_failed", "request_id": "56425146-8760-4576-beeb-0f16f157ac1a", "worker_id": "notifier-0cbed43cbe82", "message_id": "7b3be8bb-1f40-5cdd-8f67-c87f18e60d62", "exam_id": "EXAM-105", "attempt_number": 1, "status": "failed", "error": "InjectedFailure: injected notifier failure (NOTIFIER_FAILURE_RATE)", "retry_decision": "retry"}
  {"timestamp": "2026-12-27T12:06:40.407Z", "level": "WARNING", "service": "notifier", "event": "retry_scheduled", "request_id": "0167c11d-e205-46f9-a851-a83395d226e3", "worker_id": "notifier-4b01e12df7e1", "message_id": "4c3a38d4-3a48-5926-9a4c-3dd04e1885ca", "exam_id": "EXAM-103", "attempt_number": 1, "next_attempt_number": 2, "backoff_seconds": 0.5, "status": "retry_scheduled", "retry_queue": "notifier.retry.1"}
```

## 26. Three Room Booking replicas

**What the storage is:** one SQLite file at `/app/data/bookings.db`; rooms, bookings and the
idempotency rule (same booking ID) all live in it. There are no in-memory bookings and no
process-local locks: conflicts are prevented by `BEGIN IMMEDIATE`, a lock on the database file.
(The `Idempotency-Key` store belongs to the single scheduler, not to the booking replicas.)

Run `.\.venv\Scripts\python scripts/booking_replicas.py`.

**A. `--scale room-booking=3`, one shared named volume**

```text
$ docker compose up --build -d --scale room-booking=3
NAME                  STATUS                        PORTS
lab7-room-booking-1   Up About a minute (healthy)   8001/tcp
lab7-room-booking-2   Up About a minute (healthy)   8001/tcp
lab7-room-booking-3   Up About a minute (healthy)   8001/tcp
60 requests to the service name room-booking reached: {"8e66d6a7a802": 22, "4b036ca0b789": 20, "1560f91448f6": 18}
  create on copy 1: 201
  read the same booking on copy 2, copy 3: [200, 200]
  repeat identical PUT on copy 2 (idempotency): 200
  other ID, same slot, on copy 3 (double booking?): 409
  20 races, 3 conflicting requests each: winners per race: {'1': 20}
  8 races, same ID to all copies: status codes: {'(200, 200, 201)': 8}
  bookings visible on each copy: [29, 29, 29]
  room/time slots booked more than once across all copies: 0
$ docker compose restart room-booking
  bookings per copy after the restart: [29, 29, 29]
```

**B. three copies with separate storage** (what separate hosts would give without a shared database)

```text
================ B. three copies, separate storage ================
$ docker run -d --name lab7-isolated-N --network lab7_default ... lab7-room-booking   (N = 1..3, no shared volume)
  create on copy 1: 201
  read the same booking on copy 2, copy 3: [404, 404]
  repeat identical PUT on copy 2 (idempotency): 201
  other ID, same slot, on copy 3 (double booking?): 201
  20 races, 3 conflicting requests each: winners per race: {'3': 20}
  8 races, same ID to all copies: status codes: {'(201, 201, 201)': 8}
  bookings visible on each copy: [29, 29, 29]
  room/time slots booked more than once across all copies: 21
  bookings per copy before replacing copy 1's container: [29, 29, 29], after: [0, 29, 29]
```

## 27. Scaling limitations

- Test A passed because all replicas run on **one Docker host** and lock the **same file**. That is
  not evidence that it works across machines: SQLite locking over network file systems is unreliable.
- SQLite allows one writer at a time, so replicas add no write throughput, and the volume is a single
  point of failure.
- Without the shared volume (test B) the copies disagree, double-book 21 slots, and lose data when a
  container is replaced.
- Keep one scheduler: its outbox publisher and idempotency store were not tested with replicas.

## 28. What safe scaling would need

A database server (for example PostgreSQL) shared by all replicas, with the overlap rule enforced by
the database itself (an exclusion constraint on room and time range), the same booking ID as primary
key for idempotency, migrations run once, connection pooling, and replication and backups for the
database. The current SQLite design was deliberately left as it is.

## 29. Tests

```powershell
.\.venv\Scripts\python -m pytest tests -v
```

The tests use the real stack and **delete the lab7 volumes**. Result of the last full run:
**27 passed, 0 failed (7 min 14 s)**.

| Area | Checked |
|---|---|
| Docker | one-command start, non-root PID 1 (5 services), no local files in images, Dockerfile layer order, cache reuse, published ports, service names, `service_healthy` |
| Health | live, ready, container health, booking failure, degraded scheduler, recovery |
| Messaging | durable queues, persistent message across a broker restart, consumer reconnect, notification and timetable once, idempotency replay and key reuse |
| Scaling | 3 notifiers, 30 exams, counts per worker (10 / 10 / 10 in this run), no duplicates; 3 booking replicas with 10 conflicting races |

## 30. Known limitations

- Single host, one RabbitMQ node, one scheduler, SQLite storage; local development credentials and
  no TLS.
- Notifications are lines in a file, not real e-mail. "No duplicate" relies on the shared dedup table
  plus a message-ID check of that file.
- Fault-injection settings are random, so retry counts differ between runs.
- Health changes appear after up to about 15 s (5 s interval, 3 retries).
- Base images are referenced by tag, not pinned by digest.
- `client/exams.py` keeps the Lab 5 default key format `lab5-exam-<exam id>`.

## 31. Troubleshooting

```powershell
docker compose logs -f scheduler
```

- `port is already allocated`: another program uses 8004 or 15672; change `SCHEDULER_PORT` or
  `RABBITMQ_UI_PORT` in `.env`.
- `copy .env.example to .env`: the `.env` file is missing.
- RabbitMQ refuses the login after a password change: `docker compose down -v`.
