"""Stop and restart the Room Booking Service (part A) and RabbitMQ (part B) on the live stack.

Usage: python scripts/failure_experiment.py      (starts from empty volumes)
"""
import json

from common import (SCHEDULER, bookings, compose, containers, exam, fresh_stack, health, http,
                    inspect, logs, queues, read_volume_file, save_report, say, utc_now,
                    wait_until)

DAY = "2027-03-0"


def post(body, key):
    status, payload, headers = http("POST", f"{SCHEDULER}/exams", body, {"Idempotency-Key": key})
    replayed = headers.get("Idempotency-Replayed") if headers else None
    say(f"POST /exams {body['exam_id']} (key {key}) -> HTTP {status} "
        f"replayed={replayed} body={json.dumps(payload)}")
    return status, payload


def probe(path):
    status, payload, _ = http("GET", SCHEDULER + path)
    say(f"GET {path} -> {status} {json.dumps(payload)}")
    return status


def ps():
    say(compose("ps", "-a", "--format", "table {{.Service}}\t{{.Status}}\t{{.Ports}}").stdout.rstrip())


def scheduler_identity():
    cid = containers("scheduler")[0]
    return inspect(cid, "{{.State.StartedAt}} restarts={{.RestartCount}}")


def show_logs(since, service, events, limit=8):
    lines = [r for _, r in logs(service, since) if r.get("event") in events]
    for r in lines[:limit]:
        say("  " + json.dumps(r))


fresh_stack()
say("$ docker compose ps   (all healthy, after one command)")
ps()
probe("/health/live")
probe("/health/ready")
post(exam("EXAM-201", DAY + "1"), "lab7-EXAM-201")
identity = scheduler_identity()

say("\n================ A. Room Booking Service stopped ================")
since = utc_now()
say(f"{since}  $ docker compose stop room-booking")
compose("stop", "room-booking")
t_ready = wait_until(lambda: http("GET", SCHEDULER + "/health/ready")[0] == 503)
say(f"scheduler /health/ready returned 503 after {t_ready:.1f} s")
t_docker = wait_until(lambda: health("scheduler") == ["running/unhealthy"], 90)
say(f"Docker marked the scheduler unhealthy after another {t_docker:.1f} s")
probe("/health/live")
probe("/health/ready")
ps()
say("\nRequests while the booking service is down:")
post(exam("EXAM-202", DAY + "2"), "lab7-EXAM-202")
post(exam("EXAM-201", DAY + "1"), "lab7-EXAM-201")
say(f"consumers: notifier={health('notifier')} timetable={health('timetable')}")
say(f"queues (messages, consumers): { {k: v for k, v in queues().items() if k.endswith('.queue')} }")
say("scheduler log lines:")
show_logs(since, "scheduler", {"outgoing_attempt", "retry_scheduled", "retries_exhausted", "exam_result"})

say("\n================ Room Booking Service started again ================")
since = utc_now()
say(f"{since}  $ docker compose start room-booking")
compose("start", "room-booking")
t_ready = wait_until(lambda: http("GET", SCHEDULER + "/health/ready")[0] == 200)
say(f"scheduler /health/ready returned 200 after {t_ready:.1f} s")
t_docker = wait_until(lambda: health("scheduler") == ["running/healthy"], 90)
say(f"Docker marked the scheduler healthy after another {t_docker:.1f} s")
ps()
say(f"scheduler container before: {identity}\nscheduler container after : {scheduler_identity()}  "
    "(same: Compose did not restart it)")
post(exam("EXAM-202", DAY + "2"), "lab7-EXAM-202")
post(exam("EXAM-202", DAY + "2"), "lab7-EXAM-202")
post(exam("EXAM-201", DAY + "1"), "lab7-EXAM-201")
stored = bookings()
say(f"bookings in the booking service: {len(stored)} -> "
    f"{[(b['booking_id'], b['room_id'], b['date']) for b in stored]}")

say("\n================ B. RabbitMQ stopped ================")
since = utc_now()
say(f"{since}  $ docker compose stop rabbitmq")
compose("stop", "rabbitmq")
probe("/health/ready")
post(exam("EXAM-203", DAY + "3"), "lab7-EXAM-203")
import time  # noqa: E402
time.sleep(12)          # let the consumers back off a few times
_, stats, _ = http("GET", SCHEDULER + "/outbox/stats")
say(f"outbox while the broker is down: {stats}")
say(f"consumer health: notifier={health('notifier')} timetable={health('timetable')}")
say(f"{utc_now()}  $ docker compose start rabbitmq")
compose("start", "rabbitmq")
t = wait_until(lambda: http("GET", SCHEDULER + "/outbox/stats")[1].get("pending") == 0, 180)
say(f"outbox drained {t:.1f} s after the start command returned")
wait_until(lambda: "EXAM-203" in read_volume_file("timetable", "/app/data/timetable.json")
           and "EXAM-203" in read_volume_file("notifier", "/app/data/notifications.txt"), 180)
say("notifier log lines (connection loss, backoff, reconnect):")
show_logs(since, "notifier", {"rabbitmq_connection_lost", "rabbitmq_connect_attempt",
                              "rabbitmq_connect_failed", "rabbitmq_reconnected",
                              "consumer_started", "notification_recorded"}, 24)
_, stats, _ = http("GET", SCHEDULER + "/outbox/stats")
say(f"outbox after: {stats}")
notes = read_volume_file("notifier", "/app/data/notifications.txt").splitlines()
table = json.loads(read_volume_file("timetable", "/app/data/timetable.json"))
ids = [line.split("exam_id=")[1].split(" ")[0] for line in notes]
say(f"notification lines: {sorted(ids)}")
say(f"timetable: total_exams={table['total_exams']} "
    f"{sorted(e['exam_id'] for d in table['dates'].values() for e in d)}")
say(f"bookings: {len(bookings())}")
save_report("failure_experiment.txt")
