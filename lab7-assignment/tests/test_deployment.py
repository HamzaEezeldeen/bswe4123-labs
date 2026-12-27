"""Integration tests against the REAL Docker Compose stack (Docker Desktop must be running).

    python -m pytest tests -v

WARNING: they run `docker compose down -v` - the lab7 volumes are deleted.
Tests run in file order and share one stack.
"""
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
from common import (ALL, ROOT, SCHEDULER, bookings, compose, containers, exam, exec_py,  # noqa: E402
                    fresh_stack, health, healthy, http, inspect, logs, queues, read_volume_file,
                    run, wait_until)

APP = ("scheduler", "room-booking", "notifier", "timetable")


@pytest.fixture(scope="module", autouse=True)
def stack():
    fresh_stack()                                   # ONE command: docker compose up --build -d
    yield
    compose("up", "-d", "--scale", "notifier=1", "--scale", "room-booking=1", check=False)


def config():
    return json.loads(compose("config", "--format", "json").stdout)


def post(body, key):
    return http("POST", f"{SCHEDULER}/exams", body, {"Idempotency-Key": key})


def status_of(path):
    return http("GET", SCHEDULER + path)[0]


def notified():
    text = compose("exec", "-T", "notifier", "cat", "/app/data/notifications.txt", check=False).stdout
    return [line.split("exam_id=")[1].split(" ")[0] for line in text.splitlines()]


def timetable_ids():
    done = compose("exec", "-T", "timetable", "cat", "/app/data/timetable.json", check=False)
    if done.returncode:
        return []
    return [e["exam_id"] for d in json.loads(done.stdout)["dates"].values() for e in d]


def delivered(exam_id):
    return lambda: exam_id in notified() and exam_id in timetable_ids()


# ---------- startup, images, network ----------
def test_one_command_starts_everything_healthy():
    for service in ALL:
        assert health(service) == ["running/healthy"], service


@pytest.mark.parametrize("service", ALL)
def test_main_process_is_not_root(service):
    status = compose("exec", "-T", service, "cat", "/proc/1/status").stdout
    uid = next(line.split()[1] for line in status.splitlines() if line.startswith("Uid:"))
    assert uid != "0"


@pytest.mark.parametrize("service", APP)
def test_image_has_no_local_files(service):
    out = compose("exec", "-T", service, "sh", "-c", "ls -A /app /app/data").stdout.split()
    assert not {".env", ".git", ".venv", "venv", "__pycache__"} & set(out)


@pytest.mark.parametrize("service", APP)
def test_dockerfile_installs_dependencies_before_source(service):
    with open(os.path.join(ROOT, service, "Dockerfile")) as f:
        text = f.read()
    assert text.index("COPY requirements.txt") < text.index("pip install") < text.index("COPY . .")
    assert "USER app" in text and "python:3.13-slim" in text


def test_source_change_reuses_the_dependency_layer():
    path = os.path.join(ROOT, "timetable", "timetable.py")
    with open(path, "rb") as f:
        original = f.read()
    try:
        with open(path, "ab") as f:
            f.write(f"\n# cache test {time.time()}\n".encode())
        done = compose("--progress", "plain", "build", "timetable")
        output = done.stderr + done.stdout
    finally:
        with open(path, "wb") as f:
            f.write(original)
        compose("build", "timetable")
    step = next(line for line in output.splitlines() if "RUN pip install" in line).split()[0]
    assert f"{step} CACHED" in output


def test_only_scheduler_and_rabbitmq_ui_are_published():
    published = {name: [p["target"] for p in s.get("ports", [])] for name, s in config()["services"].items()}
    assert {k: v for k, v in published.items() if v} == {"scheduler": [8000], "rabbitmq": [15672]}


def test_services_use_service_names():
    env = config()["services"]["scheduler"]["environment"]
    assert env["ROOM_BOOKING_SERVICE_URL"] == "http://room-booking:8001"
    assert env["RABBITMQ_URL"].endswith("@rabbitmq:5672/")
    out = exec_py("scheduler", "import socket;print(socket.gethostbyname('room-booking'),"
                               "socket.gethostbyname('rabbitmq'))").split()
    assert len(out) == 2 and not any(ip.startswith("127.") for ip in out)


def test_startup_order_waits_for_healthy_dependencies():
    services = config()["services"]
    assert set(services["scheduler"]["depends_on"]) == {"room-booking", "rabbitmq"}
    for name in ("scheduler", "notifier", "timetable"):
        assert all(d["condition"] == "service_healthy" for d in services[name]["depends_on"].values())
    assert "container_name" not in services["notifier"]


def test_health_endpoints():
    assert status_of("/health/live") == 200 and status_of("/health/ready") == 200
    out = exec_py("scheduler", "import urllib.request\nfor p in ('live','ready'):\n"
                  "    print(urllib.request.urlopen('http://room-booking:8001/health/'+p).status)")
    assert out.split() == ["200", "200"]


# ---------- messaging and idempotency ----------
def test_exam_is_booked_notified_and_listed_once():
    status, body, _ = post(exam("EXAM-301", "2027-04-01"), "t-301")
    assert status == 201 and body["booking_id"] == "exam-EXAM-301"
    wait_until(delivered("EXAM-301"), 60)
    assert notified().count("EXAM-301") == 1 and timetable_ids().count("EXAM-301") == 1


def test_idempotency_key_replay_and_reuse():
    status, _, headers = post(exam("EXAM-301", "2027-04-01"), "t-301")
    assert status == 201 and headers.get("Idempotency-Replayed") == "true"
    assert post(exam("EXAM-301", "2027-04-02"), "t-301")[0] == 422      # same key, other body
    assert len(bookings()) == 1


def test_queues_are_durable_and_have_consumers():
    out = compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "name", "durable",
                  "--formatter", "json").stdout
    assert all(q["durable"] for q in json.loads(out))
    assert queues()["notifier.queue"][1] == 1 and queues()["timetable.queue"][1] == 1


def test_persistent_message_survives_broker_restart():
    compose("stop", "notifier")
    assert post(exam("EXAM-302", "2027-04-02"), "t-302")[0] == 201
    wait_until(lambda: queues()["notifier.queue"][0] == 1, 60)
    compose("restart", "rabbitmq")
    wait_until(healthy("rabbitmq"), 120)
    assert queues()["notifier.queue"][0] == 1            # still there after the restart
    compose("start", "notifier")
    wait_until(delivered("EXAM-302"), 90)
    assert notified().count("EXAM-302") == 1


def test_consumers_reconnect_after_broker_restart():
    compose("restart", "rabbitmq")
    wait_until(healthy("rabbitmq"), 120)
    wait_until(lambda: queues().get("timetable.queue", (0, 0))[1] == 1
               and queues().get("notifier.queue", (0, 0))[1] == 1, 90)
    events = {r["event"] for _, r in logs("timetable")}
    assert {"rabbitmq_connection_lost", "rabbitmq_reconnected"} <= events
    assert post(exam("EXAM-303", "2027-04-03"), "t-303")[0] == 201
    wait_until(delivered("EXAM-303"), 90)


# ---------- Room Booking failure ----------
def test_booking_failure_degrades_and_recovers():
    started = inspect(containers("scheduler")[0], "{{.State.StartedAt}}")
    compose("stop", "room-booking")
    wait_until(lambda: status_of("/health/ready") == 503, 30)
    assert status_of("/health/live") == 200
    wait_until(lambda: health("scheduler") == ["running/unhealthy"], 90)
    status, body, _ = post(exam("EXAM-304", "2027-04-04"), "t-304")
    assert status == 503 and body["error"] == "SERVICE_UNAVAILABLE"
    assert post(exam("EXAM-301", "2027-04-01"), "t-301")[0] == 201      # stored result still replays

    compose("start", "room-booking")
    wait_until(lambda: status_of("/health/ready") == 200, 60)
    wait_until(lambda: health("scheduler") == ["running/healthy"], 90)
    assert post(exam("EXAM-304", "2027-04-04"), "t-304")[0] == 201
    assert [b["booking_id"] for b in bookings()].count("exam-EXAM-304") == 1
    assert len(bookings()) == 4                                          # nothing lost, no duplicate
    assert inspect(containers("scheduler")[0], "{{.State.StartedAt}}") == started


# ---------- scaling ----------
def test_three_notifiers_share_thirty_exams_without_duplicates():
    compose("up", "-d", "--scale", "notifier=3", env={"NOTIFIER_DELAY_SECONDS": "0.3"})
    wait_until(healthy(*ALL, count=3), 120)
    wait_until(lambda: queues()["notifier.queue"][1] == 3, 60)
    ids = [f"EXAM-4{n:02d}" for n in range(30)]
    for n, exam_id in enumerate(ids):
        body = exam(exam_id, f"2027-05-{n + 1:02d}")
        assert post(body, f"t-{exam_id}")[0] == 201
    wait_until(lambda: set(ids) <= set(notified()) and set(ids) <= set(timetable_ids()), 120, 1)
    per_worker = {}
    for _, r in logs("notifier"):
        if r.get("event") == "notification_recorded" and r["exam_id"] in ids:
            per_worker[r["worker_id"]] = per_worker.get(r["worker_id"], 0) + 1
    print("\nper-worker notification counts:", per_worker)
    assert len(per_worker) == 3 and sum(per_worker.values()) == 30
    for exam_id in ids:
        assert notified().count(exam_id) == 1 and timetable_ids().count(exam_id) == 1


def test_three_booking_replicas_on_one_volume_do_not_double_book():
    compose("up", "-d", "--scale", "room-booking=3")
    wait_until(lambda: compose("ps", "room-booking").stdout.count("(healthy)") == 3, 120)
    code = '''
import json, urllib.request, urllib.error
def put(i, day):
    body = {"room_id": "R100", "date": "2027-07-%02d" % day, "start_hour": 9, "end_hour": 11, "purpose": "t"}
    req = urllib.request.Request("http://lab7-room-booking-%d:8001/bookings/t-%d-%d" % (i, day, i),
        method="PUT", data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    try:
        return urllib.request.urlopen(req, timeout=15).status
    except urllib.error.HTTPError as e:
        return e.code
from concurrent.futures import ThreadPoolExecutor
with ThreadPoolExecutor(3) as pool:
    print(json.dumps([sorted(pool.map(lambda i: put(i, day), (1, 2, 3))) for day in range(1, 11)]))
'''
    assert json.loads(exec_py("scheduler", code)) == [[201, 409, 409]] * 10
