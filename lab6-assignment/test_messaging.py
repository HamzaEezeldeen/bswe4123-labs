"""Integration tests for Lab 6. They use the REAL RabbitMQ (docker compose up -d) and real
subprocesses for the booking service, scheduler and consumers. Each test group uses its own
RABBIT_PREFIX, so queues never collide with each other or with the experiment.

  python -m pytest -v test_messaging.py
"""
import asyncio
import json
import os
import subprocess
import tempfile
import threading
import time
import uuid

import httpx
import pytest
from aio_pika import DeliveryMode, Message

import harness
import messaging
from messaging import Topology
from notifier import Notifier, failure_rate_from_env
from timetable import Timetable

CONTAINER = "lab6-rabbitmq"
MGMT = "http://127.0.0.1:15672/api"


# ---------- helpers ----------
def new_prefix():
    return f"t{uuid.uuid4().hex[:6]}."


def make_event(n, exam_id=None, message_id=None, date=None):
    exam_id = exam_id or f"EXAM-{n:03d}"
    return {"message_id": message_id or messaging.make_message_id(exam_id),
            "event_type": "exam.scheduled", "exam_id": exam_id, "course_code": "BSWE4321",
            "date": date or f"2027-02-{(n % 20) + 1:02d}", "start_hour": 8 + n % 6,
            "end_hour": 10 + n % 6, "room_id": "R20", "num_students": 10,
            "request_id": f"req-{uuid.uuid4().hex[:12]}", "created_at": messaging.now_iso()}


async def _publish(prefix, bodies, routing_key="exam.scheduled"):
    topo = Topology(prefix)
    conn = await messaging.connect_with_retry(robust=False)
    try:
        ch = await conn.channel()
        await messaging.declare_topology(ch, topo)
        ex = await ch.get_exchange(topo.exchange)
        for body in bodies:
            raw = body if isinstance(body, bytes) else json.dumps(body).encode()
            await ex.publish(Message(raw, delivery_mode=DeliveryMode.PERSISTENT,
                                     message_id=body.get("message_id") if isinstance(body, dict) else None,
                                     headers={"x-attempt": 1}), routing_key=routing_key)
    finally:
        await conn.close()


def publish(prefix, bodies):
    asyncio.run(_publish(prefix, bodies))


def depth(prefix, name, kind="queue"):
    topo = Topology(prefix)
    qname = {"queue": topo.queue, "dlq": topo.dlq}[kind](name)
    try:
        return asyncio.run(messaging.queue_depth(topo, qname))[0]
    except Exception:          # queue not declared yet (passive declare fails)
        return 0


def wait_for(fn, timeout=30, interval=0.2):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("condition not reached in time")


def run_consumer(name, handler, prefix, until, timeout=30, worker_id="test-worker"):
    """Run a ReliableConsumer in-process until until() is true."""
    async def go():
        consumer = messaging.ReliableConsumer(name, worker_id, handler, Topology(prefix))
        await consumer.start()
        end = time.monotonic() + timeout
        while time.monotonic() < end and not until():
            await asyncio.sleep(0.1)
        await asyncio.sleep(0.3)
        await consumer.close()
    asyncio.run(go())


def mgmt(path):
    return httpx.get(f"{MGMT}{path}", auth=("guest", "guest"), timeout=5).json()


def lines(path):
    with open(path, encoding="utf-8") as f:
        return [ln for ln in f.read().splitlines() if ln]


def broker_up():
    try:
        asyncio.run(messaging.connect_with_retry(robust=False, attempts=1))
        return True
    except Exception:
        return False


@pytest.fixture(scope="module", autouse=True)
def require_broker():
    assert broker_up(), "RabbitMQ is not running: docker compose up -d"


@pytest.fixture
def tmp():
    with tempfile.TemporaryDirectory(prefix="lab6-test-") as d:
        yield d


# ---------- stack with real booking service + scheduler ----------
@pytest.fixture(scope="module")
def stack():
    prefix = new_prefix()
    with tempfile.TemporaryDirectory(prefix="lab6-stack-") as d:
        procs = [harness.booking(d, os.path.join(d, "b.db")),
                 harness.scheduler(d, os.path.join(d, "s.db"), RABBIT_PREFIX=prefix)]
        try:
            for p in procs:
                p.start()
            harness.seed_rooms()
            yield {"prefix": prefix, "dir": d, "scheduler": procs[1], "db": os.path.join(d, "s.db")}
        finally:
            for p in procs:
                p.stop()


def post_exam(exam_id, date, key=None, start=8, end=10, students=15):
    return httpx.post("http://127.0.0.1:8004/exams", timeout=30,
                      headers={"Idempotency-Key": key or f"t-{exam_id}"},
                      json={"exam_id": exam_id, "course_code": "BSWE4999", "date": date,
                            "start_hour": start, "end_hour": end, "num_students": students})


# ================= Requirement 1: publishing =================
def test_successful_event_publication_and_schema(stack):
    r = post_exam("EXAM-901", "2027-03-01")
    assert r.status_code == 201
    topo = Topology(stack["prefix"])
    wait_for(lambda: depth(stack["prefix"], "notifier") >= 1 and depth(stack["prefix"], "timetable") >= 1)
    msgs = asyncio.run(messaging.peek_queue(topo.queue("notifier")))
    headers, body, mid = msgs[0]
    event = json.loads(body)
    assert event["event_type"] == "exam.scheduled" and event["exam_id"] == "EXAM-901"
    assert event["room_id"] == r.json()["room_id"] and event["request_id"] == r.json()["request_id"]
    for field in ("message_id", "course_code", "date", "start_hour", "end_hour", "created_at"):
        assert field in event
    assert event["message_id"] == mid == messaging.make_message_id("EXAM-901")


def test_topology_is_durable_and_messages_are_persistent(stack):
    topo = Topology(stack["prefix"])
    post_exam("EXAM-902", "2027-03-02")
    wait_for(lambda: depth(stack["prefix"], "notifier") >= 2)
    ex = mgmt(f"/exchanges/%2F/{topo.exchange}")
    assert ex["type"] == "topic" and ex["durable"] is True
    for q in (topo.queue("notifier"), topo.queue("timetable"), topo.dlq("notifier"),
              topo.dlq("timetable"), topo.retry_queue("notifier", 1)):
        assert mgmt(f"/queues/%2F/{q}")["durable"] is True, q
    assert topo.queue("notifier") != topo.queue("timetable")

    async def delivery_modes():
        conn = await messaging.connect_with_retry(robust=False)
        try:
            ch = await conn.channel()
            q = await ch.declare_queue(topo.queue("notifier"), passive=True)
            got = [await q.get(fail=False, no_ack=False) for _ in range(2)]
            modes = [m.delivery_mode for m in got if m]
            for m in got:
                if m:
                    await m.nack(requeue=True)
            return modes
        finally:
            await conn.close()
    modes = asyncio.run(delivery_modes())
    assert modes and all(m == DeliveryMode.PERSISTENT for m in modes)


def test_same_key_replay_creates_no_second_event(stack):
    first = post_exam("EXAM-903", "2027-03-03", key="replay-key")
    assert first.status_code == 201
    wait_for(lambda: messaging_stats(stack)["pending"] == 0)
    before = messaging_stats(stack)["total"]
    second = post_exam("EXAM-903", "2027-03-03", key="replay-key")           # saved reply replayed
    assert second.status_code == 201 and second.headers["Idempotency-Replayed"] == "true"
    third = post_exam("EXAM-903", "2027-03-03", key="another-key")           # same exam, new key
    assert third.status_code == 200
    time.sleep(1)
    assert messaging_stats(stack)["total"] == before


def messaging_stats(stack):
    return httpx.get("http://127.0.0.1:8004/outbox/stats", timeout=5).json()


def test_booking_succeeds_while_broker_down_and_outbox_recovers(stack):
    subprocess.run(["docker", "stop", CONTAINER], check=True, capture_output=True)
    try:
        t0 = time.monotonic()
        r = post_exam("EXAM-904", "2027-03-04")
        elapsed = time.monotonic() - t0
        assert r.status_code == 201                      # booking NOT rolled back
        assert elapsed < 5                               # response did not wait for RabbitMQ
        stats = messaging_stats(stack)
        assert stats["pending"] >= 1                     # the event is saved, waiting
        wait_for(lambda: stack["scheduler"].events("event_publish_failed"), timeout=15)
    finally:
        subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    wait_for(broker_up, timeout=90, interval=1)
    wait_for(lambda: messaging_stats(stack)["pending"] == 0, timeout=60)
    published = stack["scheduler"].events("event_published", exam_id="EXAM-904")
    assert published
    topo = Topology(stack["prefix"])
    bodies = [json.loads(b)["exam_id"] for _, b, _ in asyncio.run(messaging.peek_queue(topo.queue("notifier")))]
    assert "EXAM-904" in bodies


# ================= Requirement 3: reliable processing (real broker, in-process consumer) =================
def test_retry_with_exponential_backoff_then_success_and_ack_after_work():
    prefix, calls = new_prefix(), []

    def handler(event, attempt):
        calls.append((attempt, time.monotonic()))
        if attempt < 3:
            raise RuntimeError("temporary failure")
        return "processed"
    publish(prefix, [make_event(1)])
    run_consumer("notifier", handler, prefix, until=lambda: len(calls) >= 3)
    assert [a for a, _ in calls] == [1, 2, 3]            # attempt counter is explicit
    assert calls[1][1] - calls[0][1] >= 0.45             # ~0.5 s
    assert calls[2][1] - calls[1][1] >= 0.95             # ~1.0 s (exponential)
    assert depth(prefix, "notifier") == 0 and depth(prefix, "notifier", "dlq") == 0


def test_failed_message_goes_to_dlq_after_three_attempts():
    prefix, calls = new_prefix(), []

    def handler(event, attempt):
        calls.append(attempt)
        raise RuntimeError("always broken")
    publish(prefix, [make_event(2)])
    run_consumer("notifier", handler, prefix, until=lambda: depth(prefix, "notifier", "dlq") == 1, timeout=20)
    assert calls == [1, 2, 3]                            # never more than three attempts
    dead = asyncio.run(messaging.peek_queue(Topology(prefix).dlq("notifier")))
    assert len(dead) == 1
    headers = dead[0][0]
    assert headers["x-attempts"] == 3 and "always broken" in headers["x-failure-reason"]
    assert json.loads(dead[0][1])["exam_id"] == "EXAM-002"   # original body preserved
    assert depth(prefix, "notifier") == 0


def test_malformed_messages_go_straight_to_dlq_without_retry():
    prefix, calls = new_prefix(), []
    publish(prefix, [b"this is not json", {"message_id": "x", "event_type": "exam.scheduled"}])
    run_consumer("notifier", lambda e, a: calls.append(a), prefix,
                 until=lambda: depth(prefix, "notifier", "dlq") == 2, timeout=15)
    assert calls == []                                   # handler never called, no retries
    dead = asyncio.run(messaging.peek_queue(Topology(prefix).dlq("notifier")))
    assert len(dead) == 2 and all(h["x-failure-reason"].startswith("malformed") for h, _, _ in dead)
    assert all(h["x-attempts"] == 1 for h, _, _ in dead)


def test_message_not_acked_before_work_finishes():
    prefix = new_prefix()
    entered, release = threading.Event(), threading.Event()

    def handler(event, attempt):
        entered.set()
        release.wait(10)
        return "processed"
    publish(prefix, [make_event(3)])

    async def go():
        consumer = messaging.ReliableConsumer("notifier", "w", handler, Topology(prefix))
        await consumer.start()
        while not entered.is_set():
            await asyncio.sleep(0.05)
        await consumer._conn.close()                      # connection dies mid-processing
        release.set()
    asyncio.run(go())
    wait_for(lambda: depth(prefix, "notifier") == 1, timeout=10)   # redelivered: it was never acked


# ================= Notifier (real worker processes) =================
def test_failure_rate_validation():
    assert failure_rate_from_env({}) == 0.0              # disabled by default
    assert failure_rate_from_env({"NOTIFIER_FAILURE_RATE": "0.3"}) == 0.3
    for bad in ("1.5", "-0.1", "abc"):
        with pytest.raises(ValueError):
            failure_rate_from_env({"NOTIFIER_FAILURE_RATE": bad})


def test_two_notifiers_compete_on_one_queue_and_share_work(tmp):
    prefix = new_prefix()
    topo = Topology(prefix)
    publish(prefix, [])                                   # declare topology
    n = 24
    workers = [harness.notifier(tmp, w, tmp, RABBIT_PREFIX=prefix, NOTIFIER_DELAY_SECONDS=0.15)
               for w in ("notifier-1", "notifier-2")]
    try:
        assert asyncio.run(messaging.queue_depth(topo, topo.queue("notifier")))[0] == 0
        for w in workers:
            w.start()
        wait_for(lambda: all(w.events("consumer_started") for w in workers), timeout=20)
        publish(prefix, [make_event(i) for i in range(n)])
        out = os.path.join(tmp, "notifications.txt")
        wait_for(lambda: os.path.exists(out) and len(lines(out)) == n, timeout=40)
    finally:
        for w in workers:
            w.stop()
    counts = [len(w.events("notification_recorded")) for w in workers]
    assert sum(counts) == n and all(c > 0 for c in counts), counts   # both worked
    ids = [ln.split("message_id=")[1].split(" ")[0] for ln in lines(out)]
    assert len(set(ids)) == n


def test_notifier_stopped_while_queue_has_messages_then_drains(tmp):
    prefix = new_prefix()
    topo = Topology(prefix)
    publish(prefix, [make_event(i) for i in range(6)])
    time.sleep(0.5)
    assert depth(prefix, "notifier") == 6                 # broker retains them, no consumer running
    w = harness.notifier(tmp, "notifier-1", tmp, RABBIT_PREFIX=prefix).start()
    try:
        wait_for(lambda: depth(prefix, "notifier") == 0 and
                 os.path.exists(os.path.join(tmp, "notifications.txt")) and
                 len(lines(os.path.join(tmp, "notifications.txt"))) == 6, timeout=30)
    finally:
        w.stop()


def test_duplicate_delivery_and_dedup_survives_restart(tmp):
    prefix = new_prefix()
    event = make_event(7)
    out = os.path.join(tmp, "notifications.txt")
    w = harness.notifier(tmp, "notifier-1", tmp, RABBIT_PREFIX=prefix).start()
    try:
        publish(prefix, [event, event])                   # the SAME message_id delivered twice
        wait_for(lambda: w.events("duplicate_skipped"), timeout=20)
    finally:
        w.stop()
    assert len(lines(out)) == 1                           # one e-mail, one dedup log
    assert len(w.events("notification_recorded")) == 1
    w2 = harness.notifier(tmp, "notifier-2", tmp, RABBIT_PREFIX=prefix).start()   # restarted process
    try:
        publish(prefix, [event])
        wait_for(lambda: w2.events("duplicate_skipped"), timeout=20)
    finally:
        w2.stop()
    assert len(lines(out)) == 1
    assert depth(prefix, "notifier") == 0                 # duplicates were acknowledged


def test_injected_failures_retry_and_end_in_dlq_with_rate_one(tmp):
    prefix = new_prefix()
    w = harness.notifier(tmp, "notifier-1", tmp, RABBIT_PREFIX=prefix, NOTIFIER_FAILURE_RATE=1.0).start()
    try:
        publish(prefix, [make_event(8)])
        wait_for(lambda: depth(prefix, "notifier", "dlq") == 1, timeout=30)
    finally:
        w.stop()
    assert len(w.events("processing_failed")) == 3
    assert len(w.events("retry_scheduled")) == 2
    assert [r["backoff_seconds"] for r in w.events("retry_scheduled")] == [0.5, 1.0]
    assert not os.path.exists(os.path.join(tmp, "notifications.txt")) or not lines(
        os.path.join(tmp, "notifications.txt"))           # nothing recorded as success
    assert len(w.events("message_dead_lettered")) == 1


def test_notifier_file_recovery_after_crash_between_write_and_commit(tmp):
    """Crash window: line already in the file but the DB row was never committed."""
    event = make_event(9)
    n = Notifier("notifier-1", tmp)
    line = (f"x | worker=crashed | message_id={event['message_id']} | exam_id={event['exam_id']} | EMAIL\n")
    with open(n.outbox_file, "w", encoding="utf-8") as f:
        f.write(line)
    assert n.handle(event, 1) == "processed"              # redelivery: no second line
    assert len(lines(n.outbox_file)) == 1
    assert n.handle(event, 1) == "duplicate"


# ================= Timetable consumer =================
def test_timetable_unique_rows_dedup_and_restart(tmp):
    prefix = new_prefix()
    events = [make_event(i) for i in range(5)]
    same_exam_new_id = make_event(0, message_id=str(uuid.uuid4()))      # same exam, different message
    publish(prefix, [events[0], events[1], events[1], same_exam_new_id])   # consumer is "stopped"
    table = Timetable(tmp)
    run_consumer("timetable", table.handle, prefix, until=lambda: depth(prefix, "timetable") == 0
                 and len(json.load(open(table.json_path))["dates"]) >= 1, timeout=15)
    # restart: new Timetable object on the same files, remaining events + replay of an old one
    publish(prefix, [events[2], events[3], events[4], events[0]])
    table2 = Timetable(tmp)
    run_consumer("timetable", table2.handle, prefix, until=lambda: False, timeout=4)
    doc = json.load(open(table2.json_path))
    rows = [e for day in doc["dates"].values() for e in day]
    assert doc["total_exams"] == 5 == len(rows)
    assert sorted(r["exam_id"] for r in rows) == sorted(e["exam_id"] for e in events)
    assert len({r["exam_id"] for r in rows}) == 5         # each exam exactly once
    assert list(doc["dates"]) == sorted(doc["dates"])     # grouped by date
    assert depth(prefix, "timetable") == 0
