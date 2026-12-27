"""RabbitMQ topology, event schema, transactional outbox and reliable consumer base (Lab 6).

Topology (every name is prefixed with RABBIT_PREFIX, "" by default, so tests and
experiments can run on isolated queues in the same broker):

  exchange  exam.events            topic, durable       routing key  exam.scheduled
  queue     notifier.queue         durable, bound to exam.events  (shared by ALL notifier workers)
  queue     timetable.queue        durable, bound to exam.events  (its own queue)
  queue     <name>.retry.<n>       durable, x-message-ttl = backoff delay, dead-letters back
                                   to <name>.queue through the default exchange
  queue     <name>.dlq             durable dead-letter queue

Every message is published persistent (delivery_mode=2) to durable queues with publisher
confirms. Consumers use manual acks and prefetch 1.
"""
import asyncio
import json
import os
import sqlite3
import time
import uuid
from datetime import datetime, timezone

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message

from jsonlog import log_event, request_id_var

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/")
EVENT_TYPE = "exam.scheduled"
ROUTING_KEY = "exam.scheduled"
MAX_ATTEMPTS = 3                              # total processing attempts (first try included)
RECONNECT_BASE = float(os.environ.get("RECONNECT_BASE_SECONDS", "1"))
RECONNECT_MAX = float(os.environ.get("RECONNECT_MAX_SECONDS", "10"))
HEARTBEAT_FILE = os.environ.get("HEARTBEAT_FILE", "/tmp/consumer.ready")
RETRY_DELAYS = [float(x) for x in os.environ.get("RETRY_DELAYS", "0.5,1.0,2.0").split(",")]
CONSUMERS = ("notifier", "timetable")
_NAMESPACE = uuid.UUID("6f1c1d0e-1b7a-4b43-9d0e-5b1f3c2a7e11")


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Topology:
    def __init__(self, prefix=None):
        p = os.environ.get("RABBIT_PREFIX", "") if prefix is None else prefix
        self.prefix = p
        self.exchange = f"{p}exam.events"

    def queue(self, name):
        return f"{self.prefix}{name}.queue"

    def dlq(self, name):
        return f"{self.prefix}{name}.dlq"

    def retry_queue(self, name, attempt):
        """Queue used after failed attempt number `attempt` (1-based)."""
        return f"{self.prefix}{name}.retry.{attempt}"


async def declare_topology(channel, topo, names=CONSUMERS):
    """Idempotently declare everything. Returns {name: main_queue}."""
    exchange = await channel.declare_exchange(topo.exchange, ExchangeType.TOPIC, durable=True)
    queues = {}
    for name in names:
        main = await channel.declare_queue(topo.queue(name), durable=True)
        await main.bind(exchange, routing_key=ROUTING_KEY)
        for attempt in range(1, MAX_ATTEMPTS):          # waits after attempt 1 and 2
            delay = RETRY_DELAYS[min(attempt - 1, len(RETRY_DELAYS) - 1)]
            await channel.declare_queue(topo.retry_queue(name, attempt), durable=True, arguments={
                "x-message-ttl": int(delay * 1000),
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": topo.queue(name)})
        await channel.declare_queue(topo.dlq(name), durable=True)
        queues[name] = main
    return queues


# ---------- Event schema ----------
def make_message_id(exam_id):
    """Stable identity of the LOGICAL event: the same exam always yields the same ID."""
    return str(uuid.uuid5(_NAMESPACE, f"{EVENT_TYPE}:{exam_id}"))


def build_event(exam_body, request_id, created_at=None):
    return {"message_id": make_message_id(exam_body["exam_id"]), "event_type": EVENT_TYPE,
            "exam_id": exam_body["exam_id"], "course_code": exam_body["course_code"],
            "date": exam_body["date"], "start_hour": exam_body["start_hour"],
            "end_hour": exam_body["end_hour"], "room_id": exam_body["room_id"],
            "num_students": exam_body.get("num_students"),
            "request_id": request_id, "created_at": created_at or now_iso()}


class MalformedMessage(Exception):
    """Never retried: goes straight to the DLQ."""


_FIELDS = {"message_id": str, "event_type": str, "exam_id": str, "course_code": str, "date": str,
           "start_hour": int, "end_hour": int, "room_id": str, "request_id": str, "created_at": str}


def parse_event(body: bytes) -> dict:
    try:
        event = json.loads(body)
    except (ValueError, UnicodeDecodeError) as exc:
        raise MalformedMessage(f"body is not valid JSON: {exc}")
    if not isinstance(event, dict):
        raise MalformedMessage("body is not a JSON object")
    for field, kind in _FIELDS.items():
        if field not in event:
            raise MalformedMessage(f"missing field '{field}'")
        if not isinstance(event[field], kind) or isinstance(event[field], bool):
            raise MalformedMessage(f"field '{field}' must be {kind.__name__}")
    if event["event_type"] != EVENT_TYPE:
        raise MalformedMessage(f"unexpected event_type '{event['event_type']}'")
    return event


# ---------- Transactional outbox (SQLite) ----------
def _connect(db_path):
    con = sqlite3.connect(db_path, timeout=10, isolation_level=None)
    con.row_factory = sqlite3.Row
    return con


def outbox_init(db_path):
    con = _connect(db_path)
    try:
        con.execute("""CREATE TABLE IF NOT EXISTS outbox (
            message_id TEXT PRIMARY KEY,
            exam_id TEXT NOT NULL UNIQUE,      -- one logical event per exam
            payload TEXT NOT NULL,
            request_id TEXT NOT NULL,
            created_at TEXT NOT NULL,
            published_at TEXT,                 -- NULL = still pending
            publish_attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT)""")
    finally:
        con.close()


def outbox_add(db_path, event) -> bool:
    """Durably save the event. False if this exam already has one (replay: no new event)."""
    con = _connect(db_path)
    try:
        cur = con.execute(
            "INSERT OR IGNORE INTO outbox (message_id, exam_id, payload, request_id, created_at) "
            "VALUES (?, ?, ?, ?, ?)", (event["message_id"], event["exam_id"],
                                       json.dumps(event, sort_keys=True), event["request_id"],
                                       event["created_at"]))
        return cur.rowcount == 1
    finally:
        con.close()


def outbox_pending(db_path, limit=50):
    con = _connect(db_path)
    try:
        return [dict(r) for r in con.execute(
            "SELECT * FROM outbox WHERE published_at IS NULL ORDER BY created_at, exam_id LIMIT ?",
            (limit,))]
    finally:
        con.close()


def outbox_mark_published(db_path, message_id):
    con = _connect(db_path)
    try:
        con.execute("UPDATE outbox SET published_at = ?, publish_attempts = publish_attempts + 1, "
                    "last_error = NULL WHERE message_id = ?", (now_iso(), message_id))
    finally:
        con.close()


def outbox_mark_failed(db_path, message_id, error):
    con = _connect(db_path)
    try:
        con.execute("UPDATE outbox SET publish_attempts = publish_attempts + 1, last_error = ? "
                    "WHERE message_id = ?", (error[:300], message_id))
    finally:
        con.close()


def outbox_stats(db_path):
    con = _connect(db_path)
    try:
        row = con.execute("SELECT COUNT(*) AS total, COALESCE(SUM(published_at IS NOT NULL),0) AS "
                          "published, COALESCE(SUM(published_at IS NULL),0) AS pending FROM outbox").fetchone()
        return dict(row)
    finally:
        con.close()


class OutboxPublisher:
    """Background task: publishes pending outbox rows with publisher confirms."""

    def __init__(self, db_path, topo=None):
        self.db_path, self.topo = db_path, topo or Topology()
        self.wakeup = asyncio.Event()
        self._stop = False
        self._conn = self._exchange = None

    def notify(self):
        self.wakeup.set()

    async def _open(self):
        self._conn = await aio_pika.connect(RABBITMQ_URL, timeout=2)
        channel = await self._conn.channel(publisher_confirms=True)
        await declare_topology(channel, self.topo)      # queues exist before the first publish
        self._exchange = await channel.get_exchange(self.topo.exchange)

    async def _close(self):
        try:
            if self._conn is not None:
                await self._conn.close()
        except Exception:
            pass
        self._conn = self._exchange = None

    async def run(self):
        outbox_init(self.db_path)
        failures = 0
        while not self._stop:
            rows = await asyncio.to_thread(outbox_pending, self.db_path)
            if rows:
                try:
                    if self._exchange is None:
                        await self._open()
                    for row in rows:
                        await self._publish_one(row)
                    failures = 0
                except Exception as exc:
                    failures += 1
                    await self._close()
                    request_id_var.set(rows[0]["request_id"])
                    log_event("event_publish_failed", "WARNING", message_id=rows[0]["message_id"],
                              exam_id=rows[0]["exam_id"], status="pending", error=str(exc)[:200],
                              pending_in_batch=len(rows))
                    await asyncio.to_thread(outbox_mark_failed, self.db_path,
                                            rows[0]["message_id"], str(exc))
                    await asyncio.sleep(min(0.5 * 2 ** (failures - 1), 5))
                    continue
            self.wakeup.clear()
            try:
                await asyncio.wait_for(self.wakeup.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass
        await self._close()

    async def _publish_one(self, row):
        started = time.perf_counter()
        request_id_var.set(row["request_id"])
        message = Message(row["payload"].encode(), delivery_mode=DeliveryMode.PERSISTENT,
                          content_type="application/json", message_id=row["message_id"],
                          type=EVENT_TYPE, headers={"x-attempt": 1})
        await self._exchange.publish(message, routing_key=ROUTING_KEY, mandatory=True)
        await asyncio.to_thread(outbox_mark_published, self.db_path, row["message_id"])
        log_event("event_published", message_id=row["message_id"], exam_id=row["exam_id"],
                  status="published", routing_key=ROUTING_KEY, exchange=self.topo.exchange,
                  duration_ms=round((time.perf_counter() - started) * 1000, 1))

    def stop(self):
        self._stop = True
        self.wakeup.set()


# ---------- Reliable consumer ----------
class PermanentFailure(Exception):
    """Raised by a handler for an error that retrying cannot fix: straight to the DLQ."""


class ReliableConsumer:
    """Manual ack, retries via TTL retry queues, DLQ, malformed handling.

    handler(event, attempt) is a BLOCKING function returning "processed" or "duplicate".
    The ack is sent only after the handler returned (its effect is durably recorded).
    """

    def __init__(self, name, worker_id, handler, topo=None):
        self.name, self.worker_id, self.handler = name, worker_id, handler
        self.topo = topo or Topology()
        self._conn = self._channel = None

    async def start(self):
        """One connection attempt. Sets self.lost when the connection or channel closes."""
        self.lost = asyncio.Event()
        self._conn = await aio_pika.connect(RABBITMQ_URL, timeout=5)
        self._conn.close_callbacks.add(lambda *_: self.lost.set())
        self._channel = await self._conn.channel()
        self._channel.close_callbacks.add(lambda *_: self.lost.set())
        await self._channel.set_qos(prefetch_count=1)
        queues = await declare_topology(self._channel, self.topo)
        await queues[self.name].consume(self.on_message)
        log_event("consumer_started", worker_id=self.worker_id, queue=self.topo.queue(self.name),
                  status="ready")

    async def close(self):
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:
                pass

    async def on_message(self, message: aio_pika.abc.AbstractIncomingMessage):
        started = time.perf_counter()
        attempt = int((message.headers or {}).get("x-attempt", 1))
        token = request_id_var.set("-")
        try:
            try:
                event = parse_event(message.body)
            except MalformedMessage as exc:
                log_event("message_malformed", "ERROR", worker_id=self.worker_id,
                          message_id=message.message_id, attempt_number=attempt, error=str(exc))
                await self._dead_letter(message, attempt, f"malformed: {exc}")
                return
            request_id_var.set(event["request_id"])
            log_event("event_received", worker_id=self.worker_id, message_id=event["message_id"],
                      exam_id=event["exam_id"], attempt_number=attempt, status="received",
                      redelivered=message.redelivered)
            try:
                result = await asyncio.to_thread(self.handler, event, attempt)
            except PermanentFailure as exc:
                await self._dead_letter(message, attempt, f"permanent failure: {exc}", event)
                return
            except Exception as exc:
                await self._failed(message, event, attempt, exc)
                return
            await message.ack()
            log_event("message_acked", worker_id=self.worker_id, message_id=event["message_id"],
                      exam_id=event["exam_id"], attempt_number=attempt, status=result,
                      duration_ms=round((time.perf_counter() - started) * 1000, 1))
        finally:
            request_id_var.reset(token)

    async def _failed(self, message, event, attempt, exc):
        reason = f"{type(exc).__name__}: {exc}"
        will_retry = attempt < MAX_ATTEMPTS
        log_event("processing_failed", "WARNING", worker_id=self.worker_id,
                  message_id=event["message_id"], exam_id=event["exam_id"],
                  attempt_number=attempt, status="failed", error=reason,
                  retry_decision="retry" if will_retry else "dead_letter")
        if not will_retry:
            await self._dead_letter(message, attempt, f"max attempts ({MAX_ATTEMPTS}) exceeded; "
                                    f"last error: {reason}", event)
            return
        delay = RETRY_DELAYS[min(attempt - 1, len(RETRY_DELAYS) - 1)]
        headers = {**(message.headers or {}), "x-attempt": attempt + 1, "x-last-error": reason[:300]}
        retry = Message(message.body, delivery_mode=DeliveryMode.PERSISTENT,
                        content_type=message.content_type, message_id=message.message_id,
                        type=message.type, headers=headers)
        try:     # confirmed publish BEFORE the ack of the original
            await self._channel.default_exchange.publish(
                retry, routing_key=self.topo.retry_queue(self.name, attempt), mandatory=True)
        except Exception as exc2:
            log_event("retry_publish_failed", "ERROR", worker_id=self.worker_id,
                      message_id=event["message_id"], error=str(exc2)[:200])
            await message.nack(requeue=True)
            return
        await message.ack()
        log_event("retry_scheduled", "WARNING", worker_id=self.worker_id,
                  message_id=event["message_id"], exam_id=event["exam_id"],
                  attempt_number=attempt, next_attempt_number=attempt + 1, backoff_seconds=delay,
                  status="retry_scheduled", retry_queue=self.topo.retry_queue(self.name, attempt))

    async def _dead_letter(self, message, attempt, reason, event=None):
        headers = {**(message.headers or {}), "x-failure-reason": reason[:500],
                   "x-attempts": attempt, "x-failed-at": now_iso(), "x-worker-id": self.worker_id,
                   "x-original-queue": self.topo.queue(self.name)}
        dead = Message(message.body, delivery_mode=DeliveryMode.PERSISTENT,
                       content_type=message.content_type, message_id=message.message_id,
                       type=message.type, headers=headers)
        try:     # the original is acked only after the DLQ publish is confirmed
            await self._channel.default_exchange.publish(
                dead, routing_key=self.topo.dlq(self.name), mandatory=True)
        except Exception as exc:
            log_event("dead_letter_publish_failed", "ERROR", worker_id=self.worker_id,
                      message_id=message.message_id, error=str(exc)[:200])
            await message.nack(requeue=True)
            return
        await message.ack()
        log_event("message_dead_lettered", "ERROR", worker_id=self.worker_id,
                  message_id=(event or {}).get("message_id", message.message_id),
                  exam_id=(event or {}).get("exam_id"), attempt_number=attempt,
                  status="dead_lettered", error=reason, dlq=self.topo.dlq(self.name))


def next_backoff(delay):
    """1, 2, 4, 8 ... capped at RECONNECT_MAX seconds."""
    return min(delay * 2, RECONNECT_MAX)


async def run_consumer_forever(consumer):
    """Wait for RabbitMQ, consume, and reconnect with exponential backoff forever.

    While connected HEARTBEAT_FILE is refreshed (the container health check reads it)."""
    delay, attempt, connected_before = RECONNECT_BASE, 0, False
    try:
        while True:
            attempt += 1
            log_event("rabbitmq_connect_attempt", worker_id=consumer.worker_id, attempt_number=attempt)
            try:
                await consumer.start()
            except Exception as exc:
                await consumer.close()
                log_event("rabbitmq_connect_failed", "WARNING", worker_id=consumer.worker_id,
                          attempt_number=attempt, backoff_seconds=delay,
                          error=f"{type(exc).__name__}: {exc}"[:200])
            else:
                log_event("rabbitmq_reconnected" if connected_before else "rabbitmq_connected",
                          worker_id=consumer.worker_id, attempt_number=attempt, status="consuming")
                delay, attempt, connected_before = RECONNECT_BASE, 0, True
                while not consumer.lost.is_set():
                    with open(HEARTBEAT_FILE, "w") as f:
                        f.write(now_iso())
                    try:
                        await asyncio.wait_for(consumer.lost.wait(), timeout=2)
                    except asyncio.TimeoutError:
                        pass
                if os.path.exists(HEARTBEAT_FILE):
                    os.remove(HEARTBEAT_FILE)
                log_event("rabbitmq_connection_lost", "WARNING", worker_id=consumer.worker_id,
                          backoff_seconds=delay)
                await consumer.close()
            await asyncio.sleep(delay)
            delay = next_backoff(delay)
    finally:
        await consumer.close()


# ---------- Helpers for tests / experiment ----------
async def queue_depth(topo, queue_name):
    """(ready messages, consumer count) via a passive declare."""
    conn = await aio_pika.connect(RABBITMQ_URL, timeout=3)
    try:
        channel = await conn.channel()
        q = await channel.declare_queue(queue_name, passive=True)
        return q.declaration_result.message_count, q.declaration_result.consumer_count
    finally:
        await conn.close()


async def peek_queue(queue_name, limit=500):
    """Read (without removing) the messages of a queue: [(headers, body_text)]."""
    conn = await aio_pika.connect(RABBITMQ_URL, timeout=3)
    out = []
    try:
        channel = await conn.channel()
        q = await channel.declare_queue(queue_name, passive=True)
        msgs = []
        for _ in range(limit):
            m = await q.get(fail=False, no_ack=False)
            if m is None:
                break
            msgs.append(m)
            out.append((dict(m.headers or {}), m.body.decode("utf-8", "replace"), m.message_id))
        for m in msgs:
            await m.nack(requeue=True)
    finally:
        await conn.close()
    return out
