"""Notifier consumer (Lab 6): simulates e-mailing the students of a scheduled exam.

Run two competing workers on the SAME durable queue (notifier.queue):
  python notifier.py --worker-id notifier-1
  python notifier.py --worker-id notifier-2

Environment:
  NOTIFIER_FAILURE_RATE      0..1 injected transient failure BEFORE the effect is committed (default 0 = off)
  NOTIFIER_DELAY_SECONDS     simulated e-mail latency per message (default 0)
  DATA_DIR              folder with notifier.db and notifications.txt (default data)
  RABBIT_PREFIX, RABBITMQ_URL, RETRY_DELAYS   see messaging.py

Durability / dedup design (one writer at a time via SQLite BEGIN IMMEDIATE, shared by all workers):
  inside ONE transaction: check processed_messages -> append the line to the outbox FILE
  (only if that message_id is not already in the file) + fsync -> insert processed_messages -> COMMIT.
  The message is acked after the COMMIT. A crash between the file append and the COMMIT leaves a line
  but no DB row; the redelivery finds the line, does not append again and records the row.
  So the file holds exactly one line per message_id even across crashes (deterministic recovery).
"""
import argparse
import asyncio
import os
import random
import socket
import sqlite3
import sys
import time

import messaging
import jsonlog
from jsonlog import log_event


class InjectedFailure(Exception):
    pass


def failure_rate_from_env(env=None):
    env = os.environ if env is None else env
    raw = env.get("NOTIFIER_FAILURE_RATE", "0")
    try:
        rate = float(raw)
    except ValueError:
        raise ValueError("NOTIFIER_FAILURE_RATE must be a number between 0 and 1")
    if not 0 <= rate <= 1:
        raise ValueError("NOTIFIER_FAILURE_RATE must be between 0 and 1")
    return rate


class Notifier:
    def __init__(self, worker_id, data_dir, failure_rate=0.0, delay=0.0, rng=None):
        self.worker_id, self.failure_rate, self.delay = worker_id, failure_rate, delay
        self.rng = rng or random.Random()
        os.makedirs(data_dir, exist_ok=True)
        self.db_path = os.path.join(data_dir, "notifier.db")
        self.outbox_file = os.path.join(data_dir, "notifications.txt")
        self._init_db()

    def _init_db(self, attempts=20):
        """Replicas start together on one volume: retry while another one holds the lock."""
        for attempt in range(1, attempts + 1):
            con = self._connect()
            try:
                con.execute("PRAGMA journal_mode=WAL")
                con.execute("""CREATE TABLE IF NOT EXISTS processed_messages (
                    message_id TEXT PRIMARY KEY, exam_id TEXT NOT NULL, worker_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL, processed_at TEXT NOT NULL)""")
                return
            except sqlite3.OperationalError:
                if attempt == attempts:
                    raise
                time.sleep(0.2)
            finally:
                con.close()

    def _connect(self):
        con = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        con.row_factory = sqlite3.Row
        return con

    def _already(self, con, message_id):
        return con.execute("SELECT 1 FROM processed_messages WHERE message_id = ?",
                           (message_id,)).fetchone() is not None

    def _line_present(self, message_id):
        try:
            with open(self.outbox_file, encoding="utf-8") as f:
                return any(f"message_id={message_id} " in line for line in f)
        except FileNotFoundError:
            return False

    def handle(self, event, attempt):
        mid = event["message_id"]
        con = self._connect()
        try:
            if self._already(con, mid):
                log_event("duplicate_skipped", worker_id=self.worker_id, message_id=mid,
                          exam_id=event["exam_id"], attempt_number=attempt, status="duplicate",
                          effect="notification")
                return "duplicate"
            if self.delay:
                time.sleep(self.delay)
            if self.failure_rate and self.rng.random() < self.failure_rate:
                raise InjectedFailure("injected notifier failure (NOTIFIER_FAILURE_RATE)")
            con.execute("BEGIN IMMEDIATE")
            try:
                if self._already(con, mid):          # another worker won the race
                    con.execute("ROLLBACK")
                    log_event("duplicate_skipped", worker_id=self.worker_id, message_id=mid,
                              exam_id=event["exam_id"], attempt_number=attempt,
                              status="duplicate", effect="notification")
                    return "duplicate"
                if not self._line_present(mid):
                    line = (f"{messaging.now_iso()} | worker={self.worker_id} | message_id={mid} "
                            f"| exam_id={event['exam_id']} | EMAIL to students of {event['course_code']}: "
                            f"exam on {event['date']} {event['start_hour']}:00-{event['end_hour']}:00 "
                            f"in room {event['room_id']}\n")
                    with open(self.outbox_file, "a", encoding="utf-8") as f:
                        f.write(line)
                        f.flush()
                        os.fsync(f.fileno())
                con.execute("INSERT INTO processed_messages VALUES (?, ?, ?, ?, ?)",
                            (mid, event["exam_id"], self.worker_id, attempt, messaging.now_iso()))
                con.execute("COMMIT")
            except BaseException:
                if con.in_transaction:
                    con.execute("ROLLBACK")
                raise
            log_event("notification_recorded", worker_id=self.worker_id, message_id=mid,
                      exam_id=event["exam_id"], attempt_number=attempt, status="success",
                      outbox_file=os.path.basename(self.outbox_file))
            return "processed"
        finally:
            con.close()


def main(argv=None):
    p = argparse.ArgumentParser(description="Notifier consumer")
    p.add_argument("--worker-id", default=os.environ.get("WORKER_ID") or f"notifier-{socket.gethostname()}",
                   help="default: notifier-<container id>, so every replica is distinguishable")
    p.add_argument("--data-dir", default=os.environ.get("DATA_DIR", "data"))
    args = p.parse_args(argv)
    rate = failure_rate_from_env()
    jsonlog.configure("notifier", sys.stdout)
    notifier = Notifier(args.worker_id, args.data_dir, rate,
                        float(os.environ.get("NOTIFIER_DELAY_SECONDS", "0")))
    log_event("worker_config", worker_id=args.worker_id, failure_rate=rate,
              delay_seconds=notifier.delay, status="starting")
    consumer = messaging.ReliableConsumer("notifier", args.worker_id, notifier.handle)
    try:
        asyncio.run(messaging.run_consumer_forever(consumer))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
