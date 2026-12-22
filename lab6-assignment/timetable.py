"""Timetable consumer (Lab 6): keeps the exam timetable grouped by date as a JSON file.

  python timetable.py

Environment: LAB6_DATA_DIR (default data) -> timetable.db (internal state) + timetable.json,
             TIMETABLE_FAILURE_RATE (0..1, tests only, default 0), RABBIT_PREFIX, RABBITMQ_URL.

Crash safety: the source of truth is SQLite. One transaction records the processed message_id AND
the timetable row (INSERT OR IGNORE on exam_id). After the commit, timetable.json is regenerated
deterministically from the table and replaced atomically (write temp file + os.replace). The ack is
sent after that. If the process dies between commit and JSON write, the redelivered message is a
duplicate, and the duplicate path regenerates the JSON again (also done at start-up).
"""
import asyncio
import json
import os
import random
import sqlite3
import sys

import messaging
import observability
from observability import log_event


class Timetable:
    def __init__(self, data_dir, failure_rate=0.0, rng=None):
        os.makedirs(data_dir, exist_ok=True)
        self.db_path = os.path.join(data_dir, "timetable.db")
        self.json_path = os.path.join(data_dir, "timetable.json")
        self.failure_rate, self.rng = failure_rate, rng or random.Random()
        con = self._connect()
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("CREATE TABLE IF NOT EXISTS processed_messages (message_id TEXT PRIMARY KEY, "
                    "exam_id TEXT NOT NULL, processed_at TEXT NOT NULL)")
        con.execute("""CREATE TABLE IF NOT EXISTS entries (exam_id TEXT PRIMARY KEY, course_code TEXT,
                    date TEXT, start_hour INTEGER, end_hour INTEGER, room_id TEXT, message_id TEXT)""")
        con.close()
        self.write_json()

    def _connect(self):
        con = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        con.row_factory = sqlite3.Row
        return con

    def write_json(self):
        con = self._connect()
        try:
            rows = con.execute("SELECT * FROM entries ORDER BY date, start_hour, exam_id").fetchall()
        finally:
            con.close()
        grouped = {}
        for r in rows:
            grouped.setdefault(r["date"], []).append({
                "exam_id": r["exam_id"], "course_code": r["course_code"],
                "start_hour": r["start_hour"], "end_hour": r["end_hour"], "room_id": r["room_id"]})
        doc = {"total_exams": len(rows), "dates": grouped}
        tmp = self.json_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(doc, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.json_path)

    def handle(self, event, attempt):
        mid = event["message_id"]
        con = self._connect()
        try:
            if con.execute("SELECT 1 FROM processed_messages WHERE message_id = ?", (mid,)).fetchone():
                self.write_json()
                log_event("duplicate_skipped", worker_id="timetable-1", message_id=mid,
                          exam_id=event["exam_id"], attempt_number=attempt, status="duplicate",
                          effect="timetable", reason="message_id already processed")
                return "duplicate"
            if self.failure_rate and self.rng.random() < self.failure_rate:
                raise RuntimeError("injected timetable failure")
            con.execute("BEGIN IMMEDIATE")
            try:
                con.execute("INSERT INTO processed_messages VALUES (?, ?, datetime('now'))",
                            (mid, event["exam_id"]))
                cur = con.execute("INSERT OR IGNORE INTO entries VALUES (?, ?, ?, ?, ?, ?, ?)",
                                  (event["exam_id"], event["course_code"], event["date"],
                                   event["start_hour"], event["end_hour"], event["room_id"], mid))
                inserted = cur.rowcount == 1
                con.execute("COMMIT")
            except BaseException:
                if con.in_transaction:
                    con.execute("ROLLBACK")
                raise
            self.write_json()
            if not inserted:
                log_event("duplicate_skipped", worker_id="timetable-1", message_id=mid,
                          exam_id=event["exam_id"], attempt_number=attempt, status="duplicate",
                          effect="timetable", reason="exam_id already in timetable")
                return "duplicate"
            log_event("timetable_updated", worker_id="timetable-1", message_id=mid,
                      exam_id=event["exam_id"], attempt_number=attempt, status="success",
                      date=event["date"])
            return "processed"
        finally:
            con.close()


def main():
    observability.configure("timetable", sys.stdout)
    rate = float(os.environ.get("TIMETABLE_FAILURE_RATE", "0"))
    table = Timetable(os.environ.get("LAB6_DATA_DIR", "data"), rate)
    consumer = messaging.ReliableConsumer("timetable", "timetable-1", table.handle)
    try:
        asyncio.run(messaging.run_consumer_forever(consumer))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
