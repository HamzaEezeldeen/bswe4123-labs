"""The real Lab 6 experiment (nothing is simulated or pre-printed):

  python run_experiment.py [--csv exams_sample.csv] [--failure-rate 0.3]

Requires RabbitMQ (docker compose up -d). Starts the Room Booking Service, the Exam Scheduler, the
Timetable consumer and two Notifier workers (NOTIFIER_FAILURE_RATE=0.3), schedules the CSV through
the Lab 5 CLI (`exams.py schedule-batch`) in two halves, hard-stops notifier-2 between the halves,
restarts it, waits until the broker has settled, replays the whole CSV (idempotent: must create no
new events), then measures everything from the real databases, queues and JSON logs.

Each run uses a fresh data folder and a fresh RABBIT_PREFIX (isolated queues).
Output (git-ignored): data/<run>/ (databases, notifications.txt, timetable.json, results.json,
trace.txt) and logs/<run>/ (raw JSON logs of every process).
"""
import argparse
import asyncio
import csv
import json
import os
import re
import sys
import time

import httpx

import harness
import messaging
from messaging import Topology

HERE = os.path.dirname(os.path.abspath(__file__))


def read_rows(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def sqlite_rows(db, sql):
    import sqlite3
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(sql)]
    finally:
        con.close()


def depth(topo, qname):
    try:
        return asyncio.run(messaging.queue_depth(topo, qname))[0]
    except Exception:
        return 0


def settled(topo, notifier_db, timetable_db, outbox_db, expected):
    published = sqlite_rows(outbox_db, "SELECT COUNT(*) n FROM outbox WHERE published_at IS NOT NULL")[0]["n"]
    if published < expected:
        return False
    done_n = sqlite_rows(notifier_db, "SELECT COUNT(*) n FROM processed_messages")[0]["n"] + depth(topo, topo.dlq("notifier"))
    done_t = sqlite_rows(timetable_db, "SELECT COUNT(*) n FROM processed_messages")[0]["n"] + depth(topo, topo.dlq("timetable"))
    return done_n == expected and done_t == expected


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="exams_sample.csv")
    ap.add_argument("--failure-rate", default="0.3")
    ap.add_argument("--delay", default="0.3", help="simulated e-mail latency per notification (s)")
    args = ap.parse_args()

    run = time.strftime("run-%Y%m%d-%H%M%S")
    data = os.path.join(HERE, "data", run)
    logs = os.path.join(HERE, "logs", run)
    os.makedirs(data)
    os.makedirs(logs)
    prefix = f"exp{time.strftime('%H%M%S')}."
    topo = Topology(prefix)
    print(f"run={run} rabbit_prefix={prefix} NOTIFIER_FAILURE_RATE={args.failure_rate}", flush=True)
    asyncio.run(messaging.connect_with_retry(robust=False, attempts=3))      # broker reachable?

    rows = read_rows(os.path.join(HERE, args.csv))
    half = len(rows) // 2
    part1, part2 = os.path.join(data, "part1.csv"), os.path.join(data, "part2.csv")
    write_csv(part1, rows[:half])
    write_csv(part2, rows[half:])
    cli_log = os.path.join(logs, "cli.log")

    booking_db, sched_db = os.path.join(data, "bookings.db"), os.path.join(data, "scheduler.db")
    env = {"RABBIT_PREFIX": prefix, "LAB6_DATA_DIR": data}
    booking = harness.booking(logs, booking_db)
    sched = harness.scheduler(logs, sched_db, RABBIT_PREFIX=prefix)
    tt = harness.timetable(logs, data, RABBIT_PREFIX=prefix)
    n_env = {**env, "NOTIFIER_FAILURE_RATE": args.failure_rate, "NOTIFIER_DELAY_SECONDS": args.delay}
    n1 = harness.notifier(logs, "notifier-1", data, **n_env)
    n2 = harness.notifier(logs, "notifier-2", data, **n_env)
    procs = [booking, sched, tt, n1, n2]
    result = {"run": run, "prefix": prefix, "notifier_failure_rate": float(args.failure_rate)}
    try:
        for p in procs:
            p.start()
        harness.seed_rooms()
        time.sleep(2)                                          # consumers connect + declare

        print(f"\n--- batch 1/2: {half} exams through exams.py schedule-batch", flush=True)
        code1, out1 = harness.run_cli(["schedule-batch", part1], cli_log)
        print(out1.strip().splitlines()[-1])
        n2.stop()                                              # halfway: notifier-2 dies (hard stop)
        stopped_at = time.strftime("%H:%M:%S")
        time.sleep(0.5)
        retained = {"notifier.queue": depth(topo, topo.queue("notifier")),
                    "timetable.queue": depth(topo, topo.queue("timetable"))}
        print(f"--- notifier-2 STOPPED at {stopped_at}; messages ready in queues: {retained}", flush=True)
        result["notifier2_stopped_at"] = stopped_at
        result["queue_depth_after_stop"] = retained

        print(f"\n--- batch 2/2: {len(rows) - half} exams while only notifier-1 is running", flush=True)
        code2, out2 = harness.run_cli(["schedule-batch", part2], cli_log)
        print(out2.strip().splitlines()[-1])
        result["queue_depth_after_batch2"] = {"notifier.queue": depth(topo, topo.queue("notifier")),
                                              "timetable.queue": depth(topo, topo.queue("timetable"))}
        print(f"--- queue depth at end of batch 2: {result['queue_depth_after_batch2']}", flush=True)
        n2.start()                                             # restart the stopped worker
        print("--- notifier-2 restarted; waiting for retries/DLQ to settle", flush=True)

        notifier_db = os.path.join(data, "notifier.db")
        timetable_db = os.path.join(data, "timetable.db")
        end = time.monotonic() + 120
        while time.monotonic() < end and not settled(topo, notifier_db, timetable_db, sched_db, len(rows)):
            time.sleep(1)
        time.sleep(2)

        events_before = sqlite_rows(sched_db, "SELECT COUNT(*) n FROM outbox")[0]["n"]
        print("\n--- replaying the whole CSV (must be idempotent: no new logical events)", flush=True)
        code3, out3 = harness.run_cli(["schedule-batch", os.path.join(HERE, args.csv)], cli_log)
        print(out3.strip().splitlines()[-1])
        time.sleep(2)
        events_after = sqlite_rows(sched_db, "SELECT COUNT(*) n FROM outbox")[0]["n"]

        result.update(collect(rows, data, logs, topo, booking_db, sched_db, n1, n2, tt,
                              [out1, out2], events_before, events_after, out3))
    finally:
        for p in procs:
            p.stop()
    with open(os.path.join(data, "results.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
    report(result)
    print(f"\nraw data: {data}\nraw logs: {logs}")


def collect(rows, data, logs, topo, booking_db, sched_db, n1, n2, tt, outs, before, after, replay_out):
    r = {}
    bookings = [b for b in httpx.get("http://127.0.0.1:8005/bookings", timeout=10).json()
                if b["purpose"].startswith("Exam ")]
    booked_ids = sorted({re.match(r"Exam (\S+) ", b["purpose"]).group(1) for b in bookings})
    r["A_exams_scheduled"] = len(booked_ids)
    r["csv_rows"] = len(rows)
    outbox = sqlite_rows(sched_db, "SELECT * FROM outbox")
    r["B_events_saved_in_outbox"] = len(outbox)
    r["B_events_published"] = sum(1 for o in outbox if o["published_at"])
    r["B_events_still_pending"] = sum(1 for o in outbox if not o["published_at"])
    r["replay_events_before"], r["replay_events_after"] = before, after
    r["replay_summary"] = replay_out.strip().splitlines()[-1]

    workers = sqlite_rows(os.path.join(data, "notifier.db"),
                          "SELECT worker_id, COUNT(*) n FROM processed_messages GROUP BY worker_id")
    per_worker = {w["worker_id"]: w["n"] for w in workers}
    r["C_notifier-1_successful"] = per_worker.get("notifier-1", 0)
    r["D_notifier-2_successful"] = per_worker.get("notifier-2", 0)
    r["notifications_succeeded_total"] = sum(per_worker.values())
    with open(os.path.join(data, "notifications.txt"), encoding="utf-8") as f:
        out_lines = [ln for ln in f.read().splitlines() if ln]
    r["notifications_file_lines"] = len(out_lines)
    r["notifications_file_unique_message_ids"] = len({re.search(r"message_id=(\S+)", ln).group(1) for ln in out_lines})

    nlogs = n1.records() + n2.records()
    tlogs = tt.records()
    recv = [x for x in nlogs if x.get("event") == "event_received"]
    r["initial_deliveries"] = sum(1 for x in recv if x["attempt_number"] == 1 and not x.get("redelivered"))
    r["broker_redeliveries_after_worker_stop"] = sum(1 for x in recv if x.get("redelivered"))
    r["retry_deliveries"] = sum(1 for x in recv if x["attempt_number"] > 1)
    r["injected_processing_failures"] = sum(1 for x in nlogs if x.get("event") == "processing_failed")
    r["E_retries_scheduled"] = sum(1 for x in nlogs if x.get("event") == "retry_scheduled")
    r["I_duplicate_notifications_prevented"] = sum(1 for x in nlogs if x.get("event") == "duplicate_skipped")
    r["J_duplicate_timetable_updates_prevented"] = sum(1 for x in tlogs if x.get("event") == "duplicate_skipped")
    r["per_worker_deliveries_received"] = {w: sum(1 for x in recv if x["worker_id"] == w)
                                           for w in ("notifier-1", "notifier-2")}

    dead = asyncio.run(messaging.peek_queue(topo.dlq("notifier")))
    r["F_notifier_dlq_messages"] = len(dead)
    r["G_dlq_details"] = []
    for headers, body, mid in dead:
        try:
            exam_id = json.loads(body).get("exam_id")
        except ValueError:
            exam_id = None
        r["G_dlq_details"].append({"message_id": mid, "exam_id": exam_id,
                                   "attempts": headers.get("x-attempts"),
                                   "reason": headers.get("x-failure-reason"),
                                   "worker": headers.get("x-worker-id")})
    r["timetable_dlq_messages"] = len(asyncio.run(messaging.peek_queue(topo.dlq("timetable"))))
    dead_ids = {d["exam_id"] for d in r["G_dlq_details"]}
    r["dead_lettered_exam_ids"] = sorted(dead_ids)
    notified = {re.search(r"exam_id=(\S+)", ln).group(1) for ln in out_lines}
    r["exams_booked_but_not_notified_(in_DLQ)"] = sorted(set(booked_ids) - notified)

    with open(os.path.join(data, "timetable.json"), encoding="utf-8") as f:
        doc = json.load(f)
    entries = [e["exam_id"] for day in doc["dates"].values() for e in day]
    r["H_timetable_entries"] = len(entries)
    r["timetable_unique_exam_ids"] = len(set(entries))
    r["timetable_matches_scheduled_exams_exactly_once"] = (
        sorted(entries) == booked_ids and len(entries) == len(set(entries)))
    r["timetable_dates"] = len(doc["dates"])
    r["queue_depths_final"] = {q: depth(topo, q) for q in (
        topo.queue("notifier"), topo.queue("timetable"), topo.retry_queue("notifier", 1),
        topo.retry_queue("notifier", 2))}
    r["trace"] = build_trace(data, logs, nlogs, tlogs, outbox)
    return r


def build_trace(data, logs, nlogs, tlogs, outbox):
    """Pick a real event that failed at least once and later succeeded; gather ALL its log lines."""
    failed = {x["message_id"] for x in nlogs if x.get("event") == "processing_failed"}
    ok = {x["message_id"]: x for x in nlogs if x.get("event") == "notification_recorded"}
    candidates = [x for x in nlogs if x.get("event") == "processing_failed" and x["message_id"] in ok
                  and x["attempt_number"] == 1]
    if not candidates:
        return None
    mid = sorted(candidates, key=lambda x: x["timestamp"])[0]["message_id"]
    rid = next(o["request_id"] for o in outbox if o["message_id"] == mid)
    keep_sched = {"exam_booked", "event_saved", "event_published", "exam_result"}
    keep_cons = {"event_received", "processing_failed", "retry_scheduled", "notification_recorded",
                 "message_acked"}
    lines = []
    for name, wanted in (("scheduler", keep_sched), ("notifier-1", keep_cons), ("notifier-2", keep_cons)):
        with open(os.path.join(logs, f"{name}.log"), encoding="utf-8") as f:
            for raw in f:
                try:
                    rec = json.loads(raw)
                except ValueError:
                    continue
                if rec.get("event") in wanted and (rec.get("message_id") == mid or (
                        name == "scheduler" and rec.get("request_id") == rid
                        and rec.get("event") != "http_request")):
                    lines.append((rec["timestamp"], raw.strip()))
    lines.sort()
    trace_path = os.path.join(data, "trace.txt")
    with open(trace_path, "w", encoding="utf-8") as f:
        f.write("\n".join(l for _, l in lines) + "\n")
    return {"message_id": mid, "request_id": rid, "lines": len(lines), "file": trace_path}


def report(r):
    print("\n================ EXPERIMENT RESULTS (measured) ================")
    for k, v in r.items():
        if k in ("trace", "G_dlq_details"):
            continue
        print(f"{k:55} {v}")
    print("G_dlq_details:")
    for d in r["G_dlq_details"]:
        print("   ", d)
    print("trace:", r["trace"])


if __name__ == "__main__":
    sys.exit(main())
