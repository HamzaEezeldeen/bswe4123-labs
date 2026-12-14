"""Real experiments for Lab 5 (real services, real CLI process, real HTTP):

  E0  baseline        - the 32-exam CSV, no faults
  E1  interrupt+resume - the CLI process is killed about halfway, then the same CSV is rerun
  E2  lost first replies - the scheduler withholds the first reply of ~half of the keys
                           AFTER the booking and the saved result were committed

Usage:  python run_experiments.py        (writes experiment_output.txt)
All numbers come from the CLI's, the scheduler's and the booking service's own JSON logs
and from the booking service's database - nothing is simulated or hard-coded.
"""
import csv
import math
import os
import sqlite3
import subprocess
import sys
import tempfile
import time

import harness
from harness import (BOOKING_URL, HERE, SCHEDULER_URL, all_bookings, booking_service,
                     cli_command, new_log_path, read_log_file, run_cli, scheduler_service,
                     seed_rooms)

CSV_FILE = os.path.join(HERE, "exams_sample.csv")
CLIENT_TIMEOUT, CLIENT_RETRIES, CLIENT_BACKOFF = 1.0, 3, 0.5
LOSE_PERCENT, HOLD_SECONDS = 50, 6


def exam_ids_in_csv(path=CSV_FILE):
    with open(path, newline="", encoding="utf-8") as f:
        return [row["exam_id"] for row in csv.DictReader(f)]


def percentile(values, p):
    """Nearest-rank percentile: value at position ceil(p/100 * n) of the sorted list."""
    ordered = sorted(values)
    return ordered[max(1, math.ceil(p / 100 * len(ordered))) - 1]


def fresh_services(workdir, name, **scheduler_env):
    """Start booking + scheduler with brand-new databases (no old results can hide a failure)."""
    folder = os.path.join(workdir, name)
    os.makedirs(folder, exist_ok=True)
    booking = booking_service(os.path.join(folder, "booking.db")).start()
    seed_rooms()
    scheduler = scheduler_service(os.path.join(folder, "scheduler.db"), timeout=1.0, retries=3,
                                  base=0.5, **scheduler_env).start()
    return booking, scheduler, folder


def settle():
    time.sleep(1.0)    # the last request-summary lines are written just after the reply


def operations(client_records):
    """The logical operations: one 'operation_result' per exam per CLI run."""
    return [r for _, r in client_records
            if r["event"] == "operation_result" and r.get("operation") == "POST /exams"
            and r.get("duration_ms") is not None]


def final_state(booking, scheduler_db):
    """Ground truth from the authoritative stores."""
    rows = all_bookings()
    per_exam = {}
    for b in rows:
        exam_id = b["purpose"].split()[1]
        per_exam[exam_id] = per_exam.get(exam_id, 0) + 1
    con = sqlite3.connect(scheduler_db)
    saved = con.execute("SELECT COUNT(*) FROM idempotency WHERE state='done'").fetchone()[0]
    con.close()
    return {"bookings": len(rows), "distinct_exams": len(per_exam),
            "max_bookings_per_exam": max(per_exam.values()) if per_exam else 0,
            "saved_idempotency_results": saved}


def count_outcomes(ops):
    counts = {"new": 0, "recovered": 0, "replayed": 0, "rejected": 0, "unknown": 0}
    for op in ops:
        counts[op["outcome"]] += 1
        if op.get("recovered"):
            counts["recovered"] += 1
    return counts


def layer_samples(client_records, sched_records, book_records):
    """Latency per LOGICAL EXAM OPERATION at three layers.

    An operation = one CLI run handling one exam = one request ID (shared by all
    its retries). For each operation:
      client    = elapsed time seen by exams.py (all attempts + backoff waits)
      scheduler = sum of its POST /exams processing times (the deliberately withheld
                  reply of the lost-reply test is NOT counted)
      booking   = sum of the booking-service request times with the same request ID;
                  operations answered by an idempotent replay never reached the
                  booking service and therefore have NO booking sample.
    """
    sched = [r for _, r in sched_records if r["event"] == "http_request"
             and r.get("operation") == "POST /exams"]
    request_ids = {op["request_id"] for op in operations(client_records)}
    # only requests that belong to the exam operations (not health checks, room seeding, audits)
    book = [r for _, r in book_records if r["event"] == "http_request" and r["request_id"] in request_ids]
    sched = [r for r in sched if r["request_id"] in request_ids]
    client, scheduler, booking = [], [], []
    for op in operations(client_records):
        rid = op["request_id"]
        client.append(op["duration_ms"])
        s = [r["duration_ms"] for r in sched if r["request_id"] == rid]
        if s:
            scheduler.append(sum(s))
        b = [r["duration_ms"] for r in book if r["request_id"] == rid]
        if b:
            booking.append(sum(b))
    return {"client": client, "scheduler": scheduler, "booking": booking,
            "scheduler_attempts": [r["duration_ms"] for r in sched],
            "booking_attempts": [r["duration_ms"] for r in book]}


def latency_table(samples):
    rows = [("Client (exams.py, per exam, incl. retries/backoff)", samples["client"]),
            ("Exam Scheduler (POST /exams, per exam, summed over its HTTP attempts)", samples["scheduler"]),
            ("Room Booking Service (per exam, summed; replays have none)", samples["booking"]),
            ("Exam Scheduler, per HTTP attempt", samples["scheduler_attempts"]),
            ("Room Booking Service, per HTTP attempt", samples["booking_attempts"])]
    lines = ["| Layer and unit | Samples | p50 (ms) | p95 (ms) |", "|---|---|---|---|"]
    for name, values in rows:
        lines.append(f"| {name} | {len(values)} | {percentile(values, 50):.1f} | {percentile(values, 95):.1f} |"
                     if values else f"| {name} | 0 | - | - |")
    return "\n".join(lines)


# ---------- E0 ----------
def baseline(workdir):
    booking, scheduler, folder = fresh_services(workdir, "e0")
    log = new_log_path("client-e0")
    code, out, _ = run_cli(["schedule-batch", CSV_FILE], log, timeout=CLIENT_TIMEOUT,
                           retries=CLIENT_RETRIES, backoff=CLIENT_BACKOFF)
    settle()
    result = {"exit_code": code, "stdout": out, "client": read_log_file(log),
              "scheduler": scheduler.records(), "booking": booking.records(),
              "state": final_state(booking, os.path.join(folder, "scheduler.db"))}
    result["ops"] = operations(result["client"])
    result["counts"] = count_outcomes(result["ops"])
    result["samples"] = layer_samples(result["client"], result["scheduler"], result["booking"])
    scheduler.stop()
    booking.stop()
    return result


# ---------- E1 ----------
def interrupt_resume(workdir):
    ids = exam_ids_in_csv()
    booking, scheduler, folder = fresh_services(workdir, "e1")
    log1 = new_log_path("client-e1-run1")
    proc = subprocess.Popen(cli_command(["schedule-batch", CSV_FILE], log1, timeout=CLIENT_TIMEOUT,
                                        retries=CLIENT_RETRIES, backoff=CLIENT_BACKOFF),
                            cwd=HERE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    half = len(ids) // 2
    while len(operations(read_log_file(log1))) < half and proc.poll() is None:
        time.sleep(0.02)
    proc.kill()                  # real process termination (no cleanup code runs)
    proc.wait()
    time.sleep(1.5)              # let a request that was in flight finish on the server
    run1 = operations(read_log_file(log1))
    booked_at_interrupt = len(all_bookings())

    log2 = new_log_path("client-e1-run2")
    code, out, _ = run_cli(["schedule-batch", CSV_FILE], log2, timeout=CLIENT_TIMEOUT,
                           retries=CLIENT_RETRIES, backoff=CLIENT_BACKOFF)
    settle()
    result = {"total": len(ids), "run1_ops": run1, "run1_counts": count_outcomes(run1),
              "booked_at_interrupt": booked_at_interrupt, "run2_exit": code, "run2_stdout": out,
              "run2_ops": operations(read_log_file(log2)),
              "run1_client": read_log_file(log1), "run2_client": read_log_file(log2),
              "state": final_state(booking, os.path.join(folder, "scheduler.db"))}
    result["run2_counts"] = count_outcomes(result["run2_ops"])
    scheduler.stop()
    booking.stop()
    return result


# ---------- E2 ----------
def lost_replies(workdir):
    booking, scheduler, folder = fresh_services(
        workdir, "e2", LOSE_FIRST_REPLY_PERCENT=LOSE_PERCENT, LOSE_REPLY_HOLD_SECONDS=HOLD_SECONDS)
    log = new_log_path("client-e2")
    code, out, _ = run_cli(["schedule-batch", CSV_FILE], log, timeout=CLIENT_TIMEOUT,
                           retries=CLIENT_RETRIES, backoff=CLIENT_BACKOFF)
    settle()
    time.sleep(HOLD_SECONDS + 1.0)   # withheld replies finish (and are logged) after the hold
    result = {"exit_code": code, "stdout": out, "client": read_log_file(log),
              "scheduler": scheduler.records(), "booking": booking.records(),
              "state": final_state(booking, os.path.join(folder, "scheduler.db"))}
    result["ops"] = operations(result["client"])
    result["counts"] = count_outcomes(result["ops"])
    result["samples"] = layer_samples(result["client"], result["scheduler"], result["booking"])
    result["lost"] = [r for _, r in result["scheduler"] if r["event"] == "reply_lost_simulated"]
    result["trace"] = build_trace(result)
    scheduler.stop()
    booking.stop()
    return result


def build_trace(result):
    """Real log lines of the three components for ONE exam whose first reply was lost."""
    for lost in result["lost"]:
        rid = lost["request_id"]
        pooled = [(rec["timestamp"], i, line, rec) for i, source in enumerate(
            (result["client"], result["scheduler"], result["booking"]))
            for line, rec in source if rec.get("request_id") == rid]
        pooled.sort(key=lambda item: (item[0], item[1]))
        recs = [item[3] for item in pooled]
        if any(r["event"] == "idempotency_replay" for r in recs):
            return {"request_id": rid, "exam_id": lost["exam_id"],
                    "idempotency_key": lost["idempotency_key"],
                    "lines": [item[2] for item in pooled], "records": recs}
    return None


def report(e0, e1, e2):
    out = []

    def show(text=""):
        out.append(text)

    ids = exam_ids_in_csv()
    show(f"CSV: exams_sample.csv, {len(ids)} exams. Client timeout {CLIENT_TIMEOUT} s, "
         f"{CLIENT_RETRIES} retries, backoff {CLIENT_BACKOFF} s. Counts are FINAL OUTCOMES PER EXAM "
         "(one per exam per client run), not HTTP calls.")
    show("\n=== E0 baseline (no faults) ===")
    show(f"exit code {e0['exit_code']}; final outcomes: {e0['counts']}")
    show(f"authoritative state: {e0['state']}")
    show(latency_table(e0["samples"]))

    show("\n=== E1 interrupt and resume ===")
    show(f"Run 1: CLI process killed after {len(e1['run1_ops'])} exams had printed a result "
         f"(of {e1['total']}). Bookings existing after the kill: {e1['booked_at_interrupt']} "
         f"(difference = requests that were in flight and still completed on the server).")
    show(f"Run 1 outcomes: {e1['run1_counts']}")
    show(f"Run 2 (same file, same keys) exit {e1['run2_exit']}; outcomes: {e1['run2_counts']}")
    show(f"authoritative state after resume: {e1['state']}")

    show("\n=== E2 lost first replies (scheduler withholds "
         f"{HOLD_SECONDS} s, LOSE_FIRST_REPLY_PERCENT={LOSE_PERCENT}) ===")
    show(f"exit code {e2['exit_code']}; final outcomes: {e2['counts']}")
    show(f"replies lost after commit (scheduler events reply_lost_simulated): {len(e2['lost'])}")
    show(f"authoritative state: {e2['state']}")
    show(latency_table(e2["samples"]))

    if e2["trace"]:
        t = e2["trace"]
        show(f"\nTrace of exam {t['exam_id']} (key {t['idempotency_key']}, request {t['request_id']}), "
             "all three components, sorted by timestamp:")
        out.extend(t["lines"])
    return "\n".join(out)


if __name__ == "__main__":
    workdir = tempfile.mkdtemp(prefix="lab5-exp-")
    try:
        e0 = baseline(workdir)
        e1 = interrupt_resume(workdir)
        e2 = lost_replies(workdir)
    finally:
        harness.stop_all()
    text = report(e0, e1, e2)
    print(text)
    with open(os.path.join(HERE, "experiment_output.txt"), "w", encoding="utf-8") as f:
        f.write(text + "\n")
