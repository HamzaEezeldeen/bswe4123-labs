"""Real experiment: 50 exam requests against a booking service that fails 30% of the time.

Usage:  python run_experiment.py [number_of_requests]    (default 50)
Writes experiment_output.txt. Raw logs stay in a temporary folder (not in Git).
Every number below is computed from real HTTP responses and the real JSON logs.
"""
import math
import os
import sys
import tempfile
import time
from datetime import date, timedelta

import httpx

import harness
from harness import booking_service, exam, post_exam, scheduler_service, seed_rooms

FAILURE_RATE = 0.3
SEED = 2026          # fixed seed: the same failure sequence every run (documented in README)
TIMEOUT, RETRIES, BACKOFF = 1.0, 3, 0.5


def percentile(values, p):
    """Nearest-rank percentile: the value at position ceil(p/100 * n) of the sorted list."""
    ordered = sorted(values)
    return ordered[max(1, math.ceil(p / 100 * len(ordered))) - 1]


def is_eligible(rec):
    """Calls on which the booking service may inject a failure."""
    path, method = rec["path"], rec["method"]
    return (method == "GET" and path == "/rooms") or \
           (method in ("GET", "PUT") and path.startswith("/bookings/"))


def run(workdir, n=50):
    db = os.path.join(workdir, "experiment.db")
    booking = booking_service(db, BOOKING_FAILURE_RATE=FAILURE_RATE,
                              BOOKING_FAILURE_SEED=SEED).start()
    seed_rooms()
    scheduler = scheduler_service(timeout=TIMEOUT, retries=RETRIES, base=BACKOFF).start()

    # One exam per day (unique ID and date), 30 students, 10:00-12:00 -> no booking conflicts.
    first_day = date(2032, 1, 1)
    measured = []
    for i in range(n):
        body = exam(f"EXAM-{1000 + i}", (first_day + timedelta(days=i)).isoformat())
        start = time.perf_counter()
        r = post_exam(body)
        measured.append({"exam_id": body["exam_id"], "status": r.status_code,
                         "request_id": r.headers["x-request-id"],
                         "ms": (time.perf_counter() - start) * 1000})

    time.sleep(1.0)   # the last request-summary log lines are written just after the reply
    sched_records = scheduler.records()
    book_records = booking.records()

    # Attempts and retries come from the scheduler's own trace records, per request ID.
    for m in measured:
        mine = [rec for _, rec in sched_records if rec["request_id"] == m["request_id"]]
        m["attempts"] = sum(1 for rec in mine if rec["event"] == "outgoing_attempt")
        m["retries"] = sum(1 for rec in mine if rec["event"] == "retry_scheduled")
        m["retried_then_ok"] = m["status"] in (200, 201) and m["retries"] >= 1

    eligible = [rec for _, rec in book_records if rec["event"] == "http_request" and is_eligible(rec)]
    injected = [rec for _, rec in book_records if rec["event"] == "failure_injected"]
    times = [m["ms"] for m in measured]

    trace = None
    chosen = next((m for m in measured if m["status"] == 201 and m["retries"] >= 1), None)
    if chosen:
        rid = chosen["request_id"]
        lines = [(rec["ts"], line) for line, rec in sched_records + book_records
                 if rec.get("request_id") == rid]
        lines.sort(key=lambda item: item[0])   # stable sort: ties keep scheduler-first order
        trace = {"request_id": rid, "exam": chosen, "lines": [line for _, line in lines]}

    result = {"measured": measured, "n": len(measured),
              "failure_rate_configured": FAILURE_RATE,
              "eligible_calls": len(eligible), "injected_failures": len(injected),
              "observed_failure_rate": len(injected) / len(eligible) if eligible else 0,
              "retry_success": sum(m["retried_then_ok"] for m in measured),
              "p50": percentile(times, 50), "p95": percentile(times, 95),
              "statuses": {s: sum(1 for m in measured if m["status"] == s)
                           for s in sorted({m["status"] for m in measured})},
              "trace": trace, "sched_records": sched_records, "book_records": book_records}
    scheduler.stop()
    booking.stop()
    return result


def report(res):
    lines = [f"Experiment: {res['n']} POST /exams requests, BOOKING_FAILURE_RATE="
             f"{res['failure_rate_configured']} (seed {SEED}), timeout {TIMEOUT} s, "
             f"MAX_RETRIES={RETRIES}, backoff base {BACKOFF} s", "",
             "| # | Exam ID | HTTP | Attempts | Retries | Retry then success | Time (ms) | Request ID |",
             "|---|---------|------|----------|---------|--------------------|-----------|------------|"]
    for i, m in enumerate(res["measured"], start=1):
        lines.append(f"| {i} | {m['exam_id']} | {m['status']} | {m['attempts']} | {m['retries']} | "
                     f"{'yes' if m['retried_then_ok'] else 'no'} | {m['ms']:.0f} | {m['request_id']} |")
    lines += ["",
              f"Final statuses: {res['statuses']}",
              f"Booking-service calls where a failure could be injected: {res['eligible_calls']}",
              f"Failures actually injected: {res['injected_failures']} "
              f"(observed rate {res['observed_failure_rate']:.3f}, configured {FAILURE_RATE})",
              f"Requests that succeeded only after at least one retry: {res['retry_success']}",
              f"Requests with at least one retry: {sum(m['retries'] >= 1 for m in res['measured'])}",
              f"p50 response time (nearest-rank, all {res['n']} requests): {res['p50']:.0f} ms",
              f"p95 response time (nearest-rank, all {res['n']} requests): {res['p95']:.0f} ms",
              f"Slowest / fastest: {max(m['ms'] for m in res['measured']):.0f} ms / "
              f"{min(m['ms'] for m in res['measured']):.0f} ms"]
    if res["trace"]:
        t = res["trace"]
        lines += ["", f"Cross-service trace of request {t['request_id']} "
                      f"(exam {t['exam']['exam_id']}, HTTP {t['exam']['status']}, "
                      f"{t['exam']['attempts']} attempts, {t['exam']['retries']} retries, "
                      f"{t['exam']['ms']:.0f} ms), sorted by timestamp:"] + t["lines"]
    return "\n".join(lines)


if __name__ == "__main__":
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 50
    try:
        res = run(tempfile.mkdtemp(prefix="lab4-exp-"), count)
    finally:
        harness.stop_all()
    text = report(res)
    print(text)
    with open(os.path.join(harness.HERE, "experiment_output.txt"), "w") as f:
        f.write(text + "\n")
