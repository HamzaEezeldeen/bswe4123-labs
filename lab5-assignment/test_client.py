"""Integration tests for Lab 5 - real services, real CLI processes, real HTTP.

Run:  python test_client.py       (exit code 0 only if every check passes)
"""
import json
import os
import shutil
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

import httpx

import exams
import harness
import run_experiments as ex
from harness import (HERE, SCHEDULER_URL, all_bookings, booking_service, bookings_for, new_log_path,
                     read_log_file, run_cli, scheduler_service, seed_rooms)

results = []
WORK = tempfile.mkdtemp(prefix="lab5-test-")
DEAD_URL = "http://127.0.0.1:8999"          # nothing listens here
FUTURE = "2027-03-"                          # unique day per test: 2027-03-01 ...


def check(group, description, expected, actual, ok=None):
    ok = (expected == actual) if ok is None else ok
    results.append(ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {group}: {description} | expected={expected!r} actual={actual!r}",
          flush=True)


def contains(group, description, text, needle):
    check(group, description, f"contains {needle!r}", "contains" if needle in text else f"missing in: {text[:200]!r}",
          ok=needle in text)


def start_services(name, **scheduler_env):
    folder = os.path.join(WORK, name)
    os.makedirs(folder)
    booking = booking_service(os.path.join(folder, "booking.db")).start()
    seed_rooms()
    scheduler = scheduler_service(os.path.join(folder, "scheduler.db"), timeout=1.0, retries=1,
                                  base=0.1, **scheduler_env).start()
    return booking, scheduler, folder


def exam_body(exam_id, day, students=15, start=9, end=11, course="BSWE4321"):
    return {"exam_id": exam_id, "course_code": course, "date": f"{FUTURE}{day:02d}",
            "start_hour": start, "end_hour": end, "num_students": students}


def schedule_args(exam_id, day, students=15, start=9, end=11, course="BSWE4321"):
    return ["schedule", "--exam-id", exam_id, "--course", course, "--date", f"{FUTURE}{day:02d}",
            "--start", str(start), "--end", str(end), "--students", str(students)]


def post(body, key=None, content=None):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    return httpx.post(f"{SCHEDULER_URL}/exams", headers=headers, timeout=30,
                      **({"content": content} if content else {"json": body}))


# ---------------------------------------------------------------- CLI
def test_cli():
    g = "CLI"
    booking, scheduler, _ = start_services("cli")
    try:
        code, out, _ = run_cli(["rooms"])
        check(g, "rooms: exit code", 0, code)
        contains(g, "rooms: lists R20 and R100", out, "R100")
        contains(g, "rooms: shows capacity header", out, "CAPACITY")

        code, out, log = run_cli(schedule_args("EXAM-301", 1))
        check(g, "schedule: exit code", 0, code)
        contains(g, "schedule: NEW outcome", out, "NEW")
        contains(g, "schedule: HTTP 201", out, "http=201")
        contains(g, "schedule: prints deterministic key", out, "key=lab5-exam-EXAM-301")
        ops = ex.operations(read_log_file(log))
        check(g, "schedule: request ID printed equals request ID logged", True,
              len(ops) == 1 and ops[0]["request_id"] in out)

        code, out, _ = run_cli(schedule_args("EXAM-301", 1))
        check(g, "schedule again: exit code", 0, code)
        contains(g, "schedule again: REPLAYED outcome", out, "REPLAYED")
        check(g, "schedule again: still exactly one booking", 1, len(bookings_for("EXAM-301")))

        code, out, _ = run_cli(["show", "EXAM-301"])
        check(g, "show: exit code", 0, code)
        contains(g, "show: SCHEDULED", out, "SCHEDULED")
        contains(g, "show: room printed", out, "room=R20")
        code, out, _ = run_cli(["show", "EXAM-999"])
        check(g, "show unknown exam: exit code", 1, code)
        contains(g, "show unknown exam: EXAM_NOT_FOUND", out, "EXAM_NOT_FOUND")

        bad = ["schedule", "--exam-id", "bad", "--course", "x1", "--date", "2020-01-01",
               "--start", "12", "--end", "10", "--students", "0"]
        code, out, log = run_cli(bad)
        check(g, "invalid input (rejected locally): exit code", 2, code)
        for field in ("exam_id", "course_code", "date", "end_hour", "num_students"):
            contains(g, f"invalid input: all errors shown ({field})", out, f"- {field}:")
        check(g, "invalid input: no request was sent", 0,
              len([r for _, r in read_log_file(log) if r["event"] == "client_attempt"]))

        code, out, _ = run_cli(bad + ["--no-client-validation"])
        contains(g, "server-side validation: HTTP 422", out, "http=422")
        for field in ("exam_id", "course_code", "date", "end_hour", "num_students"):
            contains(g, f"server-side validation: all errors shown ({field})", out, f"- {field}:")

        code, _, _ = run_cli(["schedule", "--exam-id", "EXAM-302"])
        check(g, "missing arguments: argparse exit code", 2, code)
        code, out, _ = run_cli(["--max-retries", "-1", "rooms"])
        check(g, "negative max-retries: exit code", 2, code)

        # CSV structure problems -> exit 2, nothing sent
        csvs = {"missing column": "exam_id,course_code\nEXAM-1,BSWE4321\n",
                "unknown column": ",".join(exams.FIELDS) + ",extra\n",
                "no rows": ",".join(exams.FIELDS) + "\n"}
        for name, content in csvs.items():
            path = os.path.join(WORK, f"{name.replace(' ', '_')}.csv")
            with open(path, "w") as f:
                f.write(content)
            code, out, _ = run_cli(["schedule-batch", path])
            check(g, f"CSV {name}: exit code", 2, code)
        code, out, _ = run_cli(["schedule-batch", os.path.join(WORK, "does-not-exist.csv")])
        check(g, "CSV missing file: exit code", 2, code)

        # batch with deliberate problems: rejected rows reported, nothing silently dropped
        code, out, _ = run_cli(["schedule-batch", os.path.join(HERE, "exams_with_errors.csv")])
        check(g, "error batch: exit code (rejections)", 1, code)
        contains(g, "error batch: summary counts", out, "total=6 new=3")
        contains(g, "error batch: rejected counted", out, "rejected=3")
        contains(g, "error batch: duplicate reported", out, "skipped-duplicates=1")
        contains(g, "error batch: 409 reason shown", out, "NO_ROOM_AVAILABLE")
        contains(g, "error batch: invalid row shows all its errors", out, "- num_students:")
        check(g, "error batch: bookings = 3 (EXAM-201, 202, 204 only)", 3 + 1,
              len(all_bookings()))   # + EXAM-301 from above
    finally:
        scheduler.stop()
        booking.stop()


def test_unknown_and_retry_policy():
    g = "Unknown/Retry"
    for key_mode, flags, attempts in (("with key", [], 3), ("without key", ["--no-idempotency-key"], 1)):
        code, out, log = run_cli(schedule_args("EXAM-310", 2) + flags, scheduler_url=DEAD_URL,
                                 timeout=0.4, retries=2, backoff=0.1)
        records = read_log_file(log)
        check(g, f"unreachable scheduler ({key_mode}): exit code", 3, code)
        contains(g, f"unreachable scheduler ({key_mode}): prints unknown", out, "UNKNOWN")
        check(g, f"unreachable scheduler ({key_mode}): number of POST attempts", attempts,
              len([r for _, r in records if r["event"] == "client_attempt"]))
        check(g, f"unreachable scheduler ({key_mode}): retry_skipped logged", key_mode == "without key",
              any(r["event"] == "retry_skipped" for _, r in records))
        rids = {r["request_id"] for _, r in records}
        check(g, f"unreachable scheduler ({key_mode}): one request ID for all attempts", 1, len(rids))
    # backoff doubles
    waits = [r["backoff_seconds"] for _, r in records if r["event"] == "retry_scheduled"]
    code, out, log = run_cli(schedule_args("EXAM-311", 2), scheduler_url=DEAD_URL, timeout=0.3,
                             retries=3, backoff=0.1)
    waits = [r["backoff_seconds"] for _, r in read_log_file(log) if r["event"] == "retry_scheduled"]
    check(g, "exponential backoff of the client", [0.1, 0.2, 0.4], waits)
    code, out, _ = run_cli(["rooms"], scheduler_url=DEAD_URL, timeout=0.3, retries=1, backoff=0.1)
    check(g, "rooms with unreachable scheduler: exit code", 3, code)


# ---------------------------------------------------------------- Idempotency
def test_idempotency():
    g = "Idempotency"
    booking, scheduler, folder = start_services("idem")
    try:
        body = exam_body("EXAM-401", 3)
        first = post(body, key="key-401")
        check(g, "first request with new key: status", 201, first.status_code)
        check(g, "first request: Idempotency-Replayed", "false", first.headers.get("idempotency-replayed"))
        second = post(body, key="key-401")
        check(g, "same key + same body: status (saved answer)", 201, second.status_code)
        check(g, "same key + same body: Idempotency-Replayed", "true", second.headers.get("idempotency-replayed"))
        check(g, "replay: same room as the first answer", first.json()["room_id"], second.json()["room_id"])
        check(g, "replay: original request ID header", first.headers["x-request-id"],
              second.headers.get("idempotency-original-request-id"))
        check(g, "replay: exactly one booking", 1, len(bookings_for("EXAM-401")))

        reordered = ('{ "num_students": 15,  "end_hour": 11, "start_hour": 9, "date": "2027-03-03", '
                     '"course_code": "BSWE4321", "exam_id": "EXAM-401" }')
        third = post(None, key="key-401", content=reordered)
        check(g, "canonical comparison (other key order/whitespace) replays", "true",
              third.headers.get("idempotency-replayed"))

        different = post(exam_body("EXAM-401", 3, students=16), key="key-401")
        check(g, "same key + different body: status", 422, different.status_code)
        check(g, "same key + different body: error code", "IDEMPOTENCY_KEY_REUSED", different.json()["error"])
        contains(g, "same key + different body: explanation", different.json()["message"], "different request body")
        check(g, "same key + different body: booking untouched", 1, len(bookings_for("EXAM-401")))

        check(g, "invalid key characters: status", 422, post(body, key="bad key!").status_code)

        # concurrent identical requests
        concurrent_body = exam_body("EXAM-402", 4)
        with ThreadPoolExecutor(10) as pool:
            replies = list(pool.map(lambda _: post(concurrent_body, key="key-402"), range(10)))
        check(g, "10 concurrent identical requests: all status 201", [201] * 10, [r.status_code for r in replies])
        check(g, "10 concurrent requests: exactly one executed (Replayed: false)", 1,
              sum(r.headers.get("idempotency-replayed") == "false" for r in replies))
        check(g, "10 concurrent requests: one booking", 1, len(bookings_for("EXAM-402")))
        check(g, "10 concurrent requests: one room", 1, len({r.json()["room_id"] for r in replies}))

        # persistence: restart the scheduler, keep its database
        scheduler.stop()
        scheduler = scheduler_service(os.path.join(folder, "scheduler.db"), timeout=1.0, retries=1,
                                      base=0.1).start()
        after = post(body, key="key-401")
        check(g, "replay after scheduler restart: Replayed", "true", after.headers.get("idempotency-replayed"))
        check(g, "replay after restart: still one booking", 1, len(bookings_for("EXAM-401")))

        # without a key the scheduler stays safe (stable booking ID) and answers 200
        nokey = post(body)
        check(g, "no key, same exam: no second booking (status 200)", 200, nokey.status_code)
        check(g, "no key: still one booking", 1, len(bookings_for("EXAM-401")))
        check(g, "GET /config shows lost-reply mode off", 0, httpx.get(f"{SCHEDULER_URL}/config").json()["lose_first_reply_percent"])
    finally:
        scheduler.stop()
        booking.stop()


# ---------------------------------------------------------------- Lost reply + observability
def test_lost_reply():
    g = "LostReply"
    booking, scheduler, _ = start_services("lost", LOSE_FIRST_REPLY_PERCENT=100, LOSE_REPLY_HOLD_SECONDS=4)
    try:
        # (a) no retries: the client cannot confirm anything -> unknown
        code, out, log_a = run_cli(schedule_args("EXAM-501", 5), timeout=1.0, retries=0)
        check(g, "reply lost, no retries: exit code (unknown)", 3, code)
        contains(g, "reply lost, no retries: prints UNKNOWN", out, "UNKNOWN")
        check(g, "reply lost: but the booking exists (commit happened first)", 1, len(bookings_for("EXAM-501")))
        # (b) rerun the same command: saved result is replayed
        code, out, _ = run_cli(schedule_args("EXAM-501", 5), timeout=1.0, retries=0)
        check(g, "rerun same command: exit code", 0, code)
        contains(g, "rerun same command: REPLAYED", out, "REPLAYED")
        check(g, "rerun: still exactly one booking", 1, len(bookings_for("EXAM-501")))

        # (c) with retries the client recovers by itself
        code, out, log_c = run_cli(schedule_args("EXAM-502", 6), timeout=1.0, retries=3, backoff=0.2)
        check(g, "reply lost, retries enabled: exit code", 0, code)
        contains(g, "reply lost, retries enabled: NEW (recovered)", out, "recovered after a lost reply")
        check(g, "retried exam: exactly one booking", 1, len(bookings_for("EXAM-502")))
        import time
        time.sleep(1.0)
        client = read_log_file(log_c)
        attempts = [r for _, r in client if r["event"] == "client_attempt"]
        check(g, "client made 2 attempts", 2, len(attempts))
        check(g, "client: same request ID on every attempt", 1, len({r["request_id"] for r in attempts}))
        check(g, "client: same Idempotency-Key on every attempt", {"lab5-exam-EXAM-502"},
              {r["idempotency_key"] for r in attempts})
        rid = attempts[0]["request_id"]
        sched = [r for r in scheduler.events(request_id=rid)]
        book = [r for r in booking.events(request_id=rid)]
        check(g, "scheduler: same request ID reached it", True, len(sched) > 0)
        check(g, "booking service: same request ID reached it", True, len(book) > 0)
        check(g, "booking service: Idempotency-Key forwarded", {"lab5-exam-EXAM-502"},
              {r.get("idempotency_key") for r in book})
        names = [r["event"] for r in sched]
        for event in ("idempotency_saved", "reply_lost_simulated", "idempotency_replay"):
            check(g, f"scheduler logged {event}", 1, names.count(event))
        check(g, "booking created exactly once (booking log)", 1,
              len([r for r in book if r["event"] == "booking_created"]))
        order = [names.index(e) for e in ("idempotency_saved", "reply_lost_simulated")]
        check(g, "reply was lost AFTER the result was saved", True, order[0] < order[1])

        # observability: every record of all three components shares the common fields
        required = {"timestamp", "level", "service", "event", "request_id"}
        for label, records in (("client", [r for _, r in client]), ("scheduler", scheduler.events()),
                               ("booking", booking.events())):
            check(g, f"JSON log fields present in every {label} record", [],
                  [r for r in records if not required <= r.keys()])
        summary_fields = {"operation", "status_code", "duration_ms", "outcome"}
        for label, records in (("scheduler", scheduler.events("http_request")),
                               ("booking", booking.events("http_request"))):
            check(g, f"{label} request summaries have operation/status/duration/outcome", [],
                  [r for r in records if not summary_fields <= r.keys()])
        check(g, "client operation_result has duration/attempts/outcome", True,
              all({"duration_ms", "outcome", "exam_id"} <= r.keys() for r in ex.operations(client)))
        check(g, "services identify themselves", {"exam-scheduler", "booking-service"},
              {r["service"] for r in scheduler.events() + booking.events()})
    finally:
        scheduler.stop()
        booking.stop()


# ---------------------------------------------------------------- Batch + experiments
def test_batch_and_experiments():
    g = "Batch"
    ids = ex.exam_ids_in_csv()
    check(g, "exams_sample.csv has at least 30 exams", True, len(ids) >= 30)
    check(g, "exam IDs are unique", len(ids), len(set(ids)))
    check(g, "keys are deterministic (derived from exam ID)", "lab5-exam-EXAM-101", exams.derive_key("EXAM-101"))
    with open(ex.CSV_FILE, newline="") as f:
        import csv
        invalid = [row["exam_id"] for row in csv.DictReader(f) if exams.validate_exam(row)[1]]
    check(g, "every sample row passes client validation", [], invalid)

    e0 = ex.baseline(WORK)
    check(g, "E0 batch: exit code", 0, e0["exit_code"])
    check(g, "E0 batch: all exams new", len(ids), e0["counts"]["new"])
    check(g, "E0 bookings (authoritative): one per exam", {"bookings": len(ids), "max": 1},
          {"bookings": e0["state"]["bookings"], "max": e0["state"]["max_bookings_per_exam"]})
    keys = {op["idempotency_key"] for op in e0["ops"]}
    check(g, "E0 client logs carry the deterministic keys", {f"lab5-exam-{i}" for i in ids}, keys)

    e1 = ex.interrupt_resume(WORK)
    g = "Interrupt/Resume"
    check(g, "client was really killed before finishing", True, 0 < len(e1["run1_ops"]) < e1["total"])
    check(g, "run 2: exit code", 0, e1["run2_exit"])
    check(g, "run 2: previously booked exams are REPLAYED", e1["booked_at_interrupt"], e1["run2_counts"]["replayed"])
    check(g, "run 2: remaining exams scheduled as NEW", e1["total"] - e1["booked_at_interrupt"], e1["run2_counts"]["new"])
    check(g, "after resume: one booking per exam", {"bookings": e1["total"], "max": 1},
          {"bookings": e1["state"]["bookings"], "max": e1["state"]["max_bookings_per_exam"]})

    e2 = ex.lost_replies(WORK)
    g = "LostReplyBatch"
    check(g, "some replies were really lost after commit", True, len(e2["lost"]) > 0)
    check(g, "no unknown / rejected final outcomes", {"unknown": 0, "rejected": 0},
          {k: e2["counts"][k] for k in ("unknown", "rejected")})
    check(g, "every lost reply was recovered by a retry", len(e2["lost"]), e2["counts"]["recovered"])
    check(g, "no exam has two bookings", {"bookings": len(ids), "max": 1},
          {"bookings": e2["state"]["bookings"], "max": e2["state"]["max_bookings_per_exam"]})
    check(g, "saved idempotency results = exams", len(ids), e2["state"]["saved_idempotency_results"])
    trace = e2["trace"]
    check(g, "a real cross-service trace was found", True, trace is not None)
    services = {r["service"] for r in trace["records"]}
    check(g, "trace spans client, scheduler and booking service",
          {"exams-cli", "exam-scheduler", "booking-service"}, services)
    check(g, "trace: one request ID on all lines", {trace["request_id"]}, {r["request_id"] for r in trace["records"]})

    g = "Metrics"
    check(g, "nearest-rank p50 of 1..100", 50, ex.percentile(list(range(1, 101)), 50))
    check(g, "nearest-rank p95 of 1..100", 95, ex.percentile(list(range(1, 101)), 95))
    check(g, "percentile of one value", 7, ex.percentile([7], 95))
    for label, data in (("E0", e0), ("E2", e2)):
        s = data["samples"]
        for layer in ("client", "scheduler", "booking", "scheduler_attempts", "booking_attempts"):
            values = s[layer]
            check(g, f"{label} {layer}: p95 >= p50 (n={len(values)})", True,
                  len(values) > 0 and ex.percentile(values, 95) >= ex.percentile(values, 50))
        check(g, f"{label}: one client sample per exam", len(ids), len(s["client"]))
    # replay-only operations have no booking-service sample: E1 run 2 would show it, E2 operations
    # that recovered still did reach booking on their FIRST request
    check(g, "E2 scheduler per-exam samples = exams", len(ids), len(e2["samples"]["scheduler"]))
    return e0, e1, e2


def main():
    try:
        test_cli()
        test_unknown_and_retry_policy()
        test_idempotency()
        test_lost_reply()
        test_batch_and_experiments()
    finally:
        harness.stop_all()
        shutil.rmtree(WORK, ignore_errors=True)
    passed = sum(results)
    print(f"\nTotal: {len(results)} | Passed: {passed} | Failed: {len(results) - passed}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
