"""Integration tests for Lab 4 (real services, real HTTP, real JSON logs).

Usage:  python test_observability.py
Starts and stops the services itself (ports 8004-8031) and exits with code 0
only if every test passes. It also runs the 50-request experiment.
"""
import json
import os
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import httpx

import harness
import run_experiment
import scheduler_service as sched_module
from harness import (BOOKING_URL, SCHEDULER_URL, booking_service, bookings_for, exam,
                     post_exam, scheduler_service, seed_rooms)

results = []
SIX = {}                      # scenario name -> actual status (for the README table)
counter = {"day": 0, "port": 8100}
ERROR_KEYS = {"request_id", "status", "error", "message", "details"}


def check(desc, actual, expected):
    passed = actual == expected
    results.append(passed)
    print(f"[{'PASS' if passed else 'FAIL'}] {desc}\n       actual: {actual!r} | expected: {expected!r}")


def section(title):
    print(f"\n--- {title} ---")


def day(n):
    return (date(2033, 1, 1) + timedelta(days=n)).isoformat()


def new_exam(**kw):
    """A valid exam with a unique ID and a unique date (so tests never collide)."""
    counter["day"] += 1
    n = counter["day"]
    body = exam(f"EXAM-{2000 + n}", day(n))
    return {**body, **kw}


def fields(response):
    return [d["field"] for d in response.json()["details"]]


def settle():
    time.sleep(0.4)   # request-summary log lines are written just after the reply


def ports():
    counter["port"] += 2
    return counter["port"], counter["port"] + 1     # booking port, scheduler port


def run_tests(workdir):
    # ------------------------------------------------------------------
    section("Setup: two real services (booking 8005, scheduler 8004)")
    debug = {"ENABLE_DEBUG_CRASH": "1"}
    booking = booking_service(os.path.join(workdir, "main.db"), BOOKING_FAILURE_RATE=0, **debug).start()
    seed_rooms()
    sched = scheduler_service(timeout=1.0, retries=2, base=0.1, **debug).start()
    check("Booking service is up", httpx.get(f"{BOOKING_URL}/health").status_code, 200)
    check("Scheduler is up", httpx.get(f"{SCHEDULER_URL}/config").status_code, 200)

    # ------------------------------------------------------------------
    section("1. Validation in the scheduler (single errors)")
    base = new_exam()
    singles = {
        "invalid exam ID": ({**base, "exam_id": "EXAM1"}, "exam_id"),
        "invalid course code": ({**base, "course_code": "bswe4321"}, "course_code"),
        "end hour before start hour": ({**base, "start_hour": 12, "end_hour": 10}, "end_hour"),
        "end hour equal to start hour": ({**base, "start_hour": 12, "end_hour": 12}, "end_hour"),
        "zero students": ({**base, "num_students": 0}, "num_students"),
        "501 students": ({**base, "num_students": 501}, "num_students"),
        "exam date in the past": ({**base, "date": "2020-01-01"}, "date"),
        "start hour before 08:00": ({**base, "start_hour": 7}, "start_hour"),
        "end hour after 20:00": ({**base, "end_hour": 21}, "end_hour"),
        "missing field (date)": ({k: v for k, v in base.items() if k != "date"}, "date"),
        "wrong type (num_students)": ({**base, "num_students": "many"}, "num_students"),
    }
    for name, (body, field) in singles.items():
        r = post_exam(body)
        check(f"{name}: 422 with exactly one error on '{field}'",
              (r.status_code, fields(r)), (422, [field]))
    check("Boundary values 1 and 500 students are accepted by validation",
          [post_exam({**new_exam(), "num_students": n}).status_code for n in (1,)], [201])
    check("500 students passes validation (409: no room that big)",
          post_exam({**new_exam(), "num_students": 500}).status_code, 409)

    section("2. Multiple validation errors in ONE response")
    bad = {"exam_id": "bad", "course_code": "x1", "date": "2020-01-01",
           "start_hour": 12, "end_hour": 10, "num_students": 0}
    r = post_exam(bad)
    check("Five invalid fields -> one 422", r.status_code, 422)
    check("... response lists all five problems",
          (sorted(fields(r)), len(r.json()["details"])),
          (sorted(["exam_id", "course_code", "date", "end_hour", "num_students"]), 5))
    print("       example response:", r.text)

    section("3. Validation in the booking service")
    ok_body = {"room_id": "R40a", "date": day(900), "start_hour": 9, "end_hour": 11,
               "purpose": "Test"}

    def put(booking_id, body):
        return httpx.put(f"{BOOKING_URL}/bookings/{booking_id}", json=body, timeout=10)

    cases = {
        "invalid booking ID in the URL": (put("bad!id", ok_body), ["booking_id"]),
        "date in the past": (put("v-1", {**ok_body, "date": "2020-01-01"}), ["date"]),
        "end hour before start hour": (put("v-2", {**ok_body, "start_hour": 12, "end_hour": 10}),
                                       ["end_hour"]),
        "start before 08:00": (put("v-3", {**ok_body, "start_hour": 7}), ["start_hour"]),
        "end after 20:00": (put("v-4", {**ok_body, "end_hour": 21}), ["end_hour"]),
        "invalid room ID": (put("v-5", {**ok_body, "room_id": "bad room"}), ["room_id"]),
        "empty purpose": (put("v-6", {**ok_body, "purpose": "  "}), ["purpose"]),
        "missing field": (put("v-7", {k: v for k, v in ok_body.items() if k != "purpose"}),
                          ["purpose"]),
    }
    for name, (r, expected) in cases.items():
        check(f"Booking service: {name} -> 422 on {expected}", (r.status_code, fields(r)),
              (422, expected))
    r = put("v-8", {"room_id": "bad room", "date": "2020-01-01", "start_hour": 12,
                    "end_hour": 10, "purpose": " "})
    check("Booking service: four invalid fields -> one 422 listing all",
          (r.status_code, sorted(fields(r))),
          (422, ["date", "end_hour", "purpose", "room_id"]))
    for name, room in {"capacity 0": 0, "capacity 501": 501}.items():
        r = httpx.post(f"{BOOKING_URL}/rooms", json={"room_id": "X1", "building": "B",
                                                     "capacity": room})
        check(f"Booking service: room {name} -> 422", (r.status_code, fields(r)), (422, ["capacity"]))

    # ------------------------------------------------------------------
    section("4. Unified error responses")
    big = post_exam({**new_exam(), "num_students": 500})
    samples = {
        "scheduler 422": post_exam(bad),
        "scheduler 409": big,
        "scheduler 404 (unknown URL)": httpx.get(f"{SCHEDULER_URL}/nope"),
        "booking 404": httpx.get(f"{BOOKING_URL}/bookings/does-not-exist"),
        "booking 409": httpx.post(f"{BOOKING_URL}/rooms", json={
            "room_id": "R20", "building": "A", "capacity": 20}),
        "booking 422": put("bad!id", ok_body),
    }
    for name, r in samples.items():
        body = r.json()
        check(f"{name}: same JSON keys, status matches, request_id matches header",
              (set(body) == ERROR_KEYS, body["status"] == r.status_code,
               body["request_id"] == r.headers["x-request-id"], isinstance(body["details"], list)),
              (True, True, True, True))
    check("Machine-readable error codes",
          [samples[k].json()["error"] for k in ("scheduler 422", "scheduler 409", "booking 404",
                                               "booking 409")],
          ["VALIDATION_ERROR", "NO_ROOM_AVAILABLE", "NOT_FOUND", "CONFLICT"])

    section("5. Unexpected exceptions are handled safely")
    for name, service, url in (("scheduler", sched, SCHEDULER_URL), ("booking", booking, BOOKING_URL)):
        r = httpx.get(f"{url}/debug/crash")
        settle()
        rid = r.headers["x-request-id"]
        summaries = service.events("http_request", rid)
        check(f"{name}: crash returns 500 INTERNAL_ERROR in the unified format",
              (r.status_code, r.json()["error"], set(r.json()) == ERROR_KEYS),
              (500, "INTERNAL_ERROR", True))
        check(f"{name}: response hides the stack trace and internal detail",
              ("Traceback" in r.text, "secret" in r.text), (False, False))
        check(f"{name}: exactly one request-summary log (status 500), error logged once",
              (len(summaries), summaries[0]["status_code"], len(service.events("unhandled_exception", rid))),
              (1, 500, 1))
        check(f"{name}: the detail is in the log only", "secret internal detail" in service.log_text(), True)

    # ------------------------------------------------------------------
    section("6. Request ID: generation, reuse, propagation, concurrency")
    r = httpx.get(f"{BOOKING_URL}/bookings/none")
    check("No incoming ID: a UUID is generated, returned in header and error body",
          (str(uuid.UUID(r.headers["x-request-id"])) == r.headers["x-request-id"],
           r.json()["request_id"] == r.headers["x-request-id"]), (True, True))
    mine = str(uuid.uuid4())
    for name, url in (("scheduler", f"{SCHEDULER_URL}/nope"), ("booking", f"{BOOKING_URL}/nope")):
        r = httpx.get(url, headers={"X-Request-ID": mine})
        check(f"{name}: valid incoming ID is reused (header and body)",
              (r.headers["x-request-id"], r.json()["request_id"]), (mine, mine))
    for bad_id in ("x", "bad id!!", "a" * 100):
        r = httpx.get(f"{BOOKING_URL}/nope", headers={"X-Request-ID": bad_id})
        check(f"Invalid incoming ID {bad_id[:12]!r} is replaced by a new UUID",
              (r.headers["x-request-id"] != bad_id, len(r.headers["x-request-id"])), (True, 36))

    rid = str(uuid.uuid4())
    e = new_exam()
    r = post_exam(e, headers={"X-Request-ID": rid})
    settle()
    check("POST /exams keeps the caller's request ID", (r.status_code, r.headers["x-request-id"]), (201, rid))
    got = [(x["method"], x["path"]) for x in booking.events("http_request", rid)]
    check("The SAME request ID reached the booking service on all 3 calls",
          sorted(got), sorted([("GET", f"/bookings/exam-{e['exam_id']}"), ("GET", "/rooms"),
                               ("PUT", f"/bookings/exam-{e['exam_id']}")]))
    check("Scheduler logged all 3 outgoing calls under that ID",
          len(sched.events("outgoing_attempt", rid)), 3)

    ids = [str(uuid.uuid4()) for _ in range(20)]
    exams = [new_exam() for _ in ids]
    with ThreadPoolExecutor(max_workers=20) as pool:
        replies = list(pool.map(lambda pair: post_exam(pair[1], headers={"X-Request-ID": pair[0]}),
                                zip(ids, exams)))
    settle()
    check("20 concurrent requests: each reply carries its own request ID",
          [x.headers["x-request-id"] for x in replies], ids)
    check("... all 201", {x.status_code for x in replies}, {201})
    check("... each ID has exactly one scheduler summary log",
          [len(sched.events("http_request", i)) for i in ids], [1] * 20)
    check("... and its own 3 booking-service requests",
          [len(booking.events("http_request", i)) for i in ids], [3] * 20)
    mixed = [i for i, e in zip(ids, exams) for x in booking.events("http_request", i)
             if x["path"] != "/rooms" and e["exam_id"] not in x["path"]]
    check("... no ID mixing: every ID's booking calls concern its own exam", mixed, [])

    # ------------------------------------------------------------------
    section("7. Scheduling and idempotency")
    first = new_exam()
    r = post_exam(first)
    check("Successful exam -> 201, smallest suitable room R40a, stable booking ID",
          (r.status_code, r.json()["room_id"], r.json()["booking_id"]),
          (201, "R40a", f"exam-{first['exam_id']}"))
    before = len(httpx.get(f"{BOOKING_URL}/bookings").json())
    r = post_exam(first)
    check("Identical repeat -> 200 with the same booking",
          (r.status_code, r.json()["booking_id"]), (200, f"exam-{first['exam_id']}"))
    check("... no second booking created",
          (len(bookings_for(first["exam_id"])), len(httpx.get(f"{BOOKING_URL}/bookings").json())),
          (1, before))
    r = post_exam({**first, "num_students": 35})
    check("Same exam ID with different details -> 409 EXAM_ID_CONFLICT",
          (r.status_code, r.json()["error"]), (409, "EXAM_ID_CONFLICT"))

    slot = day(500)
    a = exam("EXAM-3001", slot, students=30)
    b = exam("EXAM-3002", slot, students=30)
    c = exam("EXAM-3003", slot, students=30)
    d = exam("EXAM-3004", slot, students=30)
    check("Occupied room is skipped: 2nd exam in the same slot -> R40b",
          [post_exam(a).json()["room_id"], post_exam(b).json()["room_id"]], ["R40a", "R40b"])
    check("Larger free room used when smaller ones are taken -> R100",
          post_exam(c).json()["room_id"], "R100")
    r = post_exam(d)
    check("No free suitable room -> 409 NO_ROOM_AVAILABLE, no booking created",
          (r.status_code, r.json()["error"], len(bookings_for("EXAM-3004"))),
          (409, "NO_ROOM_AVAILABLE", 0))
    e1 = exam("EXAM-3101", day(501), students=90)
    e2 = exam("EXAM-3102", day(501), students=90)
    SIX["201 Created"] = post_exam(e1).status_code
    SIX["409 Conflict"] = post_exam(e2).status_code
    SIX["422 Unprocessable Content"] = post_exam(bad).status_code

    race = new_exam()
    with ThreadPoolExecutor(max_workers=10) as pool:
        replies = list(pool.map(lambda _: post_exam(race), range(10)))
    check("10 concurrent identical requests: one 201, nine 200",
          sorted(x.status_code for x in replies), [200] * 9 + [201])
    check("... exactly one booking", len(bookings_for(race["exam_id"])), 1)

    # ------------------------------------------------------------------
    section("8. Retry policy, final statuses 502 / 503 / 504")
    check("Final-status policy table",
          {k: v[0] for k, v in sched_module.FINAL_STATUS.items()},
          {"timeout": 504, "connection_error": 503, "upstream_5xx": 502})
    check("Classification: read timeout -> timeout; connect timeout / connect error -> connection_error",
          [sched_module.classify_exception(x) for x in
           (httpx.ReadTimeout("x"), httpx.ConnectTimeout("x"), httpx.ConnectError("x"))],
          ["timeout", "connection_error", "connection_error"])
    check("Backoff intervals for base 0.5 s",
          [sched_module.backoff_delay(n, 0.5) for n in (1, 2, 3)], [0.5, 1.0, 2.0])

    # 502: the booking service fails every call (injected HTTP 500)
    bp, sp = ports()
    b502 = booking_service(os.path.join(workdir, "f.db"), port=bp, BOOKING_FAILURE_RATE=1).start()
    seed_rooms(f"http://127.0.0.1:{bp}")
    s502 = scheduler_service(timeout=1.0, retries=2, base=0.1, port=sp,
                             booking_url=f"http://127.0.0.1:{bp}").start()
    rid = str(uuid.uuid4())
    r = post_exam(new_exam(), f"http://127.0.0.1:{sp}", {"X-Request-ID": rid})
    settle()
    SIX["502 Bad Gateway"] = r.status_code
    check("Upstream 5xx on every attempt -> 502 UPSTREAM_ERROR",
          (r.status_code, r.json()["error"]), (502, "UPSTREAM_ERROR"))
    check("... upstream internals are not exposed", "Injected" in r.text or "INJECTED" in r.text, False)
    retries = s502.events("retry_scheduled", rid)
    check("... 5xx was retried: attempts 1 and 2 logged with reason upstream_5xx and backoff 0.1/0.2",
          [(x["attempt_number"], x["failure_reason"], x["backoff_seconds"]) for x in retries],
          [(1, "upstream_5xx", 0.1), (2, "upstream_5xx", 0.2)])
    check("... 3 attempts in total (1 + MAX_RETRIES=2)", len(s502.events("outgoing_attempt", rid)), 3)
    check("... the booking service saw the SAME request ID on every retry (3 injected failures)",
          (len(b502.events("failure_injected", rid)), len(b502.events("http_request", rid))), (3, 3))
    check("... no booking was created", len(httpx.get(f"http://127.0.0.1:{bp}/bookings").json()), 0)

    # 503: nothing is listening
    bp, sp = ports()
    s503 = scheduler_service(timeout=0.5, retries=2, base=0.1, port=sp,
                             booking_url="http://127.0.0.1:8099").start()
    rid = str(uuid.uuid4())
    r = post_exam(new_exam(), f"http://127.0.0.1:{sp}", {"X-Request-ID": rid})
    settle()
    SIX["503 Service Unavailable"] = r.status_code
    check("Connection failure on every attempt -> 503 SERVICE_UNAVAILABLE",
          (r.status_code, r.json()["error"]), (503, "SERVICE_UNAVAILABLE"))
    check("... connection failure was retried (reason connection_error, attempts 1 and 2)",
          [(x["attempt_number"], x["failure_reason"]) for x in s503.events("retry_scheduled", rid)],
          [(1, "connection_error"), (2, "connection_error")])

    # 504: the booking service answers, but too slowly
    bp, sp = ports()
    b504 = booking_service(os.path.join(workdir, "slow.db"), port=bp,
                           BOOKING_SERVICE_DELAY_SECONDS=1.0).start()
    seed_rooms(f"http://127.0.0.1:{bp}")
    s504 = scheduler_service(timeout=0.3, retries=1, base=0.1, port=sp,
                             booking_url=f"http://127.0.0.1:{bp}").start()
    rid = str(uuid.uuid4())
    r = post_exam(new_exam(), f"http://127.0.0.1:{sp}", {"X-Request-ID": rid})
    settle()
    SIX["504 Gateway Timeout"] = r.status_code
    check("Timeout on every attempt -> 504 UPSTREAM_TIMEOUT",
          (r.status_code, r.json()["error"]), (504, "UPSTREAM_TIMEOUT"))
    check("... timeout was retried (reason timeout, attempt 1)",
          [(x["attempt_number"], x["failure_reason"]) for x in s504.events("retry_scheduled", rid)],
          [(1, "timeout")])
    check("... timeouts logged as failed outgoing attempts (ReadTimeout)",
          [x["error_type"] for x in s504.events("outgoing_attempt", rid)], ["ReadTimeout"] * 2)

    # 404 / 409 are answers, not failures: never retried
    for mode in ("404", "409"):
        bp, sp = ports()
        harness.Service("stub_service", bp, {"STUB_MODE": mode}, "/_hits").start()
        sc = scheduler_service(timeout=0.5, retries=2, base=0.1, port=sp,
                               booking_url=f"http://127.0.0.1:{bp}").start()
        rid = str(uuid.uuid4())
        r = post_exam(new_exam(), f"http://127.0.0.1:{sp}", {"X-Request-ID": rid})
        settle()
        hits = httpx.get(f"http://127.0.0.1:{bp}/_hits").json()
        check(f"HTTP {mode} from the booking service is NOT retried (PUT sent once, no retry events)",
              ([v for k, v in hits.items() if k.startswith("PUT")],
               len(sc.events("retry_scheduled", rid))), ([1], 0))
        check(f"... result is 409 NO_ROOM_AVAILABLE (not 503)",
              (r.status_code, r.json()["error"]), (409, "NO_ROOM_AVAILABLE"))

    # ------------------------------------------------------------------
    harness.stop_all()
    section("9. Experiment: 50 requests, failure rate 0.3")
    res = run_experiment.run(workdir, 50)
    measured = res["measured"]
    check("At least 50 requests were sent and measured", len(measured) >= 50, True)
    check("Failure rate configured at 0.3", res["failure_rate_configured"], 0.3)
    check(f"Observed injection rate is close to 0.3 ({res['injected_failures']}/{res['eligible_calls']} "
          f"= {res['observed_failure_rate']:.3f})", 0.15 <= res["observed_failure_rate"] <= 0.45, True)
    times = sorted(m["ms"] for m in measured)
    check("p50 and p95 follow the nearest-rank method (50th and 48th of 50 values)",
          (res["p50"], res["p95"]), (times[24], times[47]))
    check("p95 >= p50", res["p95"] >= res["p50"], True)
    retried_ids = {rec["request_id"] for _, rec in res["sched_records"]
                   if rec["event"] == "retry_scheduled"}
    ok_ids = {rec["request_id"] for _, rec in res["sched_records"]
              if rec["event"] == "exam_result" and rec["status_code"] in (200, 201)}
    check("Retry-success count matches the logs (independent recount)",
          res["retry_success"], len(retried_ids & ok_ids))
    check("At least one request succeeded only after a retry", res["retry_success"] >= 1, True)
    check("Every measured request ID appears in both services' logs",
          all(any(r["request_id"] == m["request_id"] for _, r in res["sched_records"]) and
              any(r["request_id"] == m["request_id"] for _, r in res["book_records"])
              for m in measured), True)
    check("All request IDs are unique", len({m["request_id"] for m in measured}), len(measured))
    trace = res["trace"]
    check("A request that failed first and succeeded later was found", trace is not None, True)
    recs = [json.loads(line) for line in trace["lines"]]
    check("Trace: every record carries the same request ID",
          {r["request_id"] for r in recs}, {trace["request_id"]})
    check("Trace: both services appear", {r["service"] for r in recs}, {"exam-scheduler", "booking-service"})
    events = [(r["service"], r["event"]) for r in recs]
    check("Trace contains: injected failure, retry decision with backoff, booking created, final 201",
          ("booking-service", "failure_injected") in events and
          ("exam-scheduler", "retry_scheduled") in events and
          ("booking-service", "booking_created") in events and
          any(r["event"] == "http_request" and r["service"] == "exam-scheduler"
              and r["path"] == "/exams" and r["status_code"] == 201 for r in recs), True)
    attempts = sum(1 for r in recs if r["event"] == "outgoing_attempt")
    arrived = sum(1 for r in recs if r["event"] == "http_request" and r["service"] == "booking-service")
    check("Trace: every attempt reached the booking service (attempts == booking requests)",
          (attempts, attempts >= 2), (arrived, True))
    return res


if __name__ == "__main__":
    final = None
    try:
        final = run_tests(tempfile.mkdtemp(prefix="lab4-test-"))
    finally:
        harness.stop_all()
    passed = sum(results)
    print("\n--- Six tested outcomes (actual statuses from this run) ---")
    guide = [
        ("201 Created", "Valid exam, free room", 201, "Confirm the exam schedule and tell the lecturer the room."),
        ("409 Conflict", "Two 90-student exams in the same slot (only R100 is big enough)", 409,
         "Choose another time or arrange extra capacity."),
        ("422 Unprocessable Content", "Five invalid fields in one request", 422,
         "Correct every field listed in the error details and resubmit."),
        ("502 Bad Gateway", "Booking service returns HTTP 500 on every attempt", 502,
         "Report the persistent upstream error to IT with the request ID."),
        ("503 Service Unavailable", "Booking service not running", 503,
         "Retry later when the booking service is reachable (the retry is safe)."),
        ("504 Gateway Timeout", "Booking service replies too slowly", 504,
         "Retry later, or ask IT to investigate the slow booking service."),
    ]
    print("| Scenario | Situation | Expected Status | Actual Status | What the Exams Office Should Do Next |")
    print("|----------|-----------|-----------------|---------------|--------------------------------------|")
    for name, situation, expected, advice in guide:
        print(f"| {name} | {situation} | {expected} | {SIX.get(name)} | {advice} |")
    print(f"\nTotal tests: {len(results)} | Passed: {passed} | Failed: {len(results) - passed}")
    sys.exit(0 if passed == len(results) else 1)
