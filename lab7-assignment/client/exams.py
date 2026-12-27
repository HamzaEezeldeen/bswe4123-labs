"""exams.py - safe command-line client for the Exams Office.

  python exams.py rooms
  python exams.py schedule --exam-id EXAM-001 --course BSWE4321 --date 2027-01-15 --start 10 --end 12 --students 40
  python exams.py show EXAM-001
  python exams.py schedule-batch exams_sample.csv

Every scheduling operation has ONE Idempotency-Key (default: lab5-exam-<EXAM-ID>)
and ONE X-Request-ID; both are reused on every retry. A reply that never arrives is
reported as "unknown" - never as success or failure.

Exit codes: 0 all fine | 1 at least one confirmed rejection / not found |
            2 invalid input (arguments, CSV, validation) | 3 unknown outcome
"""
import argparse
import csv
import os
import re
import sys
import time
import uuid
from datetime import date

import httpx

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "shared"))
import jsonlog as observability          # noqa: E402  (same log format as the services)
from jsonlog import log_event            # noqa: E402

EXAM_ID = re.compile(r"^EXAM-\d{3,6}$")
COURSE_CODE = re.compile(r"^[A-Z]{4}\d{4}$")
KEY_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
FIELDS = ["exam_id", "course_code", "date", "start_hour", "end_hour", "num_students"]
KEY_PREFIX = "lab5-exam-"          # idempotency key = prefix + exam ID (deterministic)

EXIT_OK, EXIT_REJECTED, EXIT_INVALID, EXIT_UNKNOWN = 0, 1, 2, 3


def env_default(name, default, cast):
    return cast(os.environ.get(name, default))


def derive_key(exam_id: str) -> str:
    """The same exam ID always gives the same key (never random)."""
    return f"{KEY_PREFIX}{exam_id}"


# ---------- Client-side validation (the scheduler re-checks everything) ----------
def validate_exam(raw: dict):
    """Return (payload, errors). ALL problems are collected, not just the first."""
    errors = []

    def whole(field, low=None, high=None):
        try:
            value = int(str(raw.get(field, "")).strip())
        except ValueError:
            errors.append((field, "Must be a whole number"))
            return None
        if low is not None and not low <= value <= high:
            errors.append((field, f"Must be between {low} and {high}"))
        return value

    exam_id = str(raw.get("exam_id", "")).strip()
    if not EXAM_ID.match(exam_id):
        errors.append(("exam_id", "Must look like EXAM-001 (EXAM- followed by 3 to 6 digits)"))
    course = str(raw.get("course_code", "")).strip()
    if not COURSE_CODE.match(course):
        errors.append(("course_code", "Must look like BSWE4321 (4 capital letters followed by 4 digits)"))
    day = str(raw.get("date", "")).strip()
    try:
        if date.fromisoformat(day) < date.today():
            errors.append(("date", "Exam date must not be in the past"))
    except ValueError:
        errors.append(("date", "Must be a valid date written YYYY-MM-DD"))
    start = whole("start_hour", 8, 20)
    end = whole("end_hour", 8, 20)
    if start is not None and end is not None and 8 <= start <= 20 and 8 <= end <= 20 and end <= start:
        errors.append(("end_hour", "end_hour must be greater than start_hour"))
    students = whole("num_students", 1, 500)
    payload = {"exam_id": exam_id, "course_code": course, "date": day, "start_hour": start,
               "end_hour": end, "num_students": students}
    return payload, errors


# ---------- HTTP with safe retries ----------
class Client:
    def __init__(self, url, timeout, max_retries, backoff):
        self.http = httpx.Client(base_url=url, timeout=timeout)
        self.max_retries, self.backoff = max_retries, backoff

    def call(self, method, path, operation, request_id, *, json=None, key=None, exam_id=None,
             retry_allowed=True):
        """One logical operation. Same request ID (and key) on every attempt.

        Returns dict(response, attempts, duration_ms, failure). `response` is the
        last definitive HTTP answer (None if there was none); a 5xx is not definitive.
        A POST is retried only when it carries an Idempotency-Key.
        """
        headers = {"X-Request-ID": request_id}
        if key:
            headers["Idempotency-Key"] = key
        total = self.max_retries + 1
        began = time.perf_counter()
        failure = response = None
        attempt = 0
        for attempt in range(1, total + 1):
            started = time.perf_counter()
            response = None
            try:
                response = self.http.request(method, path, json=json, headers=headers)
                failure = "upstream_5xx" if response.status_code >= 500 else None
            except httpx.TimeoutException as exc:
                failure = "timeout"
                error_type = type(exc).__name__
            except httpx.TransportError as exc:
                failure = "connection_error"
                error_type = type(exc).__name__
            elapsed = round((time.perf_counter() - started) * 1000, 1)
            if failure is None:
                log_event("client_attempt", operation=operation, attempt_number=attempt,
                          max_attempts=total, status_code=response.status_code,
                          duration_ms=elapsed, outcome="response")
                break
            log_event("client_attempt", "WARNING", operation=operation, attempt_number=attempt,
                      max_attempts=total, duration_ms=elapsed, outcome="failed",
                      failure_reason=failure,
                      status_code=response.status_code if response is not None else None,
                      error_type=None if response is not None else error_type)
            if not retry_allowed:
                log_event("retry_skipped", "WARNING", operation=operation, attempt_number=attempt,
                          failure_reason=failure,
                          reason="POST without Idempotency-Key is never retried")
                break
            if attempt < total:
                wait = self.backoff * 2 ** (attempt - 1)
                log_event("retry_scheduled", "WARNING", operation=operation, attempt_number=attempt,
                          next_attempt_number=attempt + 1, failure_reason=failure,
                          backoff_seconds=wait, idempotency_key=key)
                time.sleep(wait)
        duration = round((time.perf_counter() - began) * 1000, 1)
        definitive = response if failure is None else None
        return {"response": definitive, "attempts": attempt, "duration_ms": duration,
                "failure": failure}


# ---------- Output ----------
def error_lines(response):
    try:
        body = response.json()
    except ValueError:
        return [f"    - {response.text[:200]}"]
    lines = [f"    {body.get('error')}: {body.get('message')}"]
    lines += [f"    - {d.get('field')}: {d.get('message')}" for d in body.get("details", [])]
    return lines


def classify(response, request_id):
    """Return (outcome, recovered). Outcomes: new | replayed | rejected."""
    status = response.status_code
    if status in (200, 201):
        replay = response.headers.get("idempotency-replayed") == "true"
        original = response.headers.get("idempotency-original-request-id")
        if replay and original == request_id:
            return "new", True       # our own earlier attempt created it; its reply was lost
        if replay or status == 200:
            return "replayed", False
        return "new", False
    return "rejected", False


def print_result(exam_id, outcome, status, request_id, key, result, extra=""):
    status_text = str(status) if status else "-"
    print(f"{exam_id:<11} {outcome.upper():<9} http={status_text:<3} request_id={request_id} "
          f"key={key or '-'} attempts={result['attempts']} time={result['duration_ms']:.0f}ms {extra}".rstrip(),
          flush=True)


def schedule_one(client, raw, key, use_key=True, validate=True):
    """Schedule one exam. Returns dict(exam_id, outcome, ...)."""
    payload, errors = validate_exam(raw)
    exam_id = payload["exam_id"] or str(raw.get("exam_id", "?"))
    request_id = str(uuid.uuid4())
    observability.bind(request_id, exam_id=exam_id)
    if errors and validate:
        print(f"{exam_id:<11} REJECTED  http=-   request_id={request_id} (not sent: invalid input)")
        for field, message in errors:
            print(f"    - {field}: {message}")
        log_event("operation_result", "WARNING", operation="POST /exams", exam_id=exam_id,
                  outcome="rejected", reason="client_validation", error_count=len(errors))
        return {"exam_id": exam_id, "outcome": "rejected", "client_side": True,
                "request_id": request_id}

    key = (key or derive_key(exam_id)) if use_key else None
    if key:
        observability.get_ctx()["idempotency_key"] = key
    result = client.call("POST", "/exams", "POST /exams", request_id, json=payload, key=key,
                         exam_id=exam_id, retry_allowed=bool(key))
    response = result["response"]
    if response is None:
        reason = result["failure"]
        print_result(exam_id, "unknown", None, request_id, key, result,
                     f"reason={reason} (no definitive reply: the exam may or may not be scheduled; "
                     + ("rerun the same command to find out)" if key else "no key was used, so it was not retried)"))
        log_event("operation_result", "WARNING", operation="POST /exams", outcome="unknown",
                  duration_ms=result["duration_ms"], attempts=result["attempts"], failure_reason=reason)
        return {"exam_id": exam_id, "outcome": "unknown", "request_id": request_id, "result": result}

    outcome, recovered = classify(response, request_id)
    body = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
    if outcome == "rejected":
        print_result(exam_id, outcome, response.status_code, request_id, key, result,
                     "(replayed answer)" if response.headers.get("idempotency-replayed") == "true" else "")
        for line in error_lines(response):
            print(line)
    else:
        note = "recovered after a lost reply" if recovered else ""
        print_result(exam_id, outcome, response.status_code, request_id, key, result,
                     f"room={body.get('room_id')} {note}")
    log_event("operation_result", "INFO" if outcome != "rejected" else "WARNING",
              operation="POST /exams", status_code=response.status_code, outcome=outcome,
              recovered=recovered, duration_ms=result["duration_ms"], attempts=result["attempts"],
              room_id=body.get("room_id"))
    return {"exam_id": exam_id, "outcome": outcome, "recovered": recovered,
            "request_id": request_id, "result": result}


# ---------- Commands ----------
def cmd_rooms(args):
    request_id = str(uuid.uuid4())
    observability.bind(request_id)
    result = client.call("GET", "/rooms", "GET /rooms", request_id)
    response = result["response"]
    if response is None:
        print(f"unknown: could not get the room list ({result['failure']}), request_id={request_id}")
        return EXIT_UNKNOWN
    if response.status_code != 200:
        for line in error_lines(response):
            print(line)
        return EXIT_REJECTED
    rooms = response.json()
    print(f"{'ROOM':<8} {'BUILDING':<20} CAPACITY")
    for room in rooms:
        print(f"{room['room_id']:<8} {room['building']:<20} {room['capacity']}")
    print(f"{len(rooms)} rooms (request_id={request_id})")
    log_event("operation_result", operation="GET /rooms", status_code=200, outcome="success",
              duration_ms=result["duration_ms"], attempts=result["attempts"])
    return EXIT_OK


def cmd_schedule(args):
    raw = {"exam_id": args.exam_id, "course_code": args.course, "date": args.date,
           "start_hour": args.start, "end_hour": args.end, "num_students": args.students}
    info = schedule_one(client, raw, args.idempotency_key, use_key=not args.no_idempotency_key,
                        validate=not args.no_client_validation)
    if info.get("client_side"):
        return EXIT_INVALID          # nothing was sent: the input itself is wrong
    return {"new": EXIT_OK, "replayed": EXIT_OK, "rejected": EXIT_REJECTED,
            "unknown": EXIT_UNKNOWN}[info["outcome"]]


def cmd_show(args):
    request_id = str(uuid.uuid4())
    observability.bind(request_id, exam_id=args.exam_id)
    result = client.call("GET", f"/exams/{args.exam_id}", f"GET /exams/{args.exam_id}", request_id,
                         exam_id=args.exam_id)
    response = result["response"]
    if response is None:
        print(f"{args.exam_id:<11} UNKNOWN   request_id={request_id} reason={result['failure']}")
        return EXIT_UNKNOWN
    if response.status_code != 200:
        print(f"{args.exam_id:<11} NOT FOUND/REJECTED http={response.status_code} request_id={request_id}")
        for line in error_lines(response):
            print(line)
        log_event("operation_result", "WARNING", operation="GET /exams", status_code=response.status_code,
                  outcome="rejected", duration_ms=result["duration_ms"])
        return EXIT_REJECTED
    b = response.json()
    print(f"{b['exam_id']:<11} SCHEDULED http=200 request_id={request_id}")
    print(f"    course={b['course_code']} date={b['date']} {b['start_hour']}:00-{b['end_hour']}:00 "
          f"students={b['num_students']} room={b['room_id']} booking={b['booking_id']}")
    log_event("operation_result", operation="GET /exams", status_code=200, outcome="success",
              duration_ms=result["duration_ms"], attempts=result["attempts"])
    return EXIT_OK


def read_csv(path):
    """Return (rows, problems). rows = [(line_number, dict)]; problems stop the batch."""
    try:
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            header = reader.fieldnames or []
            missing = [c for c in FIELDS if c not in header]
            unknown = [c for c in header if c not in FIELDS]
            if missing or unknown:
                problems = []
                if missing:
                    problems.append(f"missing column(s): {', '.join(missing)}")
                if unknown:
                    problems.append(f"unknown column(s): {', '.join(unknown)}")
                return [], problems + [f"expected header: {','.join(FIELDS)}"]
            rows = [(n, row) for n, row in enumerate(reader, start=2)]
    except OSError as exc:
        return [], [f"cannot read {path}: {exc.strerror}"]
    if not rows:
        return [], ["the CSV file has a header but no exam rows"]
    return rows, []


def cmd_batch(args):
    rows, problems = read_csv(args.csv_file)
    if problems:
        print("CSV problem(s): " + "; ".join(problems))
        return EXIT_INVALID
    # Policy: rows are processed in file order; a rejected, invalid or unknown exam never stops
    # the batch (each exam is independent); only Ctrl+C stops it. Re-running the same file is safe.
    seen = {}
    counts = {"new": 0, "recovered": 0, "replayed": 0, "rejected": 0, "unknown": 0, "skipped": 0}
    print(f"Scheduling {len(rows)} exams from {args.csv_file}", flush=True)
    for line_no, raw in rows:
        exam_id = (raw.get("exam_id") or "").strip()
        signature = tuple((raw.get(f) or "").strip() for f in FIELDS)
        if exam_id in seen:
            counts["skipped"] += 1
            same = seen[exam_id] == signature
            print(f"{exam_id:<11} SKIPPED   (line {line_no}: duplicate exam ID, "
                  f"{'identical to' if same else 'DIFFERENT from'} an earlier row"
                  f"{'' if same else '; the first row wins and this one is rejected'})", flush=True)
            if not same:
                counts["rejected"] += 1
            continue
        seen[exam_id] = signature
        info = schedule_one(client, raw, None)
        counts[info["outcome"]] += 1
        if info.get("recovered"):
            counts["recovered"] += 1
    print(f"\nSummary (final outcome per exam in this run): total={len(rows)} "
          f"new={counts['new']} (of which recovered after a lost reply={counts['recovered']}) "
          f"replayed={counts['replayed']} rejected={counts['rejected']} "
          f"unknown={counts['unknown']} skipped-duplicates={counts['skipped']}", flush=True)
    if counts["unknown"]:
        return EXIT_UNKNOWN
    return EXIT_REJECTED if counts["rejected"] else EXIT_OK


def build_parser():
    p = argparse.ArgumentParser(prog="exams.py", description="Safe client for the Exams Office")
    p.add_argument("--scheduler-url", default=env_default("SCHEDULER_URL", "http://127.0.0.1:8004", str))
    p.add_argument("--timeout", type=float, default=env_default("EXAMS_TIMEOUT", "2.0", float),
                   help="seconds per HTTP attempt (env EXAMS_TIMEOUT, default 2.0)")
    p.add_argument("--max-retries", type=int, default=env_default("EXAMS_MAX_RETRIES", "3", int),
                   help="extra attempts after the first (env EXAMS_MAX_RETRIES, default 3)")
    p.add_argument("--backoff", type=float, default=env_default("EXAMS_BACKOFF", "0.5", float),
                   help="first backoff in seconds, doubled each retry (env EXAMS_BACKOFF, default 0.5)")
    p.add_argument("--log-file", default=os.environ.get("EXAMS_LOG_FILE"),
                   help="append JSON log lines to this file (env EXAMS_LOG_FILE)")
    p.add_argument("--verbose", action="store_true", help="print JSON log lines to stderr")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("rooms", help="list rooms")
    s = sub.add_parser("schedule", help="schedule one exam")
    s.add_argument("--exam-id", required=True)
    s.add_argument("--course", required=True)
    s.add_argument("--date", required=True, help="YYYY-MM-DD")
    s.add_argument("--start", required=True)
    s.add_argument("--end", required=True)
    s.add_argument("--students", required=True)
    s.add_argument("--idempotency-key", help="default: lab5-exam-<exam id>")
    s.add_argument("--no-idempotency-key", action="store_true",
                   help="send no key (then the POST is never retried)")
    s.add_argument("--no-client-validation", action="store_true",
                   help="skip local checks and let the scheduler validate (for testing)")
    sh = sub.add_parser("show", help="show a scheduled exam")
    sh.add_argument("exam_id")
    b = sub.add_parser("schedule-batch", help="schedule all exams of a CSV file")
    b.add_argument("csv_file")
    return p


def main(argv=None):
    global client
    args = build_parser().parse_args(argv)
    if args.timeout <= 0 or args.max_retries < 0 or args.backoff < 0:
        print("invalid option: timeout must be > 0, max-retries and backoff must be >= 0")
        return EXIT_INVALID
    if args.command == "schedule" and args.idempotency_key and not KEY_PATTERN.match(args.idempotency_key):
        print("invalid --idempotency-key: use 1-128 characters from A-Z a-z 0-9 . _ : -")
        return EXIT_INVALID
    stream = open(args.log_file, "a", encoding="utf-8") if args.log_file else \
        (sys.stderr if args.verbose else open(os.devnull, "w"))
    observability.configure("exams-cli", stream)
    client = Client(args.scheduler_url, args.timeout, args.max_retries, args.backoff)
    handler = {"rooms": cmd_rooms, "schedule": cmd_schedule, "show": cmd_show,
               "schedule-batch": cmd_batch}[args.command]
    try:
        return handler(args)
    except KeyboardInterrupt:
        print("\ninterrupted: rerun the same command; completed exams will be replayed safely")
        return 130


if __name__ == "__main__":
    sys.exit(main())
