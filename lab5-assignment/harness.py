"""Helpers that start/stop the real services and the CLI as subprocesses (tests + experiments).

Services and the CLI write JSON log lines; the harness keeps them in a temporary
folder OUTSIDE the repository and can parse them back.
"""
import json
import os
import subprocess
import sys
import tempfile
import time

import httpx

HERE = os.path.dirname(os.path.abspath(__file__))
LOG_DIR = tempfile.mkdtemp(prefix="lab5-logs-")
BOOKING_PORT, SCHEDULER_PORT = 8005, 8004
BOOKING_URL = f"http://127.0.0.1:{BOOKING_PORT}"
SCHEDULER_URL = f"http://127.0.0.1:{SCHEDULER_PORT}"

ROOMS = [("R20", "Building A", 20), ("R40a", "Building B", 40),
         ("R40b", "Building B", 40), ("R100", "Main Hall", 100)]

_started = []
_counter = {"n": 0}


class Service:
    def __init__(self, module, port, env=None, ready_path="/health"):
        self.module, self.port, self.ready_path = module, port, ready_path
        self.env = {k: str(v) for k, v in (env or {}).items()}
        self.proc = None
        _counter["n"] += 1
        self.log_path = os.path.join(LOG_DIR, f"{module}-{port}-{_counter['n']}.log")

    def start(self):
        env = {**os.environ, "PYTHONUNBUFFERED": "1", **self.env}
        with open(self.log_path, "w") as log_file:
            self.proc = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", f"{self.module}:app", "--port",
                 str(self.port), "--log-level", "warning"],
                cwd=HERE, env=env, stdout=log_file, stderr=subprocess.STDOUT)
        _started.append(self)
        self.wait_ready()
        return self

    def wait_ready(self, seconds=20):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.module} exited early:\n{self.log_text()}")
            try:
                httpx.get(f"http://127.0.0.1:{self.port}{self.ready_path}", timeout=1)
                return
            except httpx.HTTPError:
                time.sleep(0.1)
        raise RuntimeError(f"{self.module} on port {self.port} did not start")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait()

    def log_text(self):
        with open(self.log_path) as f:
            return f.read()

    def records(self):
        return parse_jsonl(self.log_text())

    def events(self, event=None, request_id=None):
        return [rec for _, rec in self.records()
                if (event is None or rec.get("event") == event)
                and (request_id is None or rec.get("request_id") == request_id)]


def parse_jsonl(text):
    """(raw_line, dict) for every JSON line; other lines are ignored."""
    out = []
    for line in text.splitlines():
        try:
            out.append((line, json.loads(line)))
        except ValueError:
            pass
    return out


def read_log_file(path):
    try:
        with open(path, encoding="utf-8") as f:
            return parse_jsonl(f.read())
    except FileNotFoundError:
        return []


def stop_all():
    for service in _started:
        service.stop()


def booking_service(db_path, port=BOOKING_PORT, **env):
    return Service("booking_service", port, {"BOOKING_DB_PATH": db_path, **env})


def scheduler_service(db_path, timeout=1.0, retries=3, base=0.5, booking_url=BOOKING_URL,
                      port=SCHEDULER_PORT, **env):
    return Service("scheduler_service", port, {
        "SCHEDULER_DB_PATH": db_path, "ROOM_BOOKING_SERVICE_URL": booking_url,
        "REQUEST_TIMEOUT_SECONDS": timeout, "MAX_RETRIES": retries,
        "BACKOFF_BASE_SECONDS": base, **env}, ready_path="/config")


def seed_rooms(booking_url=BOOKING_URL):
    for room_id, building, capacity in ROOMS:
        r = httpx.post(f"{booking_url}/rooms", timeout=10, json={
            "room_id": room_id, "building": building, "capacity": capacity})
        assert r.status_code in (201, 409), r.text


def new_log_path(name):
    _counter["n"] += 1
    return os.path.join(LOG_DIR, f"{name}-{_counter['n']}.log")


def cli_command(args, log_file, scheduler_url=SCHEDULER_URL, timeout=1.0, retries=3, backoff=0.5):
    return [sys.executable, os.path.join(HERE, "exams.py"), "--scheduler-url", scheduler_url,
            "--log-file", log_file, "--timeout", str(timeout), "--max-retries", str(retries),
            "--backoff", str(backoff), *args]


def run_cli(args, log_file=None, **options):
    """Run exams.py to completion. Returns (exit_code, stdout, log_file)."""
    log_file = log_file or new_log_path("client")
    done = subprocess.run(cli_command(args, log_file, **options), cwd=HERE, capture_output=True,
                          text=True, timeout=300)
    return done.returncode, done.stdout + done.stderr, log_file


def all_bookings(booking_url=BOOKING_URL):
    return httpx.get(f"{booking_url}/bookings", timeout=10).json()


def bookings_for(exam_id, booking_url=BOOKING_URL):
    return [b for b in all_bookings(booking_url) if f"Exam {exam_id} " in b["purpose"]]
