"""Helpers that start/stop the REAL services, consumers and CLI as subprocesses (tests + experiment).

Logs go to a folder chosen by the caller (git-ignored `logs/` for the experiment, a temp folder
for tests). Nothing here simulates results: it only manages processes.
"""
import json
import os
import subprocess
import sys
import time

import httpx

HERE = os.path.dirname(os.path.abspath(__file__))
ROOMS = [("R20", "Building A", 20), ("R40a", "Building B", 40),
         ("R40b", "Building B", 40), ("R100", "Main Hall", 100)]


class Proc:
    def __init__(self, name, args, log_dir, env=None, ready_url=None):
        self.name, self.args, self.ready_url = name, args, ready_url
        self.env = {k: str(v) for k, v in (env or {}).items()}
        self.log_path = os.path.join(log_dir, f"{name}.log")
        self.proc = None

    def start(self):
        env = {**os.environ, "PYTHONUNBUFFERED": "1", **self.env}
        with open(self.log_path, "a", encoding="utf-8") as log:   # append: restarts keep history
            self.proc = subprocess.Popen([sys.executable, *self.args], cwd=HERE, env=env,
                                         stdout=log, stderr=subprocess.STDOUT)
        if self.ready_url:
            self.wait_ready()
        return self

    def wait_ready(self, seconds=30):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.name} exited early:\n{self.log_text()[-2000:]}")
            try:
                httpx.get(self.ready_url, timeout=1)
                return
            except httpx.HTTPError:
                time.sleep(0.1)
        raise RuntimeError(f"{self.name} did not become ready")

    def stop(self):
        """Hard stop (TerminateProcess): behaves like a crash, unacked messages are redelivered."""
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait()

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def log_text(self):
        try:
            with open(self.log_path, encoding="utf-8") as f:
                return f.read()
        except FileNotFoundError:
            return ""

    def records(self):
        return parse_jsonl(self.log_text())

    def events(self, event=None, **match):
        return [r for r in self.records() if (event is None or r.get("event") == event)
                and all(r.get(k) == v for k, v in match.items())]


def parse_jsonl(text):
    out = []
    for line in text.splitlines():
        try:
            out.append(json.loads(line))
        except ValueError:
            pass
    return out


def booking(log_dir, db, port=8005, **env):
    return Proc("booking", ["-m", "uvicorn", "booking_service:app", "--port", str(port),
                            "--log-level", "warning"], log_dir, {"BOOKING_DB_PATH": db, **env},
                f"http://127.0.0.1:{port}/health")


def scheduler(log_dir, db, port=8004, booking_port=8005, **env):
    return Proc("scheduler", ["-m", "uvicorn", "scheduler_service:app", "--port", str(port),
                              "--log-level", "warning"], log_dir,
                {"SCHEDULER_DB_PATH": db, "ROOM_BOOKING_SERVICE_URL": f"http://127.0.0.1:{booking_port}",
                 "REQUEST_TIMEOUT_SECONDS": 2, "MAX_RETRIES": 3, "BACKOFF_BASE_SECONDS": 0.5, **env},
                f"http://127.0.0.1:{port}/config")


def notifier(log_dir, worker_id, data_dir, **env):
    return Proc(worker_id, ["notifier.py", "--worker-id", worker_id, "--data-dir", data_dir],
                log_dir, env)


def timetable(log_dir, data_dir, **env):
    return Proc("timetable", ["timetable.py"], log_dir, {"LAB6_DATA_DIR": data_dir, **env})


def seed_rooms(booking_url="http://127.0.0.1:8005"):
    for room_id, building, capacity in ROOMS:
        r = httpx.post(f"{booking_url}/rooms", timeout=10, json={
            "room_id": room_id, "building": building, "capacity": capacity})
        assert r.status_code in (201, 409), r.text


def run_cli(args, log_file, scheduler_url="http://127.0.0.1:8004"):
    """Run the Lab 5 exams.py CLI (unchanged copy). Returns (exit_code, output)."""
    done = subprocess.run([sys.executable, os.path.join(HERE, "exams.py"), "--scheduler-url",
                           scheduler_url, "--log-file", log_file, *args], cwd=HERE,
                          capture_output=True, text=True, timeout=300)
    return done.returncode, done.stdout + done.stderr
