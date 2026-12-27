"""Helpers shared by the experiment scripts and tests (they drive the REAL Docker stack)."""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EVIDENCE = os.path.join(ROOT, "evidence")          # git-ignored
SCHEDULER = f"http://127.0.0.1:{os.environ.get('SCHEDULER_PORT', '8004')}"
_report = []


def say(text=""):
    print(text, flush=True)
    _report.append(str(text))


def save_report(name):
    os.makedirs(EVIDENCE, exist_ok=True)
    with open(os.path.join(EVIDENCE, name), "w", encoding="utf-8") as f:
        f.write("\n".join(_report) + "\n")


def run(args, env=None, check=True, stdin=None, timeout=900):
    done = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
                          errors="replace", env={**os.environ, **(env or {})}, input=stdin,
                          timeout=timeout)
    if check and done.returncode != 0:
        raise RuntimeError(f"{' '.join(args)}\n{done.stdout}\n{done.stderr}")
    return done


def compose(*args, **kw):
    return run(["docker", "compose", *args], **kw)


def exec_py(service, code, **kw):
    """Run a Python snippet inside a running service container; return its stdout."""
    return compose("exec", "-T", service, "python", "-", stdin=code, **kw).stdout


def http(method, url, body=None, headers=None, timeout=30):
    """(status, json_or_text, headers). Status 0 = no response."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status, raw, hdrs = r.status, r.read(), r.headers
    except urllib.error.HTTPError as e:
        status, raw, hdrs = e.code, e.read(), e.headers
    except (urllib.error.URLError, OSError) as e:
        return 0, str(e), {}
    try:
        return status, json.loads(raw), hdrs
    except ValueError:
        return status, raw.decode(errors="replace"), hdrs


def containers(service):
    return compose("ps", "-a", "-q", service).stdout.split()


def inspect(container, fmt):
    return run(["docker", "inspect", "--format", fmt, container]).stdout.strip()


def health(service):
    ids = containers(service)
    if not ids:
        return ["absent"]
    return [inspect(i, "{{.State.Status}}/{{if .State.Health}}{{.State.Health.Status}}{{end}}") for i in ids]


def wait_until(predicate, timeout=120, interval=0.5):
    """Seconds it took until predicate() was true; raises on timeout."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if predicate():
            return time.monotonic() - start
        time.sleep(interval)
    raise TimeoutError("condition not reached")


def healthy(*services, count=1):
    def check():
        return all(health(s).count("running/healthy") >= (count if s == "notifier" else 1) for s in services)
    return check


ALL = ("rabbitmq", "room-booking", "scheduler", "notifier", "timetable")


def fresh_stack(env=None, extra=()):
    """Delete this project's containers AND volumes, then start everything."""
    compose("down", "-v", "--remove-orphans")
    compose("up", "--build", "-d", *extra, env=env)
    wait_until(healthy(*ALL), 180)


def logs(service, since=None):
    """Parsed JSON log lines of a service: [(container_prefix, record)]."""
    args = ["logs", "--no-color", *(["--since", since] if since else []), service]
    out = []
    for line in compose(*args).stdout.splitlines():
        prefix, _, payload = line.partition("| ")
        try:
            out.append((prefix.strip(), json.loads(payload)))
        except ValueError:
            pass
    return out


def queues():
    """{queue: (messages, consumers)} from the broker itself."""
    out = compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "name", "messages",
                  "consumers", "--formatter", "json").stdout
    return {q["name"]: (q["messages"], q["consumers"]) for q in json.loads(out)}


def bookings():
    return json.loads(exec_py("room-booking", "import urllib.request;print(urllib.request.urlopen("
                              "'http://127.0.0.1:8001/bookings').read().decode())"))


def exam(exam_id, date, students=15, start=9, end=11, course="BSWE4321"):
    return {"exam_id": exam_id, "course_code": course, "date": date, "start_hour": start,
            "end_hour": end, "num_students": students}


def read_volume_file(service, path):
    return compose("exec", "-T", service, "cat", path).stdout


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
