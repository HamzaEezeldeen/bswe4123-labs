"""Measure image sizes, cold build time and rebuild time after changing ONE .py file.

Usage: python scripts/measure_build.py        (the source file is restored afterwards)
"""
import hashlib
import os
import re
import time

from common import ROOT, compose, run, save_report, say

SERVICES = ("scheduler", "room-booking", "notifier", "timetable")
CHANGED = {"scheduler": "scheduler/scheduler_service.py", "notifier": "notifier/notifier.py"}


def timed_build(*args):
    start = time.perf_counter()                       # monotonic
    done = compose("--progress", "plain", "build", *args)
    return time.perf_counter() - start, done.stderr + done.stdout


def cache_report(output):
    """{step description: 'CACHED' | 'rebuilt'} for the Dockerfile steps of a plain build log."""
    steps, cached = {}, set()
    for line in output.splitlines():
        m = re.match(r"#(\d+) \[[^\]]*?(\d+/\d+)\] (.*)", line)
        if m:
            steps[m.group(1)] = f"[{m.group(2)}] {m.group(3)}"
        m = re.match(r"#(\d+) CACHED", line)
        if m:
            cached.add(m.group(1))
    return {desc: "CACHED" if n in cached else "rebuilt" for n, desc in steps.items()}


say("$ docker compose build --no-cache   (cold build; base image already downloaded)")
seconds, _ = timed_build("--no-cache")
say(f"cold build of all four images: {seconds:.1f} s")

say("\n$ docker image ls")
say(run(["docker", "image", "ls", "--filter", "reference=lab7-*"]).stdout.strip())
say("\n$ docker image inspect --format {{.Size}}")
for s in SERVICES + ():
    size = int(run(["docker", "image", "inspect", "--format", "{{.Size}}", f"lab7-{s}:latest"]).stdout)
    say(f"lab7-{s:<14} {size:>11} bytes = {size / 1e6:.1f} MB")

seconds, _ = timed_build()
say(f"\nrebuild with no change (all services): {seconds:.1f} s")

for service, relative in CHANGED.items():
    path = os.path.join(ROOT, relative)
    with open(path, "rb") as f:
        original = f.read()
    try:
        with open(path, "ab") as f:
            f.write(f"\n# build-cache measurement {time.time()}\n".encode())
        seconds, output = timed_build(service)
    finally:
        with open(path, "wb") as f:
            f.write(original)
    say(f"\nrebuild of {service} after changing {relative}: {seconds:.1f} s")
    for step, state in cache_report(output).items():
        say(f"  {state:<8} {step[:90]}")
    seconds, _ = timed_build(service)
    name = os.path.basename(relative)
    inside = run(["docker", "run", "--rm", f"lab7-{service}:latest", "python", "-c",
                  f"import hashlib;print(hashlib.sha256(open('{name}','rb').read()).hexdigest())"]).stdout.strip()
    say(f"restored {name}, rebuilt in {seconds:.1f} s; file in image == file on disk: "
        f"{inside == hashlib.sha256(original).hexdigest()}")
compose("up", "-d")
save_report("build_measurements.txt")
