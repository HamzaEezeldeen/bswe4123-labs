"""Can the Room Booking Service run as three copies today?

Part A: `docker compose up --scale room-booking=3` - three containers sharing the ONE named volume
        (one SQLite file, one Docker host).
Part B: three containers that do NOT share storage - what you get on three hosts, or without the
        shared volume.
Usage: python scripts/booking_replicas.py        (starts from empty volumes)
"""
import json

from common import ALL, compose, exec_py, healthy, run, save_report, say, wait_until

# Runs INSIDE the compose network and talks to each copy by its own DNS name.
PROBE = r'''
import json, urllib.request, urllib.error, collections
from concurrent.futures import ThreadPoolExecutor
HOSTS = {hosts!r}
def call(method, host, path, body=None):
    req = urllib.request.Request("http://%s:8001%s" % (host, path), method=method,
        data=json.dumps(body).encode() if body else None, headers={{"Content-Type": "application/json"}})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())
def booking(day, start=9, purpose="probe", room="R20"):
    return {{"room_id": room, "date": "2027-06-%02d" % day, "start_hour": start,
             "end_hour": start + 2, "purpose": purpose}}
out = {{}}
s, _ = call("PUT", HOSTS[0], "/bookings/probe-1", booking(1))
out["create on copy 1"] = s
out["read the same booking on copy 2, copy 3"] = [call("GET", h, "/bookings/probe-1")[0] for h in HOSTS[1:]]
out["repeat identical PUT on copy 2 (idempotency)"] = call("PUT", HOSTS[1], "/bookings/probe-1", booking(1))[0]
out["other ID, same slot, on copy 3 (double booking?)"] = call("PUT", HOSTS[2], "/bookings/probe-2", booking(1))[0]
def race(day):          # three different booking IDs, same room and time, at once
    with ThreadPoolExecutor(3) as pool:
        r = list(pool.map(lambda i: call("PUT", HOSTS[i], "/bookings/race-%d-%d" % (day, i), booking(day))[0], range(3)))
    return r.count(201)
wins = [race(d) for d in range(2, 22)]
out["20 races, 3 conflicting requests each: winners per race"] = dict(collections.Counter(wins))
def same(day):          # the SAME booking ID sent to all copies at once
    with ThreadPoolExecutor(3) as pool:
        return tuple(sorted(pool.map(lambda h: call("PUT", h, "/bookings/same-%d" % day, booking(day, purpose="same"))[0], HOSTS)))
out["8 races, same ID to all copies: status codes"] = {{str(k): v for k, v in collections.Counter(same(d) for d in range(22, 30)).items()}}
out["bookings visible on each copy"] = [len(call("GET", h, "/bookings")[1]) for h in HOSTS]
ids = [{{b["booking_id"] for b in call("GET", h, "/bookings")[1]}} for h in HOSTS]
everything = [b for h in HOSTS for b in call("GET", h, "/bookings")[1]]
unique = {{b["booking_id"]: (b["room_id"], b["date"], b["start_hour"]) for b in everything}}
slots = collections.Counter(unique.values())
out["room/time slots booked more than once across all copies"] = sum(1 for n in slots.values() if n > 1)
print(json.dumps(out))
'''


def probe(hosts):
    result = json.loads(exec_py("scheduler", PROBE.format(hosts=hosts)))
    for key, value in result.items():
        say(f"  {key}: {value}")
    return result


def counts(hosts):
    code = ("import json,urllib.request;print([len(json.load(urllib.request.urlopen("
            f"'http://%s:8001/bookings'%h))) for h in {hosts!r}])")
    return exec_py("scheduler", code).strip()


compose("down", "-v", "--remove-orphans")
say("================ A. three replicas, shared named volume ================")
say("$ docker compose up --build -d --scale room-booking=3")
compose("up", "--build", "-d", "--scale", "room-booking=3")
wait_until(lambda: healthy(*ALL)() and compose("ps", "room-booking").stdout.count("(healthy)") == 3, 180)
say(compose("ps", "--format", "table {{.Name}}\t{{.Status}}\t{{.Ports}}", "room-booking").stdout.rstrip())
hosts = [f"lab7-room-booking-{i}" for i in (1, 2, 3)]
spread = ("import json,collections,urllib.request;print(json.dumps(collections.Counter("
          "json.load(urllib.request.urlopen('http://room-booking:8001/health/live'))['instance'] "
          "for _ in range(60))))")
say(f"60 requests to the service name room-booking reached: {exec_py('scheduler', spread).strip()}")
a = probe(hosts)
say("$ docker compose restart room-booking")
compose("restart", "room-booking")
wait_until(lambda: compose("ps", "room-booking").stdout.count("(healthy)") == 3, 120)
say(f"  bookings per copy after the restart: {counts(hosts)}")

say("\n================ B. three copies, separate storage ================")
compose("down", "-v", "--remove-orphans")
compose("up", "-d")
wait_until(healthy(*ALL), 180)
hosts = [f"lab7-isolated-{i}" for i in (1, 2, 3)]
seed = "R20:Building A:20,R40a:Building B:40"
try:
    for h in hosts:
        run(["docker", "run", "-d", "--name", h, "--network", "lab7_default", "-e", f"SEED_ROOMS={seed}",
             "-e", "BOOKING_DB_PATH=/app/data/bookings.db", "lab7-room-booking:latest"])
    say("$ docker run -d --name lab7-isolated-N --network lab7_default ... lab7-room-booking   (N = 1..3, no shared volume)")
    ready = ("import urllib.request\n"
             f"[urllib.request.urlopen('http://%s:8001/health/ready'%h) for h in {hosts!r}]")
    wait_until(lambda: compose("exec", "-T", "scheduler", "python", "-", stdin=ready,
                               check=False).returncode == 0, 60)
    b = probe(hosts)
    before = counts(hosts)
    run(["docker", "rm", "-f", hosts[0]])
    run(["docker", "run", "-d", "--name", hosts[0], "--network", "lab7_default", "-e", f"SEED_ROOMS={seed}",
         "-e", "BOOKING_DB_PATH=/app/data/bookings.db", "lab7-room-booking:latest"])
    wait_until(lambda: compose("exec", "-T", "scheduler", "python", "-", stdin=ready,
                               check=False).returncode == 0, 60)
    say(f"  bookings per copy before replacing copy 1's container: {before}, after: {counts(hosts)}")
finally:
    for h in hosts:
        run(["docker", "rm", "-f", h], check=False)
save_report("booking_replicas.txt")
