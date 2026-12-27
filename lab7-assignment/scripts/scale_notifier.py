"""Three competing Notifier replicas, 32 exams scheduled with the Lab 5 client exams.py.

Usage: python scripts/scale_notifier.py          (starts from empty volumes)
Settings for this run: NOTIFIER_DELAY_SECONDS=0.3, NOTIFIER_FAILURE_RATE=0.2 (injected
before the effect is committed, so that real retries happen).
"""
import collections
import json
import os
import sys

from common import (ALL, ROOT, SCHEDULER, compose, containers, exec_py, healthy, http, inspect,
                    logs, queues, read_volume_file, run, save_report, say, wait_until)

ENV = {"NOTIFIER_DELAY_SECONDS": "0.3", "NOTIFIER_FAILURE_RATE": "0.2"}
CSV = os.path.join(ROOT, "client", "exams_sample.csv")

compose("down", "-v", "--remove-orphans")
say("$ docker compose up --build -d --scale notifier=3")
compose("up", "--build", "-d", "--scale", "notifier=3", env=ENV)
wait_until(healthy(*ALL, count=3), 180)
wait_until(lambda: queues().get("notifier.queue", (0, 0))[1] == 3, 60)
say(compose("ps", "--format", "table {{.Name}}\t{{.Status}}").stdout.rstrip())
say(f"consumers on notifier.queue: {queues()['notifier.queue'][1]}")
names = {inspect(c, "{{.Config.Hostname}}"): inspect(c, "{{.Name}}").lstrip("/")
         for c in containers("notifier")}

say("\n$ python client/exams.py schedule-batch client/exams_sample.csv")
done = run([sys.executable, os.path.join("client", "exams.py"), "--scheduler-url", SCHEDULER,
            "schedule-batch", CSV], check=False)
lines = done.stdout.rstrip().splitlines()
say("\n".join(lines[:4] + ["..."] + lines[-3:]))
say(f"exit code {done.returncode}")


def drained():
    q = queues()
    stats = http("GET", SCHEDULER + "/outbox/stats")[1]
    busy = sum(m for n, (m, _) in q.items() if not n.endswith(".dlq"))
    return stats["pending"] == 0 and busy == 0


wait_until(drained, 240, 1)
import time  # noqa: E402
time.sleep(4)                                   # longest retry delay + processing
wait_until(drained, 60, 1)

per_worker = collections.defaultdict(collections.Counter)
records = [r for _, r in logs("notifier")]
for r in records:
    if r.get("event") in ("notification_recorded", "processing_failed", "retry_scheduled",
                          "message_dead_lettered", "duplicate_skipped"):
        per_worker[r["worker_id"]][r["event"]] += 1
_, stats, _ = http("GET", SCHEDULER + "/outbox/stats")
say(f"\nevents published (outbox): {stats}")
say(f"{'replica':<18} {'worker_id':<24} handled failed retries dead-lettered duplicates")
total = collections.Counter()
for worker, c in sorted(per_worker.items(), key=lambda kv: names.get(kv[0].removeprefix('notifier-'), "")):
    replica = names.get(worker.removeprefix("notifier-"), "?")
    say(f"{replica:<18} {worker:<24} {c['notification_recorded']:>7} {c['processing_failed']:>6} "
        f"{c['retry_scheduled']:>7} {c['message_dead_lettered']:>13} {c['duplicate_skipped']:>10}")
    total.update(c)
say(f"{'total':<43} {total['notification_recorded']:>7} {total['processing_failed']:>6} "
    f"{total['retry_scheduled']:>7} {total['message_dead_lettered']:>13} {total['duplicate_skipped']:>10}")

dead = queues().get("notifier.dlq", (0, 0))[0]
notes = read_volume_file("notifier", "/app/data/notifications.txt").splitlines()
ids = [line.split("exam_id=")[1].split(" ")[0] for line in notes]
table = json.loads(read_volume_file("timetable", "/app/data/timetable.json"))
entries = [e["exam_id"] for d in table["dates"].values() for e in d]
say(f"\nnotification lines: {len(ids)}, distinct exams: {len(set(ids))}, duplicates: {len(ids) - len(set(ids))}")
say(f"notifier.dlq: {dead} message(s)")
say(f"reconciliation: published {stats['published']} = notified {len(set(ids))} + dead-lettered {dead} "
    f"-> {stats['published'] == len(set(ids)) + dead}")
say(f"timetable: total_exams={table['total_exams']}, distinct={len(set(entries))}")

say("\nDeliberate duplicate: publish the stored event of one processed exam again")
target = sorted(ids)[0]
code = f'''
import asyncio, sqlite3, aio_pika, os
async def main():
    row = sqlite3.connect("/app/data/scheduler.db").execute(
        "SELECT payload, message_id FROM outbox WHERE exam_id = ?", ("{target}",)).fetchone()
    conn = await aio_pika.connect(os.environ["RABBITMQ_URL"])
    async with conn:
        ex = await (await conn.channel()).get_exchange("exam.events")
        await ex.publish(aio_pika.Message(row[0].encode(), message_id=row[1], delivery_mode=2),
                         routing_key="exam.scheduled")
asyncio.run(main())
'''
exec_py("scheduler", code)
wait_until(lambda: any(r.get("event") == "duplicate_skipped" and r.get("exam_id") == target
                       for _, r in logs("notifier")), 60)
for service in ("notifier", "timetable"):
    for _, r in logs(service):
        if r.get("event") == "duplicate_skipped" and r.get("exam_id") == target:
            say("  " + json.dumps(r))
after = read_volume_file("notifier", "/app/data/notifications.txt").splitlines()
say(f"notification lines after the duplicate: {len(after)} (before: {len(notes)})")

say("\nsample log lines from the three replicas:")
seen = set()
for r in records:
    if r.get("event") == "notification_recorded" and r["worker_id"] not in seen:
        seen.add(r["worker_id"])
        say("  " + json.dumps(r))
for event in ("processing_failed", "retry_scheduled"):
    for r in records:
        if r.get("event") == event:
            say("  " + json.dumps(r))
            break
save_report("scale_notifier.txt")
