"""Celery end to end: a real worker process with NameoKV as broker and
result backend. Covers plain tasks, retries, countdown, groups, chains,
chords (the backend's counter-based join) and revocation."""

import os
import subprocess
import sys
import time

from celery import Celery, chain, chord, group

URL = os.environ.get("NAMEOKV_URL", "redis://127.0.0.1:6390")
app = Celery("celery_e2e", broker=URL + "/0", backend=URL + "/1")
app.conf.update(
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
    result_expires=300,
)


@app.task
def add(x, y):
    return x + y


@app.task
def total(xs):
    return sum(xs)


@app.task(bind=True, max_retries=3, default_retry_delay=0.1)
def flaky(self, key):
    r = app.backend.client
    if r.incr(key) < 3:
        raise self.retry()
    return int(r.get(key))


@app.task
def slow():
    time.sleep(30)


def main():
    worker = subprocess.Popen(
        [sys.executable, "-m", "celery", "-A", "celery_e2e", "worker",
         "--pool=threads", "--concurrency=4", "--loglevel=WARNING"],
    )
    try:
        assert add.delay(2, 3).get(timeout=30) == 5
        assert flaky.delay("flaky-count").get(timeout=30) == 3
        start = time.time()
        assert add.apply_async((1, 1), countdown=1).get(timeout=30) == 2
        assert time.time() - start >= 0.9
        assert group(add.s(i, i) for i in range(20))().get(timeout=30) == [
            2 * i for i in range(20)
        ]
        assert chain(add.s(1, 2), add.s(10), add.s(100))().get(timeout=30) == 113
        assert chord((add.s(i, 1) for i in range(10)), total.s())().get(timeout=30) == 55
        res = slow.apply_async(countdown=60)
        res.revoke()
        assert add.delay(0, 0).get(timeout=30) == 0
        print("celery: all checks passed")
    finally:
        worker.terminate()
        worker.wait(timeout=30)


if __name__ == "__main__":
    main()
