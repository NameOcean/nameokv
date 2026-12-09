"""RQ end to end against NameoKV: enqueue, a burst worker, results (kept
in streams since RQ 1.12), failures, dependencies and scheduled jobs.

    NAMEOKV_PORT=6390 python rq_e2e.py
"""
import datetime
import os
import time

import redis
import rq
from rq import Queue, Worker
from rq.registry import FailedJobRegistry, FinishedJobRegistry

import rq_jobs

r = redis.Redis(port=int(os.environ.get("NAMEOKV_PORT", 6390)))
r.flushall()
q = Queue("default", connection=r)
ok = [q.enqueue(rq_jobs.add, i, 1, result_ttl=600) for i in range(20)]
bad = q.enqueue(rq_jobs.boom, failure_ttl=600)
dep = q.enqueue(rq_jobs.add, 100, 1, depends_on=ok[0])
later = q.enqueue_in(datetime.timedelta(seconds=1), rq_jobs.add, 7, 7)

w = Worker([q], connection=r)
w.work(burst=True, with_scheduler=True)
# The scheduled job is due a second later; a second burst runs it.
time.sleep(1.2)
w.work(burst=True, with_scheduler=True)

for j in ok:
    j.refresh()
    assert j.get_status() == "finished", (j.id, j.get_status())
results = [j.latest_result().return_value for j in ok]
assert results == [i + 1 for i in range(20)], results
assert all(len(j.results()) == 1 for j in ok)
dep.refresh()
assert dep.get_status() == "finished" and dep.latest_result().return_value == 101
later.refresh()
assert later.get_status() == "finished", later.get_status()
bad.refresh()
assert bad.get_status() == "failed"
assert bad.id in FailedJobRegistry(queue=q).get_job_ids()
assert "boom" in bad.latest_result().exc_string
assert len(FinishedJobRegistry(queue=q)) >= 22
print("rq", rq.__version__, "redis-py", redis.__version__, "OK")
