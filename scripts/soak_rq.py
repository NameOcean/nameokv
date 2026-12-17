#!/usr/bin/env python3
"""The RQ part of the soak test (started by soak.py): real RQ workers and
waves of jobs that pile up and are then drained.

    python scripts/soak_rq.py drive --port 6390 --jobs 5000 --pause 10

One wave: the workers are held back (`rq suspend` on one wave, on the next
they are stopped as a deploy does, with SIGTERM), the jobs are enqueued and
wait in the queues for --pause seconds, then the workers come back and drain
the queues while a producer keeps adding. The jobs are a mix: quick ones,
large results, short sleeps, success callbacks, failures, retries (at once
and after an interval), dependencies, jobs scheduled for later and jobs
cancelled before they run. Half the workers fork a process per job (RQ's
default), half run jobs in their own process (SimpleWorker).

After each wave every job must have run exactly once (failing ones failed,
cancelled ones not run) and the queues and the registries of started,
deferred and scheduled jobs must be empty. SIGTERM ends the run and leaves
FINAL_JOBS jobs waiting, which soak.py looks for after restarting the server.
"""

import argparse
import datetime
import multiprocessing
import os
import signal
import subprocess
import sys
import time

import redis
import rq
from rq.registry import (DeferredJobRegistry, FailedJobRegistry, ScheduledJobRegistry,
                         StartedJobRegistry, clean_registries)
from rq.suspension import resume, suspend

QUEUES = ["soak-high", "soak-low"]
FINAL_QUEUE = "soak-final"
FINAL_JOBS = 1000
RESULT_TTL = 30
FAILURE_TTL = 300  # longer than a drain, so an unexpected failure can be shown
STALL = 180  # seconds without progress before a drain counts as stuck


# The jobs. Workers import this file as the module `soak_rq`.

def mark(what, wave, i):
    """Records that job i of the wave ran; a second time is an error."""
    r = rq.get_current_job().connection
    if not r.sadd(f"soakrq:{wave}:{what}", i):
        r.incr(f"soakrq:{wave}:twice")


def quick(wave, i):
    mark("ok", wave, i)
    return i


def large(wave, i):
    mark("ok", wave, i)
    return "x" * 4096


def slow(wave, i):
    time.sleep(0.01)
    mark("ok", wave, i)


EXPECTED = "a failing job of the soak test"


def fail(wave, i):
    mark("failed", wave, i)
    raise ValueError(EXPECTED)


def flaky(wave, i):
    if rq.get_current_job().connection.sadd(f"soakrq:{wave}:tried", i):
        raise ValueError("fails the first time")
    mark("ok", wave, i)


def on_ok(job, connection, result):
    connection.incr(f"soakrq:{job.args[0]}:callbacks")


class Stop(Exception):
    pass


class Failed(Exception):
    pass


def command(*args):
    return [sys.executable, "-I", os.path.abspath(__file__), *map(str, args)]


def kill(worker):
    """Kills a worker with its scheduler process, which would outlive it."""
    try:
        os.killpg(worker.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    worker.wait()


class Driver:
    def __init__(self, args):
        self.args = args
        self.r = redis.Redis(host="127.0.0.1", port=args.port, protocol=2)
        self.queues = [rq.Queue(n, connection=self.r) for n in QUEUES]
        self.workers = []
        self.stopping = False
        self.parent = None

    def check(self):
        if self.stopping:
            raise Stop
        for w in self.workers:
            if w.poll() is not None:
                raise Failed(f"an RQ worker exited with {w.returncode}")

    def sleep(self, seconds):
        end = time.time() + seconds
        while time.time() < end:
            self.check()
            time.sleep(min(0.5, max(0.0, end - time.time())))

    def start_workers(self):
        for i in range(self.args.workers):
            kind = ["--simple"] if i % 2 else []
            self.workers.append(subprocess.Popen(
                command("worker", "--port", self.args.port, *kind),
                start_new_session=True))

    def stop_workers(self):
        for w in self.workers:
            if w.poll() is None:
                w.terminate()
        try:
            for w in self.workers:
                if w.wait(timeout=60) != 0:
                    raise Failed(f"an RQ worker exited with {w.returncode} when stopped")
        except subprocess.TimeoutExpired:
            raise Failed("an RQ worker did not stop within 60 s of SIGTERM")
        finally:
            for w in self.workers:
                kill(w)
            self.workers = []

    def enqueue(self, wave, i, want):
        """Enqueues job i of the wave and counts in `want` what it must do."""
        q = self.queues[i % 3 == 0]
        kind = i % 100
        ttl = dict(result_ttl=RESULT_TTL, failure_ttl=FAILURE_TTL)
        if kind < 3:
            q.enqueue("soak_rq.fail", wave, i, **ttl)
            want["failed"] += 1
            want["waiting"] += 1
            return
        want["ok"] += 1
        if kind < 6:
            q.enqueue("soak_rq.flaky", wave, i, retry=rq.Retry(max=1, interval=kind % 2), **ttl)
        elif kind < 10:
            q.enqueue("soak_rq.quick", wave, i, depends_on=self.parent, **ttl)
            want["later"] += 1
            return
        elif kind < 12:
            q.enqueue_in(datetime.timedelta(seconds=kind - 9), "soak_rq.quick", wave, i, **ttl)
            want["later"] += 1
            return
        elif kind < 22:
            q.enqueue("soak_rq.large", wave, i, **ttl)
        elif kind < 27:
            q.enqueue("soak_rq.slow", wave, i, **ttl)
        elif kind < 32:
            q.enqueue("soak_rq.quick", wave, i, on_success=rq.Callback("soak_rq.on_ok"), **ttl)
            want["callbacks"] += 1
        else:
            self.parent = q.enqueue("soak_rq.quick", wave, i, **ttl)
        want["waiting"] += 1

    def fill(self, wave, n, want):
        """Jobs one at a time, then the last fifth in batches (enqueue_many)."""
        single = n * 4 // 5
        for i in range(single):
            if i % 100 == 0:
                self.check()
            self.enqueue(wave, i, want)
            if i % 100 == 50:  # cancelled before any worker sees it
                job = self.queues[1].enqueue("soak_rq.quick", wave, f"cancelled-{i}")
                job.cancel()
                job.delete()
        for start in range(single, n, 500):
            self.check()
            batch = range(start, min(start + 500, n))
            self.queues[1].enqueue_many([
                rq.Queue.prepare_data("soak_rq.quick", (wave, i), result_ttl=RESULT_TTL,
                                      failure_ttl=FAILURE_TTL) for i in batch])
            want["ok"] += len(batch)
            want["waiting"] += len(batch)

    def left(self):
        """Jobs waiting, running, deferred or scheduled."""
        return {q.name: (len(q), *(len(reg(queue=q)) for reg in (
            StartedJobRegistry, DeferredJobRegistry, ScheduledJobRegistry)))
            for q in self.queues}

    def state(self, wave):
        p = self.r.pipeline(transaction=False)
        p.scard(f"soakrq:{wave}:ok")
        p.scard(f"soakrq:{wave}:failed")
        p.get(f"soakrq:{wave}:twice")
        p.get(f"soakrq:{wave}:callbacks")
        return [int(v or 0) for v in p.execute()]

    def unexpected(self, wave):
        """Jobs of the wave that failed though they should not have."""
        found = []
        for q in self.queues:
            for job in rq.job.Job.fetch_many(FailedJobRegistry(queue=q).get_job_ids(), self.r):
                result = job and job.args[0] == wave and job.latest_result()
                if result and EXPECTED not in (result.exc_string or ""):
                    found.append(f"{job.func_name}{job.args} on {q.name}, worker {job.worker_name}, "
                                 f"{job.started_at} - {job.ended_at}: {result.exc_string}")
        return found

    def forget_leaked(self):
        """RQ 2.1.0 can leave a finished job in the registry of started jobs,
        on any server: when a dependent is added between its WATCH and EXEC,
        `handle_job_success` tries again, having forgotten the execution it
        was to remove. Drops such entries; returns how many."""
        n = 0
        for q in self.queues:
            key = StartedJobRegistry(queue=q).key
            for entry in self.r.zrange(key, 0, -1):
                status = self.r.hget(b"rq:job:" + entry.split(b":")[0], "status")
                if status in (b"finished", None):
                    n += self.r.zrem(key, entry)
        return n

    def wait_drained(self, wave, want):
        last, since = None, time.time()
        while True:
            self.check()
            state, left = self.state(wave), self.left()
            if (state == [want["ok"], want["failed"], 0, want["callbacks"]]
                    and not any(map(any, left.values()))):
                return
            if state[2]:
                raise Failed(f"wave {wave}: {state[2]} jobs ran twice")
            if (state, left) == last and time.time() - since > 20:
                n = self.forget_leaked()
                if n:
                    print(f"rq: wave {wave}: {n} finished jobs RQ left among the started ones",
                          flush=True)
                    continue
            if (state, left) != last:
                last, since = (state, left), time.time()
            elif time.time() - since > (STALL if any(map(any, left.values())) else 5):
                for job in self.unexpected(wave):
                    print(f"rq: unexpected failure: {job}", flush=True)
                raise Failed(f"wave {wave} stuck: [ok, failed, twice, callbacks] is {state}, "
                             f"expected {want}; (queued, started, deferred, scheduled): {left}")
            time.sleep(0.2)

    def wave(self, wave):
        args = self.args
        by_suspend = wave % 2 == 1
        if by_suspend:
            suspend(self.r)
            time.sleep(1.5)  # a job being run ends, the workers see the flag
        else:
            self.stop_workers()
        want = {"ok": 0, "failed": 0, "callbacks": 0, "waiting": 0, "later": 0}
        start = time.time()
        self.fill(wave, args.jobs, want)
        filled = time.time() - start
        self.sleep(args.pause)
        backlog = sum(len(q) for q in self.queues)
        # A worker that was blocked on the queue when the flag was set takes
        # one more job; a scheduled job waits for a scheduler.
        slack = args.workers if by_suspend else 0
        if not want["waiting"] - slack <= backlog <= want["waiting"] + want["later"]:
            raise Failed(f"wave {wave}: {backlog} jobs waiting, expected {want['waiting']}")

        start = time.time()
        if by_suspend:
            resume(self.r)
        else:
            self.start_workers()
        for i in range(args.jobs, args.jobs + args.jobs // 10):
            self.check()
            self.enqueue(wave, i, want)
            time.sleep(0.005)
        self.wait_drained(wave, want)
        drained = time.time() - start

        # Callers waiting for results (a blocking read of the result stream).
        for i in range(20):
            job = self.queues[0].enqueue("soak_rq.quick", wave, f"asked-{i}", result_ttl=RESULT_TTL)
            result = job.latest_result(timeout=60)
            if result is None or result.return_value != f"asked-{i}":
                raise Failed(f"wave {wave}: wrong result for a job: {result and result.return_value}")
        members = self.r.smembers(f"soakrq:{wave}:ok")
        if any(m.startswith(b"cancelled") for m in members):
            raise Failed(f"wave {wave}: a cancelled job ran")
        self.r.delete(*[f"soakrq:{wave}:{k}" for k in ("ok", "failed", "twice", "callbacks", "tried")])
        for q in self.queues:
            clean_registries(q)
        total = want["ok"] + want["failed"]
        print(f"rq: wave {wave} ({'suspended' if by_suspend else 'restarted'} workers): "
              f"{backlog} jobs piled up in {filled:.0f}s, {total} drained in {drained:.0f}s "
              f"({total / drained:.0f}/s)", flush=True)
        self.sleep(args.pause)

    def run(self):
        self.start_workers()
        waves = 0
        try:
            while True:
                waves += 1
                self.wave(waves)
        except Stop:
            pass
        resume(self.r)
        self.stop_workers()
        q = rq.Queue(FINAL_QUEUE, connection=self.r)
        q.enqueue_many([rq.Queue.prepare_data("soak_rq.quick", ("final", i), result_ttl=600)
                        for i in range(FINAL_JOBS)])
        print(f"rq: {waves - 1} waves passed; {FINAL_JOBS} jobs left waiting", flush=True)
        return 0 if waves > 1 else 1


def final_state(r):
    """The jobs left waiting: ids in order, and each one's stored fields."""
    ids = r.lrange(f"rq:queue:{FINAL_QUEUE}", 0, -1)
    p = r.pipeline(transaction=False)
    for i in ids:
        p.hgetall(b"rq:job:" + i)
    return ids, p.execute()


def drain_final(port, r):
    """Runs the jobs left waiting; returns a failure message or None."""
    subprocess.run(command("worker", "--port", port, "--simple", "--burst",
                           "--queue", FINAL_QUEUE), timeout=300, check=True)
    ran = r.scard("soakrq:final:ok")
    if ran != FINAL_JOBS or r.get("soakrq:final:twice") or r.llen(f"rq:queue:{FINAL_QUEUE}"):
        return f"only {ran} of {FINAL_JOBS} waiting RQ jobs ran after the restart"
    return None


def worker(args):
    # RQ starts its scheduler as a process; macOS's default (spawn) fails on it.
    multiprocessing.set_start_method("fork")
    r = redis.Redis(host="127.0.0.1", port=args.port, protocol=2)
    cls = rq.SimpleWorker if args.simple else rq.Worker
    # Failing jobs are part of the test, so their tracebacks aren't logged;
    # the driver counts every job.
    cls(args.queue or QUEUES, connection=r).work(
        burst=args.burst, with_scheduler=not args.burst, logging_level="CRITICAL")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("mode", choices=("drive", "worker"))
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--jobs", type=int, default=5000, help="jobs that pile up per wave")
    ap.add_argument("--pause", type=float, default=10.0,
                    help="seconds the full and the empty queues are held")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--simple", action="store_true", help="worker: run jobs without forking")
    ap.add_argument("--burst", action="store_true", help="worker: stop when the queues are empty")
    ap.add_argument("--queue", action="append", help="worker: queue to work on")
    args = ap.parse_args()
    # For `-I`, and so that the jobs' module can be imported by name.
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    if args.mode == "worker":
        worker(args)
        return
    driver = Driver(args)

    def on_term(*_):
        driver.stopping = True

    signal.signal(signal.SIGTERM, on_term)
    try:
        sys.exit(driver.run())
    except Failed as e:
        print(f"rq: FAILED: {e}", flush=True)
        sys.exit(1)
    finally:
        for w in driver.workers:
            kill(w)


if __name__ == "__main__":
    main()
