#!/usr/bin/env python3
"""The RPC part of the soak test (started by soak.py): pyredisrpc servers and
clients, i.e. requests and answers over lists with BLPOP on both ends.

    python scripts/soak_rpc.py drive --port 6390 --pause 10

One round: CLIENTS threads call for --pause seconds (plain calls, large
answers, failing ones, with and without a timeout), then the servers are
killed while they wait, one call per thread piles up, a call that nobody
serves has to time out, and new servers work the rest off. Every caller must
get the answer to its own call and every call must run exactly once (a timed
out one not at all). SIGTERM ends the run.
"""

import argparse
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import uuid

import redis
from pyredisrpc import CallError, Client, Server, TimeoutError

SERVERS = 3
CLIENTS = 16
QUEUE = "soak-rpc"
QUEUE_KEY = "pyredisrpc:" + QUEUE
NEVER = "soakrpc:never"
STALL = 120
# Seconds. A call leaves two keys for this long (its `tmchk` key and the
# note that it ran), so this and CALL_EVERY set how many keys there are.
CALL_TIMEOUT = 30
CALL_EVERY = 0.05


def url(port):
    # redis-py gives up on a BLPOP's reply after 5 seconds by default.
    return f"redis://127.0.0.1:{port}?socket_timeout={STALL * 2}"


def serve(port):
    logging.disable(logging.CRITICAL)  # failing calls are part of the test
    server = Server(QUEUE, redis_url=url(port))
    r = redis.from_url(url(port))

    @server.method
    def call(call_id, n, size=0):
        """The answer says whether this is the call's first run."""
        first = r.set(f"soakrpc:ran:{call_id}", 1, nx=True, ex=CALL_TIMEOUT)
        return [call_id, n * 2, bool(first), "x" * size]

    @server.method
    def fail(call_id):
        raise ValueError(call_id)

    @server.method
    def never():
        r.incr(NEVER)

    server.run()


class Driver:
    def __init__(self, args):
        self.args = args
        self.r = redis.from_url(url(args.port))
        self.servers = []
        self.stopping = False
        self.errors = []
        self.calls = [0] * CLIENTS

    def start_servers(self):
        self.servers = [subprocess.Popen([sys.executable, "-I", os.path.abspath(__file__),
                                          "serve", "--port", str(self.args.port)])
                        for _ in range(SERVERS)]

    def kill_servers(self):
        for s in self.servers:
            s.kill()
            s.wait()
        self.servers = []

    def one_call(self, client, i, kind):
        call_id = uuid.uuid4().hex
        if kind % 20 == 0:
            try:
                client.fail(call_id)
            except CallError as e:
                if call_id not in str(e):
                    raise AssertionError(f"another call's error: {e}")
            else:
                raise AssertionError("a failing call returned")
        else:
            size = 20000 if kind % 20 == 1 else kind % 50
            answer = client.call("call", [[call_id, kind], {"size": size}])
            if answer != [call_id, kind * 2, True, "x" * size]:
                raise AssertionError(f"wrong answer to call {call_id}: {str(answer)[:200]}")
        self.calls[i] += 1

    def in_threads(self, f):
        def run(i):
            try:
                f(i)
            except Exception as e:
                self.errors.append(f"{type(e).__name__}: {e}"[:500])

        threads = [threading.Thread(target=run, args=(i,), daemon=True) for i in range(CLIENTS)]
        for t in threads:
            t.start()
        return threads

    def join(self, threads, what):
        deadline = time.time() + STALL
        for t in threads:
            t.join(timeout=max(0, deadline - time.time()))
        if any(t.is_alive() for t in threads):
            self.errors.append(f"{what}: calls without an answer after {STALL} s, "
                               f"{self.r.llen(QUEUE_KEY)} requests waiting")
        if self.errors:
            raise AssertionError(self.errors[0])

    def client(self, i):
        # Every other client calls without a timeout (no `tmchk` key).
        return Client(QUEUE, redis_url=url(self.args.port), timeout=CALL_TIMEOUT if i % 2 else 0)

    def round(self):
        end = time.time() + self.args.pause

        def busy(i):
            client, n = self.client(i), i
            while time.time() < end and not self.stopping and not self.errors:
                self.one_call(client, i, n)
                n += 1
                time.sleep(CALL_EVERY)

        # `busy` ends by itself; only an unanswered call is waited for.
        threads = self.in_threads(busy)
        while time.time() < end and not self.stopping and not self.errors:
            if any(s.poll() is not None for s in self.servers):
                raise AssertionError("an RPC server exited")
            time.sleep(0.2)
        self.join(threads, "busy")

        # All answered, so each server waits in BLPOP when it is killed; the
        # requests that follow must not go to a connection that is gone.
        self.kill_servers()
        try:
            Client(QUEUE, redis_url=url(self.args.port), timeout=1).never()
            raise AssertionError("a call nobody serves returned")
        except TimeoutError:
            pass
        threads = self.in_threads(lambda i: self.one_call(self.client(i), i, i + 2))
        deadline = time.time() + STALL
        while self.r.llen(QUEUE_KEY) < CLIENTS + 1 and not self.errors:
            if time.time() > deadline:
                raise AssertionError(f"{self.r.llen(QUEUE_KEY)} requests piled up, not {CLIENTS + 1}")
            time.sleep(0.01)
        time.sleep(0.5)  # the first request's `tmchk` key has expired
        self.start_servers()
        self.join(threads, "piled up")
        if self.r.get(NEVER) is not None:
            raise AssertionError("a timed out call ran")

    def run(self):
        self.start_servers()
        rounds = 0
        last = time.time()
        while not self.stopping:
            self.round()
            rounds += 1
            if time.time() - last > 600:
                last = time.time()
                print(f"rpc: round {rounds}, {sum(self.calls)} calls answered", flush=True)
        print(f"rpc: {rounds} rounds passed, {sum(self.calls)} calls answered", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("mode", choices=("drive", "serve"))
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--pause", type=float, default=10.0, help="seconds of calls per round")
    args = ap.parse_args()
    if args.mode == "serve":
        serve(args.port)
        return
    driver = Driver(args)

    def on_term(*_):
        driver.stopping = True

    signal.signal(signal.SIGTERM, on_term)
    try:
        driver.run()
    except AssertionError as e:
        print(f"rpc: FAILED: {e}", flush=True)
        sys.exit(1)
    finally:
        driver.kill_servers()


if __name__ == "__main__":
    main()
