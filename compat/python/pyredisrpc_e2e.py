"""pyredisrpc end to end: RPC over lists. A client pushes a JSON request
(RPUSH) and waits for the answer on a key of its own (BLPOP); the server
waits for requests with BLPOP, answers with RPUSH and EXPIRE. A call with a
timeout also sets `<id>:tmchk` for that long, and a server skips requests
whose key is gone.

    NAMEOKV_PORT=6390 python pyredisrpc_e2e.py

Server processes of two kinds: the package's own loop, which waits without a
limit, and one that waits for IDLE seconds and then opens a new connection
(a common change to it).
"""

import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time

import redis
from pyredisrpc import BadRequest, CallError, Client, Server, TimeoutError

# redis-py 8 gives up on a reply after 5 seconds unless told otherwise, also
# when the command is a BLPOP that waits for longer (on any server).
URL = f"redis://127.0.0.1:{os.environ.get('NAMEOKV_PORT', 6390)}?socket_timeout=90"
IDLE = 1
PREFIX = "pyredisrpc:"


class ReconnectingServer(Server):
    def run(self):
        wait = self.redis.blpop

        def blpop(key):
            nonlocal wait
            while True:
                res = wait(key, timeout=IDLE)
                if res is not None:
                    return res
                self.redis = redis.from_url(URL)
                self.redis.blpop, wait = blpop, self.redis.blpop

        self.redis.blpop = blpop
        super().run()


def serve(kind, queue):
    logging.disable(logging.CRITICAL)  # failing calls are part of the test
    server = {"plain": Server, "reconnecting": ReconnectingServer}[kind](queue, redis_url=URL)
    r = redis.from_url(URL)

    @server.method
    def echo(*args, **kw):
        return [list(args), kw]

    @server.method
    def add(a, b=0):
        return a + b

    @server.method
    def boom():
        raise ValueError("boom")

    @server.method
    def ran(i):
        """Notes the call; the order and the number of calls are checked."""
        return r.rpush("ran", i)

    server.run()


def start(kind, queue):
    return subprocess.Popen([sys.executable, os.path.abspath(__file__), kind, queue])


def raises(error, call, *args, **kw):
    try:
        call(*args, **kw)
    except error as e:
        return e
    raise AssertionError(f"expected {error.__name__}")


def in_threads(n, f):
    errors = []

    def run(i):
        try:
            f(i)
        except BaseException as e:
            errors.append(e)

    threads = [threading.Thread(target=run, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    return threads, errors


def join(threads, errors):
    for t in threads:
        t.join(timeout=60)
    assert not any(t.is_alive() for t in threads), "calls without an answer"
    assert not errors, errors[:3]


def check(r, kind):
    r.flushall()
    queue = f"q-{kind}"
    servers = [start(kind, queue)]
    try:
        c = Client(queue, redis_url=URL, timeout=20)
        assert c.add(2, b=3) == 5
        assert c.echo("é\r\n\0", [1, {"a": None}], k=1.5) == [["é\r\n\0", [1, {"a": None}]], {"k": 1.5}]
        big = "x" * (1 << 20)
        assert c.echo(big) == [[big], {}]
        assert "boom" in str(raises(CallError, c.boom))
        assert "method not found" in str(raises(BadRequest, c.missing))
        # Without a timeout the client waits for as long as it takes.
        assert Client(queue, redis_url=URL).add(1) == 1

        # Requests the server can't use: it answers those with an id, and goes on.
        r.rpush(PREFIX + queue, "not json", json.dumps({"no": "id"}), json.dumps({"id": "raw"}))
        answer = json.loads(r.blpop(PREFIX + "raw", timeout=10)[1])
        assert answer["error"] == ["BadRequest", ["missing request key", "method"]], answer

        # An answer nobody fetches expires. EXPIRE follows the RPUSH.
        r.rpush(PREFIX + queue, json.dumps({"id": "left", "method": "add", "params": [[1], {}]}))
        assert c.add(0) == 0
        assert 0 < r.ttl(PREFIX + "left") <= 60 and r.llen(PREFIX + "left") == 1
        r.delete(PREFIX + "left")

        # Longer than the reconnecting server waits, and than 5 seconds.
        time.sleep(6)
        assert c.add(4, 4) == 8

        # More servers, many clients at once: each gets the answer to its own calls.
        servers += [start(kind, queue) for _ in range(2)]

        def calls(i):
            mine = Client(queue, redis_url=URL, timeout=30)
            for n in range(50):
                assert mine.add(i * 1000, b=n) == i * 1000 + n

        join(*in_threads(20, calls))

        # A killed server that was waiting takes no request with it.
        for s in servers:
            s.send_signal(signal.SIGKILL)
            s.wait()
        servers = []

        # Nobody serves: the call times out, and its request stays behind.
        started = time.time()
        raises(TimeoutError, Client(queue, redis_url=URL, timeout=1).ran, "late")
        assert 0.9 < time.time() - started < 5
        assert r.llen(PREFIX + queue) == 1
        # Calls pile up behind it, then one server works them off in order.
        waiting = []
        for i in range(50):
            waiting.append(in_threads(1, lambda _, i=i: Client(queue, redis_url=URL, timeout=60).ran(i)))
            while r.llen(PREFIX + queue) < i + 2:
                time.sleep(0.001)
        time.sleep(0.5)  # the first request's `tmchk` key has expired
        servers = [start(kind, queue)]
        for w in waiting:
            join(*w)
        assert [int(i) for i in r.lrange("ran", 0, -1)] == list(range(50))

        left = [k for k in r.scan_iter(PREFIX + "*") if not k.endswith(b":tmchk")]
        assert not left, left
        assert all(0 < r.ttl(k) <= 60 for k in r.scan_iter("*:tmchk"))
    finally:
        for s in servers:
            s.kill()
            s.wait()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        serve(*sys.argv[1:])
    else:
        r = redis.from_url(URL)
        for kind in ("plain", "reconnecting"):
            check(r, kind)
            print(f"pyredisrpc ({kind} server): all checks passed")
