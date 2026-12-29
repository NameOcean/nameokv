#!/usr/bin/env python3
"""Soak test: a mixed workload against one NameoKV process for hours,
checking that memory stops growing.

    python scripts/soak.py --hours 24 [--bin target/release/nameokv-server]

The workload touches every data type, expiries, MULTI/WATCH, Lua, pub/sub,
blocking pops, SCAN, short-lived connections, AOF with rewrites and
BGSAVE, and streams: capped logs trimmed with `MAXLEN ~` and `MINID`, XDEL,
XRANGE/XREVRANGE/XREAD, `XREAD BLOCK` waiting on new entries, consumer
groups (XREADGROUP BLOCK, XACK, and XAUTOCLAIM taking over entries left
unacknowledged, as a worker pool does), and RQ's
pattern of one short-lived result stream per job (XADD, EXPIRE, XREVRANGE
COUNT 1), over a fixed range of keys, so the data set has a steady size once
warm (member and field ranges are kept small so collections reach their
steady size within the warm-up). After a warm-up (the first 20% of the run) the test fails if the
process's median RSS or the peak of its own `used_memory` count grows by
more than --max-growth percent between the first and the last quarter of
the measured window, if the peak key count does, or if the server stops.
(RSS goes by the median: its peaks are short and random, and comparing
them failed 10-28% of runs that had no trend.) At the
end it writes control keys (strings, a stream and a group reading it),
saves, and restarts the
server twice on the same directory, from the AOF and then from the RDB;
the test fails unless every control key comes back.

Next to it, scripts/soak_rq.py runs real RQ workers: jobs pile up while the
workers are held back, then get drained, wave after wave, and every job has
to run exactly once. A queue left full at the end has to survive both
restarts and then run. `--rq-jobs 0` leaves this part out.
scripts/soak_rpc.py does the same for RPC over lists (pyredisrpc): every
call gets its own answer, also when the servers are killed and replaced.

`--upgrade-every MINUTES` also upgrades the server in place under all of
this, as `systemctl reload` does (SIGUSR2, docs/upgrades.md): the running
process hands its sockets, data and connections to a new one started from
the same binary. Every client keeps its connection, so an upgrade that drops
one or loses a write fails the soak like any other error; so does one that
doesn't take over within two minutes. The Lua script cache has to come along
too: one connection keeps loading new scripts during each upgrade, and every
script loaded so far must then run by its SHA1. (The workers wouldn't notice:
redis-py loads a missing script again by itself.)

Two more workers run the same mix over TLS, as an ACL user who may use only
the workload's own keys, channels and harmless commands, and check that a
key outside them is refused. The certificate is read again at every sample
(`CONFIG SET tls-cert-file`), as after a renewal. An upgrade closes TLS
connections by design, so these workers may lose theirs then and reconnect;
at any other time a lost connection fails the soak. `--tls-workers 0` leaves
them out.

The server publishes keyspace notifications (`KEA`) and a client listens to
the expired and evicted events. Needs redis-py, RQ and pyredisrpc
(compat/python/requirements.txt), and openssl to make the certificate.
"""

import argparse
import hashlib
import os
import random
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

import redis

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # for `python -I`

KEYS = 20000

# The TLS workers' user: what the workload uses, nothing else.
ACL_USER, ACL_PASSWORD = "soak", "soak-password"
ACL_FILE = "\n".join((
    "user default on nopass ~* &* +@all",
    f"user {ACL_USER} on >{ACL_PASSWORD} " + " ".join(f"~{k}:*" for k in (
        "str", "hash", "list", "set", "zset", "lua", "ctr", "hll", "bits", "bq",
        "stream", "bstream", "gstream", "rq:results"))
    + " &chan:* +@all -@admin -@dangerous",
)) + "\n"


class Handover:
    """When TLS connections may be lost: during an upgrade and shortly after."""

    def __init__(self):
        self.until = 0.0
        self.lost = 0  # connections lost to upgrades, over all TLS workers


def free_port():
    """A port below the range the system picks client ports from. A client
    connecting to a port of that range where nothing listens can be given the
    same port as its own: it is then connected to itself and reads its own
    commands as replies. So clients also say 127.0.0.1: `localhost` may mean
    ::1 first, where the server doesn't listen."""
    while True:
        port = random.randrange(20000, 30000)
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
                return port
            except OSError:
                pass


class Server:
    """The server process: the child started here, then, after an upgrade in
    place, the process that took over (not a child of this script; it is
    followed by its pid)."""

    def __init__(self, popen):
        self.popen = popen
        self.pid = popen.pid
        self.returncode = None

    def poll(self):
        if self.pid == self.popen.pid:
            self.returncode = self.popen.poll()
        else:
            try:
                os.kill(self.pid, 0)
            except ProcessLookupError:
                self.returncode = "gone"
        return self.returncode

    def terminate(self):
        self._signal(signal.SIGTERM)

    def kill(self):
        self._signal(signal.SIGKILL)

    def _signal(self, sig):
        try:
            os.kill(self.pid, sig)
        except ProcessLookupError:
            pass

    def wait(self, timeout):
        if self.pid == self.popen.pid:
            return self.popen.wait(timeout=timeout)
        deadline = time.time() + timeout
        while self.poll() is None:
            if time.time() > deadline:
                raise subprocess.TimeoutExpired(f"pid {self.pid}", timeout)
            time.sleep(0.05)
        return self.returncode

    def upgrade(self, port):
        """SIGUSR2, then waits until a new process answers and the old one is
        gone; returns (seconds, None) or (None, a failure message)."""
        old = self.pid
        c = redis.Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=10)
        start = time.time()
        os.kill(old, signal.SIGUSR2)
        new = None
        while time.time() - start < 120:
            try:
                new = int(c.info("server")["process_id"])
            except redis.RedisError:
                pass
            if new and new != old:
                if self.pid == self.popen.pid:
                    try:
                        self.popen.wait(timeout=max(1.0, 120 - (time.time() - start)))
                    except subprocess.TimeoutExpired:
                        return None, f"process {old} handed over to {new} but didn't exit"
                    if self.popen.returncode != 0:
                        return None, f"process {old} exited with {self.popen.returncode} after handing over"
                else:
                    while self.poll() is None and time.time() - start < 120:
                        time.sleep(0.05)
                    if self.returncode is None:
                        return None, f"process {old} handed over to {new} but didn't exit"
                self.pid, self.returncode = new, None
                return time.time() - start, None
            if self.poll() is not None:
                return None, f"process {old} exited ({self.returncode}) and no new one answers"
            time.sleep(0.05)
        return None, f"no new process took over from {old} in 2 minutes (see server.log)"


class Scripts:
    """Scripts that every upgrade has to carry over, checked with EVALSHA."""

    def __init__(self, port):
        # One connection and no retries: it has to survive the upgrades.
        self.r = redis.Redis(host="127.0.0.1", port=port, protocol=2, socket_timeout=120,
                             single_connection_client=True,
                             retry=redis.retry.Retry(redis.backoff.NoBackoff(), 0))
        self.loaded = {}  # sha -> what the script returns
        self.add(self.r.eval)

    def add(self, how):
        n = len(self.loaded)
        source = f"return {n}"
        how(source, *([0] if how == self.r.eval else []))
        self.loaded[hashlib.sha1(source.encode()).hexdigest()] = n

    def during(self, upgrade):
        """Runs `upgrade()` while loading a script every few milliseconds;
        returns its result, or (None, a failure message)."""
        done, failed = threading.Event(), []

        def load():
            try:
                while not done.is_set():
                    self.add(self.r.script_load)
                    # Paced, as loaded scripts stay in the cache for good.
                    done.wait(0.005)
            except redis.RedisError as e:
                failed.append(f"loading scripts: {type(e).__name__}: {e}")

        t = threading.Thread(target=load)
        t.start()
        time.sleep(0.1)
        took, why = upgrade()
        done.set()
        t.join()
        why = why or next(iter(failed), None) or self.check()
        return (None, why) if why else (took, None)

    def check(self):
        missing = 0
        for sha, n in self.loaded.items():
            try:
                got = self.r.evalsha(sha, 0)
            except redis.exceptions.NoScriptError:
                missing += 1
                continue
            except redis.RedisError as e:
                return f"EVALSHA: {type(e).__name__}: {e}"
            if got != n:
                return f"script {sha} returned {got!r}, not {n}"
        return f"{missing} of {len(self.loaded)} cached scripts are gone" if missing else None


def rss_kb(pid):
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    return int(out.stdout.strip() or 0)


def make_certificate(data):
    cert, key = os.path.join(data, "tls.crt"), os.path.join(data, "tls.key")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30",
                    "-subj", "/CN=nameokv-soak", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-addext", "keyUsage=critical,digitalSignature,keyCertSign",
                    "-keyout", key, "-out", cert], check=True, capture_output=True)
    return cert, key


def tls_options(port, cert):
    # No retries: a lost connection has to show.
    return {"port": port, "ssl": True, "ssl_ca_certs": cert, "username": ACL_USER,
            "password": ACL_PASSWORD, "retry": redis.retry.Retry(redis.backoff.NoBackoff(), 0)}


def worker(options, stop, errors, seed, handover=None):
    """`options`: how to connect. `handover`: set for a TLS worker."""
    rnd = random.Random(seed)
    r = redis.Redis(host="127.0.0.1", protocol=2, **options)
    script = r.register_script(
        "local v = redis.call('incr', KEYS[1]) redis.call('expire', KEYS[1], 30) return v"
    )
    ops = 0
    while not stop.is_set():
        try:
            if handover and rnd.random() < 0.01:
                try:
                    r.get("forbidden:key")
                    errors.append("the ACL user could read a key outside its patterns")
                    return
                except redis.exceptions.NoPermissionError:
                    pass
                if r.acl_whoami() not in (ACL_USER, ACL_USER.encode()):
                    errors.append("a TLS connection isn't the ACL user it logged in as")
                    return
            k = rnd.randrange(KEYS)
            op = rnd.randrange(21)
            if op == 0:
                r.set(f"str:{k}", os.urandom(rnd.randrange(1, 512)), ex=rnd.randrange(1, 120))
            elif op == 1:
                r.get(f"str:{k}")
            elif op == 2:
                p = r.pipeline(transaction=False)
                p.hset(f"hash:{k % 2000}", f"f{rnd.randrange(40)}", rnd.random())
                p.hdel(f"hash:{k % 2000}", f"f{rnd.randrange(40)}")
                p.execute()
            elif op == 3:
                key = f"list:{k % 500}"
                r.rpush(key, *[str(i) for i in range(rnd.randrange(1, 20))])
                r.ltrim(key, -200, -1)
            elif op == 4:
                r.lpop(f"list:{k % 500}", 5)
            elif op == 5:
                r.sadd(f"set:{k % 1000}", *[rnd.randrange(200) for _ in range(5)])
                r.srem(f"set:{k % 1000}", *[rnd.randrange(200) for _ in range(5)])
            elif op == 6:
                key = f"zset:{k % 300}"
                r.zadd(key, {f"m{rnd.randrange(400)}": rnd.random() for _ in range(5)})
                r.zremrangebyrank(key, 0, -201)
                r.zrange(key, 0, 10, withscores=True)
            elif op == 7:
                r.zrangebyscore(f"zset:{k % 300}", 0.2, 0.4, start=0, num=20)
            elif op == 8:
                script(keys=[f"lua:{k % 1000}"])
            elif op == 9:
                with r.pipeline() as p:
                    key = f"ctr:{k % 100}"
                    try:
                        p.watch(key)
                        v = int(p.get(key) or 0)
                        p.multi()
                        p.set(key, v + 1, ex=300)
                        p.execute()
                    except redis.WatchError:
                        pass
            elif op == 10:
                r.publish(f"chan:{k % 10}", os.urandom(64))
            elif op == 11:
                r.pfadd(f"hll:{k % 50}", *[rnd.randrange(10**6) for _ in range(10)])
                r.expire(f"hll:{k % 50}", 600)
            elif op == 12:
                r.scan(cursor=rnd.randrange(1 << 20) << 40, count=50)
            elif op == 13:
                r.setbit(f"bits:{k % 100}", rnd.randrange(8000), 1)
                r.expire(f"bits:{k % 100}", 600)
            elif op == 14:
                c = redis.Redis(host="127.0.0.1", protocol=2, **options)
                c.client_setname(f"short-{k}")
                c.ping()
                c.close()
            elif op == 15:
                r.blpop([f"bq:{k % 20}"], timeout=0.01)
                r.lpush(f"bq:{rnd.randrange(20)}", "x")
                r.ltrim(f"bq:{rnd.randrange(20)}", 0, 50)
            elif op == 16:
                # A capped log: approximate trimming removes whole nodes.
                key = f"stream:{k % 50}"
                fields = {"n": k, "data": os.urandom(rnd.randrange(1, 200))}
                if rnd.random() < 0.3:  # a field set different from the node's master entry
                    fields["extra"] = rnd.random()
                r.xadd(key, fields, maxlen=rnd.choice((300, 500)), approximate=rnd.random() < 0.8)
                if rnd.random() < 0.05:
                    first = r.xrange(key, count=50)
                    if first:
                        r.xdel(key, *[i for i, _ in rnd.sample(first, min(5, len(first)))])
                if rnd.random() < 0.02:
                    last = r.xrevrange(key, count=1)
                    if last:
                        ms = int(last[0][0].split(b"-")[0])
                        r.xtrim(key, minid=ms - 60000, approximate=rnd.random() < 0.5)
            elif op == 17:
                key = f"stream:{k % 50}"
                r.xrange(key, "-", "+", count=rnd.randrange(1, 50))
                r.xrevrange(key, "+", "-", count=1)
                r.xread({key: f"{int(time.time() * 1000) - 2000}-0"}, count=20)
            elif op == 18:
                # Waits for an entry a producer adds (or times out).
                key = f"bstream:{k % 10}"
                if rnd.random() < 0.5:
                    r.xread({key: "$"}, block=20, count=10)
                else:
                    r.xadd(key, {"v": k}, maxlen=200)
            elif op == 19:
                # A worker pool: consumers of one group read, acknowledge
                # most entries, and take over the ones left too long.
                key = f"gstream:{k % 10}"
                consumer = f"worker-{rnd.randrange(8)}"
                if rnd.random() < 0.4:
                    r.xadd(key, {"job": k, "body": os.urandom(rnd.randrange(1, 100))},
                           maxlen=500, approximate=True)
                    continue
                try:
                    got = r.xreadgroup("workers", consumer, {key: ">"}, count=10, block=20)
                except redis.ResponseError as e:
                    if "NOGROUP" not in str(e):
                        raise
                    try:
                        r.xgroup_create(key, "workers", id="0", mkstream=True)
                    except redis.ResponseError as e:
                        if "BUSYGROUP" not in str(e):
                            raise
                    continue
                ids = [i for _, entries in got or [] for i, _ in entries]
                done = [i for i in ids if rnd.random() < 0.9]
                if done:
                    r.xack(key, "workers", *done)
                if rnd.random() < 0.1:
                    _, claimed, _ = r.xautoclaim(key, "workers", consumer, 1000, count=20)
                    if claimed:
                        r.xack(key, "workers", *[i for i, _ in claimed])
                if rnd.random() < 0.02:
                    r.xpending(key, "workers")
                    r.xinfo_groups(key)
            else:
                # RQ: one result stream per job, gone after its TTL.
                key = f"rq:results:{k % 5000}"
                p = r.pipeline(transaction=True)
                p.xadd(key, {"type": 1, "return_value": os.urandom(32).hex()}, maxlen=10)
                p.expire(key, rnd.randrange(10, 120))
                p.execute()
                r.xrevrange(key, "+", "-", count=1)
            ops += 1
        except redis.ConnectionError as e:
            if handover and time.time() < handover.until:
                handover.lost += 1
                time.sleep(0.05)
                continue
            errors.append(f"{'TLS ' if handover else ''}connection error: {e}")
            return
        except redis.ResponseError as e:
            errors.append(f"unexpected error reply: {e}")
            return
    errors.append(("ops", ops))


CHECK_KEYS = 1000


def check_group(r):
    """The control group's state, without the idle times."""
    pending = r.xpending_range("soak:check:stream", "check", "-", "+", 100)
    return (r.xinfo_groups("soak:check:stream"),
            [(p["message_id"], p["consumer"], p["times_delivered"]) for p in pending])


def restart_check(r, server, start_server, rq_port=None):
    """Writes control keys, saves an RDB, and restarts from the AOF, then
    from the RDB; returns a failure message or None. With rq_port, the RQ jobs
    soak_rq.py left waiting must come back too, and run at the end."""
    if rq_port:
        import soak_rq
        jobs = soak_rq.final_state(r)
        if len(jobs[0]) != soak_rq.FINAL_JOBS:
            return f"{len(jobs[0])} RQ jobs waiting before the restart, expected {soak_rq.FINAL_JOBS}"
    p = r.pipeline(transaction=False)
    for i in range(CHECK_KEYS):
        p.set(f"soak:check:{i}", f"value-{i}")
        p.xadd("soak:check:stream", {"i": i}, maxlen=600, approximate=True)
    p.execute()
    stream = r.xrange("soak:check:stream")
    r.xgroup_create("soak:check:stream", "check", id="0")
    read = r.xreadgroup("check", "reader", {"soak:check:stream": ">"}, count=100)
    r.xack("soak:check:stream", "check", *[i for i, _ in read[0][1][::2]])
    group = check_group(r)
    before = r.lastsave()
    r.bgsave()
    deadline = time.time() + 300
    while r.lastsave() == before:
        if time.time() > deadline:
            return "BGSAVE did not finish in 5 minutes"
        time.sleep(0.2)
    server.terminate()
    server.wait(timeout=60)
    for source, appendonly in (("AOF", "yes"), ("RDB", "no")):
        server, c = start_server(appendonly, f"server-{source.lower()}.log")
        if c is None:
            server.kill()
            return f"server did not start from the {source}"
        got = c.mget([f"soak:check:{i}" for i in range(CHECK_KEYS)])
        got_stream = c.xrange("soak:check:stream")
        got_group = check_group(c)
        rq_failure = None
        if rq_port:
            if soak_rq.final_state(c) != jobs:
                rq_failure = f"waiting RQ jobs differ after restarting from the {source}"
            elif source == "RDB":
                rq_failure = soak_rq.drain_final(rq_port, c)
        server.terminate()
        server.wait(timeout=60)
        if got != [f"value-{i}".encode() for i in range(CHECK_KEYS)]:
            return f"control keys lost after restarting from the {source}"
        if got_stream != stream or not stream:
            return f"control stream differs after restarting from the {source}"
        if got_group != group:
            return f"control group differs after restarting from the {source}"
        if rq_failure:
            return rq_failure
        print(f"restart from the {source}: control keys{' and waiting RQ jobs' if rq_port else ''} intact")
    return None


def subscriber(port, stop):
    r = redis.Redis(host="127.0.0.1", port=port, protocol=2)
    p = r.pubsub()
    p.psubscribe("chan:*", "__keyevent@0__:expired", "__keyevent@0__:evicted")
    expired = 0
    while not stop.is_set():
        m = p.get_message(timeout=0.2)
        if m and m["type"] == "pmessage" and m["channel"].endswith(b":expired"):
            expired += 1
    p.close()
    print(f"{expired} expired events received", flush=True)


def growth_check(measured, max_growth):
    """Compares the first and last quarter of the samples (elapsed, rss_kb,
    used_memory, keys); returns what grew too much, or None."""
    failed = None
    q = len(measured) // 4
    first, last = measured[:q], measured[-q:]
    for i, name, of, checked in ((1, "rss median", statistics.median, True),
                                 (1, "rss peak", max, False),
                                 (2, "used_memory", max, True),
                                 (3, "keys", max, True)):
        a = of(s[i] for s in first)
        b = of(s[i] for s in last)
        growth = (b - a) * 100.0 / max(a, 1)
        print(f"{name}: {a:.0f} -> {b:.0f} ({growth:+.1f}%){'' if checked else ', not checked'}")
        if checked and growth > max_growth:
            failed = f"{name} grew {growth:.1f}% after warm-up"
    return failed


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--hours", type=float, default=0.25)
    ap.add_argument("--bin", default="target/release/nameokv-server")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--tls-workers", type=int, default=2,
                    help="more workers, over TLS as an ACL user (0: none)")
    ap.add_argument("--sample", type=float, default=0, help="seconds between samples")
    ap.add_argument("--max-growth", type=float, default=10.0, help="percent")
    ap.add_argument("--rq-jobs", type=int, default=None,
                    help="RQ jobs that pile up per wave (default: by --hours, at most 20000; 0: no RQ)")
    ap.add_argument("--upgrade-every", type=float, default=0,
                    help="minutes between upgrades in place (SIGUSR2); 0: none")
    args = ap.parse_args()
    duration = args.hours * 3600
    sample = args.sample or max(5.0, duration / 400)
    if args.rq_jobs is None:
        args.rq_jobs = min(20000, max(500, int(args.hours * 5000)))

    port = free_port()
    data = tempfile.mkdtemp(prefix="nameokv-soak-")

    extra = []
    if args.tls_workers:
        tls_port = free_port()
        while tls_port == port:
            tls_port = free_port()
        cert, key = make_certificate(data)
        acl = os.path.join(data, "users.acl")
        with open(acl, "w") as f:
            f.write(ACL_FILE)
        extra = ["--tls-port", str(tls_port), "--tls-cert-file", cert, "--tls-key-file", key,
                 "--tls-auth-clients", "no", "--aclfile", acl]

    def start_server(appendonly, log):
        p = subprocess.Popen(
            [args.bin, "--port", str(port), "--dir", data, "--save", "",
             "--appendonly", appendonly, "--auto-aof-rewrite-percentage", "100",
             "--auto-aof-rewrite-min-size", "16mb", "--notify-keyspace-events", "KEA", *extra],
            stdout=open(os.path.join(data, log), "w"), stderr=subprocess.STDOUT,
        )
        p = Server(p)
        c = redis.Redis(host="127.0.0.1", port=port, protocol=2)
        deadline = time.time() + 120  # loading a large AOF takes a while
        while time.time() < deadline and p.poll() is None:
            try:
                c.ping()
                return p, c
            except (redis.ConnectionError, redis.BusyLoadingError):
                time.sleep(0.05)
        return p, None

    server, r = start_server("yes", "server.log")

    stop = threading.Event()
    errors = []
    handover = Handover()
    threads = [threading.Thread(target=worker, args=({"port": port}, stop, errors, i))
               for i in range(args.workers)]
    threads += [threading.Thread(target=worker, args=(tls_options(tls_port, cert), stop, errors,
                                                      args.workers + i, handover))
                for i in range(args.tls_workers)]
    threads.append(threading.Thread(target=subscriber, args=(port, stop)))
    for t in threads:
        t.start()
    parts = {}  # name -> process
    here = os.path.dirname(os.path.abspath(__file__))

    def start_part(script, *options):
        return subprocess.Popen([sys.executable, "-I", os.path.join(here, script),
                                 "drive", "--port", str(port), *options])

    if args.rq_jobs:
        # Full and empty queues are each held for longer than one sample, so
        # every wave's peak is in the samples.
        parts["RQ"] = start_part("soak_rq.py", "--jobs", str(args.rq_jobs), "--pause", str(sample * 1.2))
    parts["RPC"] = start_part("soak_rpc.py")

    samples = []  # (elapsed, rss_kb, used_memory, dbsize)
    start = time.time()
    last_save = start
    last_upgrade = start
    upgrades = []  # seconds each took
    scripts = Scripts(port) if args.upgrade_every else None
    failed = None
    print(f"soak: {args.hours} h, port {port}, data in {data}", flush=True)
    while time.time() - start < duration:
        time.sleep(sample)
        if server.poll() is not None:
            failed = f"server exited with {server.returncode}"
            break
        if any(isinstance(e, str) for e in errors):
            failed = next(e for e in errors if isinstance(e, str))
            break
        failed = next((f"the {name} part ended with {p.returncode}"
                       for name, p in parts.items() if p.poll() is not None), None)
        if failed:
            break
        info = r.info("memory")
        s = (time.time() - start, rss_kb(server.pid), info["used_memory"], r.dbsize())
        samples.append(s)
        print(f"{s[0]:8.0f}s rss={s[1] / 1024:7.1f}MB used={s[2] / 2**20:7.1f}MB keys={s[3]}", flush=True)
        if args.tls_workers:
            r.config_set("tls-cert-file", cert)
        if time.time() - last_save > 600:
            r.bgsave()
            last_save = time.time()
        if args.upgrade_every and time.time() - last_upgrade > args.upgrade_every * 60:
            handover.until = float("inf")
            took, failed = scripts.during(lambda: server.upgrade(port))
            handover.until = time.time() + 15
            last_upgrade = time.time()
            if failed:
                failed = f"upgrade {len(upgrades) + 1}: {failed}"
                break
            upgrades.append(took)
            print(f"upgrade {len(upgrades)}: process {server.pid} took over in {took:.2f}s", flush=True)

    stop.set()
    for t in threads:
        t.join(timeout=10)
    for p in parts.values():
        if p.poll() is None:
            p.terminate()
    for name, p in parts.items():
        try:
            p.wait(timeout=180)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
        if p.returncode and not failed:
            failed = f"the {name} part ended with {p.returncode}"
    ops = sum(e[1] for e in errors if isinstance(e, tuple))
    if not failed:
        failed = restart_check(r, server, start_server, port if "RQ" in parts else None)
    else:
        server.terminate()
        server.wait(timeout=30)

    if not failed:
        measured = [s for s in samples if s[0] >= duration * 0.2]
        if len(measured) < 8:
            failed = "too few samples; run longer"
        else:
            failed = growth_check(measured, args.max_growth)
    print(f"{ops} operations in {time.time() - start:.0f}s")
    if upgrades:
        print(f"{len(upgrades)} upgrades in place, {min(upgrades):.2f}-{max(upgrades):.2f}s each; "
              f"{len(scripts.loaded)} cached scripts came along")
        if args.tls_workers:
            print(f"{handover.lost} TLS connection errors, all during upgrades")
    if failed:
        print(f"soak FAILED: {failed}")
        sys.exit(1)
    print("soak passed")


if __name__ == "__main__":
    main()
