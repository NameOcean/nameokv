#!/usr/bin/env python3
"""Checks that NameoKV loads what another server saves: an RDB file and
DUMP payloads, compared key by key against that server's own replies.

    python scripts/rdb_compat.py <redis-server or valkey-server binary> \
        [--nameokv target/release/nameokv-server] [--keep DIR] [--fixture-dir DIR]

    python scripts/rdb_compat.py --docker valkey/valkey:9.2

It starts the given server (or the image's, with its modules) in a temporary directory, fills it with every
data type in every encoding (streams with consumer groups included), saves,
and reads every key back from it. Then:

1. NameoKV starts on a copy of that dump.rdb, and every key must read the
   same;
2. an empty NameoKV gets every key by RESTORE of the server's DUMP payload,
   and again every key must read the same;
3. hashes with live field TTLs (HEXPIRE) load from the file and by
   RESTORE with the same deadlines;
4. the other way: the server loads a file NameoKV saved with field TTLs
   (RDB 12), and RESTOREs NameoKV's DUMP payloads, every key the same.

--fixture-dir copies the dump.rdb files it made there (named after the
server's RDB version) for unit tests. Exits 1 on any difference. Needs
nothing but the standard library.
"""
import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time


class Conn:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.buf = b""

    def _fill(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(1 << 20)
            if not chunk:
                raise EOFError("connection closed")
            self.buf += chunk

    def _line(self):
        while b"\r\n" not in self.buf:
            self._fill(len(self.buf) + 1)
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _reply(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            return Error(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            self._fill(n + 2)
            data, self.buf = self.buf[:n], self.buf[n + 2:]
            return data
        if kind == b"*":
            n = int(rest)
            return None if n < 0 else [self._reply() for _ in range(n)]
        raise ValueError("unexpected reply %r" % line)

    def __call__(self, *args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = str(a).encode() if not isinstance(a, bytes) else a
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.s.sendall(out)
        return self._reply()


class Error(str):
    pass


def ok(r):
    if isinstance(r, Error):
        raise RuntimeError(r)
    return r


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port, proc, log):
    for _ in range(600):
        if proc.poll() is not None:
            raise RuntimeError("server exited:\n" + open(log).read())
        try:
            # Docker accepts connections before the server in it listens.
            if Conn(port)("PING") == "PONG":
                return
        except (OSError, EOFError):
            time.sleep(0.05)
    raise RuntimeError("server didn't start:\n" + open(log).read())


def start(cmd, port, log):
    proc = subprocess.Popen(cmd, stdout=open(log, "w"), stderr=subprocess.STDOUT)
    wait_port(port, proc, log)
    return proc


def docker_command(image, port, data):
    """Runs the image's server on our port and directory, as our user."""
    name = "valkey-server" if "valkey" in image else "redis-server"
    return ["docker", "run", "--rm", "--user", "%d:%d" % (os.getuid(), os.getgid()),
            "-p", "127.0.0.1:%d:%d" % (port, port), "-v", "%s:/data" % data, image,
            name, "--dir", "/data", "--bind", "0.0.0.0", "--protected-mode", "no"]


def stop(proc):
    proc.terminate()
    proc.wait(10)


def fill(c, big_stream=True):
    """Every type in every encoding the server picks by itself."""
    c("FLUSHALL")
    # Strings: int, short, long, compressible, binary.
    c("SET", "s:int", "12345")
    c("SET", "s:neg", "-9223372036854775808")
    c("SET", "s:short", "hello")
    c("SET", "s:long", "x" * 100)
    c("SET", "s:lzf", "abcdefgh" * 5000)
    c("SET", "s:bin", bytes(range(256)))
    c("SET", "s:empty", "")
    c("SETBIT", "s:bits", 100000, 1)
    c("PFADD", "s:hll", *("e%d" % i for i in range(500)))
    c("SET", "s:ttl", "v", "PX", 3600_000)
    # Lists: one listpack node, many nodes, a big element.
    c("RPUSH", "l:small", "a", "1", "-2", "b" * 70)
    c("RPUSH", "l:big", *("item-%d" % i for i in range(5000)))
    c("RPUSH", "l:wide", "w" * 20000, "x", "y" * 9000)
    # Sets: intset, listpack, hashtable.
    c("SADD", "set:ints", 1, 2, 3, -40000, 2**40)
    c("SADD", "set:small", "a", "b", "c", "1")
    c("SADD", "set:big", *("m%d" % i for i in range(1000)))
    # Sorted sets: listpack, skiplist, special scores.
    c("ZADD", "z:small", 1, "a", 2.5, "b", -3, "c", "inf", "d")
    c("ZADD", "z:big", *(x for i in range(1000) for x in (i * 0.5, "m%d" % i)))
    c("ZADD", "z:inf", "-inf", "lo", "+inf", "hi", 0, "zero")
    c("GEOADD", "geo", 13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania")
    # Hashes: listpack, hashtable, long value.
    c("HSET", "h:small", "f1", "v1", "f2", "2", "n", "-7")
    c("HSET", "h:big", *(x for i in range(1000) for x in ("f%d" % i, "v%d" % i)))
    c("HSET", "h:longval", "f", "v" * 200)
    # Hashes that had field TTLs: saved in the TTL-carrying types, all TTLs
    # gone (a listpack and a table).
    c("HSET", "h:was-ttl", "a", "1", "b", "2")
    ok(c("HEXPIRE", "h:was-ttl", 3600, "FIELDS", 1, "a"))
    ok(c("HPERSIST", "h:was-ttl", "FIELDS", 1, "a"))
    c("HSET", "h:was-ttl-big", *(x for i in range(1000) for x in ("f%d" % i, "v%d" % i)))
    ok(c("HEXPIRE", "h:was-ttl-big", 3600, "FIELDS", 1, "f1"))
    ok(c("HPERSIST", "h:was-ttl-big", "FIELDS", 1, "f1"))
    # Field TTLs that pass right after the save: in the file (a listpack and
    # a table), dropped on load (the source has expired them by then).
    c("HSET", "h:expiring", "keep", "1", "gone", "2")
    ok(c("HPEXPIRE", "h:expiring", 400, "FIELDS", 1, "gone"))
    c("HSET", "h:expiring-big", *(x for i in range(1000) for x in ("f%d" % i, "v%d" % i)))
    ok(c("HPEXPIRE", "h:expiring-big", 400, "FIELDS", 2, "f1", "f2"))
    # Streams: groups, consumers, pending entries, deletions, a group on an
    # empty stream, entries with different fields.
    for i in range(1, 21):
        c("XADD", "st", "%d-1" % i, "f", "v%d" % i, "n", i)
    c("XADD", "st", "30-0", "other", "fields", "here", "x")
    c("XDEL", "st", "5-1", "6-1")
    c("XGROUP", "CREATE", "st", "g1", "0")
    c("XGROUP", "CREATE", "st", "g2", "$")
    c("XGROUP", "CREATE", "st", "g3", "10-1", "ENTRIESREAD", 8)
    c("XREADGROUP", "GROUP", "g1", "alice", "COUNT", 4, "STREAMS", "st", ">")
    c("XREADGROUP", "GROUP", "g1", "bob", "COUNT", 3, "STREAMS", "st", ">")
    c("XACK", "st", "g1", "2-1")
    c("XGROUP", "CREATECONSUMER", "st", "g1", "carol")
    c("XCLAIM", "st", "g1", "carol", 0, "3-1")
    if big_stream:
        c("XADD", "st:big", "MAXLEN", "~", 4000, "*", "a", "1")
        for i in range(5000):
            c("XADD", "st:big", "*", "field", "value-%d" % i)
        c("XTRIM", "st:big", "MAXLEN", 3000)
        c("XGROUP", "CREATE", "st:big", "g", "0")
        c("XREADGROUP", "GROUP", "g", "c1", "COUNT", 100, "STREAMS", "st:big", ">")
    c("XADD", "st:empty", "1-1", "a", "b")
    c("XDEL", "st:empty", "1-1")
    c("XGROUP", "CREATE", "st:empty", "g", "$")
    # Another database.
    c("SELECT", 3)
    c("SET", "db3:key", "in db 3")
    c("HSET", "db3:h", "a", "b")
    c("SELECT", 0)


STREAM_KEEP = (b"length", b"last-generated-id", b"max-deleted-entry-id",
               b"entries-added", b"recorded-first-entry-id")


def pairs(flat):
    return dict(zip(flat[::2], flat[1::2]))


def stream_view(c, key):
    info = pairs(ok(c("XINFO", "STREAM", key)))
    view = {k: info[k] for k in STREAM_KEEP if k in info}
    view["entries"] = ok(c("XRANGE", key, "-", "+"))
    groups = []
    for g in ok(c("XINFO", "GROUPS", key)):
        g = pairs(g)
        name = g[b"name"]
        consumers = []
        for cons in ok(c("XINFO", "CONSUMERS", key, name)):
            cons = pairs(cons)
            consumers.append((cons[b"name"], cons[b"pending"]))
        pending = [p[:2] + p[3:] for p in ok(c("XPENDING", key, name, "-", "+", 10000))]
        groups.append({
            "name": name,
            "last-delivered-id": g[b"last-delivered-id"],
            "entries-read": g.get(b"entries-read"),
            "lag": g.get(b"lag"),
            "pending": g[b"pending"],
            "consumers": sorted(consumers),
            "pel": pending,
        })
    view["groups"] = groups
    return view


def key_view(c, key):
    t = ok(c("TYPE", key))
    if t == "string":
        v = ok(c("GET", key))
    elif t == "list":
        v = ok(c("LRANGE", key, 0, -1))
    elif t == "set":
        v = sorted(ok(c("SMEMBERS", key)))
    elif t == "zset":
        v = ok(c("ZRANGE", key, 0, -1, "WITHSCORES"))
    elif t == "hash":
        fields = sorted(pairs(ok(c("HGETALL", key))).items())
        # Field deadlines, where the server has them (Redis 7.4+, Valkey 9).
        at = c("HPEXPIRETIME", key, "FIELDS", len(fields), *(f for f, _ in fields))
        v = (fields, None if isinstance(at, Error) else at)
    elif t == "stream":
        v = stream_view(c, key)
    else:
        v = "?"
    return (t, v, ok(c("PEXPIRETIME", key)))


def snapshot(c, dbs=(0, 3)):
    out = {}
    for db in dbs:
        ok(c("SELECT", db))
        for key in sorted(ok(c("KEYS", "*"))):
            out[(db, key)] = key_view(c, key)
    ok(c("SELECT", 0))
    return out


def dumps(c, dbs=(0, 3)):
    out = {}
    for db in dbs:
        ok(c("SELECT", db))
        for key in ok(c("KEYS", "*")):
            out[(db, key)] = (ok(c("DUMP", key)), ok(c("PEXPIRETIME", key)))
    ok(c("SELECT", 0))
    return out


def restore_all(c, payloads):
    failed = 0
    for (db, key), (payload, at) in payloads.items():
        ok(c("SELECT", db))
        args = ["RESTORE", key, max(at, 0), payload, "REPLACE"] + (["ABSTTL"] if at > 0 else [])
        r = c(*args)
        if r != "OK":
            failed += 1
            print("  RESTORE %r: %s" % (key, r))
    ok(c("SELECT", 0))
    return failed == 0


def compare(name, want, got):
    bad = 0
    for k in sorted(set(want) | set(got), key=repr):
        if want.get(k) != got.get(k):
            bad += 1
            if bad <= 5:
                print("  %s: %r differs\n    source:  %.400r\n    nameokv: %.400r"
                      % (name, k, want.get(k), got.get(k)))
    print("%s: %d keys, %s" % (name, len(want), "OK" if not bad else "%d DIFFER" % bad))
    return bad == 0


def rdb_version(path):
    head = open(path, "rb").read(9)
    return head.decode(errors="replace")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("server", nargs="?")
    ap.add_argument("--docker", metavar="IMAGE",
                    help="run the server of this image (the working directory, see --keep, "
                         "must be one Docker can mount)")
    ap.add_argument("--nameokv", default="target/release/nameokv-server")
    ap.add_argument("--keep")
    ap.add_argument("--fixture-dir")
    a = ap.parse_args()
    if bool(a.server) == bool(a.docker):
        ap.error("give a server binary or --docker IMAGE")
    work = a.keep and os.path.abspath(a.keep) or tempfile.mkdtemp(prefix="rdb-compat-")
    os.makedirs(work, exist_ok=True)
    src_dir = os.path.join(work, "source")
    os.makedirs(src_dir, exist_ok=True)
    nameokv = os.path.abspath(a.nameokv)
    good = True

    port = free_port()
    command = docker_command(a.docker, port, src_dir) if a.docker else [a.server, "--dir", src_dir]
    src = start(command + ["--port", str(port), "--save", "",
                 "--appendonly", "no", "--enable-debug-command", "yes"],
                port, os.path.join(work, "source.log"))
    try:
        c = Conn(port)
        print("source:", ok(c("INFO", "server")).split(b"\r\n")[1:3])
        fill(c)
        payloads = dumps(c)
        ok(c("SAVE"))
        time.sleep(0.6)  # the field TTLs of fill() pass
        want = snapshot(c)
        rdb = os.path.join(src_dir, "dump.rdb")
        magic = rdb_version(rdb)
        print("saved", magic, os.path.getsize(rdb), "bytes")
        good_rdb = os.path.join(work, "good.rdb")
        shutil.copy(rdb, good_rdb)

        # Hashes with live field TTLs (a listpack and a table).
        c("FLUSHALL")
        c("SET", "plain", "x")
        c("HSET", "h:live-ttl", "a", "1", "b", "2")
        ok(c("HEXPIRE", "h:live-ttl", 3600, "FIELDS", 1, "a"))
        c("HSET", "h:live-ttl-big", *(x for i in range(1000) for x in ("f%d" % i, "v%d" % i)))
        ok(c("HEXPIRE", "h:live-ttl-big", 3600, "FIELDS", 2, "f1", "f2"))
        ok(c("HPEXPIRE", "h:live-ttl-big", 7200000, "FIELDS", 1, "f3"))
        ttl_dumps = dumps(c)
        ttl_want = snapshot(c)
        ok(c("SAVE"))
        ttl_rdb = os.path.join(work, "live-ttl.rdb")
        shutil.copy(rdb, ttl_rdb)
    finally:
        stop(src)

    # 1. Load the file.
    ndir = os.path.join(work, "nameokv")
    os.makedirs(ndir, exist_ok=True)
    shutil.copy(good_rdb, os.path.join(ndir, "dump.rdb"))
    port = free_port()
    log = os.path.join(work, "nameokv.log")
    n = start([nameokv, "--port", str(port), "--dir", ndir, "--save", ""], port, log)
    try:
        good &= compare("RDB file " + magic, want, snapshot(Conn(port)))
    finally:
        stop(n)
    print("  " + " | ".join(l.strip() for l in open(log) if "DB loaded" in l or "skipped" in l))

    # 2. RESTORE every DUMP payload into an empty server.
    edir = os.path.join(work, "empty")
    os.makedirs(edir, exist_ok=True)
    port = free_port()
    n = start([nameokv, "--port", str(port), "--dir", edir, "--save", ""],
              port, os.path.join(work, "restore.log"))
    try:
        c = Conn(port)
        failed = 0
        for (db, key), (payload, at) in payloads.items():
            ok(c("SELECT", db))
            args = ["RESTORE", key, max(at, 0), payload, "REPLACE"] + (["ABSTTL"] if at > 0 else [])
            r = c(*args)
            if r != "OK":
                failed += 1
                print("  RESTORE %r: %s" % (key, r))
        good &= failed == 0
        good &= compare("DUMP/RESTORE", want, snapshot(c))

        # 3. Field TTLs, by RESTORE.
        ok(c("FLUSHALL"))
        good &= restore_all(c, ttl_dumps)
        good &= compare("field TTLs by DUMP/RESTORE", ttl_want, snapshot(c))
    finally:
        stop(n)

    # 3. ... and from the file.
    tdir = os.path.join(work, "ttl")
    os.makedirs(tdir, exist_ok=True)
    shutil.copy(ttl_rdb, os.path.join(tdir, "dump.rdb"))
    port = free_port()
    n = start([nameokv, "--port", str(port), "--dir", tdir, "--save", ""],
              port, os.path.join(work, "ttl.log"))
    try:
        c = Conn(port)
        good &= compare("field TTLs from the RDB file", ttl_want, snapshot(c))
        # 4. The other way: NameoKV saves them, the server loads them.
        ok(c("SAVE"))
        ours = os.path.join(tdir, "dump.rdb")
        print("NameoKV saved", rdb_version(ours))
        back_dumps = dumps(c)
    finally:
        stop(n)
    port = free_port()
    shutil.copy(ours, os.path.join(src_dir, "dump.rdb"))
    back = docker_command(a.docker, port, src_dir) if a.docker else [a.server, "--dir", src_dir]
    src = start(back + ["--port", str(port), "--save", "", "--appendonly", "no"],
                port, os.path.join(work, "source-back.log"))
    try:
        c = Conn(port)
        good &= compare("source loading NameoKV's RDB", ttl_want, snapshot(c))
        ok(c("FLUSHALL"))
        good &= restore_all(c, back_dumps)
        good &= compare("source restoring NameoKV's DUMPs", ttl_want, snapshot(c))
    finally:
        stop(src)

    if a.fixture_dir:
        name = magic.lower()
        shutil.copy(good_rdb, os.path.join(a.fixture_dir, name + ".rdb"))
        shutil.copy(ttl_rdb, os.path.join(a.fixture_dir, name + "-field-ttl.rdb"))
    print("ALL OK" if good else "DIFFERENCES FOUND")
    if not a.keep:
        shutil.rmtree(work, ignore_errors=True)
    return 0 if good else 1


if __name__ == "__main__":
    sys.exit(main())
