"""redis-py against NameoKV: the features applications use, through the
client's own API (connection pool, pipelines, pub/sub, scripts, locks)."""

import os
import threading
import time

import pytest
import redis

PORT = int(os.environ.get("NAMEOKV_PORT", "6390"))


@pytest.fixture
def r():
    c = redis.Redis(port=PORT, decode_responses=True)
    c.flushall()
    yield c
    c.close()


@pytest.fixture
def rb():
    c = redis.Redis(port=PORT)
    yield c
    c.close()


def test_strings_and_expiry(r):
    assert r.set("a", "1")
    assert r.get("a") == "1"
    assert r.set("a", "2", nx=True) is None
    assert r.set("b", "x", ex=100)
    assert 0 < r.ttl("b") <= 100
    assert r.incr("n") == 1
    assert r.incrby("n", 10) == 11
    assert r.incrbyfloat("f", 1.5) == 1.5
    assert r.mset({"k1": "v1", "k2": "v2"})
    assert r.mget("k1", "k2", "missing") == ["v1", "v2", None]
    assert r.append("k1", "!") == 3
    assert r.getrange("k1", 0, 1) == "v1"
    assert r.getdel("k2") == "v2"
    assert r.getex("k1", px=5000) == "v1!"
    assert r.pttl("k1") > 0
    assert r.persist("k1")
    assert r.ttl("k1") == -1
    r.set("short", "x", px=50)
    time.sleep(0.12)
    assert r.get("short") is None
    assert r.exists("short") == 0


def test_binary_safe(rb):
    blob = bytes(range(256)) * 4
    rb.set(b"\x00bin\xff", blob)
    assert rb.get(b"\x00bin\xff") == blob
    assert rb.strlen(b"\x00bin\xff") == len(blob)


def test_hashes(r):
    assert r.hset("h", mapping={"a": "1", "b": "2"}) == 2
    assert r.hget("h", "a") == "1"
    assert r.hgetall("h") == {"a": "1", "b": "2"}
    assert r.hincrby("h", "a", 5) == 6
    assert r.hincrbyfloat("h", "c", 0.5) == 0.5
    assert sorted(r.hkeys("h")) == ["a", "b", "c"]
    assert r.hlen("h") == 3
    assert r.hdel("h", "b") == 1
    assert r.hexists("h", "b") is False
    assert r.hsetnx("h", "a", "x") == 0
    assert r.hmget("h", ["a", "c", "z"]) == ["6", "0.5", None]


def test_lists_and_blocking(r):
    assert r.rpush("l", "a", "b", "c") == 3
    assert r.lpush("l", "z") == 4
    assert r.lrange("l", 0, -1) == ["z", "a", "b", "c"]
    assert r.lpop("l") == "z"
    assert r.rpop("l", 2) == ["c", "b"]
    assert r.lmove("l", "l2", "LEFT", "RIGHT") == "a"
    assert r.blpop(["empty"], timeout=0.1) is None

    def push():
        time.sleep(0.1)
        redis.Redis(port=PORT).rpush("q", "job")

    threading.Thread(target=push).start()
    assert r.blpop(["q"], timeout=2) == ("q", "job")


def test_sets(r):
    assert r.sadd("s", "a", "b", "c") == 3
    assert r.sismember("s", "a")
    assert r.smismember("s", ["a", "x"]) == [1, 0]
    assert r.scard("s") == 3
    r.sadd("t", "b", "c", "d")
    assert r.sinter("s", "t") == {"b", "c"}
    assert r.sunion("s", "t") == {"a", "b", "c", "d"}
    assert r.sdiff("s", "t") == {"a"}
    assert r.spop("s") in {"a", "b", "c"}
    assert r.srandmember("t") in {"b", "c", "d"}


def test_sorted_sets(r):
    assert r.zadd("z", {"a": 1, "b": 2, "c": 3}) == 3
    assert r.zrange("z", 0, -1, withscores=True) == [("a", 1), ("b", 2), ("c", 3)]
    assert r.zrevrange("z", 0, 0) == ["c"]
    assert r.zrangebyscore("z", 2, "+inf") == ["b", "c"]
    assert r.zrank("z", "c") == 2
    assert r.zscore("z", "b") == 2.0
    assert r.zincrby("z", 10, "a") == 11.0
    assert r.zpopmin("z") == [("b", 2.0)]
    assert r.zcount("z", "-inf", "+inf") == 2
    assert r.zadd("z", {"c": 5}, gt=True) == 0
    assert r.zscore("z", "c") == 5.0
    assert r.zrange("z", 0, -1, desc=True, withscores=True) == [("a", 11), ("c", 5)]
    assert r.zremrangebyrank("z", 0, 0) == 1


def test_pipeline_and_transaction(r):
    p = r.pipeline(transaction=False)
    for i in range(100):
        p.set(f"p{i}", i)
    p.get("p42")
    assert p.execute()[-1] == "42"

    with r.pipeline() as p:
        p.incr("ctr").incr("ctr").get("ctr")
        assert p.execute() == [1, 2, "2"]


def test_watch_retries(r):
    r.set("bal", 10)

    def debit(pipe):
        bal = int(pipe.get("bal"))
        pipe.multi()
        pipe.set("bal", bal - 1)

    r.transaction(debit, "bal")
    assert r.get("bal") == "9"

    # A concurrent write aborts the transaction.
    with r.pipeline() as p:
        p.watch("bal")
        r.set("bal", 100)
        p.multi()
        p.set("bal", 0)
        with pytest.raises(redis.WatchError):
            p.execute()
    assert r.get("bal") == "100"


def test_scripts(r):
    script = r.register_script("return redis.call('incrby', KEYS[1], ARGV[1])")
    assert script(keys=["x"], args=[5]) == 5
    assert script(keys=["x"], args=[5]) == 10
    sha = r.script_load("return {KEYS[1], ARGV[1]}")
    assert r.evalsha(sha, 1, "k", "v") == ["k", "v"]
    assert r.script_exists(sha) == [True]
    with pytest.raises(redis.ResponseError):
        r.eval("return redis.call('nosuchcommand')", 0)


def test_lock(r):
    lock = r.lock("resource", timeout=5, blocking_timeout=1)
    assert lock.acquire()
    assert r.lock("resource", blocking_timeout=0.1).acquire() is False
    lock.extend(5)
    lock.release()
    assert r.lock("resource").acquire(blocking=False)


def test_pubsub(r):
    p = r.pubsub(ignore_subscribe_messages=True)
    p.subscribe("ch")
    p.psubscribe("news.*")
    time.sleep(0.05)
    assert r.publish("ch", "hello") == 1
    assert r.publish("news.tech", "rust") == 1
    got = []
    deadline = time.time() + 2
    while len(got) < 2 and time.time() < deadline:
        m = p.get_message(timeout=0.1)
        if m:
            got.append((m["type"], m["channel"], m["data"]))
    assert got == [("message", "ch", "hello"), ("pmessage", "news.tech", "rust")]
    assert r.pubsub_channels() == ["ch"]
    p.close()


def test_scan_iterators(r):
    r.mset({f"key:{i}": i for i in range(500)})
    assert len(set(r.scan_iter(match="key:*", count=50))) == 500
    r.hset("h", mapping={f"f{i}": i for i in range(300)})
    assert len(dict(r.hscan_iter("h", count=20))) == 300
    r.sadd("s", *range(300))
    assert len(set(r.sscan_iter("s"))) == 300
    r.zadd("z", {f"m{i}": i for i in range(300)})
    assert len(list(r.zscan_iter("z"))) == 300


def test_server_commands(r):
    info = r.info()
    assert info["redis_mode"] == "standalone"
    assert "used_memory" in r.info("memory")
    r.client_setname("compat")
    assert r.client_getname() == "compat"
    assert any(c["name"] == "compat" for c in r.client_list())
    assert r.config_get("maxmemory-policy")["maxmemory-policy"]
    assert r.dbsize() == 0
    r.set("x", 1)
    assert r.type("x") == "string"
    assert r.object("encoding", "x") in ("int", "embstr", "raw")
    assert r.ping()
    assert r.echo("hi") == "hi"
    assert isinstance(r.time()[0], int)


def test_select_and_move(r):
    r1 = redis.Redis(port=PORT, db=1, decode_responses=True)
    r1.set("only1", "x")
    assert r.get("only1") is None
    assert r1.move("only1", 0)
    assert r.get("only1") == "x"
    r1.close()


def test_connection_pool_threads(r):
    pool = redis.ConnectionPool(port=PORT, max_connections=20)

    def work(n):
        c = redis.Redis(connection_pool=pool)
        for _ in range(200):
            c.incr("shared")

    threads = [threading.Thread(target=work, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert r.get("shared") == "2000"
    pool.disconnect()


def test_errors(r):
    r.set("s", "x")
    with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
        r.lpush("s", "a")
    with pytest.raises(redis.ResponseError):
        r.incr("s")
