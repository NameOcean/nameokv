// ioredis against NameoKV: commands, pipelines, MULTI, Lua (defineCommand
// uses EVALSHA with an EVAL fallback), pub/sub, blocking pops, scan streams.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import Redis from "ioredis";

const port = Number(process.env.NAMEOKV_PORT ?? 6390);
let r;

before(async () => {
  r = new Redis({ port, lazyConnect: true });
  await r.connect();
  await r.flushall();
});
after(() => r.quit());

test("strings, expiry, counters", async () => {
  assert.equal(await r.set("a", "1"), "OK");
  assert.equal(await r.set("a", "2", "NX"), null);
  assert.equal(await r.get("a"), "1");
  await r.set("ex", "v", "EX", 100);
  assert.ok((await r.ttl("ex")) > 0);
  assert.equal(await r.incrby("n", 5), 5);
  assert.equal(await r.incrbyfloat("f", "0.25"), "0.25");
  await r.mset({ k1: "v1", k2: "v2" });
  assert.deepEqual(await r.mget("k1", "k2", "nope"), ["v1", "v2", null]);
  const buf = Buffer.from([0, 1, 2, 255]);
  await r.set("bin", buf);
  assert.deepEqual(await r.getBuffer("bin"), buf);
});

test("hashes, lists, sets, sorted sets", async () => {
  await r.hset("h", { a: "1", b: "2" });
  assert.deepEqual(await r.hgetall("h"), { a: "1", b: "2" });
  assert.equal(await r.hincrby("h", "a", 2), 3);
  await r.rpush("l", "a", "b", "c");
  assert.deepEqual(await r.lrange("l", 0, -1), ["a", "b", "c"]);
  assert.equal(await r.lpop("l"), "a");
  await r.sadd("s", "x", "y");
  assert.deepEqual((await r.smembers("s")).sort(), ["x", "y"]);
  await r.zadd("z", 1, "a", 2, "b", 3, "c");
  assert.deepEqual(await r.zrange("z", 0, -1, "WITHSCORES"), ["a", "1", "b", "2", "c", "3"]);
  assert.deepEqual(await r.zrangebyscore("z", "(1", "+inf", "LIMIT", 0, 1), ["b"]);
  assert.equal(await r.zrevrank("z", "a"), 2);
});

test("pipeline and multi", async () => {
  const p = r.pipeline();
  for (let i = 0; i < 50; i++) p.set(`p${i}`, i);
  p.get("p7");
  const res = await p.exec();
  assert.deepEqual(res.at(-1), [null, "7"]);
  const m = await r.multi().incr("c").incr("c").exec();
  assert.deepEqual(m, [[null, 1], [null, 2]]);
});

test("watch aborts on conflict", async () => {
  const other = new Redis({ port });
  await r.set("w", "1");
  await r.watch("w");
  await other.set("w", "2");
  assert.equal(await r.multi().set("w", "3").exec(), null);
  assert.equal(await r.get("w"), "2");
  other.disconnect();
});

test("lua via defineCommand", async () => {
  r.defineCommand("incrCapped", {
    numberOfKeys: 1,
    lua: `local v = redis.call('incr', KEYS[1])
          if v > tonumber(ARGV[1]) then redis.call('set', KEYS[1], ARGV[1]) return tonumber(ARGV[1]) end
          return v`,
  });
  await r.script("FLUSH");
  for (let i = 0; i < 5; i++) await r.incrCapped("cap", 3);
  assert.equal(await r.get("cap"), "3");
});

test("pub/sub", async () => {
  const sub = new Redis({ port });
  const got = [];
  const done = new Promise((resolve) => {
    sub.on("message", (ch, msg) => { got.push([ch, msg]); if (got.length === 2) resolve(); });
    sub.on("pmessage", (_p, ch, msg) => { got.push([ch, msg]); if (got.length === 2) resolve(); });
  });
  await sub.subscribe("ch");
  await sub.psubscribe("ev.*");
  assert.equal(await r.publish("ch", "one"), 1);
  assert.equal(await r.publish("ev.x", "two"), 1);
  await done;
  assert.deepEqual(got, [["ch", "one"], ["ev.x", "two"]]);
  sub.disconnect();
});

test("blocking pop wakes on push", async () => {
  const blocker = new Redis({ port });
  const pending = blocker.brpop("jobs", 2);
  setTimeout(() => r.lpush("jobs", "j1"), 50);
  assert.deepEqual(await pending, ["jobs", "j1"]);
  blocker.disconnect();
});

test("scan stream", async () => {
  const p = r.pipeline();
  for (let i = 0; i < 400; i++) p.set(`scan:${i}`, i);
  await p.exec();
  const seen = new Set();
  await new Promise((resolve, reject) => {
    r.scanStream({ match: "scan:*", count: 37 })
      .on("data", (keys) => keys.forEach((k) => seen.add(k)))
      .on("end", resolve).on("error", reject);
  });
  assert.equal(seen.size, 400);
});

test("errors", async () => {
  await r.set("str", "x");
  await assert.rejects(r.lpush("str", "a"), /WRONGTYPE/);
});
