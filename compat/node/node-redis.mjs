// node-redis against NameoKV: typed commands, MULTI/WATCH, isolated
// clients for blocking pops, scan iterators, pub/sub and scripts.
// node-redis 6 speaks RESP3 by default; a second client checks RESP2.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { createClient, defineScript, WatchError } from "redis";

const url = process.env.NAMEOKV_URL ?? "redis://127.0.0.1:6390";
let r;

before(async () => {
  r = createClient({
    url,
    scripts: {
      addAndGet: defineScript({
        NUMBER_OF_KEYS: 1,
        SCRIPT: "return redis.call('incrby', KEYS[1], ARGV[1])",
        parseCommand(parser, key, n) { parser.pushKey(key); parser.push(String(n)); },
        transformReply(reply) { return reply; },
      }),
    },
  });
  r.on("error", (e) => console.error(e));
  await r.connect();
  await r.flushAll();
});
after(() => r.quit());

test("strings and expiry", async () => {
  assert.equal(await r.set("a", "1", { NX: true }), "OK");
  assert.equal(await r.set("a", "2", { NX: true }), null);
  await r.set("t", "v", { PX: 60000 });
  assert.ok((await r.pTTL("t")) > 0);
  assert.equal(await r.incrBy("n", 7), 7);
  assert.deepEqual(await r.mGet(["a", "n", "x"]), ["1", "7", null]);
});

test("collections", async () => {
  await r.hSet("h", { f1: "a", f2: "b" });
  assert.deepEqual({ ...(await r.hGetAll("h")) }, { f1: "a", f2: "b" });
  await r.rPush("l", ["1", "2", "3"]);
  assert.deepEqual(await r.lRange("l", 0, -1), ["1", "2", "3"]);
  await r.sAdd("s", ["a", "b"]);
  assert.equal(await r.sIsMember("s", "a"), 1);
  await r.zAdd("z", [{ score: 2, value: "b" }, { score: 1, value: "a" }]);
  assert.deepEqual(await r.zRangeWithScores("z", 0, -1), [
    { value: "a", score: 1 },
    { value: "b", score: 2 },
  ]);
  assert.deepEqual(await r.zRange("z", "+inf", "-inf", { BY: "SCORE", REV: true }), ["b", "a"]);
});

test("multi and watch", async () => {
  assert.deepEqual(await r.multi().incr("m").incr("m").exec(), [1, 2]);
  const iso = r.duplicate();
  await iso.connect();
  await iso.watch("m");
  await r.set("m", "100");
  await assert.rejects(iso.multi().set("m", "0").exec(), WatchError);
  assert.equal(await r.get("m"), "100");
  await iso.quit();
});

test("scripts", async () => {
  assert.equal(await r.addAndGet("sc", 4), 4);
  assert.equal(await r.addAndGet("sc", 4), 8);
  assert.equal(await r.eval("return ARGV[1]", { arguments: ["x"] }), "x");
});

test("blocking pop on a duplicate connection", async () => {
  const b = r.duplicate();
  await b.connect();
  const pending = b.blPop("q", 2);
  setTimeout(() => r.rPush("q", "item"), 50);
  assert.deepEqual({ ...(await pending) }, { key: "q", element: "item" });
  await b.quit();
});

test("scan iterator", async () => {
  for (let i = 0; i < 300; i++) await r.set(`it:${i}`, "1");
  const seen = new Set();
  for await (const keys of r.scanIterator({ MATCH: "it:*", COUNT: 50 })) {
    for (const k of keys) seen.add(k);
  }
  assert.equal(seen.size, 300);
});

test("pub/sub", async () => {
  const sub = r.duplicate();
  await sub.connect();
  const got = new Promise((resolve) => sub.subscribe("news", (m, ch) => resolve([ch, m])));
  await new Promise((res) => setTimeout(res, 50));
  assert.equal(await r.publish("news", "hi"), 1);
  assert.deepEqual(await got, ["news", "hi"]);
  await sub.quit();
});

test("RESP3 reply types", async () => {
  // In RESP3, node-redis maps HGETALL to an object, scores to numbers.
  await r.hSet("h3", { a: "1" });
  assert.deepEqual({ ...(await r.hGetAll("h3")) }, { a: "1" });
  await r.zAdd("z3", [{ score: 1.5, value: "m" }]);
  assert.equal(await r.zScore("z3", "m"), 1.5);
  assert.equal(await r.zScore("z3", "nope"), null);
  assert.match(await r.clientInfo().then((i) => String(i.resp ?? "")), /^3?$/);
});

test("RESP2 client still works", async () => {
  const r2 = createClient({ url, RESP: 2 });
  await r2.connect();
  await r2.hSet("h2", { a: "1" });
  assert.deepEqual({ ...(await r2.hGetAll("h2")) }, { a: "1" });
  assert.equal(await r2.zScore("z3", "m"), 1.5);
  await r2.quit();
});

test("info and client commands", async () => {
  assert.match(await r.info("server"), /redis_version:/);
  await r.clientSetName("compat-node");
  assert.equal(await r.clientGetName(), "compat-node");
  assert.equal(await r.ping(), "PONG");
});
