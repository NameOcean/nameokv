// BullMQ end to end. BullMQ keeps all queue state in Lua scripts (dozens
// of them, using streams, sorted sets and cjson), so this is the heaviest
// scripting workload of the suites.
import { test, after } from "node:test";
import assert from "node:assert/strict";
import { Queue, Worker, QueueEvents, FlowProducer } from "bullmq";

const connection = { host: "127.0.0.1", port: Number(process.env.NAMEOKV_PORT ?? 6390) };
const closers = [];
after(async () => { for (const c of closers.reverse()) await c.close(); });

function open(T, ...args) {
  const o = new T(...args);
  closers.push(o);
  return o;
}

test("jobs, retries, delays, priorities, flows", { timeout: 60000 }, async () => {
  const queue = open(Queue, "compat", { connection });
  const events = open(QueueEvents, "compat", { connection });
  await events.waitUntilReady();
  let attempts = 0;
  const order = [];
  open(Worker, "compat", async (job) => {
    order.push(job.name);
    if (job.name === "flaky" && ++attempts < 3) throw new Error("try again");
    if (job.name === "sum") return job.data.a + job.data.b;
    if (job.name === "parent") {
      const kids = await job.getChildrenValues();
      return Object.values(kids).reduce((s, v) => s + v, 0);
    }
    return job.data;
  }, { connection, concurrency: 1 });

  const sum = await queue.add("sum", { a: 2, b: 3 });
  assert.equal(await sum.waitUntilFinished(events, 10000), 5);

  const flaky = await queue.add("flaky", {}, { attempts: 5, backoff: { type: "fixed", delay: 50 } });
  await flaky.waitUntilFinished(events, 10000);
  assert.equal(attempts, 3);

  const t0 = Date.now();
  const delayed = await queue.add("delayed", "late", { delay: 500 });
  assert.equal(await delayed.waitUntilFinished(events, 10000), "late");
  assert.ok(Date.now() - t0 >= 450);

  await queue.pause();
  const lo = await queue.add("low", 1, { priority: 10 });
  const hi = await queue.add("high", 2, { priority: 1 });
  order.length = 0;
  await queue.resume();
  await Promise.all([lo.waitUntilFinished(events, 10000), hi.waitUntilFinished(events, 10000)]);
  assert.deepEqual(order, ["high", "low"]);

  const flow = open(FlowProducer, { connection });
  const tree = await flow.add({
    name: "parent", queueName: "compat",
    children: [1, 2, 3].map((n) => ({ name: "sum", queueName: "compat", data: { a: n, b: n } })),
  });
  assert.equal(await tree.job.waitUntilFinished(events, 10000), 12);

  const counts = await queue.getJobCounts("completed", "failed", "waiting", "delayed");
  assert.equal(counts.failed, 0);
  assert.equal(counts.waiting, 0);
  assert.equal(counts.delayed, 0);
  assert.ok(counts.completed >= 9);
});
