"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  LruMap,
  BoundedRing,
  BoundedDiskQueue,
  QueueSaturatedError,
  DEFAULT_LIMITS,
} = require("../src");

test("LruMap never grows beyond its capacity", () => {
  const map = new LruMap(3, "test");
  for (let i = 0; i < 20; i += 1) map.set(`k${i}`, i);
  assert.equal(map.size, 3);
  assert.equal(map.evicted, 17);
  assert.deepEqual(map.keys(), ["k17", "k18", "k19"]);
  map.get("k17");
  assert.deepEqual(map.keys(), ["k18", "k19", "k17"]);
});

test("BoundedRing drops the oldest events and keeps a hard cap", () => {
  const ring = new BoundedRing(2);
  for (let i = 0; i < 8; i += 1) ring.push(i);
  assert.deepEqual(ring.toArray(), [6, 7]);
  assert.equal(ring.dropped, 6);
});

test("BoundedDiskQueue rejects work past its capacity and eventually drains", async () => {
  const queue = new BoundedDiskQueue({ capacity: 4, workers: 2 });
  function deferred() {
    let resolve;
    const promise = new Promise((res) => {
      resolve = res;
    });
    return { promise, resolve };
  }
  const blockers = Array.from({ length: 4 }, () => deferred());
  const hold = (index) => blockers[index].promise;
  const inflight = [];
  for (let i = 0; i < 4; i += 1) {
    inflight.push(queue.enqueue(() => hold(i)));
  }
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(queue.stats().size, 4);
  assert.equal(queue.stats().inflight, 2);
  await assert.rejects(
    () => queue.enqueue(() => deferred().promise),
    (err) => err instanceof QueueSaturatedError
  );
  assert.equal(queue.stats().rejected, 1);
  assert.ok(queue.stats().size <= DEFAULT_LIMITS.pendingDiskWrites);
  for (const item of blockers) item.resolve();
  await Promise.all(inflight);
  await queue.drain();
  assert.equal(queue.stats().size, 0);
  assert.equal(queue.stats().completed, 4);
});

test("BoundedDiskQueue serializes queued jobs once capacity frees up", async () => {
  const queue = new BoundedDiskQueue({ capacity: 4, workers: 1 });
  const order = [];
  const jobs = [1, 2, 3].map((value) =>
    queue.enqueue(async () => {
      order.push(value);
      return value;
    })
  );
  const results = await Promise.all(jobs);
  assert.deepEqual(results, [1, 2, 3]);
  assert.deepEqual(order, [1, 2, 3]);
  assert.equal(queue.stats().completed, 3);
});
