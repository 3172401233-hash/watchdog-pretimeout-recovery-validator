"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { EpochCoordinator, EffectGate, FencingError } = require("../src");

test("stale tokens cannot commit external side effects and ids are idempotent", async () => {
  const coordinator = new EpochCoordinator();
  const gate = new EffectGate({ epochCoordinator: coordinator });

  await coordinator.beginRecovery("inc-1");
  const oldToken = coordinator.mint("service", "svc-old");
  await coordinator.completeRecovery();
  await coordinator.beginRecovery("inc-2");
  const newToken = coordinator.mint("service", "svc-new");
  await coordinator.completeRecovery();

  let externalCalls = 0;
  const sideEffect = async () => {
    externalCalls += 1;
    return `done-${externalCalls}`;
  };

  const first = await gate.submit(newToken, "charge-1", sideEffect);
  assert.equal(first.duplicated, false);
  const second = await gate.submit(newToken, "charge-1", sideEffect);
  assert.equal(second.duplicated, true);
  assert.equal(second.result, "done-1");
  assert.equal(externalCalls, 1);

  await assert.rejects(() => gate.submit(oldToken, "charge-2", sideEffect), FencingError);
  assert.equal(externalCalls, 1);
  assert.equal(gate.stats().blocked, 1);
});

test("effect id cache is bounded by an LRU capacity", async () => {
  const coordinator = new EpochCoordinator();
  const gate = new EffectGate({ epochCoordinator: coordinator, entryLimit: 4 });
  await coordinator.beginRecovery("inc-1");
  const token = coordinator.mint("service", "svc");
  for (let i = 0; i < 10; i += 1) {
    await gate.submit(token, `effect-${i}`, async () => i);
  }
  assert.equal(gate.stats().committed.size, 4);
  assert.ok(gate.stats().committed.evicted > 0);
});
