"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { EpochCoordinator, FencingToken, DuplicateRecoveryError, FencingError } = require("../src");
const { makeTempDir } = require("./helpers");

test("beginRecovery advances a single epoch and rejects a second concurrent generation", async () => {
  const coordinator = new EpochCoordinator();
  const first = await coordinator.beginRecovery("inc-1");
  assert.equal(first.epoch, 1);

  await assert.rejects(() => coordinator.beginRecovery("inc-2"), DuplicateRecoveryError);
  assert.equal(coordinator.epoch, 1);
  assert.equal(coordinator.recoveryId, "inc-1");

  await coordinator.completeRecovery();
  assert.equal(coordinator.status, "active");

  const second = await coordinator.beginRecovery("inc-3");
  assert.equal(second.epoch, 2);
});

test("tokens from previous epochs are fenced by current resources", async () => {
  const coordinator = new EpochCoordinator();
  await coordinator.beginRecovery("inc-1");
  const stale = coordinator.mint("service", "svc-old");
  await coordinator.completeRecovery();
  await coordinator.beginRecovery("inc-2");
  const current = coordinator.mint("service", "svc-new");
  await coordinator.completeRecovery();

  assert.equal(coordinator.isCurrent(current), true);
  assert.equal(coordinator.isCurrent(stale), false);
  assert.throws(() => coordinator.verify(stale), FencingError);
  assert.doesNotThrow(() => coordinator.verify(current));
});

test("epoch state survives reconstruction from disk", async () => {
  const dir = path.join(makeTempDir(), "epoch");
  const coordinator = new EpochCoordinator({ dir });
  await coordinator.beginRecovery("durable-inc");
  await coordinator.completeRecovery();

  const restored = new EpochCoordinator({ dir });
  assert.equal(restored.epoch, 1);
  assert.equal(restored.status, "active");
  assert.equal(restored.recoveryId, "durable-inc");
  assert.ok(fs.existsSync(path.join(dir, "epoch.json")));
});

test("FencingToken freezes identity fields", () => {
  const token = new FencingToken(3, "service", "svc-x");
  assert.throws(() => {
    token.epoch = 4;
  }, TypeError);
});
