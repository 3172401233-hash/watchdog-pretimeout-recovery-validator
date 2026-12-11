"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { RecoverySystem, HeartbeatStore, EpochCoordinator, ROLE } = require("../src");
const { makeTempDir, settle } = require("./helpers");

test("recovery state, diagnostics and exits survive on disk under a real file lock", async () => {
  const baseDir = makeTempDir();
  const system = new RecoverySystem({ baseDir });
  const victim = system.start("svc-durable");
  await settle(120);

  await system.recover(victim, {
    newInstanceId: "svc-restored",
    diagnosticChunks: [
      { name: "stack.txt", data: "durable stack" },
      { name: "state.json", data: JSON.stringify({ ok: false }) },
    ],
  });
  await system.diskQueue.drain();
  await system.shutdown();

  assert.ok(fs.existsSync(path.join(baseDir, "epoch", "epoch.json")));
  const diagRoot = path.join(baseDir, "diagnostics");
  const diagDir = fs.readdirSync(diagRoot)[0];
  assert.equal(
    fs.readFileSync(path.join(diagRoot, diagDir, "stack.txt"), "utf8"),
    "durable stack"
  );
  const meta = JSON.parse(fs.readFileSync(path.join(diagRoot, diagDir, "meta.json"), "utf8"));
  assert.equal(meta.state, "complete");
  const exits = fs.readdirSync(path.join(baseDir, "exits"));
  assert.equal(exits.length, 1);

  const restoredCoordinator = new EpochCoordinator({ dir: path.join(baseDir, "epoch") });
  assert.equal(restoredCoordinator.epoch, 1);
  assert.equal(restoredCoordinator.status, "active");

  const restoredStore = new HeartbeatStore({
    dir: path.join(baseDir, "heartbeat"),
    epochCoordinator: restoredCoordinator,
  });
  const snapshot = restoredStore.loadSnapshot();
  assert.ok(snapshot);
  assert.equal(snapshot.epoch, 1);
});

test("persisted heartbeat store serializes writers with the cross-process lock", async () => {
  const baseDir = makeTempDir();
  const coordinator = new EpochCoordinator({ dir: path.join(baseDir, "epoch") });
  await coordinator.beginRecovery("inc-locked");
  const store = new HeartbeatStore({
    dir: path.join(baseDir, "heartbeat"),
    epochCoordinator: coordinator,
  });
  const token = coordinator.mint(ROLE.SERVICE, "svc-locked");
  const lease = store.grantLease(token);

  const writes = Array.from({ length: 20 }, (_, index) =>
    store.heartbeatAsync(lease, token, { index })
  );
  const results = await Promise.all(writes);
  assert.equal(results.length, 20);
  const snapshot = JSON.parse(
    fs.readFileSync(path.join(baseDir, "heartbeat", "heartbeat.json"), "utf8")
  );
  assert.equal(snapshot.epoch, 1);
  assert.equal(snapshot.heartbeats.length, 1);
});
