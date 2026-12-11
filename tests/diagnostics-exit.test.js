"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const {
  EpochCoordinator,
  DiagnosticStore,
  ExitLedger,
  BoundedDiskQueue,
  FencingError,
  DIAG_STATE,
  ROLE,
} = require("../src");
const { makeTempDir } = require("./helpers");

async function wired(dir) {
  const coordinator = new EpochCoordinator({ dir: dir ? path.join(dir, "epoch") : undefined });
  const diskQueue = new BoundedDiskQueue({ dir: dir ? path.join(dir, "spool") : undefined });
  const diagnostics = new DiagnosticStore({ dir, epochCoordinator: coordinator, diskQueue });
  const exits = new ExitLedger({ dir, epochCoordinator: coordinator });
  await coordinator.beginRecovery("inc-1");
  const token = coordinator.mint(ROLE.SUPERVISOR, "supervisor");
  return { coordinator, diskQueue, diagnostics, exits, token };
}

test("diagnostics are immutable once finalized and explicitly marked incomplete", async () => {
  const { coordinator, diskQueue, diagnostics, token } = await wired();
  const record = diagnostics.create(token, {
    incidentId: "inc-1",
    epoch: 1,
    instanceId: "svc-old",
    reason: "stall",
  });
  await diagnostics.appendChunk(token, record.recordId, "stack.txt", "stack data");
  const finalized = diagnostics.finalize(token, record.recordId, { complete: true });
  assert.equal(finalized.state, DIAG_STATE.COMPLETE);

  await assert.rejects(
    () => diagnostics.appendChunk(token, record.recordId, "tamper.txt", "nope"),
    (err) => err.code === "DIAGNOSTIC_IMMUTABLE" && /cannot be modified/.test(err.message)
  );

  const interrupted = diagnostics.create(token, {
    incidentId: "inc-2",
    epoch: 1,
    instanceId: "svc-old-2",
    reason: "stall",
  });
  diagnostics.markInterruptedByEpoch(interrupted.recordId, 2);
  assert.equal(diagnostics.get(interrupted.recordId).state, DIAG_STATE.INCOMPLETE);
  assert.match(diagnostics.get(interrupted.recordId).incompleteReason, /epoch 2/);
  await diskQueue.drain();
});

test("diagnostic chunks land on disk through the bounded write queue", async () => {
  const dir = makeTempDir();
  const { diskQueue, diagnostics, token } = await wired(dir);
  const record = diagnostics.create(token, {
    incidentId: "inc-disk",
    epoch: 1,
    instanceId: "svc-old",
    reason: "stall",
  });
  await diagnostics.appendChunk(token, record.recordId, "stack.txt", "stack");
  diagnostics.finalize(token, record.recordId, { complete: true });
  await diskQueue.drain();
  assert.equal(
    fs.readFileSync(path.join(dir, "diagnostics", record.recordId, "stack.txt"), "utf8"),
    "stack"
  );
  const meta = JSON.parse(
    fs.readFileSync(path.join(dir, "diagnostics", record.recordId, "meta.json"), "utf8")
  );
  assert.equal(meta.state, DIAG_STATE.COMPLETE);
});

test("each instance gets exactly one exit reason and repeated notices stay idempotent", async () => {
  const { exits, token } = await wired();
  const first = exits.recordExit(token, {
    instanceId: "svc-old",
    epoch: 0,
    reason: "watchdog stall",
    code: 137,
  });
  assert.equal(first.duplicated, false);
  const second = exits.recordExit(token, {
    instanceId: "svc-old",
    epoch: 0,
    reason: "a different conflicting reason",
    code: 1,
  });
  assert.equal(second.duplicated, true);
  assert.equal(second.record.reason, "watchdog stall");
  exits.notify(first.record.key);
  exits.notify(first.record.key);
  assert.equal(exits.get("svc-old", 0).notificationCount, 2);
  assert.equal(exits.list().length, 1);
});

test("service-role tokens cannot write supervisor-owned diagnostics", async () => {
  const { coordinator, diagnostics } = await wired();
  const serviceToken = coordinator.mint(ROLE.SERVICE, "svc-new");
  assert.throws(
    () =>
      diagnostics.create(serviceToken, {
        incidentId: "inc-x",
        epoch: 1,
        instanceId: "svc",
        reason: "x",
      }),
    FencingError
  );
});
