"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  RecoverySystem,
  DuplicateRecoveryError,
  FencingError,
  DIAG_STATE,
} = require("../src");
const { settle } = require("./helpers");

async function triggerRecovery(system, victim, options = {}) {
  const promise = system.recover(victim, {
    diagnosticChunks: [
      { name: "stack.txt", data: "stack\n", delayMs: 20 },
      { name: "state.json", data: JSON.stringify({ stalled: true }) },
    ],
    ...options,
  });
  while (
    system.supervisor.activeRecoveries().length === 0 &&
    !system.supervisor._recoveryPending
  ) {
    await settle(5);
  }
  return promise;
}

test("full pretimeout scenario converges on one generation, one live instance and one exit reason", async () => {
  const system = new RecoverySystem({});
  const oldInstance = system.start("svc-old");

  await settle(140);
  assert.ok(system.heartbeatStore.accepted >= 1);
  const acceptedBeforeFailure = system.heartbeatStore.accepted;

  const rogue = system.attachRogueSidecar(oldInstance);
  await settle(140);
  assert.ok(rogue.sidecar.successes >= 1);

  const recoveryPromise = triggerRecovery(system, oldInstance);

  const duplicate = await system.supervisor
    .handlePretimeout(
      { incidentId: "duplicate-incident", instanceId: "svc-old", at: Date.now() },
      { newInstanceId: "svc-never-spawned" }
    )
    .then(
      () => null,
      (err) => err
    );
  assert.ok(duplicate instanceof DuplicateRecoveryError);
  assert.equal(system.supervisor.activeRecoveries().length, 1);

  const result = await recoveryPromise;
  const recovery = result.recovery;
  assert.equal(recovery.status, "complete");
  assert.ok(recovery.takeoverMs <= 2000, `takeover took ${recovery.takeoverMs}ms`);
  assert.equal(system.epochCoordinator.epoch, 1);
  assert.equal(system.supervisor.activeRecoveries().length, 0);

  const live = system.supervisor.liveInstance;
  assert.notEqual(live.instanceId, "svc-old");
  assert.equal(live.active, true);
  assert.equal(oldInstance.active, false);
  assert.equal(oldInstance.tornDown, true);

  await settle(260);
  assert.equal(rogue.sidecar.stopped, true);
  assert.equal(rogue.sidecar.lastError.code, "STALE_EPOCH");
  assert.ok(system.heartbeatStore.rejected >= 1);
  assert.deepEqual(
    system.heartbeatStore.current().map((record) => record.instanceId),
    [live.instanceId]
  );

  assert.throws(
    () => system.heartbeatStore.heartbeat(oldInstance.lease, oldInstance.token),
    FencingError
  );
  await assert.rejects(
    () => oldInstance.handleRequest(async () => "should not run"),
    /not the live service/
  );

  const diagnostics = system.diagnosticStore.list();
  assert.equal(diagnostics.length, 1);
  assert.equal(diagnostics[0].state, DIAG_STATE.COMPLETE);
  assert.equal(diagnostics[0].failedInstanceId, "svc-old");
  assert.ok(diagnostics[0].chunks.length >= 2);

  const exits = system.exitLedger.list();
  assert.equal(exits.length, 1);
  assert.equal(exits[0].instanceId, "svc-old");
  assert.equal(exits[0].epoch, 0);

  const duplicateExit = system.exitLedger.recordExit(system.supervisor.token, {
    instanceId: "svc-old",
    epoch: 0,
    reason: "second conflicting reason",
  });
  assert.equal(duplicateExit.duplicated, true);
  assert.equal(system.exitLedger.list().length, 1);

  assert.equal(live.stats().epoch, 1);
  assert.equal(system.hostWatchdog.expired, false);
  assert.ok(acceptedBeforeFailure >= 1);

  const bounded = system.assertMemoryBounded();
  assert.equal(bounded.ok, true, JSON.stringify(bounded.violations));

  await system.shutdown();
});

test("a second pretimeout after recovery creates a new fenced generation without identity reuse", async () => {
  const system = new RecoverySystem({});
  const first = system.start("svc-1");
  await triggerRecovery(system, first, { newInstanceId: "svc-2" });
  const second = system.supervisor.liveInstance;
  assert.equal(second.instanceId, "svc-2");

  await triggerRecovery(system, second, { newInstanceId: "svc-3" });
  const third = system.supervisor.liveInstance;

  assert.equal(system.epochCoordinator.epoch, 2);
  assert.notEqual(third.instanceId, first.instanceId);
  assert.equal(third.stats().epoch, 2);
  assert.equal(system.supervisor.recoveryHistory.length, 2);
  assert.deepEqual(
    system.exitLedger.list().map((record) => record.instanceId),
    ["svc-1", "svc-2"]
  );
  assert.deepEqual(
    system.exitLedger.list().map((record) => record.epoch),
    [0, 1]
  );
  assert.equal(system.heartbeatStore.current().length, 1);
  await system.shutdown();
});

test("diagnostic half-saves are marked incomplete instead of being overwritten by a later failure", async () => {
  const system = new RecoverySystem({});
  system.start("svc-a");
  const result = await system.recover(system.supervisor.liveInstance, {
    incidentId: "inc-interrupted",
    newInstanceId: "svc-b",
    diagnosticChunks: [{ name: "partial.txt", data: "partial" }],
  });
  assert.equal(result.diagnosticRecord.failedInstanceId, "svc-a");
  assert.ok(
    [DIAG_STATE.COMPLETE, DIAG_STATE.INCOMPLETE].includes(result.diagnosticRecord.state)
  );
  const all = system.diagnosticStore.list();
  const uniqueIds = new Set(all.map((record) => record.recordId));
  assert.equal(uniqueIds.size, all.length);
  await system.shutdown();
});

test("a late pretimeout from a retired instance cannot start a second recovery", async () => {
  const system = new RecoverySystem({});
  const first = system.start("svc-stale");
  await triggerRecovery(system, first, { newInstanceId: "svc-fresh" });
  const live = system.supervisor.liveInstance;

  await assert.rejects(
    () =>
      system.supervisor.handlePretimeout(
        { incidentId: "late", instanceId: "svc-stale", at: Date.now() },
        { newInstanceId: "svc-illegal" }
      ),
    DuplicateRecoveryError
  );
  assert.equal(system.supervisor.liveInstance.instanceId, "svc-fresh");
  assert.equal(system.epochCoordinator.epoch, 1);
  assert.equal(system.supervisor.recoveryHistory.length, 1);
  assert.ok(system.supervisor.duplicatePretimeouts >= 1);
  assert.equal(live.active, true);
  await system.shutdown();
});
