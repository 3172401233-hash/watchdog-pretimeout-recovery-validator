"use strict";

const { RecoverySystem, DIAG_STATE } = require("../src");

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  const system = new RecoverySystem({});
  const oldInstance = system.start("svc-old");
  console.log("live instance:", oldInstance.instanceId, "epoch:", oldInstance.token.epoch);

  await sleep(150);
  const rogue = system.attachRogueSidecar(oldInstance);
  console.log("rogue sidecar attached for", oldInstance.instanceId);
  await sleep(150);

  console.log("forcing process watchdog pretimeout...");
  const recoveryPromise = system.recover(oldInstance, {
    diagnosticChunks: [
      { name: "stack.txt", data: "stalled stack\n", delayMs: 20 },
      { name: "state.json", data: JSON.stringify({ stalled: true }) },
    ],
  });
  await sleep(5);
  try {
    await system.supervisor.handlePretimeout(
      { incidentId: "duplicate", instanceId: "svc-old", at: Date.now() },
      { newInstanceId: "should-not-exist" }
    );
  } catch (err) {
    console.log("duplicate pretimeout rejected:", err.code);
  }
  await recoveryPromise;

  await sleep(300);
  const live = system.supervisor.liveInstance;
  console.log("new live instance:", live.instanceId, "epoch:", live.token.epoch);
  console.log("old instance active:", oldInstance.active, "torn down:", oldInstance.tornDown);
  console.log("rogue sidecar stopped:", rogue.sidecar.stopped, "last error:", rogue.sidecar.lastError.code);
  console.log(
    "diagnostics:",
    system.diagnosticStore.list().map((record) => ({
      id: record.recordId,
      state: record.state,
      chunks: record.chunks.length,
    }))
  );
  console.log("exit records:", system.exitLedger.list());
  console.log("current heartbeats:", system.heartbeatStore.current().map((h) => h.instanceId));
  console.log("host watchdog expired:", system.hostWatchdog.expired);
  console.log("memory bounded:", system.assertMemoryBounded().ok);

  await system.shutdown();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
