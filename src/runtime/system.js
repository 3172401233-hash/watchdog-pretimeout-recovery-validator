"use strict";

const path = require("node:path");
const { EpochCoordinator } = require("../fencing/epoch");
const { HeartbeatStore } = require("../heartbeat/store");
const { DiagnosticStore } = require("../diagnostics/store");
const { DiagnosticHandler } = require("../diagnostics/handler");
const { ExitLedger } = require("../exit/ledger");
const { EffectGate } = require("../effects/gate");
const { BoundedDiskQueue } = require("../bounded/disk-queue");
const { ProcessWatchdog } = require("../watchdog/process-watchdog");
const { HostWatchdog } = require("../watchdog/host-watchdog");
const { ServiceInstance } = require("../service/instance");
const { HeartbeatPumper } = require("../service/heartbeat-pumper");
const { RecoverySupervisor } = require("../supervisor/supervisor");
const { MemoryStatsAggregator } = require("../stats");
const { ROLE, TIMING, DEFAULT_LIMITS } = require("../constants");

class RecoverySystem {
  constructor(options = {}) {
    this.baseDir = options.baseDir ?? null;
    const dir = this.baseDir;
    this.epochCoordinator = new EpochCoordinator({
      dir: dir ? path.join(dir, "epoch") : undefined,
      tokensPerEpoch: options.tokensPerEpoch,
    });
    this.diskQueue = new BoundedDiskQueue({
      dir: dir ? path.join(dir, "spool") : undefined,
      capacity: options.limits?.pendingDiskWrites ?? DEFAULT_LIMITS.pendingDiskWrites,
    });
    this.heartbeatStore = new HeartbeatStore({
      dir: dir ? path.join(dir, "heartbeat") : undefined,
      epochCoordinator: this.epochCoordinator,
      slotLimit: options.limits?.heartbeatSlots,
      eventLimit: options.limits?.staleHeartbeatEvents,
    });
    this.diagnosticStore = new DiagnosticStore({
      dir,
      epochCoordinator: this.epochCoordinator,
      diskQueue: this.diskQueue,
      recordLimit: options.limits?.diagnosticRecords,
    });
    this.diagnosticHandler = new DiagnosticHandler({
      diagnosticStore: this.diagnosticStore,
      diskQueue: this.diskQueue,
      saveDurationMs: options.saveDurationMs,
    });
    this.exitLedger = new ExitLedger({
      dir,
      epochCoordinator: this.epochCoordinator,
      recordLimit: options.limits?.exitRecords,
    });
    this.effectGate = new EffectGate({
      epochCoordinator: this.epochCoordinator,
      entryLimit: options.limits?.effectEntries,
    });
    this.hostWatchdog = new HostWatchdog({
      timeoutMs: options.hostWatchdogMs ?? TIMING.hostWatchdogMs,
      onHardExpiry: (event) => this._onHostExpiry(event),
    });
    this.supervisor = new RecoverySupervisor({
      epochCoordinator: this.epochCoordinator,
      heartbeatStore: this.heartbeatStore,
      diagnosticStore: this.diagnosticStore,
      diagnosticHandler: this.diagnosticHandler,
      exitLedger: this.exitLedger,
      hostWatchdog: this.hostWatchdog,
      instanceFactory: (deps) =>
        new ServiceInstance({ ...deps, effectGate: this.effectGate }),
    });
    this.processWatchdogs = new Map();
    this.pumpers = new Map();
    this.sidecars = [];
    this.hostExpiries = [];
    this.statsAggregator = new MemoryStatsAggregator({
      epoch: this.epochCoordinator,
      heartbeat: this.heartbeatStore,
      diagnostics: this.diagnosticStore,
      exit: this.exitLedger,
      effects: this.effectGate,
      diskQueue: this.diskQueue,
      supervisor: this.supervisor,
    });
  }

  start(initialInstanceId = "svc-1") {
    this.hostWatchdog.start();
    const instance = this.supervisor.bootstrap(initialInstanceId);
    this._armInstance(instance);
    return instance;
  }

  _armInstance(instance) {
    const watchdog = new ProcessWatchdog({
      instanceId: instance.instanceId,
      timeoutMs: TIMING.processWatchdogMs,
      pretimeoutMs: TIMING.pretimeoutGraceMs,
      onPretimeout: (event) => this._onPretimeout(event),
    });
    watchdog.start();
    this.processWatchdogs.set(instance.instanceId, watchdog);

    const pumper = new HeartbeatPumper({
      name: `pumper-${instance.instanceId}`,
      heartbeatStore: this.heartbeatStore,
      epochCoordinator: this.epochCoordinator,
      hostWatchdog: this.hostWatchdog,
      intervalMs: TIMING.heartbeatIntervalMs,
    });
    pumper.startForService(instance);
    this.pumpers.set(instance.instanceId, pumper);
  }

  attachRogueSidecar(instance) {
    const token = this.epochCoordinator.mint(ROLE.SIDECAR, `sidecar-${instance.instanceId}`);
    const lease = this.heartbeatStore.grantLease(token);
    const sidecar = new HeartbeatPumper({
      name: `sidecar-${instance.instanceId}`,
      heartbeatStore: this.heartbeatStore,
      epochCoordinator: this.epochCoordinator,
      hostWatchdog: this.hostWatchdog,
      intervalMs: TIMING.heartbeatIntervalMs,
    });
    sidecar.startAsSidecar(token, lease, instance.instanceId);
    this.sidecars.push(sidecar);
    return { token, lease, sidecar };
  }

  stall(instance = this.supervisor.liveInstance) {
    const watchdog = this.processWatchdogs.get(instance.instanceId);
    if (watchdog) watchdog.forcePretimeout();
    return watchdog;
  }

  async recover(instance, options = {}) {
    const event = {
      incidentId: options.incidentId ?? `incident-${instance.instanceId}-${Date.now()}`,
      instanceId: instance.instanceId,
      reason: options.reason ?? "process watchdog pretimeout",
      at: Date.now(),
    };
    const result = await this.supervisor.handlePretimeout(event, options);
    this._retireWatchdog(instance.instanceId);
    this._armInstance(result.liveInstance);
    return result;
  }

  async _onPretimeout(event) {
    const incidentId = `incident-${event.instanceId}-${event.at}`;
    try {
      const result = await this.supervisor.handlePretimeout(
        { ...event, incidentId },
        {
          diagnosticChunks: [
            { name: "stack.txt", data: `stalled at ${event.at}\n`, delayMs: 20 },
            { name: "state.json", data: JSON.stringify({ stalledFor: event.stalledFor }) },
          ],
        }
      );
      this._retireWatchdog(event.instanceId);
      this._armInstance(result.liveInstance);
      return result;
    } catch (err) {
      if (err.code === "DUPLICATE_RECOVERY") {
        return { duplicated: true, error: err };
      }
      throw err;
    }
  }

  _retireWatchdog(instanceId) {
    const watchdog = this.processWatchdogs.get(instanceId);
    if (watchdog) {
      watchdog.stop();
      this.processWatchdogs.delete(instanceId);
    }
    const pumper = this.pumpers.get(instanceId);
    if (pumper) {
      pumper.stop();
      this.pumpers.delete(instanceId);
    }
  }

  _onHostExpiry(event) {
    this.hostExpiries.push(event);
  }

  async shutdown() {
    for (const watchdog of this.processWatchdogs.values()) watchdog.stop();
    for (const pumper of this.pumpers.values()) pumper.stop();
    for (const sidecar of this.sidecars) sidecar.stop();
    this.hostWatchdog.stop();
    if (this.supervisor.liveInstance) this.supervisor.liveInstance.teardown();
    await this.diskQueue.drain();
  }

  stats() {
    return this.statsAggregator.collect();
  }

  assertMemoryBounded() {
    return this.statsAggregator.assertBounded();
  }
}

module.exports = { RecoverySystem };
