"use strict";

const { AsyncMutex } = require("../bounded/async-mutex");
const { DuplicateRecoveryError, FencingError } = require("../errors");
const { ROLE, TIMING } = require("../constants");

class RecoverySupervisor {
  constructor({
    epochCoordinator,
    heartbeatStore,
    diagnosticStore,
    diagnosticHandler,
    exitLedger,
    hostWatchdog,
    instanceFactory,
    clock = Date.now,
  }) {
    this.epochCoordinator = epochCoordinator;
    this.heartbeatStore = heartbeatStore;
    this.diagnosticStore = diagnosticStore;
    this.diagnosticHandler = diagnosticHandler;
    this.exitLedger = exitLedger;
    this.hostWatchdog = hostWatchdog;
    this.instanceFactory = instanceFactory;
    this.clock = clock;
    this._recoveryLock = new AsyncMutex();
    this.liveInstance = null;
    this.retiredInstances = [];
    this.recoveryHistory = [];
    this.duplicatePretimeouts = 0;
    this.token = null;
  }

  bootstrap(instanceId) {
    this.token = this.epochCoordinator.mint(ROLE.SUPERVISOR, `supervisor-${instanceId}`);
    this.diagnosticStore.recoverOrphans();
    const instance = this._spawn(instanceId);
    this.liveInstance = instance;
    return instance;
  }

  _spawn(instanceId) {
    const instance = this.instanceFactory({
      instanceId,
      epochCoordinator: this.epochCoordinator,
      heartbeatStore: this.heartbeatStore,
      hostWatchdog: this.hostWatchdog,
    });
    instance.activate();
    return instance;
  }

  async handlePretimeout(event, { diagnosticChunks = [], newInstanceId } = {}) {
    const currentInstanceId = this.liveInstance ? this.liveInstance.instanceId : null;
    if (event.instanceId && currentInstanceId && event.instanceId !== currentInstanceId) {
      this.duplicatePretimeouts += 1;
      throw new DuplicateRecoveryError(
        "pretimeout came from a retired instance and cannot start another recovery",
        { retiredInstanceId: event.instanceId, currentInstanceId }
      );
    }
    if (this._recoveryLock.locked || this.epochCoordinator.status === "recovering") {
      this.duplicatePretimeouts += 1;
      const active = this.recoveryHistory.find((recovery) => recovery.status === "in-progress");
      throw new DuplicateRecoveryError("pretimeout arrived while a recovery generation is active", {
        activeRecoveryId: active ? active.recoveryId : null,
        duplicateOf: event.incidentId ?? null,
      });
    }
    this._recoveryPending = true;
    return this._recoveryLock.runExclusive(() =>
      this._runRecovery(event, diagnosticChunks, newInstanceId).finally(() => {
        this._recoveryPending = false;
      })
    );
  }

  async _runRecovery(event, diagnosticChunks, newInstanceId) {
    const startedAt = this.clock();
    const oldInstance = this.liveInstance;
    const incidentId = event.incidentId ?? `incident-${startedAt}`;
    let recovery;
    try {
      const { epoch, recoveryId } = await this.epochCoordinator.beginRecovery(incidentId);
      recovery = {
        recoveryId,
        incidentId,
        epoch,
        oldInstanceId: oldInstance ? oldInstance.instanceId : null,
        newInstanceId: newInstanceId ?? `svc-${epoch}`,
        status: "in-progress",
        startedAt,
        completedAt: null,
        takeoverMs: null,
      };
      this.recoveryHistory.push(recovery);
    } catch (err) {
      if (err instanceof DuplicateRecoveryError) {
        this.duplicatePretimeouts += 1;
      }
      throw err;
    }

    this.token = this.epochCoordinator.mint(ROLE.SUPERVISOR, `supervisor-${recovery.epoch}`);

    if (oldInstance && oldInstance.instanceId === recovery.oldInstanceId) {
      oldInstance.teardown();
      this.heartbeatStore.revokeLeasesForInstance(oldInstance.instanceId);
      this.heartbeatStore.revokeLeasesBelowEpoch(recovery.epoch);
      this.retiredInstances.push(oldInstance.instanceId);
    }

    const diagRecord = this.diagnosticStore.create(this.token, {
      incidentId,
      epoch: recovery.epoch,
      instanceId: recovery.oldInstanceId,
      reason: event.reason ?? "process watchdog pretimeout",
    });

    const exitEntry = this.exitLedger.recordExit(this.token, {
      instanceId: recovery.oldInstanceId,
      epoch: recovery.epoch - 1,
      reason: event.reason ?? "process watchdog pretimeout",
      code: event.code ?? null,
    });

    const diagnosticsDone = this.diagnosticHandler
      ? this.diagnosticHandler.save(this.token, diagRecord.recordId, diagnosticChunks)
      : Promise.resolve(
          this.diagnosticStore.finalize(this.token, diagRecord.recordId, { complete: true })
        );

    let diagnosticRecord;
    try {
      diagnosticRecord = await diagnosticsDone;
    } catch (err) {
      diagnosticRecord = this.diagnosticStore.finalize(this.token, diagRecord.recordId, {
        complete: false,
        incompleteReason: err.message,
      });
    }

    if (this.epochCoordinator.status !== "recovering") {
      this.diagnosticStore.markInterruptedByEpoch(diagRecord.recordId, this.epochCoordinator.epoch);
      throw new FencingError("recovery generation changed while diagnostics were being saved");
    }

    const replacement = this._spawn(recovery.newInstanceId);
    this.liveInstance = replacement;

    await this.epochCoordinator.completeRecovery();

    this.exitLedger.notify(exitEntry.record.key);

    recovery.status = "complete";
    recovery.completedAt = this.clock();
    recovery.takeoverMs = recovery.completedAt - startedAt;
    recovery.diagnosticState = diagnosticRecord.state;
    recovery.diagnosticRecordId = diagnosticRecord.recordId;

    if (recovery.takeoverMs > TIMING.takeoverBudgetMs) {
      recovery.takeoverBudgetBreached = true;
    }

    return {
      recovery,
      diagnosticRecord,
      liveInstance: replacement,
      exitRecord: exitEntry.record,
      exitDuplicated: exitEntry.duplicated,
    };
  }

  activeRecoveries() {
    if (this._recoveryPending || this.epochCoordinator.status === "recovering") {
      const inProgress = this.recoveryHistory.filter((recovery) => recovery.status === "in-progress");
      return inProgress.length > 0 ? inProgress : [{ status: "in-progress" }];
    }
    return this.recoveryHistory.filter((recovery) => recovery.status === "in-progress");
  }

  stats() {
    return {
      liveInstanceId: this.liveInstance ? this.liveInstance.instanceId : null,
      retiredInstances: this.retiredInstances.slice(),
      recoveries: this.recoveryHistory.length,
      activeRecoveries: this.activeRecoveries().length,
      duplicatePretimeouts: this.duplicatePretimeouts,
    };
  }
}

module.exports = { RecoverySupervisor };
