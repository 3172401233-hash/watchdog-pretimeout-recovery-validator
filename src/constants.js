"use strict";

const DEFAULT_LIMITS = Object.freeze({
  heartbeatSlots: 8,
  staleHeartbeatEvents: 64,
  diagnosticRecords: 32,
  exitRecords: 32,
  effectEntries: 64,
  pendingDiskWrites: 128,
  tokensPerEpoch: 16,
  recoveryNotifications: 16,
});

const TIMING = Object.freeze({
  processWatchdogMs: 1000,
  pretimeoutGraceMs: 200,
  hostWatchdogMs: 5000,
  heartbeatIntervalMs: 100,
  takeoverBudgetMs: 2000,
});

const DIAG_STATE = Object.freeze({
  WRITING: "writing",
  COMPLETE: "complete",
  INCOMPLETE: "incomplete",
});

const ROLE = Object.freeze({
  SERVICE: "service",
  SIDECAR: "sidecar",
  SUPERVISOR: "supervisor",
});

module.exports = { DEFAULT_LIMITS, TIMING, DIAG_STATE, ROLE };
