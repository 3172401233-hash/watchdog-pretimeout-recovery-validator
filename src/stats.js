"use strict";

const { DEFAULT_LIMITS } = require("./constants");

class MemoryStatsAggregator {
  constructor(components) {
    this.components = components;
  }

  collect() {
    const stats = {};
    for (const [name, component] of Object.entries(this.components)) {
      if (component && typeof component.stats === "function") {
        stats[name] = component.stats();
      }
    }
    return stats;
  }

  assertBounded() {
    const stats = this.collect();
    const violations = [];
    const checks = [
      ["heartbeat.slots", stats.heartbeat && stats.heartbeat.slots, DEFAULT_LIMITS.heartbeatSlots],
      ["heartbeat.staleEvents", stats.heartbeat && stats.heartbeat.staleEvents, DEFAULT_LIMITS.staleHeartbeatEvents],
      ["diagnostics.records", stats.diagnostics && stats.diagnostics.records, DEFAULT_LIMITS.diagnosticRecords],
      ["exit.records", stats.exit && stats.exit.records, DEFAULT_LIMITS.exitRecords],
      ["effects.committed", stats.effects && stats.effects.committed, DEFAULT_LIMITS.effectEntries],
      ["diskQueue", stats.diskQueue, DEFAULT_LIMITS.pendingDiskWrites],
    ];
    for (const [label, value, capacity] of checks) {
      if (!value) continue;
      const size = value.size ?? value.pending;
      if (size > capacity) {
        violations.push({ label, size, capacity });
      }
    }
    return { ok: violations.length === 0, violations, stats };
  }
}

module.exports = { MemoryStatsAggregator };
