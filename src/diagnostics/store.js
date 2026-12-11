"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { LruMap } = require("../bounded/lru-map");
const { LimitExceededError } = require("../errors");
const { DEFAULT_LIMITS, DIAG_STATE, ROLE } = require("../constants");

class DiagnosticStore {
  constructor(options = {}) {
    this.dir = options.dir;
    this.epochCoordinator = options.epochCoordinator;
    this.diskQueue = options.diskQueue;
    this.recordLimit = options.recordLimit ?? DEFAULT_LIMITS.diagnosticRecords;
    this._records = new LruMap(this.recordLimit, "diagnostic-records");
    if (this.dir) fs.mkdirSync(path.join(this.dir, "diagnostics"), { recursive: true });
  }

  _recordPath(recordId) {
    return path.join(this.dir, "diagnostics", recordId);
  }

  create(supervisorToken, { incidentId, epoch, instanceId, reason }) {
    this.epochCoordinator.verify(supervisorToken, ROLE.SUPERVISOR, "diagnostics");
    const recordId = `diag-e${epoch}-${incidentId}`;
    if (this._records.has(recordId)) {
      return this._records.get(recordId);
    }
    if (this._records.size >= this.recordLimit) {
      throw new LimitExceededError("diagnostic record bound reached", {
        capacity: this.recordLimit,
      });
    }
    const record = {
      recordId,
      incidentId,
      epoch,
      failedInstanceId: instanceId,
      reason,
      state: DIAG_STATE.WRITING,
      chunks: [],
      createdAt: Date.now(),
      finalizedAt: null,
      incompleteReason: null,
    };
    this._records.set(recordId, record);
    if (this.dir) {
      fs.mkdirSync(this._recordPath(recordId), { recursive: true });
      this._writeMeta(record);
    }
    return record;
  }

  async appendChunk(supervisorToken, recordId, chunkName, data) {
    this.epochCoordinator.verify(supervisorToken, ROLE.SUPERVISOR, "diagnostics");
    const record = this._requireRecord(recordId);
    if (record.state !== DIAG_STATE.WRITING) {
      const err = new Error(`diagnostic record is ${record.state} and cannot be modified`);
      err.code = "DIAGNOSTIC_IMMUTABLE";
      err.recordId = recordId;
      err.state = record.state;
      throw err;
    }
    const chunk = { name: chunkName, bytes: Buffer.byteLength(data), at: Date.now() };
    record.chunks.push(chunk);
    if (this.dir) {
      const target = path.join(this._recordPath(recordId), chunkName);
      if (this.diskQueue) {
        return this.diskQueue.writeAtomic(target, data).then(() => chunk);
      }
      fs.writeFileSync(target, data);
    }
    return Promise.resolve(chunk);
  }

  finalize(supervisorToken, recordId, { complete, incompleteReason = null } = {}) {
    this.epochCoordinator.verify(supervisorToken, ROLE.SUPERVISOR, "diagnostics");
    const record = this._requireRecord(recordId);
    if (record.state !== DIAG_STATE.WRITING) {
      return record;
    }
    record.state = complete ? DIAG_STATE.COMPLETE : DIAG_STATE.INCOMPLETE;
    record.incompleteReason = complete ? null : incompleteReason ?? "diagnostic save interrupted";
    record.finalizedAt = Date.now();
    if (this.dir) this._writeMeta(record);
    return record;
  }

  markInterruptedByEpoch(recordId, newEpoch) {
    const record = this._records.peek(recordId);
    if (!record || record.state !== DIAG_STATE.WRITING) return record;
    record.state = DIAG_STATE.INCOMPLETE;
    record.incompleteReason = `interrupted when recovery advanced to epoch ${newEpoch}`;
    record.finalizedAt = Date.now();
    if (this.dir) this._writeMeta(record);
    return record;
  }

  recoverOrphans() {
    if (!this.dir) return [];
    const root = path.join(this.dir, "diagnostics");
    if (!fs.existsSync(root)) return [];
    const recovered = [];
    for (const name of fs.readdirSync(root)) {
      const record = this._records.peek(this._idFromDir(name));
      if (record && record.state === DIAG_STATE.WRITING) {
        record.state = DIAG_STATE.INCOMPLETE;
        record.incompleteReason = "orphaned by supervisor restart";
        record.finalizedAt = Date.now();
        this._writeMeta(record);
        recovered.push(record.recordId);
      }
    }
    return recovered;
  }

  _idFromDir(dirName) {
    return dirName;
  }

  get(recordId) {
    return this._records.peek(recordId);
  }

  list() {
    return this._records.values();
  }

  _requireRecord(recordId) {
    const record = this._records.peek(recordId);
    if (!record) {
      const err = new Error(`unknown diagnostic record ${recordId}`);
      err.code = "UNKNOWN_DIAGNOSTIC";
      throw err;
    }
    return record;
  }

  _writeMeta(record) {
    const target = path.join(this._recordPath(record.recordId), "meta.json");
    if (this.diskQueue) {
      return this.diskQueue.writeAtomic(target, JSON.stringify(record, null, 2));
    }
    fs.writeFileSync(target, JSON.stringify(record, null, 2));
    return Promise.resolve(target);
  }

  stats() {
    return {
      records: this._records.stats(),
      byState: this.list().reduce((acc, record) => {
        acc[record.state] = (acc[record.state] ?? 0) + 1;
        return acc;
      }, {}),
    };
  }
}

module.exports = { DiagnosticStore };
