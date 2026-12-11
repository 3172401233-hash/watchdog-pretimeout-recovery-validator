"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { LruMap } = require("../bounded/lru-map");
const { LimitExceededError } = require("../errors");
const { DEFAULT_LIMITS, ROLE } = require("../constants");

class ExitLedger {
  constructor(options = {}) {
    this.dir = options.dir;
    this.epochCoordinator = options.epochCoordinator;
    this.recordLimit = options.recordLimit ?? DEFAULT_LIMITS.exitRecords;
    this._records = new LruMap(this.recordLimit, "exit-records");
    if (this.dir) fs.mkdirSync(path.join(this.dir, "exits"), { recursive: true });
  }

  recordExit(supervisorToken, { instanceId, epoch, reason, code, at = Date.now() }) {
    this.epochCoordinator.verify(supervisorToken, ROLE.SUPERVISOR, "exit-ledger");
    const key = `${epoch}:${instanceId}`;
    const existing = this._records.peek(key);
    if (existing) {
      return { record: existing, duplicated: true };
    }
    if (this._records.size >= this.recordLimit) {
      throw new LimitExceededError("exit record bound reached", { capacity: this.recordLimit });
    }
    const record = {
      key,
      instanceId,
      epoch,
      reason,
      code: code ?? null,
      at,
      notificationCount: 0,
    };
    this._records.set(key, record);
    if (this.dir) this._persist(record);
    return { record, duplicated: false };
  }

  notify(recordKey) {
    const record = this._records.peek(recordKey);
    if (!record) {
      const err = new Error(`unknown exit record ${recordKey}`);
      err.code = "UNKNOWN_EXIT";
      throw err;
    }
    record.notificationCount += 1;
    if (this.dir) this._persist(record);
    return record;
  }

  get(instanceId, epoch) {
    return this._records.peek(`${epoch}:${instanceId}`);
  }

  list() {
    return this._records.values();
  }

  _persist(record) {
    const target = path.join(this.dir, "exits", `${record.key.replace(/[^a-zA-Z0-9:_-]/g, "_")}.json`);
    fs.writeFileSync(target, JSON.stringify(record, null, 2));
  }

  stats() {
    return { records: this._records.stats() };
  }
}

module.exports = { ExitLedger };
