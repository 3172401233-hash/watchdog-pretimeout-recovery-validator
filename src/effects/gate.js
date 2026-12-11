"use strict";

const { LruMap } = require("../bounded/lru-map");
const { FencingError } = require("../errors");
const { DEFAULT_LIMITS } = require("../constants");

class EffectGate {
  constructor(options = {}) {
    this.epochCoordinator = options.epochCoordinator;
    this.entryLimit = options.entryLimit ?? DEFAULT_LIMITS.effectEntries;
    this._committed = new LruMap(this.entryLimit, "effect-ids");
    this.blocked = 0;
    this.applied = 0;
    this.deduplicated = 0;
  }

  async submit(token, effectId, fn) {
    if (!this.epochCoordinator.isCurrent(token)) {
      this.blocked += 1;
      throw new FencingError("external side effect blocked by epoch fence", {
        tokenEpoch: token ? token.epoch : null,
        currentEpoch: this.epochCoordinator.epoch,
        effectId,
      });
    }
    const key = `${token.epoch}:${token.instanceId}:${effectId}`;
    const cached = this._committed.peek(key);
    if (cached) {
      this.deduplicated += 1;
      return { result: cached.result, duplicated: true };
    }
    const result = await fn();
    this._committed.set(key, { result, at: Date.now() });
    this.applied += 1;
    return { result, duplicated: false };
  }

  stats() {
    return {
      committed: this._committed.stats(),
      blocked: this.blocked,
      applied: this.applied,
      deduplicated: this.deduplicated,
    };
  }
}

module.exports = { EffectGate };
