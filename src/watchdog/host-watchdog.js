"use strict";

const { TIMING } = require("../constants");

class HostWatchdog {
  constructor({
    timeoutMs = TIMING.hostWatchdogMs,
    onHardExpiry,
    clock = Date.now,
  }) {
    this.timeoutMs = timeoutMs;
    this.onHardExpiry = onHardExpiry;
    this.clock = clock;
    this._lastPet = clock();
    this._timer = null;
    this.expired = false;
  }

  start(tickMs = 50) {
    if (this._timer) return;
    this._timer = setInterval(() => {
      if (this.expired) return;
      if (this.clock() - this._lastPet >= this.timeoutMs) {
        this.expired = true;
        this.onHardExpiry({ at: this.clock(), timeoutMs: this.timeoutMs });
      }
    }, tickMs);
    if (typeof this._timer.unref === "function") this._timer.unref();
  }

  pet() {
    if (this.expired) return false;
    this._lastPet = this.clock();
    return true;
  }

  remaining() {
    return Math.max(0, this.timeoutMs - (this.clock() - this._lastPet));
  }

  stop() {
    if (this._timer) clearInterval(this._timer);
    this._timer = null;
  }

  stats() {
    return { timeoutMs: this.timeoutMs, remainingMs: this.remaining(), expired: this.expired };
  }
}

module.exports = { HostWatchdog };
