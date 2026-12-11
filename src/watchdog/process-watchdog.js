"use strict";

const { TIMING } = require("../constants");

class ProcessWatchdog {
  constructor({
    instanceId,
    timeoutMs = TIMING.processWatchdogMs,
    pretimeoutMs = TIMING.pretimeoutGraceMs,
    onPretimeout,
    clock = Date.now,
  }) {
    this.instanceId = instanceId;
    this.timeoutMs = timeoutMs;
    this.pretimeoutMs = pretimeoutMs;
    this.onPretimeout = onPretimeout;
    this.clock = clock;
    this._lastPet = clock();
    this._timer = null;
    this._pretimeoutFired = false;
    this.stopped = false;
  }

  get pretimeoutFired() {
    return this._pretimeoutFired;
  }

  start(tickMs = 25) {
    if (this._timer) return;
    this._timer = setInterval(() => this._tick(), tickMs);
    if (typeof this._timer.unref === "function") this._timer.unref();
  }

  pet() {
    if (this.stopped) return false;
    this._lastPet = this.clock();
    return true;
  }

  _tick() {
    if (this.stopped) return;
    const stalledFor = this.clock() - this._lastPet;
    if (!this._pretimeoutFired && stalledFor >= this.timeoutMs - this.pretimeoutMs) {
      this._pretimeoutFired = true;
      this.onPretimeout({
        instanceId: this.instanceId,
        stalledFor,
        at: this.clock(),
      });
    }
  }

  forcePretimeout() {
    if (this._pretimeoutFired || this.stopped) return false;
    this._pretimeoutFired = true;
    this.onPretimeout({
      instanceId: this.instanceId,
      stalledFor: this.timeoutMs,
      at: this.clock(),
      forced: true,
    });
    return true;
  }

  stop() {
    this.stopped = true;
    if (this._timer) {
      clearInterval(this._timer);
      this._timer = null;
    }
  }

  stats() {
    return {
      instanceId: this.instanceId,
      timeoutMs: this.timeoutMs,
      pretimeoutMs: this.pretimeoutMs,
      pretimeoutFired: this._pretimeoutFired,
      stopped: this.stopped,
      stalledFor: this.clock() - this._lastPet,
    };
  }
}

module.exports = { ProcessWatchdog };
