"use strict";

const { FencingError } = require("../errors");
const { ROLE } = require("../constants");

class HeartbeatPumper {
  constructor({ name, heartbeatStore, epochCoordinator, hostWatchdog, intervalMs = 100 }) {
    this.name = name;
    this.heartbeatStore = heartbeatStore;
    this.epochCoordinator = epochCoordinator;
    this.hostWatchdog = hostWatchdog;
    this.intervalMs = intervalMs;
    this._timer = null;
    this.stopped = false;
    this.lastError = null;
    this.successes = 0;
    this.failures = 0;
  }

  startForService(instance) {
    this.token = instance.token;
    this.lease = instance.lease;
    this.role = ROLE.SERVICE;
    this._schedule();
    this.pump();
    return this;
  }

  startAsSidecar(token, lease, targetInstanceId) {
    this.token = token;
    this.lease = lease;
    this.role = ROLE.SIDECAR;
    this.targetInstanceId = targetInstanceId;
    this._schedule();
    this.pump();
    return this;
  }

  _schedule() {
    if (this._timer) clearInterval(this._timer);
    this._timer = setInterval(() => this.pump(), this.intervalMs);
    if (typeof this._timer.unref === "function") this._timer.unref();
  }

  pump() {
    if (this.stopped) return { ok: false, stopped: true };
    try {
      const result = this.heartbeatStore.heartbeat(this.lease, this.token, {
        pumper: this.name,
      });
      if (result && typeof result.then === "function") {
        return result.then(
          (record) => {
            if (this.hostWatchdog) this.hostWatchdog.pet();
            this.successes += 1;
            return { ok: true, record };
          },
          (err) => this._recordFailure(err)
        );
      }
      if (this.hostWatchdog) this.hostWatchdog.pet();
      this.successes += 1;
      return { ok: true, record: result };
    } catch (err) {
      return this._recordFailure(err);
    }
  }

  _recordFailure(err) {
    this.failures += 1;
    this.lastError = err;
    if (err instanceof FencingError) {
      this.stop();
    }
    return { ok: false, error: err };
  }

  stop() {
    this.stopped = true;
    if (this._timer) {
      clearInterval(this._timer);
      this._timer = null;
    }
    if (this.lease) this.lease.revoked = true;
  }

  stats() {
    return {
      name: this.name,
      role: this.role,
      stopped: this.stopped,
      successes: this.successes,
      failures: this.failures,
      lastErrorCode: this.lastError ? this.lastError.code : null,
    };
  }
}

module.exports = { HeartbeatPumper };
