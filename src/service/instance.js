"use strict";

const { ROLE } = require("../constants");

class ServiceInstance {
  constructor({
    instanceId,
    epochCoordinator,
    heartbeatStore,
    effectGate,
    hostWatchdog,
  }) {
    this.instanceId = instanceId;
    this.epochCoordinator = epochCoordinator;
    this.heartbeatStore = heartbeatStore;
    this.effectGate = effectGate;
    this.hostWatchdog = hostWatchdog;
    this.token = null;
    this.lease = null;
    this.active = false;
    this.tornDown = false;
    this.requestsServed = 0;
  }

  activate() {
    if (this.tornDown) {
      const err = new Error("instance has been torn down and cannot be reactivated");
      err.code = "INSTANCE_TORN_DOWN";
      throw err;
    }
    this.token = this.epochCoordinator.mint(ROLE.SERVICE, this.instanceId);
    this.lease = this.heartbeatStore.grantLease(this.token);
    this.active = true;
    return { token: this.token, lease: this.lease };
  }

  emitHeartbeat(payload) {
    if (!this.active || this.tornDown) return null;
    const record = this.heartbeatStore.heartbeat(this.lease, this.token, payload);
    if (this.hostWatchdog) this.hostWatchdog.pet();
    return record;
  }

  async handleRequest(work) {
    if (!this.active || this.tornDown) {
      const err = new Error("instance is not the live service");
      err.code = "NOT_LIVE";
      throw err;
    }
    const result = await this.effectGate.submit(this.token, `req-${this.requestsServed}`, work);
    this.requestsServed += 1;
    return result;
  }

  teardown() {
    if (this.tornDown) return;
    this.tornDown = true;
    this.active = false;
    if (this.lease) this.lease.revoked = true;
    this.heartbeatStore.revokeLeasesForInstance(this.instanceId);
  }

  stats() {
    return {
      instanceId: this.instanceId,
      epoch: this.token ? this.token.epoch : null,
      active: this.active,
      tornDown: this.tornDown,
      requestsServed: this.requestsServed,
    };
  }
}

module.exports = { ServiceInstance };
