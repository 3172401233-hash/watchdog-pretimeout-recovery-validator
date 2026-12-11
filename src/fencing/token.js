"use strict";

const { FencingError } = require("../errors");

class FencingToken {
  constructor(epoch, role, instanceId, options = {}) {
    this.epoch = epoch;
    this.role = role;
    this.instanceId = instanceId;
    this.issuedAt = options.issuedAt ?? Date.now();
    this.revoked = false;
    Object.freeze(this);
  }

  requireEpoch(currentEpoch, resourceName = "resource") {
    if (this.revoked || this.epoch !== currentEpoch) {
      throw new FencingError(
        `stale token rejected by ${resourceName}`,
        { tokenEpoch: this.epoch, currentEpoch, role: this.role, instanceId: this.instanceId }
      );
    }
    return true;
  }

  requireRole(role, resourceName = "resource") {
    if (this.role !== role) {
      throw new FencingError(
        `role ${this.role} is not allowed to write ${resourceName}`,
        { requiredRole: role, actualRole: this.role, instanceId: this.instanceId }
      );
    }
    return true;
  }

  verify(currentEpoch, role, resourceName) {
    this.requireEpoch(currentEpoch, resourceName);
    if (role !== undefined) this.requireRole(role, resourceName);
    return true;
  }

  toString() {
    return `FencingToken(epoch=${this.epoch}, role=${this.role}, instance=${this.instanceId})`;
  }
}

module.exports = { FencingToken };
