"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { LruMap, BoundedRing } = require("../bounded/lru-map");
const { CrossProcessLock } = require("./file-lock");
const { FencingError, LimitExceededError } = require("../errors");
const { DEFAULT_LIMITS, ROLE } = require("../constants");

class HeartbeatStore {
  constructor(options = {}) {
    this.dir = options.dir;
    this.epochCoordinator = options.epochCoordinator;
    this.slotLimit = options.slotLimit ?? DEFAULT_LIMITS.heartbeatSlots;
    this.eventLimit = options.eventLimit ?? DEFAULT_LIMITS.staleHeartbeatEvents;
    this._slots = new LruMap(this.slotLimit, "heartbeat-slots");
    this._staleEvents = new BoundedRing(this.eventLimit, "stale-heartbeats");
    this._leases = new Map();
    this._lock = options.dir
      ? new CrossProcessLock(path.join(options.dir, "heartbeat.lock"))
      : null;
    if (this.dir) {
      fs.mkdirSync(this.dir, { recursive: true });
      this.heartbeatFile = path.join(this.dir, "heartbeat.json");
    } else {
      this.heartbeatFile = null;
    }
    this.accepted = 0;
    this.rejected = 0;
  }

  grantLease(token, { sidecarAllowed = true } = {}) {
    this.epochCoordinator.verify(token);
    if (token.role === ROLE.SIDECAR && !sidecarAllowed) {
      throw new FencingError("sidecar heartbeat leases are disabled for this service", {
        instanceId: token.instanceId,
      });
    }
    const lease = {
      leaseId: `lease-${token.epoch}-${token.role}-${token.instanceId}-${Math.random().toString(36).slice(2, 8)}`,
      epoch: token.epoch,
      role: token.role,
      instanceId: token.instanceId,
      revoked: false,
    };
    this._leases.set(lease.leaseId, lease);
    return lease;
  }

  revokeLeasesForInstance(instanceId) {
    let count = 0;
    for (const [leaseId, lease] of this._leases) {
      if (lease.instanceId === instanceId && !lease.revoked) {
        lease.revoked = true;
        count += 1;
      }
    }
    return count;
  }

  revokeLeasesBelowEpoch(epoch) {
    let count = 0;
    for (const lease of this._leases.values()) {
      if (lease.epoch < epoch && !lease.revoked) {
        lease.revoked = true;
        count += 1;
      }
    }
    return count;
  }

  heartbeat(lease, token, payload = {}) {
    const record = this._validate(lease, token, payload);
    if (this._lock) {
      return this.heartbeatAsync(lease, token, payload);
    }
    return this._apply(record);
  }

  async heartbeatAsync(lease, token, payload = {}) {
    const record = this._validate(lease, token);
    if (this._lock) {
      await this._lock.runExclusive(() => this._apply(record));
    } else {
      this._apply(record);
    }
    return record;
  }

  _validate(lease, token, payload) {
    if (!lease || lease.revoked) {
      this._reject("writer lease missing or revoked", { lease, token });
    }
    if (!token || token.revoked || token.epoch !== lease.epoch) {
      this._reject("token epoch does not match lease", { lease, token });
    }
    try {
      this.epochCoordinator.verify(token, token.role, "heartbeat");
    } catch (err) {
      this._reject(err.message, { lease, token });
    }
    if (lease.instanceId !== token.instanceId || lease.role !== token.role) {
      this._reject("lease and token identity mismatch", { lease, token });
    }
    return {
      epoch: token.epoch,
      role: token.role,
      instanceId: token.instanceId,
      leaseId: lease.leaseId,
      at: Date.now(),
      payload,
    };
  }

  _reject(reason, context) {
    this.rejected += 1;
    const event = {
      reason,
      at: Date.now(),
      tokenEpoch: context.token ? context.token.epoch : null,
      currentEpoch: this.epochCoordinator.epoch,
      instanceId: context.token ? context.token.instanceId : null,
      role: context.token ? context.token.role : null,
    };
    this._staleEvents.push(event);
    throw new FencingError(`heartbeat rejected: ${reason}`, event);
  }

  _apply(record) {
    const key = `${record.epoch}:${record.role}:${record.instanceId}`;
    if (!this._slots.has(key) && this._slots.size >= this.slotLimit) {
      throw new LimitExceededError("heartbeat slot bound reached", {
        capacity: this.slotLimit,
      });
    }
    this._slots.set(key, record);
    this.accepted += 1;
    if (this.heartbeatFile) {
      fs.writeFileSync(this.heartbeatFile, JSON.stringify(this.snapshot()));
    }
    return record;
  }

  current() {
    const epoch = this.epochCoordinator.epoch;
    return this._slots
      .values()
      .filter((record) => record.epoch === epoch)
      .sort((a, b) => a.at - b.at);
  }

  snapshot() {
    return {
      epoch: this.epochCoordinator.epoch,
      heartbeats: this._slots.values(),
    };
  }

  loadSnapshot() {
    if (!this.heartbeatFile || !fs.existsSync(this.heartbeatFile)) return null;
    try {
      return JSON.parse(fs.readFileSync(this.heartbeatFile, "utf8"));
    } catch {
      return null;
    }
  }

  staleEvents() {
    return this._staleEvents.toArray();
  }

  stats() {
    return {
      slots: this._slots.stats(),
      staleEvents: this._staleEvents.stats(),
      leases: { size: this._leases.size, capacity: this.slotLimit * 2 },
      accepted: this.accepted,
      rejected: this.rejected,
      currentEpoch: this.epochCoordinator.epoch,
    };
  }
}

module.exports = { HeartbeatStore };
