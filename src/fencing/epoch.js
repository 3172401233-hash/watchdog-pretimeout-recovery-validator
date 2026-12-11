"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { AsyncMutex } = require("../bounded/async-mutex");
const { LruMap } = require("../bounded/lru-map");
const { FencingToken } = require("./token");
const { DuplicateRecoveryError, FencingError } = require("../errors");
const { DEFAULT_LIMITS } = require("../constants");

function atomicWriteJson(file, value) {
  const tmp = `${file}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  fs.writeFileSync(tmp, JSON.stringify(value));
  fs.renameSync(tmp, file);
}

class EpochCoordinator {
  constructor(options = {}) {
    this.dir = options.dir;
    this.tokensPerEpoch = options.tokensPerEpoch ?? DEFAULT_LIMITS.tokensPerEpoch;
    this._lock = new AsyncMutex();
    this._tokens = new LruMap(this.tokensPerEpoch * 8, "epoch-tokens");
    if (this.dir) {
      fs.mkdirSync(this.dir, { recursive: true });
      this.stateFile = path.join(this.dir, "epoch.json");
      if (fs.existsSync(this.stateFile)) {
        this.state = JSON.parse(fs.readFileSync(this.stateFile, "utf8"));
      } else {
        this.state = { epoch: 0, status: "idle", recoveryId: null, recoverySince: null };
        this._persist();
      }
    } else {
      this.stateFile = null;
      this.state = { epoch: 0, status: "idle", recoveryId: null, recoverySince: null };
    }
  }

  get epoch() {
    return this.state.epoch;
  }

  get status() {
    return this.state.status;
  }

  get recoveryId() {
    return this.state.recoveryId;
  }

  _persist() {
    if (this.stateFile) atomicWriteJson(this.stateFile, this.state);
  }

  async beginRecovery(recoveryId) {
    return this._lock.runExclusive(() => {
      if (this.state.status === "recovering") {
        throw new DuplicateRecoveryError(
          "a recovery generation is already in progress",
          { activeRecoveryId: this.state.recoveryId, requestedRecoveryId: recoveryId }
        );
      }
      this.state.epoch += 1;
      this.state.status = "recovering";
      this.state.recoveryId = recoveryId;
      this.state.recoverySince = Date.now();
      this._persist();
      return { epoch: this.state.epoch, recoveryId };
    });
  }

  async completeRecovery() {
    return this._lock.runExclusive(() => {
      if (this.state.status !== "recovering") {
        throw new FencingError("cannot complete recovery: no recovery in progress", {
          status: this.state.status,
        });
      }
      this.state.status = "active";
      this.state.recoverySince = null;
      this._persist();
      return this.state.epoch;
    });
  }

  mint(role, instanceId) {
    const epochTokens = this._tokens
      .values()
      .filter((token) => token.epoch === this.state.epoch && !token.revoked);
    if (epochTokens.length >= this.tokensPerEpoch) {
      const err = new Error("token budget for the current epoch is exhausted");
      err.code = "TOKEN_BUDGET";
      throw err;
    }
    const token = new FencingToken(this.state.epoch, role, instanceId);
    this._tokens.set(`${this.state.epoch}:${role}:${instanceId}`, token);
    return token;
  }

  verify(token, role) {
    if (!(token instanceof FencingToken)) {
      throw new FencingError("invalid fencing token", { token });
    }
    token.verify(this.state.epoch, role);
    return true;
  }

  isCurrent(token) {
    return token instanceof FencingToken && !token.revoked && token.epoch === this.state.epoch;
  }

  stats() {
    return {
      epoch: this.state.epoch,
      status: this.state.status,
      recoveryId: this.state.recoveryId,
      tokens: this._tokens.stats(),
    };
  }
}

module.exports = { EpochCoordinator, atomicWriteJson };
