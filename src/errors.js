"use strict";

class FencingError extends Error {
  constructor(message, details = {}) {
    super(message);
    this.name = "FencingError";
    this.code = "STALE_EPOCH";
    Object.assign(this, details);
  }
}

class LimitExceededError extends Error {
  constructor(message, details = {}) {
    super(message);
    this.name = "LimitExceededError";
    this.code = "LIMIT_EXCEEDED";
    Object.assign(this, details);
  }
}

class DuplicateRecoveryError extends Error {
  constructor(message, details = {}) {
    super(message);
    this.name = "DuplicateRecoveryError";
    this.code = "DUPLICATE_RECOVERY";
    Object.assign(this, details);
  }
}

class QueueSaturatedError extends Error {
  constructor(message, details = {}) {
    super(message);
    this.name = "QueueSaturatedError";
    this.code = "QUEUE_SATURATED";
    Object.assign(this, details);
  }
}

module.exports = {
  FencingError,
  LimitExceededError,
  DuplicateRecoveryError,
  QueueSaturatedError,
};
