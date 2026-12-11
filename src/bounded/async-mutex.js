"use strict";

class AsyncMutex {
  constructor() {
    this._tail = Promise.resolve();
  }

  get locked() {
    return this._waiters > 0;
  }

  get waiters() {
    return this._waiters;
  }

  async runExclusive(fn) {
    this._waiters = (this._waiters ?? 0) + 1;
    const previous = this._tail;
    let release;
    this._tail = new Promise((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await fn();
    } finally {
      this._waiters -= 1;
      release();
    }
  }
}

module.exports = { AsyncMutex };
