"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { QueueSaturatedError } = require("../errors");

class BoundedDiskQueue {
  constructor(options = {}) {
    this.capacity = options.capacity ?? 128;
    this.workers = options.workers ?? 2;
    this.dir = options.dir;
    this._pending = [];
    this._drainWaiters = [];
    this._activeWorkers = 0;
    this.enqueued = 0;
    this.completed = 0;
    this.rejected = 0;
    if (this.dir) fs.mkdirSync(this.dir, { recursive: true });
  }

  get pending() {
    return this._pending.length;
  }

  get inflight() {
    return this._activeWorkers;
  }

  get size() {
    return this._pending.length + this._activeWorkers;
  }

  enqueue(job) {
    if (this.size >= this.capacity) {
      this.rejected += 1;
      return Promise.reject(
        new QueueSaturatedError("bounded disk write queue is saturated", {
          capacity: this.capacity,
          size: this.size,
        })
      );
    }
    this.enqueued += 1;
    const result = new Promise((resolve, reject) => {
      this._pending.push({ job, resolve, reject });
    });
    this._pump();
    return result;
  }

  _pump() {
    while (this._activeWorkers < this.workers && this._pending.length > 0) {
      this._activeWorkers += 1;
      this._runWorker();
    }
  }

  async _runWorker() {
    while (this._pending.length > 0) {
      const item = this._pending.shift();
      try {
        const value = await item.job();
        this.completed += 1;
        item.resolve(value);
      } catch (err) {
        item.reject(err);
      }
    }
    this._activeWorkers -= 1;
    this._pump();
    if (this.size === 0) {
      const waiters = this._drainWaiters.splice(0);
      for (const waiter of waiters) waiter();
    }
  }

  async drain() {
    if (this.size === 0) return;
    await new Promise((resolve) => this._drainWaiters.push(resolve));
  }

  async writeAtomic(targetPath, data) {
    return this.enqueue(() => {
      if (this.dir) fs.mkdirSync(path.dirname(targetPath), { recursive: true });
      const tmp = `${targetPath}.tmp-${process.pid}-${this.enqueued}-${Math.random().toString(36).slice(2, 8)}`;
      fs.writeFileSync(tmp, data);
      fs.renameSync(tmp, targetPath);
      return targetPath;
    });
  }

  stats() {
    return {
      capacity: this.capacity,
      pending: this._pending.length,
      inflight: this._activeWorkers,
      size: this.size,
      enqueued: this.enqueued,
      completed: this.completed,
      rejected: this.rejected,
    };
  }
}

module.exports = { BoundedDiskQueue };
