"use strict";

const fs = require("node:fs");
const { AsyncMutex } = require("../bounded/async-mutex");

class CrossProcessLock {
  constructor(lockFile) {
    this.lockFile = lockFile;
    this._mutex = new AsyncMutex();
  }

  async runExclusive(fn) {
    return this._mutex.runExclusive(async () => {
      const start = Date.now();
      for (;;) {
        try {
          const fd = fs.openSync(this.lockFile, "wx");
          fs.writeSync(fd, `${process.pid}\n`);
          fs.closeSync(fd);
          break;
        } catch (err) {
          if (err.code !== "EEXIST") throw err;
          if (Date.now() - start > 5000) {
            const stale = new Error(`timed out waiting for lock ${this.lockFile}`);
            stale.code = "LOCK_TIMEOUT";
            throw stale;
          }
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
      }
      try {
        return await fn();
      } finally {
        fs.rmSync(this.lockFile, { force: true });
      }
    });
  }
}

module.exports = { CrossProcessLock };
