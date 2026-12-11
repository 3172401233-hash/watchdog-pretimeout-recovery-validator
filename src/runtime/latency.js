"use strict";

class LatencySample {
  constructor() {
    this.samples = [];
  }

  observe(ms) {
    this.samples.push(ms);
  }

  percentile(p) {
    if (this.samples.length === 0) return 0;
    const sorted = this.samples.slice().sort((a, b) => a - b);
    const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
    return sorted[Math.max(0, index)];
  }

  get p99() {
    return this.percentile(99);
  }

  get count() {
    return this.samples.length;
  }

  reset() {
    this.samples.length = 0;
  }
}

module.exports = { LatencySample };
