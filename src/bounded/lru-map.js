"use strict";

const { LimitExceededError } = require("../errors");

class LruMap {
  constructor(capacity, name = "lru") {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new TypeError("capacity must be a positive integer");
    }
    this.capacity = capacity;
    this.name = name;
    this.evicted = 0;
    this.rejected = 0;
    this._map = new Map();
  }

  get size() {
    return this._map.size;
  }

  has(key) {
    return this._map.has(key);
  }

  get(key) {
    if (!this._map.has(key)) return undefined;
    const value = this._map.get(key);
    this._map.delete(key);
    this._map.set(key, value);
    return value;
  }

  peek(key) {
    return this._map.get(key);
  }

  set(key, value) {
    if (this._map.has(key)) {
      this._map.delete(key);
      this._map.set(key, value);
      return this;
    }
    if (this._map.size >= this.capacity) {
      const oldestKey = this._map.keys().next().value;
      this._map.delete(oldestKey);
      this.evicted += 1;
    }
    this._map.set(key, value);
    return this;
  }

  delete(key) {
    return this._map.delete(key);
  }

  entries() {
    return Array.from(this._map.entries());
  }

  keys() {
    return Array.from(this._map.keys());
  }

  values() {
    return Array.from(this._map.values());
  }

  clear() {
    this._map.clear();
  }

  stats() {
    return {
      name: this.name,
      capacity: this.capacity,
      size: this._map.size,
      evicted: this.evicted,
      rejected: this.rejected,
    };
  }
}

class BoundedRing {
  constructor(capacity, name = "ring") {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new TypeError("capacity must be a positive integer");
    }
    this.capacity = capacity;
    this.name = name;
    this.dropped = 0;
    this._items = [];
  }

  get size() {
    return this._items.length;
  }

  push(item) {
    this._items.push(item);
    if (this._items.length > this.capacity) {
      this._items.shift();
      this.dropped += 1;
    }
    return this;
  }

  toArray() {
    return this._items.slice();
  }

  clear() {
    this._items.length = 0;
  }

  stats() {
    return {
      name: this.name,
      capacity: this.capacity,
      size: this._items.length,
      dropped: this.dropped,
    };
  }
}

function assertWithinLimit(map, label) {
  if (map.size > map.capacity) {
    throw new LimitExceededError(`${label} exceeded hard bound`, {
      size: map.size,
      capacity: map.capacity,
    });
  }
}

module.exports = { LruMap, BoundedRing, assertWithinLimit };
