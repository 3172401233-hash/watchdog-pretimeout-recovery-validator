"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { ProcessWatchdog, HostWatchdog } = require("../src");
const { settle } = require("./helpers");

test("process watchdog fires pretimeout before the hard timeout and only once", async () => {
  let events = 0;
  const watchdog = new ProcessWatchdog({
    instanceId: "svc",
    timeoutMs: 120,
    pretimeoutMs: 40,
    onPretimeout: () => {
      events += 1;
    },
  });
  watchdog.start(10);
  await settle(100);
  assert.equal(events, 1);
  assert.equal(watchdog.pretimeoutFired, true);
  watchdog.forcePretimeout();
  assert.equal(events, 1);
  watchdog.stop();
});

test("petting the watchdog keeps it alive and stopping silences it", async () => {
  let events = 0;
  const watchdog = new ProcessWatchdog({
    instanceId: "svc",
    timeoutMs: 80,
    pretimeoutMs: 20,
    onPretimeout: () => {
      events += 1;
    },
  });
  watchdog.start(10);
  const interval = setInterval(() => watchdog.pet(), 15);
  await settle(140);
  clearInterval(interval);
  assert.equal(events, 0);
  watchdog.stop();
  assert.equal(watchdog.pet(), false);
});

test("host watchdog hard expiry fires only when nobody pets it", async () => {
  let expiries = 0;
  const host = new HostWatchdog({
    timeoutMs: 80,
    onHardExpiry: () => {
      expiries += 1;
    },
  });
  host.start(10);
  const interval = setInterval(() => host.pet(), 15);
  await settle(150);
  clearInterval(interval);
  assert.equal(expiries, 0);
  host.stop();

  const unpet = new HostWatchdog({
    timeoutMs: 40,
    onHardExpiry: () => {
      expiries += 1;
    },
  });
  unpet.start(10);
  await settle(90);
  assert.equal(expiries, 1);
  assert.equal(unpet.expired, true);
  assert.equal(unpet.pet(), false);
  unpet.stop();
});
