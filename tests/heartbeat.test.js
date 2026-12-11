"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const {
  EpochCoordinator,
  HeartbeatStore,
  FencingToken,
  FencingError,
  ROLE,
} = require("../src");

test("heartbeats require a current lease and reject stale processes and sidecars", async () => {
  const coordinator = new EpochCoordinator();
  const store = new HeartbeatStore({ epochCoordinator: coordinator });

  await coordinator.beginRecovery("inc-1");
  const oldToken = coordinator.mint(ROLE.SERVICE, "svc-old");
  const oldLease = store.grantLease(oldToken);
  store.heartbeat(oldLease, oldToken);
  await coordinator.completeRecovery();

  await coordinator.beginRecovery("inc-2");
  const sidecarToken = coordinator.mint(ROLE.SIDECAR, "sidecar-old");
  const sidecarLease = store.grantLease(sidecarToken);
  await coordinator.completeRecovery();

  await coordinator.beginRecovery("inc-3");
  const newToken = coordinator.mint(ROLE.SERVICE, "svc-new");
  const newLease = store.grantLease(newToken);
  store.heartbeat(newLease, newToken);
  await coordinator.completeRecovery();

  assert.throws(() => store.heartbeat(oldLease, oldToken), { code: "STALE_EPOCH" });
  assert.throws(() => store.heartbeat(sidecarLease, sidecarToken), { code: "STALE_EPOCH" });
  assert.ok(store.rejected >= 2);
  assert.equal(store.staleEvents().length, 2);
  assert.deepEqual(
    store.current().map((record) => record.instanceId),
    ["svc-new"]
  );
});

test("revoked leases cannot keep a retired instance alive", async () => {
  const coordinator = new EpochCoordinator();
  const store = new HeartbeatStore({ epochCoordinator: coordinator });
  await coordinator.beginRecovery("inc-1");
  const token = coordinator.mint(ROLE.SERVICE, "svc-old");
  const lease = store.grantLease(token);
  store.heartbeat(lease, token);
  store.revokeLeasesForInstance("svc-old");
  assert.throws(() => store.heartbeat(lease, token), FencingError);
});

test("sidecar leases can be disabled entirely", async () => {
  const coordinator = new EpochCoordinator();
  const store = new HeartbeatStore({ epochCoordinator: coordinator });
  await coordinator.beginRecovery("inc-1");
  const token = coordinator.mint(ROLE.SIDECAR, "sidecar-1");
  assert.throws(() => store.grantLease(token, { sidecarAllowed: false }), FencingError);
});

test("heartbeat memory is bounded by slot and stale-event caps", async () => {
  const coordinator = new EpochCoordinator();
  const store = new HeartbeatStore({
    epochCoordinator: coordinator,
    slotLimit: 2,
    eventLimit: 3,
  });
  await coordinator.beginRecovery("inc-1");
  const token = coordinator.mint(ROLE.SERVICE, "svc");
  const lease = store.grantLease(token);
  store.heartbeat(lease, token, { n: 1 });
  store.heartbeat(lease, token, { n: 2 });
  assert.equal(store.stats().slots.size, 1);

  const staleToken = new FencingToken(99, ROLE.SERVICE, "ghost");
  for (let i = 0; i < 8; i += 1) {
    assert.throws(() => store.heartbeat(lease, staleToken));
  }
  assert.equal(store.stats().staleEvents.size, 3);
  assert.ok(store.stats().staleEvents.dropped > 0);
});
