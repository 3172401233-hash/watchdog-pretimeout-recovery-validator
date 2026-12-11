# watchdog-pretimeout-recovery-validator

Zero-dependency Node.js implementation of a fenced watchdog pretimeout recovery
protocol. After a process watchdog pretimeout the system converges on exactly
one recovery generation and exactly one live service instance. Retired
processes, rogue sidecars and reused heartbeat paths cannot extend the old
instance's lifetime, overwrite diagnostics, or commit new external side effects.

## Failure modes and defenses

| Failure from the scenario | Defense |
| --- | --- |
| Supervisor starts a replacement while the old process is still saving its crash state | `EpochCoordinator.beginRecovery` advances a durable monotonic epoch and rejects any second concurrent generation with `DUPLICATE_RECOVERY` |
| Old process keeps the shared heartbeat file alive | Every heartbeat needs a current `FencingToken` plus a per-writer lease; `HeartbeatStore` rejects tokens whose epoch is behind the coordinator and revokes leases for the retired instance |
| Sidecar writes heartbeats on behalf of the old instance | Sidecar tokens use the `sidecar` role, are validated against the same epoch fence, lose their leases on recovery, and can be disabled entirely with `sidecarAllowed: false` |
| Two pretimeouts produce two instances that both believe they are the recoverer | `RecoverySupervisor` serializes pretimeouts with an `AsyncMutex`; duplicate pretimeouts are counted and rejected instead of spawning another instance |
| Half-finished diagnostic directory is overwritten by the next failure | Diagnostic record ids embed epoch and incident id, records are append-only while `writing`, then become immutable `complete` or explicitly `incomplete`; writes require a supervisor token |
| Client sees two conflicting exit reasons for one instance | `ExitLedger` keys records by `epoch:instanceId`, keeps the first reason, and makes repeated notifications idempotent |
| New instance inherits the old fault identity | Each recovery mints a fresh instance id, a fresh epoch token and a fresh heartbeat lease. Old tokens are fenced by every shared resource |
| Retired instance commits external side effects | `EffectGate` verifies the epoch before invoking the effect and deduplicates `(epoch, instance, effectId)` so retries cannot double-commit |
| Unbounded memory under repeated failures | Heartbeat slots, stale heartbeat events, diagnostics, exit records, effect ids and pending disk writes all live in `LruMap`/`BoundedRing`/bounded queue structures with hard capacities |

## Recovery sequence

1. The process watchdog fires its pretimeout before the host watchdog hard timeout.
2. `RecoverySupervisor.handlePretimeout` acquires the recovery mutex; concurrent pretimeouts fail immediately.
3. `EpochCoordinator.beginRecovery` durably increments the epoch and marks the generation `recovering`.
4. The old service instance is torn down: its token is stale, its heartbeat leases are revoked, its pumper and watchdog stop.
5. A supervisor-only diagnostic record is created; chunks stream through a bounded disk write queue and the record ends as `complete` or `incomplete`.
6. The single exit reason is recorded in the exit ledger keyed by `epoch:instanceId`.
7. A replacement `ServiceInstance` is activated with a new identity and current-epoch token.
8. `completeRecovery` flips the generation to `active`. The host watchdog is pet throughout, so it never reaches hard expiry during takeover.

## Bounded resources

The defaults live in `src/constants.js` and are exposed through each component's
`stats()` method; `RecoverySystem.assertMemoryBounded()` verifies every cap:

- heartbeat slots: 8, stale heartbeat events ring: 64
- diagnostic records: 32, exit records: 32
- effect dedup entries: 64, pending disk writes: 128
- fencing tokens per epoch: 16

## Layout

- `src/fencing` — durable epoch coordinator and frozen fencing tokens
- `src/heartbeat` — leased shared heartbeat store with a cross-process file lock
- `src/diagnostics` — immutable crash-state records and the save handler
- `src/exit` — write-once exit reason ledger
- `src/effects` — epoch-fenced, idempotent external side-effect gate
- `src/watchdog` — process watchdog with pretimeout and host hard watchdog
- `src/service` — service instance and heartbeat pumper (including sidecars)
- `src/supervisor` — single-generation recovery orchestration
- `src/bounded` — LRU map, bounded ring, async mutex, bounded disk queue
- `src/runtime` — wired `RecoverySystem` facade and latency sampler
- `tests` — unit, end-to-end scenario, persistence and performance tests

## Run

```bash
npm test          # 27 tests: units, full failure scenario, persistence, performance
npm run perf      # takeover <= 2s, throughput >= 90% baseline, P99 <= 110% baseline
npm run demo      # deterministic walk-through of the full pretimeout scenario
```

The performance test measures real wall-clock traffic. Typical local results
show takeover around 20ms, throughput at or above baseline, and no P99
regression, comfortably inside the 2 second / 90% / +10% budgets.
