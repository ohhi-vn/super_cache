# Proposal

## Why

Benchmarks recorded in `benchmarks/results/` show wide spread between fast and slow paths — quorum reads measure ~98µs/op vs ~0.4µs/op for primary reads, and Raft writes remain far slower than `:strong` — while fault tolerance has known, reproducible gaps: two `RaftClusterTest` formation/membership scenarios fail on this host under both `raft_ex` 0.7 and 0.8, and one health-monitor test is seed/order-dependent. Optimizing blindly would risk regressions, so this change profiles first, optimizes what measurably dominates, and hardens the failure paths the failures exposed. It assumes the current working tree (including the applied `raft_ex` 0.8 adaptation) as its base.

## What Changes

- **Benchmark-driven performance pass (local + distributed):** re-baseline with the existing scripts (`ets_benchmark.exs`, `distributed_benchmark.exs` across modes/RF/node counts) on `raft_ex` 0.8, profile the dominant hot paths (quorum fan-read, primary/quorum routing, strong/sync commit paths, handoff streaming, ETS match/select projections, Raft submit), and optimize only where before/after measurements on the same machine show a win. No optimization lands on intuition alone; small differences within noise are not claimed.
- **Root-cause and fix the two known flakes:**
  - `RaftClusterTest` leader-election/write and membership-reconciliation failures (partition-1 write `erpc timeout`; membership not converging inside the wait) — determine whether the cause is formation timing/budgets, reconcile polling, or election-on-loaded-host behavior, and fix the SuperCache-side cause without weakening assertions.
  - Seed-dependent `HealthMonitorDeepTest` failure — a stale raft topology status (`:underprovisioned`) from an earlier test/action can degrade local node health; make health reporting reflect current topology/mode and make the suite order-independent.
- **Fault-tolerance hardening:** tighten bounded retry/backoff/timeout behavior in replica push, handoff streaming, quorum reads, and Raft reconcile/formation waits so failures terminate inside configured deadlines with the documented errors — never unbounded sleeps, silent drops, or raw exits. Public API, replication/read semantics, and error contracts are unchanged.
- **New fault-scenario cluster tests:** node kill during in-flight writes (per replication mode), partition-and-heal convergence, and leader loss during Raft commits, asserting committed-data durability and documented failure shapes.
- Refresh benchmark snapshots under `benchmarks/results/` with the before/after comparison and mode-selection guidance.

## Capabilities

### New Capabilities

None — behavior contracts stay as specified; this change makes existing contracts hold under load and fault injection, faster.

### Modified Capabilities

- `distributed-reads`: quorum/primary reads SHALL complete or fail with the documented error inside configured deadlines when replicas are unreachable mid-read, without silent empty results or unbounded waits.
- `distributed-writes`: replica push/handoff retries SHALL be bounded (attempts, backoff, overall deadline) and report exact delivered/failed outcomes under node loss during writes.
- `cluster-membership`: membership reconciliation and Raft group formation SHALL converge within bounded waits after joins/departures on loaded hosts; health status SHALL reflect current mode/topology only (no stale-status pollution across tests or mode changes).
- `raft-replication`: leader failover and group formation after restart/departure SHALL resume commits within bounded time once a majority exists, on the current engine version.
- `test-coverage`: fault-path tests SHALL be deterministic regardless of seed/order (no persistent-term/table pollution between tests), and SHALL cover kill-mid-write and partition/heal scenarios per replication mode.

## Impact

- Code (candidate areas, confirmed by profiling in tasks): `lib/cluster/router.ex` (quorum fan-read), `lib/cluster/replicator.ex` (push retry/backoff, sleeping loops), `lib/cluster/raft/{group,reconciler,system}.ex` (formation waits/polling), `lib/cluster/health_monitor.ex` + `lib/cluster/raft/topology.ex` (status lifecycle), `lib/storage/*` and `lib/cluster/manager.ex` routing only if benchmarks indict them.
- Tests: `test/cluster/raft_cluster_test.exs`, `test/cluster/network_partition_test.exs`, `test/cluster/node_failure_test.exs`, `test/health_monitor_deep_test.exs`, plus new fault-scenario tests under `test/cluster/`; determinism verified across multiple seeds.
- Benchmarks/docs: new dated snapshots in `benchmarks/results/`, `guides/Distributed.md` mode-selection notes if measurements change guidance, `CHANGELOG.md` entry.
- Compatibility: no public API, config-key, wire-format, or on-disk format changes; no new dependencies expected. Performance claims are gated on same-machine before/after runs; areas without a measurable win are left unchanged and recorded as such.
