# Design

## Context

See proposal.md Why. Current facts this design builds on:

- Benchmark snapshots (`benchmarks/results/distributed-baseline.md`, `raft-comparison.md`, recorded on `raft_ex` 0.7) show quorum reads ~98µs/op vs ~0.4µs/op primary reads, strong writes ~296µs/op, and Raft writes several times slower than `:strong`. These numbers pre-date the 0.8 adaptation and must be re-baselined before any optimization claim.
- Two `RaftClusterTest` scenarios currently fail on this host under both 0.7 (pristine HEAD) and 0.8 (adapted tree): a partition-1 write failing with `erpc timeout` during/after a peer join, and membership reconciliation not converging within a 30s test wait after a departure. The previous archived change (`harden-perf-raft-update`) documented the same class: forced formation depends on prompt election, which loaded hosts may delay across reconcile rounds.
- `HealthMonitorDeepTest` "cluster_health aggregates" is seed-dependent: it passes standalone but fails in some full-suite orders. `HealthMonitor.local_node_health/0` force-degrades local status when `Topology.status()` is `:underprovisioned` (`lib/cluster/health_monitor.ex:193`), and that status is a persistent_term written by `Topology.refresh/1` (erased only when refresh runs in non-Raft mode) — so a raft-mode test earlier in the run can pollute a later non-Raft health assertion.
- Retry/polling loops with `Process.sleep` sit in replica push (`replicator.ex`), handoff, and Raft formation/reconcile waits (`group.ex`, `group/reconciler.ex`, `system.ex`); `Router.fan_read/4` uses `Task.async_stream` with `@erpc_timeout + 500`.

## Goals / Non-Goals

**Goals:**

- Produce a fresh, recorded baseline on `raft_ex` 0.8 (local ETS + distributed modes incl. Raft at RF=2/3), then land only optimizations with same-machine before/after wins beyond noise.
- Root-cause the two known failure classes from evidence (logs, seeds, state inspection), fix the SuperCache-side cause, and prove determinism across seeds.
- Add kill-mid-write, partition/heal, and leader-loss-during-commit cluster scenarios asserting documented contracts.

**Non-Goals:**

- No public API, config-key, read/write-semantics, wire-format, or on-disk format changes.
- No new dependencies; no engine (`raft_ex`) changes from this repo.
- No optimization without a recorded measurement; no weakening of existing test assertions to make flakes pass.

## Decisions

- **Baseline first, profile-gated optimization:** Re-run the existing benchmark scripts before changing code and record convergence checks (cluster actually formed with the intended voters before measurement, as prior snapshots require). Candidate hot spots by prior data — quorum fan-read task overhead, `erpc` routing, replica-push retry sleeps, handoff batching, ETS match/select projections, Raft submit path — are optimized only if the new baseline indicts them. Repeat runs establish a noise band; single-run deltas inside it are recorded as "no measurable win" and left unchanged. Alternative (optimize suspected paths directly): rejected, it produced unverifiable claims in past snapshots.
- **Behavior-preserving constraint:** All changes must preserve documented semantics and error shapes. Internal budgets (poll intervals, retry backoff, formation deadlines) may change only with benchmark or cluster-test evidence, and the delta is noted in the changelog. Alternative (semantic/tuning-default changes for speed): explicitly out of scope per proposal decisions.
- **Health/topology fix at the lifecycle seam:** Clear or refresh the stored topology status when the replication mode is not `:raft` at the points health reads it (mode-aware read in `local_node_health/0` and/or erase on mode change in `Topology.refresh/1` callers), plus test-side isolation so fault tests do not leak persistent-term state. Chosen over editing the health test to tolerate pollution, which would hide a real stale-status bug affecting embedders who switch modes.
- **Cluster flakes: evidence before budget changes:** Reproduce `RaftClusterTest` failures standalone and in-suite with logs; distinguish (a) formation/election not converging because SuperCache waits are mis-budgeted vs (b) host-load election delay already documented upstream. Fix only SuperCache-side causes (e.g. reconcile wait structure, formation timeouts passed to the engine, poll granularity); if the residual cause is engine/host timing, document it in the test/design notes with the same honesty as the archived 0.7 change instead of masking it with longer sleeps.
- **Fault scenarios reuse the existing `:peer` cluster harness** (`SuperCache.ClusterCase`, existing `network_partition_test.exs` / `node_failure_test.exs` patterns for disconnect/kill) rather than a new harness, asserting the contracts in the delta specs.

## Risks / Trade-offs

- [Risk] Benchmark noise on a loaded dev host produces phantom wins/regressions → Mitigation: repeated runs, recorded environment, convergence-checked windows; report ranges, not single numbers.
- [Risk] Shortening polls/retries for speed breaks convergence under load (the known formation flake class) → Mitigation: cluster suite is a required gate for any wait/budget change; defaults change only with passing cluster evidence.
- [Risk] Health/topology fix masks a genuine under-provisioned advisory → Mitigation: scenario in specs keeps current-mode under-provisioned degradation visible and tested.
- [Risk] Scope sprawl across local + distributed paths → Mitigation: baseline task produces a ranked target list; tasks beyond the top measured items are recorded as investigated/no-change rather than implemented speculatively.

## Migration Plan

- No deployment migration: no config or data changes. Rollback is per-change revert; benchmark snapshots document before/after so any regression found later can be bisected by task group.
- Verification: `mix precommit` (format, credo, dialyzer, unit tests), multi-seed unit runs for determinism, and `mix test.cluster` for formation/fault scenarios, with the pre-existing failures (above) compared against this change's baseline evidence rather than assumed fixed.
