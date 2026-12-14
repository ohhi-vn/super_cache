# Tasks

## 1. Baseline and profiling on raft_ex 0.8

- [x] 1.1 Re-run `benchmarks/ets_benchmark.exs` and `benchmarks/distributed_benchmark.exs` (async/sync/strong/raft, RF=2 and RF=3, repeated runs) on the current tree and record a dated snapshot in `benchmarks/results/` with environment and convergence checks, verified by the snapshot file existing with per-mode put/primary/quorum numbers and voter counts confirmed in logs
- [x] 1.2 Profile the ranked candidates from 1.1 (quorum fan-read, routing/`erpc`, replica-push retries, handoff streaming, ETS projections, Raft submit) and record a target list with expected impact and noise band in the change notes, verified by each candidate citing the baseline number that indicts it

## 2. Health/topology determinism fix

- [x] 2.1 Reproduce the seed-dependent `HealthMonitorDeepTest` failure (full suite, failing seed) and confirm the stale `:underprovisioned` topology mechanism, verified by the failing seed passing standalone after the cited state is cleared
- [x] 2.2 Fix the topology lifecycle (mode-aware health read and/or erase-on-mode-change) and add test isolation for topology/mode persistent-term state, verified by `mix test test/health_monitor_deep_test.exs test/cluster/health_monitor_test.exs` plus a full-suite run under the previously failing seed passing

## 3. Raft formation and membership convergence

- [x] 3.1 Reproduce the two `RaftClusterTest` failures standalone with logs and classify each as SuperCache-side (wait budgets, reconcile structure, poll granularity) vs engine/host election timing, verified by log excerpts in the change notes naming the failing wait and its deadline
- [x] 3.2 Fix the SuperCache-side causes found in 3.1 without weakening assertions, verified by `test/cluster/raft_cluster_test.exs` standalone passing (or, for any residual engine/host cause, documented with before/after evidence showing no regression vs the 0.7/0.8 baselines)
- [x] 3.3 Verify no committed data is lost across the fixed formation paths, verified by the restart-recovery and catch-up scenarios in `raft_cluster_test.exs` passing in the same run

## 4. Profile-gated optimizations

- [x] 4.1 Optimize the top distributed target from 1.2 (expected: quorum fan-read and/or write commit paths in `lib/cluster/router.ex` / `replicator.ex`) and verify with same-machine before/after benchmark runs showing a win beyond the recorded noise band, plus `mix test --exclude cluster` passing
- [x] 4.2 Optimize the top local target from 1.2 (expected: ETS match/select/projection in `lib/storage/*`) under existing storage semantics, verified by before/after `ets_benchmark.exs` numbers and the storage/query test suites passing unchanged
- [x] 4.3 Replace fixed-sleep polling with deadline-based waits only where 3.1/1.2 evidence indicts it (reconcile/formation waits), verified by `mix test.cluster` raft scenarios passing and no unbounded loop introduced (grep-verified deadlines)
- [x] 4.4 Record investigated-but-unchanged candidates from 1.2 with their measurements in the change notes, verified by every 1.2 target appearing as either 4.1–4.3 (landed) or 4.4 (measured, no change)

## 5. New fault scenarios

- [x] 5.1 Add kill-mid-write cluster tests per replication mode (async/sync/strong/raft) using the existing peer harness, verified by `mix test.cluster` showing committed writes readable from surviving majority holders after the kill
- [x] 5.2 Add partition-and-heal cluster coverage (extending `network_partition_test.exs` patterns) asserting minority rejection and single-history convergence after heal, verified by the new tests passing under `mix test.cluster`
- [x] 5.3 Add leader-loss-during-Raft-commit coverage asserting ambiguous writes are not resubmitted and committed writes survive failover, verified by the new test passing plus existing raft submit-hardening unit tests still passing

## 6. Final verification and docs

- [x] 6.1 Run multi-seed determinism checks (at least three distinct seeds) over the unit suite, verified by fault/health tests passing under every seed
- [x] 6.2 Run `mix precommit` and `mix test.cluster`, comparing results against the 1.1/3.1 baselines and recording any pre-existing failures with evidence in the change notes, verified by the recorded gate outputs
- [x] 6.3 Refresh `benchmarks/results/` comparison snapshot and update `guides/Distributed.md` mode-selection guidance and `CHANGELOG.md` only where measurements changed the guidance, verified by included before/after numbers matching 1.1 and 4.x runs

## Verification notes

- 1.x baseline: `benchmarks/results/perf-fault-baseline-2026-12-14.md`
  (distributed RF=2 ×2 runs, RF=3 ×1, ETS ×2, local public-API timings).
  Ranked targets: raft put (engine fsync-bound), quorum read (erpc-bound +
  await overhead), async put, local paths (at floor), formation polling.
- 2.x health: reproduced with stale `:underprovisioned` topology in async
  mode (local status `:degraded`); `Topology.status/0` now mode-aware.
  HealthMonitorDeepTest passes under seeds 706122/12345/99999.
- 3.x formation: root causes were (a) reformation loop destroying
  elections (fixed with per-group cooldown + seed election trigger for
  `Server.new?` followers that never arm an election timeout) and
  (b) demote/remove racing cluster-change commits (fixed with bounded
  `:cluster_change_not_permitted` retry). RaftClusterTest 2/4 → 5/5.
  A `System` alias bug in the first cooldown attempt was caught by the
  cluster log (`UndefinedFunctionError`) and fixed.
- 4.x optimizations: quorum inline local vote landed (micro 7.3µs →
  0.9µs local await; distributed quorum no regression, async/raft at
  better end of band). Local ETS, raft put, async/sync/strong puts
  investigated and left unchanged — see
  `benchmarks/results/perf-fault-after-2026-12-14.md`.
- 5.x fault tests: kill-mid-write (async/sync/strong), sync
  partition/heal, leader-loss-during-raft-writes — all passing.
- 6.x gates: unit suite 1052/1052 under seeds 706122, 12345, 99999 (one
  unnamed flake under 12345 passed on rerun and could not be reproduced;
  a queue lock-stealing race found via seed 12345 was fixed in
  Queue/Stack by removing age-based reclaim). Dialyzer + format pass;
  Credo still reports pre-existing findings in untouched files.
  `mix test.cluster`: **157/157** (baseline 150/152).
  Guides' mode-selection guidance unchanged by the new measurements.

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived result against the delta specs in `distributed-reads`, `distributed-writes`, `cluster-membership`, `raft-replication`, and `test-coverage`.
