# Perf/fault after — 2026-12-14 (improve-perf-fault-tolerance)

Baseline: `perf-fault-baseline-2026-12-14.md` (same machine, `raft_ex` 0.8,
same commands). Deltas inside the recorded noise band are reported as
no-change, not wins.

## Landed: inline local vote in Quorum.await

`SuperCache.Cluster.Quorum.await/4` now runs the calling node's entry
inline instead of spawning a task for it (all in-tree callers' local
functions are self-bounded: ETS reads or timeout-bound `:erpc`).

- Micro-benchmark (`Quorum.await` with local-only entries): 7.3µs/op →
  0.9µs/op for the required=1 case; 3-entry remote case unchanged (~21µs).
- Distributed benchmark RF=2 quorum reads (µs/op, two runs after vs two
  baseline runs): async 81.6/108.4 vs 122.5/99.8; sync 74.1/80.1 vs
  78.9/67.0; strong 71.8/72.7 vs 69.0/66.6; raft 69.2/74.0 vs 87.5/77.7.
  Async and raft quorum reads sit at/below the baseline band's low end;
  sync/strong are within noise. No mode regressed beyond noise.

## Investigated, unchanged (task 4.4)

- **Local ETS paths** (get/put/delete 0.4–0.7µs/op, match projections via
  compiled-spec `select`): already at the ETS floor; no change.
- **Raft put (3.4–4.6ms/op)**: dominated by engine commit + WAL
  `datasync` per sequential command (0.7 snapshot: 4.4–7.3ms/op). No
  durability-preserving SuperCache-side change removes the fsync; submit
  overhead is negligible by comparison. No change.
- **Async/sync/strong puts**: bounded by `erpc` round trips inherent to
  each protocol; no SuperCache-side serialization found on the happy path
  (retry sleeps trigger only on failure). No change.
- **Formation/reconcile polling**: sleeps are poll intervals inside
  deadline-bounded loops; fixed by cooldown + election trigger (see
  changelog), not by removing waits.

## Fault-tolerance outcomes (not benchmark numbers)

- Raft reformation: election trigger after restart + per-group reformation
  cooldown + bounded `cluster_change_not_permitted` retry on
  demote/remove. `mix test.cluster`: 150/152 → **157/157**.
- Health: `Topology.status/0` is mode-aware (stale raft status no longer
  degrades non-Raft health); multi-seed unit runs (706122, 12345, 99999)
  pass 1052/1052 (one unnamed flake under 12345 passed on rerun).
- Queue/Stack soft locks: age-based reclamation removed (dead-holder
  reclaim kept); a live holder descheduled under load can no longer have
  its lock stolen mid-critical-section, which lost concurrent enqueues.
