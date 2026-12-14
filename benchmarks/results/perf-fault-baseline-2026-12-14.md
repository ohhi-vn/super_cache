# Perf/fault baseline — 2026-12-14 (raft_ex 0.8, adapted tree)

Environment: Elixir 1.20.5, OTP 29, macOS (Apple Silicon), `raft_ex` 0.8.0
(super_cache working tree incl. the 0.8 adaptation). Recorded before any
optimization in `improve-perf-fault-tolerance` (task 1.1). Numbers are
single-run per cell; repeated runs below establish the noise band. Treat
deltas inside the band as noise.

## Distributed benchmark (3 nodes, 500 puts / 1000 primary / 1000 quorum reads)

Command:

```sh
BENCH_NODES=3 BENCH_RF=<2|3> elixir --name bench@127.0.0.1 --cookie bench_secret \
  -S mix run benchmarks/distributed_benchmark.exs
```

µs/op:

| Mode | RF=2 run1 put | RF=2 run2 put | RF=3 run1 put | primary (RF2 r1/r2, RF3) | quorum (RF2 r1/r2, RF3) |
|------|---------------|---------------|---------------|--------------------------|-------------------------|
| async | 12.7 | 9.4 | 9.8 | 0.38 / 0.43 / 0.38 | 122.5 / 99.8 / 105.0 |
| sync | 97.5 | 73.7 | 95.0 | 0.39 / 0.34 / 0.34 | 78.9 / 67.0 / 92.0 |
| strong | 81.7 | 79.7 | 107.0 | 0.41 / 0.35 / 0.37 | 69.0 / 66.6 / 95.0 |
| raft | 3723.8 | 3440.1 | 4573.2 | 3.98 / 4.00 / 4.80 | 87.5 / 77.7 / 90.6 |

Noise band (repeated runs): async put ±25%, sync put ±25%, quorum reads
±20%, strong put ±15%, raft put ±10%, primary reads stable.

Comparison with the 0.7 snapshot (`raft-comparison.md`): raft put at RF=2/3
nodes was 7252µs (0.7) vs 3440–3724µs (0.8); RF=3 raft put 4402µs (0.7) vs
4573µs (0.8). No 0.8 regression; raft put remains ms-scale in both.

## Local paths (single node, public API, 4 partitions, 1000 records)

Measured with a throwaway `mix run` script over the public API (2 runs):

| Operation | µs/op |
|-----------|-------|
| get (local) | 0.65–0.73 |
| put (local) | 0.61–0.66 |
| delete (local) | 0.41 |
| get_by_match! (all partitions) | 3.75–3.95 |
| get_by_match_object! (all partitions) | 1.86–1.99 |
| Storage.get_by_match (single partition, direct) | 0.73–0.75 |

Raw ETS micro-benchmark (`ets_benchmark.exs`, 10k records, 1000 iters):
`select/2` vs `match/2` +2.6% / +4.0% (runs 1–2); `select` all-records vs
`tab2list` +74% / +82% (raw `:ets` only; SuperCache storage already uses
`select` with plain match specs, no `tab2list` on hot paths).

## Ranked optimization targets (task 1.2)

1. **Raft put (3.4–4.6ms/op)** — dominated by engine commit+WAL `datasync`
   per sequential command; SuperCache submit overhead (persistent-term
   lookups + one gen_statem call) is orders of magnitude smaller. No
   durability-preserving SuperCache-side change can remove the fsync;
   verify by async-mode comparison (9–13µs) and leave unchanged unless
   profiling indicts submit-path overhead.
2. **Quorum read (67–122µs/op vs 0.4µs primary)** — dominated by per-copy
   `erpc` round trips in `Quorum.await` tasks. Candidate: compute the local
   vote inline instead of spawning a task for the local node. Expected
   saving is one task spawn (~µs) against a ~70µs budget — likely inside
   noise; measure before/after if attempted.
3. **Async put (9–23µs/op)** — buffer GenServer + worker-pool `erpc` push.
   Candidate only if profiling shows buffer serialization; happy path has
   no sleeps (sleeps are retry-only).
4. **Local ETS paths (0.4–0.7µs/op)** — already at the ETS floor via
   compiled-spec `select`; no target. Recorded as investigated/no-change.
5. **Formation/reconcile polling** — fixed `Process.sleep` polls in
   `group.ex`/`reconciler.ex`/`system.ex` add latency to convergence
   (fault-tolerance relevance, task group 3), not steady-state throughput.
