# Proposal

## Why

`raft_ex` 0.8.0 (published on Hex 2026-12-14) makes its error contract breaking: functional failures now return `{:error, {stage, cause}}` (e.g. `{:command_append, :not_leader}`, `{:membership, :already_member}`, `{:wal_append, :wal_down}`, `{:startup, :cluster_not_formed}`) instead of bare atoms, per `RaftEx.Error.stages/0`. SuperCache still pins `{:raft_ex, "~> 0.7"}` (locked 0.7.0) and pattern-matches the old bare reasons in the submit retry loop, membership reconciliation, promotion retry, and query barriers — so against 0.8 those branches silently stop firing: leader-placement failures would no longer retry/reconcile, idempotent membership outcomes would no longer be tolerated, and catch-up failures would no longer route to the safe-repair guard.

## What Changes

- Bump the dependency to `{:raft_ex, "~> 0.8.0"}` and refresh `mix.lock`; verify `RaftEx.App.System.default_config/0`, the `RaftEx.Domain.Machine` behaviour, and `RaftEx.Observability` surface are unchanged in 0.8 (no new config knobs to expose).
- Adapt every SuperCache classification site to the staged error shape at the single Raft boundary (`SuperCache.Cluster.Raft.Adapter`): staged causes are unwrapped to the bare reasons callers already match (`:not_leader`, `:no_leader`, `:noproc`, `:already_member`, `:already_voter`, `:not_caught_up`, `:backpressure`, `:wal_down`, `:timeout`, …), including already-staged inner stages that 0.8 preserves (e.g. `{:wal_append, :wal_down}`) and nested wrappers from the infra layers.
- **Public contract preserved (non-breaking for SuperCache callers):** `%SuperCache.Cluster.Error{reason: …}` keeps exposing the bare cause, so existing matches on `:wal_down` / `:backpressure` / `:no_leader` keep working; the engine stage is retained in log lines only.
- Audit cluster-formation paths against 0.8 behavior: `start_cluster`/`start_or_restart_cluster` now report `{:startup, :cluster_not_formed}` / `{:startup, {:uid_collision, _, _}}`, formation/join waits use deadline-based `WaitUntil` with `{:cluster_wait, …}` errors, `Cluster.find_leader/1` no longer raises on the local-overview fallback, and `Transport.call/3` no longer returns `{:ok, {:badrpc, _}}`. Verify `Group.start/1`, `System.start!/0`, and `Reconciler.form_cluster/3` tolerate/route these correctly.
- Update the deterministic raft test fake (`RaftAdapterFake`) and raft unit tests to emit real 0.8 staged shapes, keeping assertions on the preserved bare public reasons.

## Capabilities

### New Capabilities

None — the system behavior (retry, reconcile, tolerate, fail-safe) is unchanged; only the engine error encoding changes.

### Modified Capabilities

- `raft-replication`: failure normalization and leader-routing classification must recognize staged engine errors while preserving the documented bare-cause `%Cluster.Error{}` reasons; startup/formation failures from the engine surface as bootstrap failures, never as success or raw tuples.
- `cluster-membership`: deadline-bounded reconciliation must classify staged membership/RPC errors (`already-member`, `already-voter`, `not_caught_up`, `noproc`) exactly as the bare forms, so promotion retry, idempotent joins, and the no-destructive-catch-up guard keep firing.
- `raft-query-paths`: query barriers must classify staged `:rpc`/`:transport_call` failures (including the removed `{:ok, {:badrpc, _}}` shape) under the existing consistent-read failure contract.

## Impact

- Code: `lib/cluster/raft/adapter.ex` (boundary unwrapping), `lib/cluster/raft.ex` (submit classification/backpressure/durable-failure comments), `lib/cluster/raft/group/reconciler.ex` (membership/promotion/`noproc` classification), `lib/cluster/raft/query.ex` (barrier normalization), `lib/cluster/raft/system.ex` + `group.ex` (startup/formation error tolerance), possibly `lib/cluster/rpc.ex` normalization doc/rules if a staged tuple must be unwrapped before `Cluster.Error` construction.
- Tests: `test/support/raft_adapter_fake.ex`, `test/raft_submit_hardening_test.exs`, `test/raft_adapter_coverage_test.exs`, `test/raft_query_barrier_test.exs`, `test/raft_group_test.exs`; cluster suite (`mix test.cluster`) for formation audit.
- Dependencies: `mix.exs` `{:raft_ex, "~> 0.8.0"}`, `mix.lock` refresh. No `config :super_cache, :raft` changes (0.8 adds no new `default_config` keys).
- Docs: `CHANGELOG.md` entry (note the dependency bump; SuperCache public reasons unchanged), `guides/Distributed.md` Raft section if it names error reasons.
- Systems: Raft data-dir/WAL/snapshot on-disk formats unchanged by 0.8; no wire-protocol change; `:async`/`:sync`/`:strong` modes untouched. Current unit tests pass against 0.8 only because fakes still emit 0.7 shapes — the adaptation is verified by switching fakes to staged shapes plus the cluster formation audit.
