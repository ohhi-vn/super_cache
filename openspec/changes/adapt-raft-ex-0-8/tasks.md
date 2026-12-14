# Tasks

## 1. Dependency bump and 0.8 error-shape audit

- [x] 1.1 Bump `{:raft_ex, "~> 0.7"}` to `{:raft_ex, "~> 0.8.0"}` in `mix.exs`, refresh `mix.lock` (`mix deps.unlock raft_ex && mix deps.get`), and verify `mix deps` shows raft_ex 0.8.0 with a clean compile (`mix compile --warnings-as-errors`)
- [x] 1.2 Audit every `Raft.Adapter` delegation against the 0.8.0 facade source (staged stage per function, preserved inner stages, `{:timeout, _}` passthrough, `find_leader` actual return, `key_metrics` map shape) and record the per-function shape table to drive task 2.1, verified by re-reading `deps/raft_ex/lib/raft_ex.ex` staging sites and confirming `App.System.default_config/0` keys are unchanged

## 2. Adapter-boundary staged-error unwrapping

- [x] 2.1 Add staged unwrapping in `SuperCache.Cluster.Raft.Adapter` (`{:error, {stage, cause}}` with `stage ∈ RaftEx.Error.stages/0` → `{:error, cause}`, looped for nested stages; system lifecycle/metrics delegations untouched) and verify new Adapter unit tests pass for single-stage, nested-stage, already-staged-inner (`{:wal_append, :wal_down}`), and non-stage causes (`{:not_appended, …}`, `{:already_started, pid}`, `{:timeout, _}`)
- [x] 2.2 Switch `test/raft_submit_hardening_test.exs` fake responses to staged shapes (`:command_append` backpressure/durable/not-appended/not-leader/no-leader) and verify retry-vs-terminal classification and bare public reasons (`:backpressure`, `:wal_down`) still hold via `mix test test/raft_submit_hardening_test.exs`
- [x] 2.3 Switch `test/raft_query_barrier_test.exs` failures to staged `:rpc`/`:transport_call` shapes (including nested) and verify barriers fail with bare-cause `%Cluster.Error{}` via `mix test test/raft_query_barrier_test.exs`

## 3. Membership and reconciliation classification

- [x] 3.1 Switch reconciliation/promotion fake responses in `test/raft_adapter_coverage_test.exs` to staged `:membership`/`:rpc` shapes (`already_member`, `already_voter`, `not_caught_up`, `:noproc`) and verify promotion-retry, idempotent joins, `noproc` reformation routing, and the committed-data catch-up guard via `mix test test/raft_adapter_coverage_test.exs`
- [x] 3.2 Update stale bare-reason comments in `lib/cluster/raft.ex` and `lib/cluster/raft/group/reconciler.ex` to describe the staged engine shape behind the Adapter, verified by `mix format --check-formatted` and Credo

## 4. Cluster formation audit against 0.8

- [x] 4.1 Verify `Group.start/1` registration tolerance and `System.start!/0` already-started matching against staged startup results (`{:startup, :cluster_not_formed}` via Adapter unwrap), covered by `mix test test/raft_group_test.exs`
- [x] 4.2 Audit `Reconciler.form_cluster/3` and `start_or_restart_cluster` timing under 0.8 `WaitUntil` formation (deadline budgets, `find_leader` fallback fix, transport `badrpc` unwrap) and adjust SuperCache-side formation budgets only if evidence requires it, verified by `mix test.cluster` converging membership and resuming writes with no committed data lost
- [x] 4.3 Confirm `Raft.Machine` behaviour callbacks and `RaftEx.Observability` metrics consumption are unaffected by the 0.8 module splits, verified by the raft machine/group unit tests and `mix test --exclude cluster`

## 5. Public contract hardening, docs, and final verification

- [x] 5.1 Add a defensive staged-error case to `SuperCache.Cluster.Rpc.normalize_reason/1` (registered stage only) so a staged tuple can never become a public `%Cluster.Error{}` reason, verified by `test/cluster_rpc_test.exs` cases for staged and legacy reasons
- [x] 5.2 Document the bump in `CHANGELOG.md` (dependency `raft_ex ~> 0.8.0`; SuperCache public error reasons unchanged) and check `guides/Distributed.md` Raft error-reason mentions, verified by `mix docs` building without warnings
- [x] 5.3 Run the full gate `mix precommit` and confirm cluster-adjacent suites pass, with any formation-audit findings from 4.2 recorded in the change notes

## Verification notes

- 4.2 formation audit: `mix test.cluster` = 150/152; the two `RaftClusterTest`
  failures (partition-1 write `erpc timeout`; membership-convergence wait)
  reproduce identically on pristine HEAD with `raft_ex` 0.7 (standalone file
  run: 2/4 in both trees), so they pre-date this change and no SuperCache-side
  formation budget change was made.
- 5.3 full unit suite: 1046/1047 excluding cluster. The single failure
  (`HealthMonitorDeepTest` cluster_health aggregation) is seed-dependent and
  reproduces on pristine HEAD with seed 706122 (1037/1038, same test); it
  passes standalone. Dialyzer passes; Credo reports pre-existing findings in
  untouched files (no new findings in changed files).

## Workflow follow-up

- Archive the change after the project's review requirements are satisfied.
- Verify the archived result against the delta specs in `raft-replication`, `cluster-membership`, and `raft-query-paths`.
