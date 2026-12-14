# Design

## Context

See proposal.md Why. Current state: `mix.exs` pins `{:raft_ex, "~> 0.7"}` (locked 0.7.0). In 0.8.0 the public facade (`RaftEx`) stages failures as `{:error, {stage, cause}}` via `RaftEx.Error.wrap/2` — `process_command` at `:command_append`, membership commands at `:membership`, queries/members/overview/transfer at `:rpc`, `start_server`/`restart_server`/`start_cluster`/`start` at `:startup` — while preserving already-staged inner stages (e.g. `{:wal_append, :wal_down}` stays as-is) and passing non-error results such as `{:timeout, server_id}` through untouched. `App.System.start/1`, `default_config/0`, the `Domain.Machine` behaviour, and `Observability` are unchanged in 0.8. SuperCache classification sites still match bare causes: submit retry (`raft.ex`: `{:not_leader, leader}`, `:not_leader/:no_leader/:noproc`, `{:exit, {:nodedown, _}}`, `{:not_appended, …}` unwrapping), reconciler (`:already_member`, `:already_voter`, `:not_caught_up`, `:catch_up_timeout`, `:noproc`), query barrier (`{:timeout, _}`), and public reasons asserted in tests (`:wal_down`, `:backpressure`).

## Goals / Non-Goals

**Goals:**

- Adapt all classification sites to staged engine errors with a single, centralized unwrapping point.
- Preserve the public `%SuperCache.Cluster.Error{reason: …}` bare-cause contract exactly.
- Audit formation paths (`Group.start/1`, `System.start!/0`, `Reconciler.form_cluster/3`) against 0.8's `WaitUntil`-based formation, staged startup errors, `find_leader` fallback fix, and transport `badrpc` unwrapping.

**Non-Goals:**

- No new `config :super_cache, :raft` knobs (0.8 adds no `default_config` keys).
- No exposure of engine stages in public APIs, stats, or health (stage may appear in log lines).
- No changes to `:async`/`:sync`/`:strong` paths, Raft data layout, or the state-machine behaviour.

## Decisions

- **Unwrap staged errors once, at the Adapter boundary:** `SuperCache.Cluster.Raft.Adapter` applies a private `unwrap_staged/1` to every facade delegation result: `{:error, {stage, cause}}` with `stage ∈ RaftEx.Error.stages/0` becomes `{:error, cause}`, repeated while the cause is itself a staged error tuple (covers doubly-wrapped shapes such as an `:rpc` stage over a `:transport_call` cause). All other results pass through untouched, including `{:timeout, server_id}` and cause tuples whose head is not a registered stage (`{:not_appended, …}`, `{:already_started, pid}`). Alternative (teach each caller to match staged tuples): rejected — it spreads engine-encoding knowledge across submit/reconcile/query/leadership code, contradicting the existing single-boundary rule, and would make every future engine re-encoding a multi-file change. Alternative (unwrap in `Rpc.normalize/2` only): rejected as the primary mechanism because classification branches (retry/reconcile/promote) run before normalization and need bare causes; a defensive staged case in `normalize_reason/1` may be added so a staged tuple can never become a public reason even if a future call site bypasses the Adapter.
- **Public reasons stay bare:** because unwrapping happens before `Rpc.normalize/2`, `%Cluster.Error{reason: :wal_down}` and friends are unchanged — verified by existing assertions in `raft_submit_hardening_test.exs` and the query-barrier tests. This is the user-confirmed decision (see proposal); exposing `{stage, cause}` publicly was considered and rejected as a breaking change for SuperCache callers.
- **System lifecycle functions are exempt:** `system_start`/`system_stop` delegate to `RaftEx.App.System` (unchanged in 0.8, returns supervisor-shaped `{:error, {:already_started, pid}}` / `:ok` / `{:error, :not_found}`), so `System.start!/0`'s exact matching stays correct without unwrapping. `derive_names`, `server_metrics`, and `cluster_metrics` return maps and are untouched.
- **Fakes emit real 0.8 shapes:** `RaftAdapterFake` responses for facade-staged functions switch to staged tuples (e.g. process_command `{:error, {:command_append, {:not_leader, leader}}}`, promote `{:error, {:membership, :not_caught_up}}`, members `{:error, {:rpc, :noproc}}`), proving the Adapter unwrap rather than the bare matching. Bare fake returns still work (unwrap is a no-op), so unrelated tests need no churn. `find_leader` keeps whatever 0.8's `Cluster.find_leader/1` actually returns (bare `:no_leader` from its exhausted-wait fallback unless the audit shows a staged `cluster_wait` shape).
- **Formation tolerance stays registration-based:** `Group.start/1` already treats `start_or_restart_cluster` errors as advisory when the local server registers; extend that reading to the staged startup shape (`{:startup, :cluster_not_formed}` unwraps to `:cluster_not_formed` at the Adapter, so the check is unchanged). The formation audit additionally re-verifies timing: 0.8 formation waits are deadline-based (`WaitUntil`) and `start_cluster` runs with SuperCache's `command_timeout_ms` budget, so the cluster suite must confirm multi-node formation still converges within existing timeouts rather than assuming 0.7 polling semantics.

## Risks / Trade-offs

- [Risk] A staged cause whose head coincides with a stage name but is really a domain tuple gets wrongly unwrapped → Mitigation: only unwrap `{:error, {stage, cause}}` where `stage ∈ RaftEx.Error.stages/0`; domain tuples like `{:not_appended, …}` and `{:timeout, _}` are causes, not stages, and pass through.
- [Risk] Double-wrapping differences between facade-staged and infra-staged paths (`:rpc` over `:transport_call`) → Mitigation: unwrap loop while the cause matches the staged pattern; covered by query-barrier tests with nested shapes.
- [Risk] 0.8 `WaitUntil` formation timing changes convergence on loaded hosts → Mitigation: cluster-suite audit task; if formation flakes appear, adjust SuperCache-side budgets (formation timeouts) rather than engine internals.
- [Risk] `~> 0.8.0` floor prevents consumers resolving 0.7 → Mitigation: intended; 0.8.0 is published on Hex (2026-12-14) and only 0.8 satisfies the adapted code.

## Migration Plan

- Bump `{:raft_ex, "~> 0.8.0"}` in `mix.exs`, refresh `mix.lock` (`mix deps.unlock raft_ex && mix deps.get`), implement Adapter unwrapping + fake/test updates, run `mix precommit` and the raft unit tests, then the formation audit via `mix test.cluster`.
- Deploy: no config or data migration; existing Raft data dirs are reused (0.8 keeps on-disk formats).
- Rollback: revert the dependency pin/lock and Adapter change together; public error reasons never changed, so no caller-facing rollback concerns.
