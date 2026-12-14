# Distributed Cache Guide

SuperCache supports distributing data across a cluster of Erlang nodes with configurable consistency guarantees, automatic partition assignment, and continuous health monitoring.

> **Note**: Distributed mode is production-ready but still evolving. Always test with your specific workload before deploying to critical systems.

## Cluster Architecture

SuperCache uses a primary-replica model with hash-based partition assignment:

```
┌─────────────────────────────────────────────────────────────┐
│                        Cluster                               │
│                                                              │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐      │
│  │  Node A     │    │  Node B     │    │  Node C     │      │
│  │  (Primary)  │◄──►│  (Replica)  │◄──►│  (Replica)  │      │
│  │  P0, P3, P6 │    │  P1, P4, P7 │    │  P2, P5, P8 │      │
│  └─────────────┘    └─────────────┘    └─────────────┘      │
│         │                  │                  │               │
│         └──────────────────┼──────────────────┘               │
│                            │                                  │
│                    Replication (async/sync/WAL)               │
└─────────────────────────────────────────────────────────────┘
```

Partitions are assigned by rotating the sorted node list. With `N` nodes and replication factor `R`, partition `idx` gets:
- **Primary**: `sorted_nodes[idx mod N]`
- **Replicas**: Next `min(R-1, N-1)` nodes in the rotated list

## Configuration

### Basic Setup

All nodes **must** share identical partition configuration:

```elixir
# config/config.exs
config :super_cache,
  auto_start:         true,
  key_pos:            0,
  partition_pos:      0,
  cluster:            :distributed,
  replication_mode:   :async,      # :async | :sync | :strong | :raft
  replication_factor: 2,           # primary + 1 replica
  table_type:         :set,
  num_partition:      8            # Must match across ALL nodes
```

### Fast Configuration Keys

`:replication_mode`, `:replication_factor`, and `:started` are promoted to
fast keys in `SuperCache.Config`.  They are stored in `:persistent_term` and
read without a GenServer hop, so the hot distributed path never blocks on the
Config process.  A suspended or down Config process still serves all three
values:

- `:replication_mode` — `:async`, `:sync`, `:strong`, or `:raft`
- `:replication_factor` — total copies (primary included)
- `:started` — liveness flag set by bootstrap

`Manager.replication_mode/0` and `Manager.replication_factor/0` read these
values directly.  Bootstrap sets `:started` to `false` while initializing and
to `true` only after partitions, storage, buffers, recovery, and the initial
full sync are complete; it clears the flag again on stop.

### Latency Ring Buffer

`Metrics.push_latency/2` writes into a fixed-size ETS ring buffer from the
calling process.  Each key keeps at most 256 samples; the oldest slot is
overwritten when the ring wraps.  Samples are tagged with a monotonic
sequence number, so `get_latency_samples/1` returns them newest first and
percentile reads are unaffected by concurrent writers.  No message is sent to
the Metrics GenServer, so throughput is bounded only by ETS.

### Reliability Counters

New counters are exposed through `SuperCache.Cluster.Stats.reliability/0` and
the `:reliability` field of `Stats.cluster/0`:

| Counter | Meaning |
|---------|---------|
| `async_failures` | Async replication worker failures |
| `async_drops` | Async replication deliveries dropped |
| `sync_failures` | Sync quorum failures |
| `strong_failures` | Strong (WAL) write failures |
| `wal_backpressure` | Strong writes rejected due to WAL backpressure |
| `read_fallbacks` | Reads that fell back to a stale replica or primary |
| `health_timeouts` | Health-check timeouts |
| `membership_changes` | Partition-map updates caused by membership changes |
| `handoff_successes` | Successful partition handoffs |
| `handoff_failures` | Failed partition handoffs |
| `transfer_failures` | Partition transfers that reported a failure |

```elixir
SuperCache.Cluster.Stats.reliability()
# => %{async_failures: 0, async_drops: 0, ...}

SuperCache.Cluster.Stats.cluster().reliability
```

Configure cluster peers for automatic connection:

```elixir
# config/runtime.exs
import Config

config :super_cache,
  cluster_peers: [
    :"node1@10.0.0.1",
    :"node2@10.0.0.2",
    :"node3@10.0.0.3"
  ]
```

The application will automatically connect to peers on startup and join the cluster.

### Manual Bootstrap

For dynamic clusters or runtime control:

```elixir
SuperCache.Cluster.Bootstrap.start!(
  key_pos: 0,
  partition_pos: 0,
  cluster: :distributed,
  replication_mode: :strong,
  replication_factor: 2,
  num_partition: 8
)
```

## Replication Modes

SuperCache offers three replication modes, each trading off latency vs. durability:

| Mode | Guarantee | Latency | Use Case |
|------|-----------|---------|----------|
| `:async` | Eventual consistency | ~50-100µs | High-throughput caches, session data, non-critical state |
| `:sync` | Majority ack (adaptive quorum) | ~100-300µs | Balanced durability/performance, user preferences |
| `:strong` | WAL-based strong consistency | ~200µs | Critical data requiring durability, financial state |
| `:raft` | Raft consensus log (`raft_ex`, opt-in) | fsync-bound | Workloads needing leader election and a replicated log |

### Async Mode

Fire-and-forget replication via a `Task.Supervisor` worker pool. The primary applies the write locally and immediately returns `:ok`. Replication happens in the background. The pool is a permanent child of the application supervision tree, so replica delivery is never tied to the lifetime of whichever process happened to trigger a write.

Workers retry transient replica failures with bounded backoff. Configure the
budget with:

```elixir
config :super_cache, :replication,
  async_max_retries: 3,
  async_retry_backoff_ms: 50
```

Exhausted retries increment `replication/async_failures`; deliveries that still
fail are counted in `replication/async_drops`. A full or unavailable worker pool
also increments `async_drops` immediately. These counters are exposed through
`SuperCache.Cluster.Stats.reliability/0`. Async failures never block the caller
or add a task-result message to its mailbox.

```elixir
config :super_cache,
  replication_mode: :async
```

**Pros**: Lowest latency, highest throughput
**Cons**: Writes may be lost if primary crashes before replication completes

### Sync Mode (Adaptive Quorum Writes)

Returns `:ok` once a **strict majority** of replicas acknowledge the write. Avoids waiting for slow stragglers while maintaining strong durability guarantees.

```elixir
config :super_cache,
  replication_mode: :sync
```

**How it works**:
1. Primary applies write locally
2. Sends to all replicas via `Task.async`
3. Returns `:ok` as soon as `floor(replicas/2) + 1` acknowledge
4. If majority fails, returns `{:error, :quorum_not_reached}`

**Pros**: Durable without waiting for all replicas, tolerates slow nodes
**Cons**: Slightly higher latency than async

### Strong Mode (WAL-based Consistency)

Replaces the heavy Three-Phase Commit (3PC) protocol with a Write-Ahead Log (WAL) approach. ~7x faster than traditional 3PC (~200µs vs ~1500µs).

```elixir
config :super_cache,
  replication_mode: :strong

# Optional WAL tuning
config :super_cache, :wal,
  majority_timeout: 2_000,  # ms to wait for majority ack
  cleanup_interval: 5_000   # ms between WAL cleanup cycles
  max_pending: 10_000       # max uncommitted entries
```

**How it works**:
1. Write to local ETS immediately (write-ahead)
2. Append operation to WAL (in-memory ETS table with sequence numbers)
3. Async replicate to replicas via `:erpc.cast` (fire-and-forget)
4. Replicas apply locally and ack back via `:erpc.cast`
5. Return `:ok` once majority acknowledges
6. Periodic cleanup removes old WAL entries

**Recovery**: On node restart, `WAL.recover/0` replays any uncommitted entries to ensure consistency.

**Pros**: Strong consistency with low latency, crash-safe, automatic recovery
**Cons**: Slightly more memory for WAL entries, requires majority for writes

### Raft Mode (opt-in)

`:raft` replaces the hand-rolled replication protocol with Raft consensus from
the `raft_ex` dependency. All nodes must start with the same
`replication_mode: :raft`; mixed-mode clusters are rejected at bootstrap.

```elixir
config :super_cache,
  replication_mode: :raft

config :super_cache, :raft,
  data_dir: "/var/lib/my_app/super_cache_raft",  # set a durable path in production
  command_timeout_ms: 2_000,
  wal_sync_method: :datasync,                    # :fsync | :datasync | :none
  wal_max_size_bytes: 256_000_000,
  wal_max_batch_size: 8_192,
  election_timeout_min: 500,
  election_timeout_max: 2_000,
  heartbeat_interval: 100,
  segment_max_entries: 4_096,
  segment_max_size_bytes: 64_000_000,
  segment_storage: false,                        # opt-in segment files for large logs
  segment_compute_checksums: true,
  snapshot_chunk_size: 65_536,
  max_pending_commands: 1_024,                   # bounded queue; overflow rejects with backpressure
  command_batch_linger_ms: 0,
  max_pipeline_count: 4_096,
  max_append_entries_rpc_batch_size: 128,
  compaction_entry_threshold: 8_192,
  compaction_wal_bytes: 134_217_728,
  compaction_interval_ms: 120_000
```

Throughput knobs mirror `RaftEx.App.System.default_config/0`. When the
pending-command queue is full, writes fail with a documented backpressure
error instead of growing memory; they succeed again once the queue drains.
Direct `:raft_ex` application env remains an escape hatch and is not the
supported tuning path.

**How it works**:

1. Each partition maps to one Raft cluster. Its members are the partition's
   primary and replicas from the SuperCache partition map.
2. A write is submitted to the Raft group. Raft handles leader election and
   leader redirects; the caller waits for the entry to be committed by a
   majority.
3. On every member, the committed entry is applied to the local ETS partition
   by `SuperCache.Cluster.Raft.Machine`. An applied-index watermark makes replay
   idempotent, including non-idempotent operations such as `increment`.
4. Membership changes (node join/leave) are reconciled with the current
   partition map. In `:raft` mode a member that joins a group rebuilds its
   partition from the committed Raft log; it does **not** receive an ETS
   handoff, so non-idempotent operations such as `increment` are applied
   exactly once. Joining members are added with the `:promotable` role and are
   promoted to `:voter` only after they catch up with the leader's committed
   log. A member that leaves is demoted before removal (the last voter is
   never demoted), then has its local group stopped and its partition and
   applied-index watermark cleared.
5. Leader loss is recovered automatically: when a majority of a group is still
   available a new leader is elected and writes resume. A write that fails only
   because leadership moved is retried within the configured deadline; a write
   whose outcome is unknown (timeout) is never resubmitted.
6. A **planned** primary move is different from a crash: while this node still
   leads the group it first checks that the incoming primary is a caught-up
   voter, then asks the leader to transfer leadership to it before the local
   group is stopped. If the target is ineligible or the request fails, the
   transfer is counted as a Raft failure and the normal formation/election path
   takes over. An unplanned leader failure never triggers an explicit transfer.

**Guarantees and limits**:

- A write never reports success before its Raft entry is committed and applied.
- Failures (lost leadership, quorum timeout, unreachable peer, durable-write
  failure, pending-queue backpressure) are normalized
  to `SuperCache.Cluster.Error`. The `raft_ex` 0.8 staged error tuples are
  unwrapped at the Raft boundary, so documented reasons (`:backpressure`,
  `:wal_down`, `:no_leader`, …) are unchanged.
- Read modes are unchanged. `:raft` does **not** make a local read linearizable;
  use `:primary` or `:quorum` reads when you need stronger read semantics.
- `raft_ex` is experimental (pre-1.0, unstable APIs) and dual-licensed
  MPL-2.0 / Apache-2.0. Confirm licensing before a release.
- **Two-voter groups are not recommended.** A Raft group needs a strict
  majority to commit, so a group with only two voters has no quorum once one
  member is lost and is prone to election livelock under concurrent elections.
  Use `replication_factor: 3` (or higher) with at least three live nodes in
  production; single-node groups remain valid for development.
- Latency is higher than the in-memory WAL used by `:strong` because Raft
  persists its log; tune with `wal_sync_method`, `wal_max_batch_size`,
  `max_pipeline_count`, and `max_append_entries_rpc_batch_size`. Single-node
  smoke (`BENCH_NODES=1`) measures ~3–4µs/put for `:async`/`:sync`/`:strong`
  vs ~2.5ms/put for `:raft`; multi-node `:raft` with 2 voters measures ~8–10×
  slower than `:strong` and ~50× with 3 voters (see
  `benchmarks/results/raft-comparison.md`). Choose `:strong` for lowest
  latency with crash-safe quorum writes; choose `:raft` when you need leader
  election and a replicated log with automatic failover. Full `BENCH_RF=2/3`
  matrices should be re-run nightly; the single-node smoke above verifies the
  script still executes after this change.

**Sizing (N + 1)**:

For a cluster with `replication_factor: N`, running `N + 1` nodes is
recommended so a spare node remains available for failover and repair. With
fewer nodes Raft mode still starts and writes still commit, but the topology
is reported as `:underprovisioned` (a warning is logged on the transition
into that state, and `SuperCache.cluster_stats().raft.topology.status` and
`SuperCache.Cluster.HealthMonitor.local_node_health().raft` reflect it).
Single-node and small clusters remain valid for development.

**Observability**:

`SuperCache.cluster_stats().raft` contains `running`, `groups` (the list of
locally tracked partition indexes), `group_details` (per-group `idx`,
`running`, `role`, `leader`, `member_count`, `members`, plus `metrics` with
term/commit/applied index, `replication_lag`, and state and `member_roles` with each member's Raft
role), effective `tuning`, and `topology`
(`node_count`, `replication_factor`, `recommended_nodes`, `status`,
`evaluated_at`). `raft_failures` is exposed through the reliability counters.
Membership repair never discards committed log on the catch-up path:
a join that cannot catch up fails instead of rebuilding the group from
scratch once committed data exists, while departure-driven reformation
recovers survivor logs so the group converges.

**Catch-up limitation**:

A joining member rebuilds from the retained Raft log, so join time is
proportional to log length. The state machine carries its highest applied index
so Raft snapshots checkpoint the applied-index watermark; installing a snapshot
restores that watermark in `Raft.Applied`, and a cleared watermark makes replay
apply committed entries again. Snapshots carry machine metadata rather than ETS
contents, so log entries still needed to rebuild a partition must be retained.
The mode is opt-in and the limitation is documented.

## Read Modes

Distributed reads support three consistency levels:

```elixir
# Local read (fastest, may be stale if not yet replicated)
SuperCache.get!({:user, 1})

# Primary read (consistent with primary node)
SuperCache.get!({:user, 1}, read_mode: :primary)

# Quorum read (majority agreement with early termination)
SuperCache.get!({:user, 1}, read_mode: :quorum)
```

### Local Read
Reads from the local node's ETS table. Fastest option (~10µs) but may return stale data if replication hasn't completed.

### Primary Read
Routes the read to the partition's primary node. Guarantees reading the most recent write for that partition. Adds one network round-trip (~100-300µs depending on network).

### Quorum Read (Early Termination)
Reads from every node holding the partition and returns as soon as a **strict majority** agrees on the result. Agreement is computed by `SuperCache.Cluster.Quorum.await/4`, which uses selective receive and a single deadline — there is no polling and no per-task wait.

**How it works**:
1. Build one `{node, task_fun}` entry for the primary and each replica
2. Start the tasks under `SuperCache.Cluster.Quorum.Pool`
3. Tally results as they arrive; `nil` is a valid value and can win
4. Return immediately when any result reaches a strict majority
5. Kill every remaining task and flush its messages
6. Fall back to the primary result if no majority forms before the deadline

**Counting rules**:
- Each node contributes at most one vote.
- Duplicate node entries are rejected before any task starts.
- A duplicate acknowledgement cannot advance the quorum; only a majority of distinct nodes succeeds.
- At the deadline, unfinished nodes are recorded as `:timeout` and the call returns without waiting for them.

```elixir
entries = [
  {:primary@host, fn -> read_primary() end},
  {:replica1@host, fn -> read_replica1() end},
  {:replica2@host, fn -> read_replica2() end}
]

SuperCache.Cluster.Quorum.await(entries, 2, 1_000)
# => {:ok, [record], [:primary@host, :replica1@host]}
# or {:error, :timeout, %{replica2@host: :timeout, ...}}
```

**Pros**: Strong consistency, tolerates slow/unresponsive replicas, early termination saves time
**Cons**: Highest read latency (~100-200µs), more network traffic

### Read-Your-Writes Consistency

The `Cluster.Router` tracks recent writes in an ETS table and automatically forces `:primary` read mode for keys that were recently written, ensuring you always read your own writes.

```elixir
SuperCache.Cluster.Router.track_write(partition_idx)
SuperCache.Cluster.Router.ryw_recent?(partition_idx)
SuperCache.Cluster.Router.resolve_read_mode(mode, partition_idx)
```

## Distributed Error Contract

Failures that cross a node boundary are normalized to
`SuperCache.Cluster.Error` before they reach application code.  The
exception carries enough context to identify what failed and where:

| Field       | Meaning                                                     |
|-------------|-------------------------------------------------------------|
| `operation` | Operation that failed, such as `:put` or `{Module, :read}` |
| `partition` | Partition index the operation targeted, when known          |
| `node`      | Node the call was sent to, when known                       |
| `mode`      | Replication or read mode active for the operation           |
| `reason`    | Normalized reason (`:nodedown`, `:timeout`, …)              |

`SuperCache.Cluster.Rpc` is the single `:erpc` boundary used by distributed
operations:

```elixir
# Returns {:ok, value} or {:error, %SuperCache.Cluster.Error{}}
SuperCache.Cluster.Rpc.call(primary, __MODULE__, :local_read, [0, :get, :key],
  partition: 0,
  mode: :primary
)

# Raises %SuperCache.Cluster.Error{} on failure
SuperCache.Cluster.Rpc.call!(primary, __MODULE__, :local_read, [0, :get, :key])

# Convert a raw reason and context without making a call
SuperCache.Cluster.Rpc.normalize({:erpc, :timeout}, operation: :put, partition: 0)
```

`Rpc.call/5` converts disconnections, timeouts, remote exceptions, exits,
and throws into the same exception shape.  Raw `:exit` signals and
transport-specific tuples such as `{:erpc, :noconnection}` never escape to
the caller.

### Bang and non-bang APIs

The public API follows one rule in both local and distributed mode:

- **Bang APIs** (`put!/1`, `get!/2`, `delete!/1`, …) raise the documented
  exception on failure.
- **Non-bang APIs** (`put/1`, `get/2`, `delete/1`, …) return
  `{:error, exception}` and never raise or leak an exit.

```elixir
# Raises %SuperCache.Cluster.Error{} if the primary is unreachable
SuperCache.put!({:user, 1, "Alice"})

# Returns {:error, %SuperCache.Cluster.Error{}} instead
case SuperCache.put({:user, 1, "Alice"}) do
  true -> :stored
  {:error, %SuperCache.Cluster.Error{} = error} -> {:failed, Exception.message(error)}
end
```

A successful call keeps its existing return shape (`true`, `:ok`, `[tuple]`,
and so on).  Only failures gain the normalized error tuple.

### Write failure behavior change

Write call sites that previously ignored replication outcomes now surface them:
a sync or strong write that cannot reach its required quorum raises the
documented exception (bang) or returns `{:error, exception}` (non-bang) instead
of reporting success. This is intentional — the previous silent-success behavior
made a write appear durable when replicas had not applied it. Async writes are
unchanged: they still return after the local apply and supervised handoff, and
replica failures are logged and counted rather than returned.

## Replication Ack Deduplication

Strong-mode WAL commits count **at most one acknowledgement per replica node**.
A duplicate ack from the same node is ignored, so a single misbehaving replica
cannot satisfy a majority on its own. Ack bookkeeping rows are removed when the
quorum is reached or the commit times out, so no per-sequence state leaks.

## Read Failover Rules

- `:primary` and `:quorum` reads fall back to a **local** read only when the
  local node actually holds a replica for that partition (`has_partition?/1`).
- With no local replica, the read raises `SuperCache.Cluster.Error`
  (bang APIs) or returns `{:error, exception}` (non-bang APIs) instead of
  returning `[]`.
- Every fallback increments the `read_fallbacks` counter; failures with no
  usable copy increment the read error counter.

## Node-Local Health Checks

Each node's health monitor evaluates only its own node: local partition
counts, local error metrics, and replication lag for partitions it owns.
`cluster_health/0` aggregates `local_node_health/0` from peers through a
bounded RPC and marks unreachable peers as `:degraded`/`:unknown` using the
last aggregated result. Replication-lag probes are unique per check
(`{:health_probe, node(), ref}`) and are removed from the primary and every
replica even when the check times out. Health cycles are bounded by
`:cycle_deadline_ms` (default `30_000` ms) and skipped until the cache has
completed bootstrap; a timed-out cycle records `:unhealthy`/`:unknown` statuses
and increments `health_timeouts`.

## Partition Handoff

When membership changes, exactly one deterministic donor transfers each
affected partition: the primary if it is alive and not the target, otherwise
the first live replica. Concurrent transfers for the same
`{partition, target}` pair are coalesced in an ETS table, records are streamed
in bounded batches with bounded retry, and the result reports the exact
failed and total record counts. Each partition-map update increments
`membership_changes`; successful handoffs increment `handoff_successes`, while
failed handoffs increment both `handoff_failures` and `transfer_failures`.

## Data Flow

### Write Path (Strong Mode)

```
Client → SuperCache.put!({:user, 1, "Alice"})
  → Router.route_put!
    → Primary.local_put
      → WAL.commit
        → Apply to local ETS
        → Append to WAL
        → :erpc.cast to replicas
          → Replicas.apply_local
          → Replicas.ack back to primary
        → Wait for majority ack
        → Return :ok
```

### Read Path (Quorum Mode)

```
Client → SuperCache.get!({:user, 1}, read_mode: :quorum)
  → Router.do_read(:quorum)
    → Task.async for each replica
    → Await tasks with early termination
    → Return when majority agrees
    → Kill remaining tasks
```

## Performance

### Distributed Latency (Typical LAN)

| Operation | Async | Sync (Quorum) | Strong (WAL) |
|-----------|-------|---------------|--------------|
| Write | ~50-100µs | ~100-300µs | ~200µs |
| Read (local) | ~10µs | ~10µs | ~10µs |
| Read (primary) | ~100-300µs | ~100-300µs | ~100-300µs |
| Read (quorum) | ~100-200µs | ~100-200µs | ~100-200µs |

### Batch Operations

Use batch APIs for high-throughput distributed writes:

```elixir
# SuperCache batch (routes to primary, single :erpc call per partition)
SuperCache.put_batch!([
  {:user, 1, "Alice"},
  {:user, 2, "Bob"},
  {:user, 3, "Charlie"}
])

# KeyValue batch
KeyValue.add_batch("session", [
  {:user_1, %{name: "Alice"}},
  {:user_2, %{name: "Bob"}}
])
```

Batch operations dramatically reduce network overhead by sending all operations in one message instead of one message per operation.

## Health Monitoring

SuperCache includes a built-in health monitor that continuously tracks cluster health through periodic checks.

### Health Check Functions

```elixir
# Get full cluster health status
SuperCache.Cluster.HealthMonitor.cluster_health()

# Get health status for a specific node
SuperCache.Cluster.HealthMonitor.node_health(node)

# Measure replication lag for a partition
SuperCache.Cluster.HealthMonitor.replication_lag(partition_idx)

# Check partition data balance across nodes
SuperCache.Cluster.HealthMonitor.partition_balance()

# Trigger immediate health check
SuperCache.Cluster.HealthMonitor.force_check()
```

### Health Checks Performed

- **Connectivity** — `:erpc` call to verify node responsiveness and measure RTT
- **Replication** — Write probe key to primary, poll replicas for appearance
- **Partitions** — Compare record counts across nodes to detect imbalance
- **Error rate** — Check Metrics for error counters and failure rates

### Status Levels

| Status | Meaning |
|--------|---------|
| `:healthy` | All checks passing, cluster operating normally |
| `:degraded` | Some checks failing, cluster still functional |
| `:unhealthy` | Major issues detected, data integrity at risk |
| `:unknown` | Unable to determine health (node unreachable) |

### Telemetry Events

Health data is emitted via `:telemetry` events (the dependency is **optional** — when `:telemetry` is not available the emissions are skipped):
- `[:super_cache, :health, :check]` — Periodic health check results
- `[:super_cache, :health, :alert]` — Threshold violations

Wire these to Prometheus/Datadog for real-time dashboards.

## Node Lifecycle

### Adding Nodes

Nodes are added automatically via `:nodeup` events. The cluster manager:
1. Detects the new node
2. Verifies SuperCache is running on it (via health check)
3. Rebuilds the partition map
4. Triggers full sync for owned partitions
5. **Pulls migrated data** — partitions that moved to *existing* nodes after the rebuild are fetched from their previous holders, so every owner receives its records (not just the joiner)

You can also manually notify the cluster:

```elixir
SuperCache.Cluster.Manager.node_up(:"new_node@10.0.0.4")
```

### Removing Nodes

Nodes are removed automatically via `:nodedown` events. The cluster manager:
1. Detects the disconnected node
2. Rebuilds the partition map without it
3. Reassigns partitions to remaining nodes
4. Survivors that gain ownership of a dead node's partitions pull the latest snapshot from any remaining holder (typically the old replica)

Manual removal:

```elixir
SuperCache.Cluster.Manager.node_down(:"old_node@10.0.0.2")
```

> **Note**: Ownership reconciliation is best-effort. If no previous holder of a
> partition is reachable, nothing can be pulled and the partition starts empty
> on its new owner — writes will repopulate it.

### Full Sync

Force a full partition sync to all peers:

```elixir
SuperCache.Cluster.Manager.full_sync()
```

Useful after network partitions or manual configuration changes.

## NodeMonitor

The `Cluster.NodeMonitor` watches declared nodes and notifies the Manager when they join/leave. It supports three node sources:

| Source | Option | Description |
|--------|--------|-------------|
| Static | `:nodes` | Fixed list evaluated once at startup |
| Dynamic | `:nodes_mfa` | MFA called at init and every `:refresh_ms` |
| Legacy | *(none)* | Watches all Erlang nodes (default) |

### Static Node List

Pass the managed set to `Bootstrap.start!/1` (or reconfigure later):

```elixir
SuperCache.Cluster.Bootstrap.start!(
  key_pos: 0,
  partition_pos: 0,
  cluster: :distributed,
  replication_factor: 2,
  num_partition: 8,
  nodes: [:"node1@10.0.0.1", :"node2@10.0.0.2"]
)
```

### Dynamic Node Discovery (MFA)

```elixir
SuperCache.Cluster.Bootstrap.start!(
  key_pos: 0,
  partition_pos: 0,
  cluster: :distributed,
  replication_factor: 2,
  num_partition: 8,
  nodes_mfa: {MyApp.NodeDiscovery, :list_nodes, []},
  refresh_ms: 30_000
)
```

### Reconfigure at Runtime

```elixir
SuperCache.Cluster.NodeMonitor.reconfigure(nodes: [:"new_node@10.0.0.3"])

# Switch to a dynamic discovery source:
SuperCache.Cluster.NodeMonitor.reconfigure(
  nodes_mfa: {MyApp.NodeDiscovery, :list_nodes, []},
  refresh_ms: 30_000
)
```

## Cluster Infrastructure Modules

### Cluster.Manager

Maintains cluster membership and partition → primary/replica mapping. Stores partition map in `:persistent_term` for zero-cost reads.

```elixir
SuperCache.Cluster.Manager.node_up(node)
SuperCache.Cluster.Manager.node_down(node)
SuperCache.Cluster.Manager.full_sync()
SuperCache.Cluster.Manager.get_replicas(partition_idx)
# => {primary_node, [replica_nodes]}
SuperCache.Cluster.Manager.live_nodes()
SuperCache.Cluster.Manager.replication_mode()
```

### Cluster.Router

Routes reads and writes to the correct nodes. Handles read-your-writes consistency, quorum reads, and primary routing.

```elixir
SuperCache.Cluster.Router.route_put!(data, opts \\ [])
SuperCache.Cluster.Router.route_put_batch!(data_list, opts \\ [])
SuperCache.Cluster.Router.route_get!(data, opts \\ [])
SuperCache.Cluster.Router.route_get_by_key_partition!(key, partition_data, opts \\ [])
SuperCache.Cluster.Router.route_get_by_match!(partition_data, pattern, opts \\ [])
SuperCache.Cluster.Router.route_get_by_match_object!(partition_data, pattern, opts \\ [])
SuperCache.Cluster.Router.route_scan!(partition_data, fun, acc)
SuperCache.Cluster.Router.route_delete!(data, opts \\ [])
SuperCache.Cluster.Router.route_delete_all()
SuperCache.Cluster.Router.route_delete_match!(partition_data, pattern)
SuperCache.Cluster.Router.route_delete_by_key_partition!(key, partition_data, opts \\ [])

# Read-your-writes tracking
SuperCache.Cluster.Router.track_write(partition_idx)
SuperCache.Cluster.Router.ryw_recent?(partition_idx)
SuperCache.Cluster.Router.resolve_read_mode(mode, partition_idx)
SuperCache.Cluster.Router.prune_ryw(now)
```

### Cluster.Replicator

Applies replicated writes and handles bulk partition transfers.

```elixir
SuperCache.Cluster.Replicator.replicate(partition_idx, op_name, op_arg \\ nil)
SuperCache.Cluster.Replicator.replicate_batch(partition_idx, op_name, op_args)
SuperCache.Cluster.Replicator.push_partition(partition_idx, target_node)

# erpc entry points (called on replicas)
SuperCache.Cluster.Replicator.apply_op(partition_idx, op_name, op_arg)
SuperCache.Cluster.Replicator.apply_op_batch(partition_idx, op_name, op_args)
```

### Cluster.Quorum

Deadline-bound quorum collection shared by sync writes and quorum reads.
`await/4` takes `{node, task_fun}` entries, a required vote count, and a
timeout; it returns `{:ok, value, voters}` or `{:error, reason, results}`.
Tasks run under `SuperCache.Cluster.Quorum.Pool`, and every remaining task
is killed before the call returns.

```elixir
SuperCache.Cluster.Quorum.await(entries, required, timeout_ms)
SuperCache.Cluster.Quorum.await(entries, required, timeout_ms, pool: MyPool)
```

### Cluster.WAL

Write-Ahead Log for strong consistency. Replaces heavy 3PC with ~200µs latency.

```elixir
SuperCache.Cluster.WAL.commit(partition_idx, ops)
SuperCache.Cluster.WAL.recover()
SuperCache.Cluster.WAL.stats()
# => %{pending: 0, acks_pending: 0, ...}

# erpc entry points
SuperCache.Cluster.WAL.ack(seq, replica_node)
SuperCache.Cluster.WAL.replicate_and_ack(seq, partition_idx, ops)
```

### Cluster.ThreePhaseCommit

Legacy three-phase commit protocol (replaced by WAL for strong consistency). Still available for backwards compatibility.

```elixir
SuperCache.Cluster.ThreePhaseCommit.commit(partition_idx, ops)
SuperCache.Cluster.ThreePhaseCommit.recover()

# Participant callbacks (erpc entry points)
SuperCache.Cluster.ThreePhaseCommit.handle_prepare(txn_id, partition_idx, ops)
SuperCache.Cluster.ThreePhaseCommit.handle_pre_commit(txn_id)
SuperCache.Cluster.ThreePhaseCommit.handle_commit(txn_id, partition_idx, ops)
SuperCache.Cluster.ThreePhaseCommit.handle_abort(txn_id)
```

### Cluster.TxnRegistry

In-memory transaction log for 3PC protocol. Uses `:public` ETS table for lock-free reads.

```elixir
SuperCache.Cluster.TxnRegistry.register(txn_id, partition_idx, ops, replicas)
SuperCache.Cluster.TxnRegistry.mark_pre_committed(txn_id)
SuperCache.Cluster.TxnRegistry.get(txn_id)
SuperCache.Cluster.TxnRegistry.remove(txn_id)
SuperCache.Cluster.TxnRegistry.list_all()
SuperCache.Cluster.TxnRegistry.count()
```

### Cluster.Metrics

Low-overhead counter and latency sample store for observability.

```elixir
SuperCache.Cluster.Metrics.increment(namespace, field)
SuperCache.Cluster.Metrics.get_all(namespace)
SuperCache.Cluster.Metrics.reset(namespace)
SuperCache.Cluster.Metrics.push_latency(key, value_us)
SuperCache.Cluster.Metrics.get_latency_samples(key)
```

### Cluster.Stats

Generates cluster overview, partition maps, and API call statistics.

```elixir
SuperCache.Cluster.Stats.cluster()
SuperCache.Cluster.Stats.partitions()
SuperCache.Cluster.Stats.primary_partitions()
SuperCache.Cluster.Stats.replica_partitions()
SuperCache.Cluster.Stats.node_partitions(target_node)
SuperCache.Cluster.Stats.three_phase_commit()
SuperCache.Cluster.Stats.api()
SuperCache.Cluster.Stats.reliability()
SuperCache.Cluster.Stats.print(stats)
SuperCache.Cluster.Stats.record(key, %{latency_us: lat, error: err})
SuperCache.Cluster.Stats.record_tpc(event, opts)
```

### Cluster.DistributedStore

Shared routing helpers used by distributed high-level stores (KeyValue, Queue, Stack, Struct).

- **Concrete-key helpers** (`route_put/2`, `route_delete/2`, `local_get/2`,
  `local_insert_new/2`, `local_take/2`) resolve the partition from the record
  or record key itself, so writes, reads and deletes for the same key always
  land on the same table.
- **Pattern helpers** (`local_match/2`, `route_delete_match/2`) cannot hash a
  match pattern (wildcards change the term), so they scope to a namespace: the
  partition is derived from the namespace argument and all records for one
  store must embed that namespace in their key.

```elixir
# Write helpers
SuperCache.Cluster.DistributedStore.route_put(ets_key, value)
SuperCache.Cluster.DistributedStore.route_delete(ets_key, _namespace_ignored)
SuperCache.Cluster.DistributedStore.route_delete_match(namespace, pattern)

# Read helpers (always local)
SuperCache.Cluster.DistributedStore.local_get(ets_key, _namespace_ignored)
SuperCache.Cluster.DistributedStore.local_match(namespace, pattern)
SuperCache.Cluster.DistributedStore.local_insert_new(record, _namespace_ignored)
SuperCache.Cluster.DistributedStore.local_take(ets_key, _namespace_ignored)
```

## Troubleshooting

### Common Issues

**"Partition count mismatch"**
All nodes must have the same `num_partition` value. Check config on all nodes:
```elixir
SuperCache.Config.get_config(:num_partition)
```

**"Replication lag increasing"**
- Check network connectivity between nodes
- Verify no GC pauses on replicas
- Use `HealthMonitor.cluster_health()` to identify slow nodes
- Consider switching to `:strong` mode for critical data

**"Quorum reads timing out"**
- Ensure majority of nodes are reachable
- Check `:erpc` connectivity: `:erpc.call(:"node@host", :erlang, :node, [], 1000)`
- Verify firewall rules allow distributed Erlang traffic

**"Node not joining cluster"**
- Verify `cluster_peers` config includes all nodes
- Check that all nodes use the same cookie: `Node.get_cookie()`
- Ensure SuperCache is started on all nodes before connecting

### Debugging

Enable debug logging at runtime:

```elixir
SuperCache.Log.enable(true)
```

Or at compile time (zero overhead when disabled):

```elixir
# config/config.exs
config :super_cache, debug_log: true
```

Check cluster statistics:

```elixir
SuperCache.cluster_stats()
# => %{
#   nodes: [:"node1@host", :"node2@host"],
#   partitions: 8,
#   replication_factor: 2,
#   replication_mode: :async
# }
```

Inspect internal state:

```elixir
# Check cluster state
SuperCache.Cluster.Manager.live_nodes()
SuperCache.Cluster.Manager.get_replicas(0)

# Check WAL state
SuperCache.Cluster.WAL.stats()

# Check health metrics
SuperCache.Cluster.HealthMonitor.cluster_health()
SuperCache.Cluster.HealthMonitor.partition_balance()
```

## Best Practices

1. **Match partition counts** — Always use identical `num_partition` across all nodes
2. **Use batch operations** — `put_batch!/1` and `add_batch/2` reduce network overhead by 10-100x
3. **Choose the right replication mode** — `:async` for caches, `:sync` for balanced, `:strong` for critical data
4. **Prefer local reads** — Use `read_mode: :local` when eventual consistency is acceptable
5. **Monitor health metrics** — Wire `:telemetry` events to Prometheus/Datadog for real-time dashboards
6. **Test failure scenarios** — Simulate node crashes and network partitions to verify recovery
7. **Tune WAL timeouts** — Adjust `majority_timeout` based on your network latency
8. **Use NodeMonitor dynamic discovery** — For cloud environments, use `:nodes_mfa` with your service discovery system

## API Reference

### Cluster Management

- `SuperCache.Cluster.Manager.node_up/1` — Manually add a node
- `SuperCache.Cluster.Manager.node_down/1` — Manually remove a node
- `SuperCache.Cluster.Manager.full_sync/0` — Force full partition sync
- `SuperCache.Cluster.Manager.live_nodes/0` — List live cluster nodes
- `SuperCache.Cluster.Manager.replication_mode/0` — Get current replication mode
- `SuperCache.Cluster.Manager.get_replicas/1` — Get `{primary, replicas}` for partition

### Bootstrap

- `SuperCache.Cluster.Bootstrap.start!/1` — Manual cluster bootstrap
- `SuperCache.Cluster.Bootstrap.running?/0` — Check if bootstrap is active
- `SuperCache.Cluster.Bootstrap.stop/0` — Graceful shutdown
- `SuperCache.Cluster.Bootstrap.export_config/0` — Export current config for peer verification

### Health & Metrics

- `SuperCache.Cluster.HealthMonitor.cluster_health/0` — Full cluster health status
- `SuperCache.Cluster.HealthMonitor.node_health/1` — Health for specific node
- `SuperCache.Cluster.HealthMonitor.replication_lag/1` — Replication lag for partition
- `SuperCache.Cluster.HealthMonitor.partition_balance/0` — Partition balance stats
- `SuperCache.Cluster.HealthMonitor.force_check/0` — Trigger immediate health check
- `SuperCache.cluster_stats/0` — Cluster-wide statistics

### NodeMonitor

- `SuperCache.Cluster.NodeMonitor.start_link/1` — Start NodeMonitor
- `SuperCache.Cluster.NodeMonitor.reconfigure/1` — Reconfigure node source at runtime

### Replicator

- `SuperCache.Cluster.Replicator.replicate/3` — Replicate operation to replicas
- `SuperCache.Cluster.Replicator.replicate_batch/3` — Batch replication
- `SuperCache.Cluster.Replicator.push_partition/2` — Sync partition to target node

### Quorum

- `SuperCache.Cluster.Quorum.await/4` — Collect a deadline-bound quorum from `{node, task_fun}` entries

### WAL

- `SuperCache.Cluster.WAL.commit/2` — Commit via WAL (strong mode)
- `SuperCache.Cluster.WAL.recover/0` — Recover uncommitted entries
- `SuperCache.Cluster.WAL.stats/0` — WAL statistics

### Router

- `SuperCache.Cluster.Router.route_put!/2` — Route write to primary
- `SuperCache.Cluster.Router.route_get!/2` — Route read
- `SuperCache.Cluster.Router.track_write/1` — Track write for read-your-writes
- `SuperCache.Cluster.Router.ryw_recent?/1` — Check if recent write exists
- `SuperCache.Cluster.Router.resolve_read_mode/2` — Resolve effective read mode

### ThreePhaseCommit (Legacy)

- `SuperCache.Cluster.ThreePhaseCommit.commit/2` — Execute 3PC for operations
- `SuperCache.Cluster.ThreePhaseCommit.recover/0` — Recover in-doubt transactions

### TxnRegistry

- `SuperCache.Cluster.TxnRegistry.register/4` — Register new transaction
- `SuperCache.Cluster.TxnRegistry.get/1` — Look up transaction
- `SuperCache.Cluster.TxnRegistry.count/0` — Count in-flight transactions

### Metrics & Stats

- `SuperCache.Cluster.Metrics.increment/2` — Atomically increment counter
- `SuperCache.Cluster.Metrics.get_all/1` — Get all counters as map
- `SuperCache.Cluster.Metrics.push_latency/2` — Push latency sample
- `SuperCache.Cluster.Stats.cluster/0` — Full cluster overview
- `SuperCache.Cluster.Stats.api/0` — Per-operation call counters + latency